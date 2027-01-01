package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

// preparedStreamDispatcher owns the worker, final-request and join lifecycle
// shared by the known-size and unknown-size stdin paths. Each caller keeps its
// own feed loop: the known path reads exact declared lengths synchronously, the
// unknown path consumes pipelined scatter-read results.
type preparedStreamDispatcher struct {
	u          *uploader
	ctx        context.Context
	cancel     context.CancelFunc
	src        *sourceFile
	urls       *urlCapture
	pool       *streamBufferPool
	adaptive   *adaptiveStreamController
	jobs       chan preparedChunk
	errCh      chan error
	upload     func(context.Context, *sourceFile, preparedChunk, bool, *urlCapture) error
	wg         sync.WaitGroup
	finalErrCh chan error

	stopReadInterrupt func() bool
}

func (u *uploader) newPreparedStreamDispatcher(
	parent context.Context,
	src *sourceFile,
	workers int,
	queueCap int,
	upload func(context.Context, *sourceFile, preparedChunk, bool, *urlCapture) error,
) *preparedStreamDispatcher {
	ctx, cancel := context.WithCancel(parent)
	d := &preparedStreamDispatcher{
		u:      u,
		ctx:    ctx,
		cancel: cancel,
		src:    src,
		urls:   newURLCapture(src),
		jobs:   make(chan preparedChunk, queueCap),
		errCh:  make(chan error, 1),
		upload: upload,
	}
	// An archive producer may stop supplying bytes while a worker fails.
	// The consumer owns this pipe, not arbitrary readers such as os.Stdin.
	switch pipe := src.stream.(type) {
	case *io.PipeReader:
		d.stopReadInterrupt = context.AfterFunc(ctx, func() { _ = pipe.CloseWithError(ctx.Err()) })
	case *stdinPipe:
		pipe.ctx = ctx
	}
	if workers > 0 {
		d.adaptive = newAdaptiveStreamController(u, workers, u.opts.chunkSize)
		d.pool = d.adaptive.pool
		u.streamAdaptive = d.adaptive
	} else {
		d.pool = newStreamBufferPool(int(u.opts.chunkSize), 1, 1)
	}
	d.wg.Add(workers)
	for range workers {
		go d.worker()
	}
	return d
}

// close cancels the shared context and releases the adaptive controller slot
// when this dispatcher installed one.
func (d *preparedStreamDispatcher) close() {
	if d.stopReadInterrupt != nil {
		d.stopReadInterrupt()
	}
	d.cancel()
	if d.adaptive != nil {
		d.u.streamAdaptive = nil
	}
}

func (d *preparedStreamDispatcher) worker() {
	defer d.wg.Done()
	for task := range d.jobs {
		if d.ctx.Err() != nil {
			d.pool.release(task.buf)
			return
		}
		started := d.adaptive.beginChunk()
		err := d.upload(d.ctx, d.src, task, false, d.urls)
		d.adaptive.finishChunk(int64(task.size), started, err == nil)
		d.pool.release(task.buf)
		if err != nil {
			d.fail(err)
			return
		}
	}
}

// publish keeps the first error without cancelling.
func (d *preparedStreamDispatcher) publish(err error) {
	select {
	case d.errCh <- err:
	default:
	}
}

// fail publishes the first error and cancels the shared context so the feed
// loop and the other workers stop.
func (d *preparedStreamDispatcher) fail(err error) {
	d.publish(err)
	d.cancel()
}

// enqueue hands a non-final chunk to the workers, releasing it when the context
// is already cancelled.
func (d *preparedStreamDispatcher) enqueue(task preparedChunk) bool {
	queueWaitStart := time.Now()
	select {
	case <-d.ctx.Done():
		d.pool.release(task.buf)
		return false
	case d.jobs <- task:
		if delta, dbg := time.Since(queueWaitStart), d.u.dbg; dbg != nil {
			debugRecordDuration(&dbg.queueWaitNanos, &dbg.queueWaitCount, &dbg.queueWaitMaxNanos, delta)
		}
		return true
	}
}

// startFinal launches the final provider confirmation immediately; it must not
// wait for older non-final ACKs.
func (d *preparedStreamDispatcher) startFinal(task preparedChunk) {
	d.finalErrCh = make(chan error, 1)
	go func() {
		err := d.upload(d.ctx, d.src, task, true, d.urls)
		d.pool.release(task.buf)
		if err != nil {
			d.cancel()
		}
		d.finalErrCh <- err
	}()
}

// join stops the workers, releases chunks left queued after cancellation and
// resolves the first useful error: final/worker first, then the caller's read
// error, then cancellation.
func (d *preparedStreamDispatcher) join(readErr error) error {
	close(d.jobs)
	d.wg.Wait()
	for task := range d.jobs {
		d.pool.release(task.buf)
	}
	var finalErr error
	if d.finalErrCh != nil {
		finalErr = <-d.finalErrCh
	}
	var workerErr error
	select {
	case workerErr = <-d.errCh:
	default:
	}
	if err := preferredConcurrentUploadError(finalErr, workerErr); err != nil {
		if isContextErr(err) && readErr != nil && !isContextErr(readErr) {
			return readErr
		}
		return err
	}
	if readErr != nil {
		return readErr
	}
	return d.ctx.Err()
}

// uploadEmptyStream sends the empty upload and finalizes it. Both stream modes
// reach it with a known-empty source or after stdin EOF with no chunks.
func (u *uploader) uploadEmptyStream(ctx context.Context, src *sourceFile, urls *urlCapture) (string, error) {
	if err := u.uploadEmptyWithRetry(ctx, src, urls); err != nil {
		return "", err
	}
	finalURL := urls.get()
	if err := urls.finalize(ctx, u, finalURL); err != nil {
		return "", err
	}
	return finalURL, nil
}

func (u *uploader) uploadKnownSizeStreamChunked(ctx context.Context, src *sourceFile) (string, error) {
	if src == nil || src.stream == nil {
		return "", errors.New("invalid stream source")
	}

	parallel := u.effectiveUploadParallel()
	u.logf("upload(stream) start name=%q size=%d chunk=%d parallel=%d", src.uploadName, src.size, u.opts.chunkSize, parallel)

	if src.size == 0 {
		return u.uploadEmptyStream(ctx, src, newURLCapture(src))
	}

	totalChunks := (src.size + u.opts.chunkSize - 1) / u.opts.chunkSize
	if totalChunks <= 0 {
		return "", errors.New("invalid chunk count")
	}

	nonFinal := totalChunks - 1
	workers := parallel
	if workers < 1 {
		workers = 1
	}
	if nonFinal <= 0 {
		workers = 0
	} else if int64(workers) > nonFinal {
		workers = int(nonFinal)
	}

	d := u.newPreparedStreamDispatcher(ctx, src, workers, workers, u.uploadPreparedChunkWithRetry)
	defer d.close()

	var finalTask *preparedChunk
	remaining := src.size
readLoop:
	for idx := int64(0); idx < totalChunks; idx++ {
		if d.ctx.Err() != nil {
			break readLoop
		}

		expected := u.opts.chunkSize
		if remaining < expected {
			expected = remaining
		}
		if expected <= 0 || expected > int64(int(^uint(0)>>1)) {
			d.cancel()
			break readLoop
		}

		poolWaitStart := time.Now()
		buf, acquireErr := d.pool.acquire(d.ctx)
		if acquireErr != nil {
			break readLoop
		}
		if delta, dbg := time.Since(poolWaitStart), u.dbg; dbg != nil {
			debugRecordDuration(&dbg.poolWaitNanos, &dbg.poolWaitCount, &dbg.poolWaitMaxNanos, delta)
		}
		if len(buf) < int(expected) {
			d.pool.release(buf)
			d.cancel()
			break readLoop
		}

		readStart := time.Now()
		n, readErr := u.ui.readStreamPart(d.ctx, src.stream, buf[:int(expected)], nil)
		if readErr == io.EOF {
			switch {
			case n == int(expected) && expected == remaining:
				readErr = nil
			case n > 0:
				readErr = io.ErrUnexpectedEOF
			}
		}
		if delta, dbg := time.Since(readStart), u.dbg; dbg != nil {
			debugRecordDuration(&dbg.readNanos, &dbg.readCount, &dbg.readMaxNanos, delta)
		}
		if readErr != nil {
			d.pool.release(buf)
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				d.publish(fmt.Errorf("stdin ended before --stdin-size (%d bytes): %w", src.size, readErr))
			} else {
				d.publish(fmt.Errorf("read stdin chunk %d failed: %w", idx, readErr))
			}
			d.cancel()
			break readLoop
		}
		u.debugAddRead(expected)

		task := preparedChunk{
			index: idx,
			start: idx * u.opts.chunkSize,
			size:  int(expected),
			buf:   buf,
		}

		if idx == totalChunks-1 {
			finalTask = &task
		} else if !d.enqueue(task) {
			break readLoop
		}

		remaining -= expected
	}

	// The declared size tells us which request is final. Start that provider
	// confirmation immediately while older non-final requests are still
	// completing; only finalization itself must wait for every worker.
	if finalTask != nil {
		u.debugMarkStdinClosed(false)
		d.startFinal(*finalTask)
	}

	if err := d.join(nil); err != nil {
		return "", err
	}
	if d.finalErrCh == nil {
		return "", errors.New("final chunk is missing")
	}

	if err := src.checkInput(); err != nil {
		return "", err
	}
	finalURL := d.urls.get()
	if err := d.urls.finalize(d.ctx, u, finalURL); err != nil {
		return "", err
	}
	u.logf("upload(stream) complete url=%s", finalURL)
	return finalURL, nil
}

func (u *uploader) uploadPreparedChunkWithRetry(ctx context.Context, src *sourceFile, chunk preparedChunk, finalChunk bool, urls *urlCapture) error {
	return u.uploadPreparedChunkWithRetryMode(ctx, src, chunk, finalChunk, urls, "stream", u.uploadPreparedChunkUnknownOnce)
}

func (u *uploader) uploadPreparedChunkUnknownWithRetry(ctx context.Context, src *sourceFile, chunk preparedChunk, finalChunk bool, urls *urlCapture) error {
	return u.uploadPreparedChunkWithRetryMode(ctx, src, chunk, finalChunk, urls, "stream-unknown", u.uploadPreparedChunkUnknownOnce)
}

func (u *uploader) uploadPreparedChunkWithRetryMode(
	ctx context.Context,
	src *sourceFile,
	chunk preparedChunk,
	finalChunk bool,
	urls *urlCapture,
	mode string,
	once func(context.Context, *sourceFile, preparedChunk, bool, int) (string, int, error),
) error {
	return u.retryChunkUpload(
		ctx,
		chunk.index,
		int64(chunk.size),
		finalChunk,
		urls,
		mode,
		func(reqCtx context.Context, attempt int) (string, int, error) {
			return once(reqCtx, src, chunk, finalChunk, attempt)
		},
	)
}

func (u *uploader) uploadPreparedChunkUnknownOnce(ctx context.Context, src *sourceFile, chunk preparedChunk, finalChunk bool, attempt int) (string, int, error) {
	if chunk.size <= 0 {
		return "", 0, errors.New("invalid prepared chunk size")
	}
	endExclusive := chunk.start + int64(chunk.size)
	contentRange := buildContentRange(chunk.start, endExclusive)
	return u.uploadPreparedChunkOnceWithContentRange(ctx, src, chunk, finalChunk, contentRange, true, attempt)
}

func (u *uploader) uploadPreparedChunkOnceWithContentRange(
	ctx context.Context,
	src *sourceFile,
	chunk preparedChunk,
	finalChunk bool,
	contentRange string,
	setFinalChunkHeader bool,
	attempt int,
) (string, int, error) {
	timeout := u.opts.requestTimeout
	if finalChunk {
		timeout = u.opts.finalChunkTimeout
	}
	// A transport can return an early response and continue reading the
	// request asynchronously. Detach it before the pool reuses this slice.
	reader := &preparedBody{data: chunk.buf[:chunk.size]}
	defer reader.detach()
	return u.uploadPUTWithTimeout(ctx, timeout, src, reader, int64(chunk.size), contentRange, chunk.index, finalChunk, setFinalChunkHeader, attempt)
}

type preparedBody struct {
	mu   sync.Mutex
	data []byte
}

func (r *preparedBody) Read(dst []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(dst, r.data)
	r.data = r.data[n:]
	return n, nil
}

func (r *preparedBody) detach() {
	r.mu.Lock()
	r.data = nil
	r.mu.Unlock()
}

// Unlike io.ReadFull, preserve producer errors returned with the last byte
// and distinguish clean EOF from an explicit (possibly wrapped) short read.
func (ui *transferUI) readStreamPart(ctx context.Context, src io.Reader, dst []byte, onData func()) (int, error) {
	n, empty := 0, 0
	for n < len(dst) {
		if err := ctx.Err(); err != nil {
			return n, err
		}
		if ui != nil {
			ui.reading.Add(1)
		}
		m, err := src.Read(dst[n:])
		if ui != nil {
			ui.reading.Add(-1)
			ui.addRead(int64(m))
		}
		n += m
		if ctx.Err() != nil {
			return n, ctx.Err()
		}
		if err != nil && err != io.EOF {
			return n, err
		}
		if m > 0 && onData != nil {
			onData()
			onData = nil
		}
		if err == io.EOF {
			return n, io.EOF
		}
		if m == 0 {
			empty++
			if empty >= 100 {
				return n, io.ErrNoProgress
			}
		} else {
			empty = 0
		}
	}
	return n, nil
}

// stdinScatterResult carries a chunk from the scatter-read goroutine to the
// dispatch loop.  Either chunk is populated (non-final or final), or eof is
// set for an empty-stdin case, or err is set on read failure.
type stdinScatterResult struct {
	chunk preparedChunk
	final bool  // true when this is the last chunk (may be partial)
	eof   bool  // true when stdin had zero bytes
	err   error // non-nil on read failure
}

// Hold back a completed chunk only until the first byte of the next one
// proves it isn't final. Slow producers need not fill two chunks to start.
func (u *uploader) scatterReadStdin(
	ctx context.Context,
	src io.Reader,
	chunkSize int,
	pool *streamBufferPool,
	out chan stdinScatterResult,
) {
	defer close(out)

	offset := int64(0)
	chunkIdx := int64(0)

	// Hold one completed chunk back so we can mark the true final chunk.
	var pending *stdinScatterResult
	var first [1]byte

	flushPending := func() {
		if pending != nil {
			select {
			case out <- *pending:
			case <-ctx.Done():
				pool.release(pending.chunk.buf)
			}
			pending = nil
		}
	}

	putBuf := func(b []byte) {
		if b == nil {
			return
		}
		pool.release(b)
	}

	for {
		if ctx.Err() != nil {
			if pending != nil {
				putBuf(pending.chunk.buf)
			}
			return
		}

		// With only two buffers, waiting for the earlier PUT's ACK here
		// serializes every request. One byte can release the pending part
		// without borrowing a third buffer, or EOF can mark it final.
		prefix := 0
		var prefixErr error
		if pending != nil && len(pool.free) == 0 {
			if target, allocated := pool.stats(); target == 2 && allocated == target {
				started := time.Now()
				prefix, prefixErr = u.ui.readStreamPart(ctx, src, first[:], flushPending)
				if dbg := u.dbg; dbg != nil {
					debugRecordDuration(&dbg.readNanos, &dbg.readCount, &dbg.readMaxNanos, time.Since(started))
				}
				if prefixErr == io.EOF && prefix == 0 {
					u.debugMarkStdinClosed(true)
					pending.final = true
					flushPending()
					return
				}
				if prefixErr != nil && prefixErr != io.EOF {
					putBuf(pending.chunk.buf)
					out <- stdinScatterResult{err: prefixErr}
					return
				}
			}
		}

		var buf []byte
		poolStart := time.Now()
		buf, err := pool.acquire(ctx)
		if err != nil {
			if pending != nil {
				putBuf(pending.chunk.buf)
			}
			return
		}
		if d, dbg := time.Since(poolStart), u.dbg; dbg != nil {
			debugRecordDuration(&dbg.poolWaitNanos, &dbg.poolWaitCount, &dbg.poolWaitMaxNanos, d)
		}

		// Only the lookahead byte needs copying.
		readStart := time.Now()
		n := copy(buf, first[:prefix])
		err = prefixErr
		if err == nil {
			var m int
			m, err = u.ui.readStreamPart(ctx, src, buf[n:chunkSize], flushPending)
			n += m
		}
		if d, dbg := time.Since(readStart), u.dbg; dbg != nil {
			debugRecordDuration(&dbg.readNanos, &dbg.readCount, &dbg.readMaxNanos, d)
		}

		if n > 0 {
			u.debugAddRead(int64(n))
		}

		switch {
		case err == nil:
			// Full chunk read (n == chunkSize).
			pending = &stdinScatterResult{
				chunk: preparedChunk{
					index: chunkIdx,
					start: offset,
					size:  chunkSize,
					buf:   buf,
				},
			}
			offset += int64(chunkSize)
			chunkIdx++

		case err == io.EOF && n > 0:
			// The producer returned its last bytes and a clean EOF.
			u.debugMarkStdinClosed(true)
			out <- stdinScatterResult{
				chunk: preparedChunk{
					index: chunkIdx,
					start: offset,
					size:  n,
					buf:   buf,
				},
				final: true,
			}
			return

		case err == io.EOF:
			// EOF with zero bytes — stdin ended on a chunk boundary.
			u.debugMarkStdinClosed(true)
			putBuf(buf)
			if pending != nil {
				pending.final = true
				out <- *pending
				pending = nil
			} else {
				out <- stdinScatterResult{eof: true, final: true}
			}
			return

		default:
			// Real read error.
			putBuf(buf)
			if pending != nil {
				putBuf(pending.chunk.buf)
				pending = nil
			}
			out <- stdinScatterResult{err: err}
			return
		}
	}
}

func (u *uploader) uploadUnknownSizeStreamChunked(ctx context.Context, src *sourceFile) (string, error) {
	if src == nil || src.stream == nil {
		return "", errors.New("invalid stream source")
	}
	parallel := u.effectiveUploadParallel()
	u.logf("upload(stream-unknown) start name=%q chunk=%d parallel=%d", src.uploadName, u.opts.chunkSize, parallel)

	chunkCap := int(u.opts.chunkSize)
	if chunkCap <= 0 {
		return "", errors.New("invalid chunk size")
	}
	workers := parallel
	if workers < 1 {
		workers = 1
	}

	d := u.newPreparedStreamDispatcher(ctx, src, workers, workers*2, u.uploadPreparedChunkUnknownWithRetry)
	defer d.close()

	// Scatter-read goroutine: drains stdin directly into pooled planned-size
	// chunks. One completed chunk is held back so the final chunk can be tagged.
	chunkCh := make(chan stdinScatterResult, workers*2)
	go u.scatterReadStdin(d.ctx, src.stream, chunkCap, d.pool, chunkCh)

	var readErr error
drainLoop:
	for res := range chunkCh {
		if res.err != nil {
			readErr = res.err
			d.cancel()
			break drainLoop
		}
		if res.eof && res.final && res.chunk.buf == nil {
			u.debugMarkStdinClosed(true)
			break drainLoop
		}
		if res.final {
			d.startFinal(res.chunk)
			break drainLoop
		}
		if !d.enqueue(res.chunk) {
			readErr = d.ctx.Err()
			break drainLoop
		}
	}

	// Release any buffered chunks still waiting after cancellation.
	for res := range chunkCh {
		if res.chunk.buf != nil {
			d.pool.release(res.chunk.buf)
		}
	}

	if err := d.join(readErr); err != nil {
		return "", err
	}

	// Handle empty stdin.
	if d.finalErrCh == nil {
		return u.uploadEmptyStream(d.ctx, src, d.urls)
	}

	finalURL := d.urls.get()
	if err := d.urls.finalize(d.ctx, u, finalURL); err != nil {
		return "", err
	}
	u.logf("upload(stream-unknown) complete url=%s", finalURL)
	return finalURL, nil
}

func preferredConcurrentUploadError(finalErr, workerErr error) error {
	// Cancellation from one side is normally a consequence of the useful error
	// from the other side. Preserve that useful cause for diagnostics.
	if finalErr != nil && !isContextErr(finalErr) {
		return finalErr
	}
	if workerErr != nil && !isContextErr(workerErr) {
		return workerErr
	}
	if finalErr != nil {
		return finalErr
	}
	return workerErr
}
