package cli

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func (u *uploader) uploadNonFinalChunks(ctx context.Context, src *sourceFile, lastChunk int64, urls *urlCapture) error {
	return u.uploadKnownChunkSet(ctx, src, lastChunk, false, urls)
}

func (u *uploader) uploadKnownFileChunks(ctx context.Context, src *sourceFile, lastChunk int64, urls *urlCapture) error {
	return u.uploadKnownChunkSet(ctx, src, lastChunk, true, urls)
}

type knownUploadQueue struct {
	workers int
	indexes []int64
}

// A seekable file can feed each physical node independently when the client
// has enough workers for the whole plan. With a smaller limit or global
// pacing, keep the single queue so the user budget applies across nodes.
func (u *uploader) knownUploadQueues(src *sourceFile, lastChunk int64, includeFinal bool) []knownUploadQueue {
	if lastChunk < 0 || lastChunk == 0 && !includeFinal {
		return nil
	}
	parallel := u.effectiveUploadParallel()
	var queues []knownUploadQueue
	if u.opts.uploadRampRPS == 0 && parallel == u.planMaxParallel && lastChunk >= int64(parallel) {
		remaining := parallel
		for _, target := range src.uploadRouteTargets {
			// The plan lists a node's origins together, canonical first.
			if target.nodeIndex == len(queues) {
				if target.maxParallel < 1 || target.maxParallel > remaining {
					queues = nil
					break
				}
				queues = append(queues, knownUploadQueue{workers: target.maxParallel})
				remaining -= target.maxParallel
			}
		}
		if remaining != 0 {
			queues = nil
		}
	}
	if len(queues) < 2 {
		queues = []knownUploadQueue{{workers: parallel}}
	}
	add := func(index int64) {
		if src.isChunkCommitted(index) {
			return
		}
		node := 0
		if len(queues) > 1 {
			route := scheduledUploadRouteIndex(src, len(src.uploadRouteTargets), index)
			node = src.uploadRouteTargets[route].nodeIndex
		}
		q := &queues[node]
		if q.indexes == nil {
			q.indexes = make([]int64, 0, lastChunk/int64(len(queues))+1)
		}
		q.indexes = append(q.indexes, index)
	}
	// Keep the first and final ranges at the front of their queues. The
	// final request tells the node the exact total early.
	add(0)
	if includeFinal && lastChunk > 0 {
		add(lastChunk)
	}
	for index := int64(1); index < lastChunk; index++ {
		add(index)
	}
	return queues
}

func (u *uploader) uploadKnownChunkSet(ctx context.Context, src *sourceFile, lastChunk int64, includeFinal bool, urls *urlCapture) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	for _, queue := range u.knownUploadQueues(src, lastChunk, includeFinal) {
		workers := min(queue.workers, len(queue.indexes))
		if workers == 0 {
			continue
		}
		var cursor atomic.Int64
		next := func() (int64, bool) {
			i := cursor.Add(1) - 1
			if i >= int64(len(queue.indexes)) {
				return 0, false
			}
			return queue.indexes[i], true
		}
		var confirmed atomic.Int64
		var ready chan struct{}
		if u.opts.uploadRampRPS > 0 {
			ready = make(chan struct{})
			jobs := make(chan int64)
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer close(jobs)
				u.sendPacedChunks(ctx, queue.indexes, jobs, ready)
			}()
			next = func() (int64, bool) {
				index, ok := <-jobs
				return index, ok
			}
		}
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for ctx.Err() == nil {
					index, ok := next()
					if !ok {
						return
					}
					if err := u.uploadChunkWithRetry(ctx, src, index, includeFinal && index == lastChunk, urls); err != nil {
						cancel(err)
						return
					}
					if ready != nil && confirmed.Add(1) == int64(max(1, u.opts.uploadRampBurst/2)) {
						close(ready)
					}
				}
			}()
		}
	}
	wg.Wait()
	return context.Cause(ctx)
}

func (u *uploader) sendPacedChunks(ctx context.Context, indexes []int64, jobs chan<- int64, ready <-chan struct{}) {
	interval := max(time.Microsecond, time.Second/time.Duration(u.opts.uploadRampRPS))
	var next time.Time
	for ordinal, index := range indexes {
		if ordinal >= u.opts.uploadRampBurst {
			if next.IsZero() {
				select {
				case <-ctx.Done():
					return
				case <-ready:
					next = time.Now()
				}
			}
			next = next.Add(interval)
			if wait := time.Until(next); wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case jobs <- index:
		}
	}
}

func (u *uploader) uploadChunkWithRetry(ctx context.Context, src *sourceFile, chunkIndex int64, finalChunk bool, urls *urlCapture) error {
	chunkSize := int64(0)
	if src != nil && src.size > 0 {
		start := chunkIndex * u.opts.chunkSize
		end := start + u.opts.chunkSize
		if end > src.size {
			end = src.size
		}
		if end > start {
			chunkSize = end - start
		}
	}
	err := u.retryChunkUpload(
		ctx,
		chunkIndex,
		chunkSize,
		finalChunk,
		urls,
		"file",
		func(reqCtx context.Context, attempt int) (string, int, error) {
			body, status, err := u.uploadChunkOnce(reqCtx, src, chunkIndex, finalChunk, attempt)
			// Truncation can surface as a transport error. Check before
			// retry or finalization recovery, not after the backoff.
			if err != nil && !errors.Is(err, errUploadInputChanged) {
				if inputErr := src.checkInput(); inputErr != nil {
					return "", 0, inputErr
				}
			}
			return body, status, err
		},
	)
	if err == nil {
		src.markChunkCommitted(chunkIndex)
	}
	return err
}

func (u *uploader) uploadEmptyWithRetry(ctx context.Context, src *sourceFile, urls *urlCapture) error {
	var lastErr error
	started := time.Now()
	for attempt := 0; ; attempt++ {
		if attempt > 0 && !u.retryFits(started, 0) {
			break
		}
		body, status, err := u.uploadEmptyOnce(ctx, src, attempt)
		if inputErr := src.checkInput(); inputErr != nil {
			return inputErr
		}
		if err == nil {
			urls.set(publicResultURL(body, u.opts.speedtest))
			return nil
		}
		lastErr = err

		if !isRetryableStatus(ctx, status, err) {
			break
		}

		delay := retryBackoff(attempt + 1)
		if routeFailure(status, err) {
			delay = 50 * time.Millisecond
		}
		var reqErr *requestError
		_ = errors.As(err, &reqErr)
		if attempt >= u.opts.retries && reqErr != nil && reqErr.master {
			delay = 10 * time.Second
		}
		delay = retryDelayForError(delay, err)
		if !u.retryFits(started, delay) {
			break
		}
		retryAfter, backpressure, route := time.Duration(0), false, ""
		if reqErr != nil {
			retryAfter, backpressure, route = reqErr.retryAfter, reqErr.backpressure, debugSafeRouteOrigin(reqErr.route)
		}
		u.logf("empty upload retry attempt=%d status=%d delay=%s retry_after=%s backpressure=%t route=%s err=%v", attempt+1, status, delay, retryAfter, backpressure, route, err)
		u.debugRetry()
		if err := u.ui.waitForRetry(ctx, delay); err != nil {
			return err
		}
	}
	return fmt.Errorf("empty upload failed: %w", lastErr)
}

func (u *uploader) doChunkAttempt(
	ctx context.Context,
	chunkIndex int64,
	finalChunk bool,
	attempt int,
	fn func(context.Context, int) (string, int, error),
) (string, int, error) {
	if fn == nil {
		return "", 0, errors.New("missing chunk upload function")
	}
	hedgeDelay := u.opts.hedgeDelay
	// Alias plans use failover, not speculative duplicate PUTs. Legacy plans
	// keep their original opt-in hedge behavior.
	if finalChunk || hedgeDelay <= 0 || (u != nil && u.aliasPlan) {
		body, status, err := fn(ctx, attempt)
		u.debugChunkAttempt(status, err)
		return body, status, err
	}

	// Cancel the other attempt before joining. The caller can immediately
	// reuse a stream buffer or close the source when this function returns.
	var running sync.WaitGroup
	defer running.Wait()
	primaryCtx, cancelPrimary := context.WithCancel(ctx)
	defer cancelPrimary()

	results := make(chan chunkAttemptResult, 2)
	start := func(attemptCtx context.Context) {
		running.Add(1)
		go func() {
			defer running.Done()
			body, status, err := fn(attemptCtx, attempt)
			results <- chunkAttemptResult{body: body, status: status, err: err}
		}()
	}
	start(primaryCtx)

	timer := time.NewTimer(hedgeDelay)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return "", 0, &requestError{cause: ctx.Err()}
	case res := <-results:
		u.debugChunkAttempt(res.status, res.err)
		return res.body, res.status, res.err
	case <-timer.C:
	}

	hedgeCtx, cancelHedge := context.WithCancel(ctx)
	defer cancelHedge()
	start(hedgeCtx)
	u.debugHedge()
	u.logf("chunk hedge idx=%d delay=%s", chunkIndex, hedgeDelay)

	wait := func() (chunkAttemptResult, bool) {
		select {
		case <-ctx.Done():
			return chunkAttemptResult{}, false
		case res := <-results:
			return res, true
		}
	}

	first, ok := wait()
	if !ok {
		return "", 0, &requestError{cause: ctx.Err()}
	}
	u.debugChunkAttempt(first.status, first.err)
	if first.err == nil {
		return first.body, first.status, nil
	}

	second, ok := wait()
	if !ok {
		return first.body, first.status, first.err
	}
	u.debugChunkAttempt(second.status, second.err)
	if second.err == nil {
		return second.body, second.status, nil
	}
	if second.status != 0 {
		return second.body, second.status, second.err
	}
	return first.body, first.status, first.err
}

// Never shorten Retry-After to squeeze another attempt into the window.
func (u *uploader) retryFits(start time.Time, delay time.Duration) bool {
	return u.opts.resumeTimeout <= 0 || delay < u.opts.resumeTimeout-time.Since(start)
}

func (u *uploader) retryChunkUpload(
	ctx context.Context,
	chunkIndex int64,
	chunkSize int64,
	finalChunk bool,
	urls *urlCapture,
	mode string,
	once func(context.Context, int) (string, int, error),
) error {
	u.debugChunkStart(chunkSize, finalChunk)
	success := false
	defer func() {
		u.debugChunkDone(chunkSize, finalChunk, success)
		if u.ui != nil {
			u.ui.bodyProgress.Delete(chunkIndex)
		}
	}()

	var lastErr error
	var lastStatus int
	recoverFinal := func(wait time.Duration) (bool, error) {
		ready, err := u.tryRecoverFinalization(ctx, urls, lastStatus, lastErr, wait)
		if ready {
			success = true
			return true, nil
		}
		if isContextErr(err) {
			return true, err
		}
		return false, nil
	}

	// Connection-level errors (status == 0: TLS timeout, dial failure, etc.)
	// get extended retries with longer backoff to survive transient network
	// hiccups — especially important for interface-bound uploads (-I).
	// HTTP-level errors (status > 0) use the normal retry budget.
	retryStartedAt := time.Now()
	for attempt := 0; ; attempt++ {
		if attempt > 0 && !u.retryFits(retryStartedAt, 0) {
			break
		}
		body, status, err := u.doChunkAttempt(ctx, chunkIndex, finalChunk, attempt, once)
		if err == nil {
			urls.set(publicResultURL(body, u.opts.speedtest))
			success = true
			return nil
		}
		if errors.Is(err, errUploadInputChanged) {
			return err
		}
		lastErr = err
		lastStatus = status

		// A rate-limited final PUT may have been rejected before storage.
		// Honor the retry delay before contacting the master as well.
		if finalChunk && status != http.StatusTooManyRequests {
			if stop, err := recoverFinal(u.opts.finalizeRecover); stop {
				return err
			}
		}

		if !isRetryableStatus(ctx, status, err) {
			break
		}
		if u != nil && u.streamAdaptive != nil {
			u.streamAdaptive.observeRetry(status)
		}

		delay := retryBackoff(attempt + 1)
		if routeFailure(status, err) {
			delay = 50 * time.Millisecond
		}
		var reqErr *requestError
		_ = errors.As(err, &reqErr)
		if attempt >= u.opts.retries && reqErr != nil && reqErr.master {
			delay = 10 * time.Second
		}
		delay = retryDelayForError(delay, err)
		if !u.retryFits(retryStartedAt, delay) {
			break
		}
		retryAfter, backpressure, route := time.Duration(0), false, ""
		if reqErr != nil {
			retryAfter, backpressure, route = reqErr.retryAfter, reqErr.backpressure, debugSafeRouteOrigin(reqErr.route)
		}
		u.debugRetry()
		u.logf("chunk(%s) retry idx=%d final=%t attempt=%d status=%d delay=%s retry_after=%s backpressure=%t route=%s master_fallback=%t err=%v", mode, chunkIndex, finalChunk, attempt+1, status, delay, retryAfter, backpressure, route, u.masterFallback.Load(), err)
		sleepStarted := time.Now()
		sleepErr := u.ui.waitForRetry(ctx, delay)
		if d, dbg := time.Since(sleepStarted), u.dbg; dbg != nil {
			debugRecordDuration(&dbg.retrySleepNanos, &dbg.retrySleepCount, &dbg.retrySleepMaxNanos, d)
		}
		if sleepErr != nil {
			return sleepErr
		}
		if finalChunk && status == http.StatusTooManyRequests {
			if stop, err := recoverFinal(u.opts.finalizeRecover); stop {
				return err
			}
		}
	}

	if finalChunk && lastStatus != http.StatusTooManyRequests {
		if stop, err := recoverFinal(u.opts.finalizeTimeout); stop {
			return err
		}
	}

	return fmt.Errorf("chunk %d upload failed: %w", chunkIndex, lastErr)
}

func (u *uploader) uploadPUT(
	ctx context.Context,
	src *sourceFile,
	body io.Reader,
	contentLength int64,
	contentRange string,
	chunkIndex int64,
	finalChunk bool,
	setFinalChunkHeader bool,
	attempt int,
) (string, int, error) {
	return u.uploadPUTWithTimeout(ctx, 0, src, body, contentLength, contentRange, chunkIndex, finalChunk, setFinalChunkHeader, attempt)
}

func (u *uploader) uploadPUTWithTimeout(
	ctx context.Context,
	requestTimeout time.Duration,
	src *sourceFile,
	body io.Reader,
	contentLength int64,
	contentRange string,
	chunkIndex int64,
	finalChunk bool,
	setFinalChunkHeader bool,
	attempt int,
) (string, int, error) {
	if src == nil {
		return "", 0, errors.New("missing upload source")
	}
	u.ensureRouteState()
	target, err := u.selectUploadRoute(src, chunkIndex)
	if err != nil {
		return "", 0, &requestError{cause: err}
	}
	if u.routeLimits == nil {
		u.routeLimits = newRouteLimiterSet()
	}
	u.routeLimits.configure([]uploadRouteTarget{target})
	var uploadBodyLease *uploadBodyLease
	ui := u.ui
	var timing uploadRequestTiming
	var wroteRequestMono atomic.Int64
	var getConnAt atomic.Int64
	var dnsStartedAt atomic.Int64
	var tlsStartedAt atomic.Int64
	var connectStarted sync.Map
	if chunkIndex >= 0 {
		ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			GetConn: func(_ string) {
				getConnAt.Store(time.Now().UnixNano())
			},
			GotConn: func(info httptrace.GotConnInfo) {
				now := time.Now()
				if startedAt := getConnAt.Swap(0); startedAt > 0 {
					duration := now.Sub(time.Unix(0, startedAt))
					if info.Reused {
						if d, dbg := duration, u.dbg; dbg != nil {
							debugRecordDuration(&dbg.connPoolNanos, &dbg.connPoolCount, &dbg.connPoolMaxNanos, d)
						}
					} else {
						if d, dbg := duration, u.dbg; dbg != nil {
							debugRecordDuration(&dbg.connAcquireNanos, &dbg.connAcquireCount, &dbg.connAcquireMaxNanos, d)
						}
					}
				}
				u.debugConnection(info.Reused)
				if info.Conn != nil {
					u.recordChunkRemoteIP(info.Conn.RemoteAddr())
				}
			},
			DNSStart: func(_ httptrace.DNSStartInfo) {
				dnsStartedAt.Store(time.Now().UnixNano())
			},
			DNSDone: func(_ httptrace.DNSDoneInfo) {
				if startedAt := dnsStartedAt.Swap(0); startedAt > 0 {
					if d, dbg := time.Since(time.Unix(0, startedAt)), u.dbg; dbg != nil {
						debugRecordDuration(&dbg.dnsNanos, &dbg.dnsCount, &dbg.dnsMaxNanos, d)
					}
				}
			},
			ConnectStart: func(network, address string) {
				connectStarted.Store(network+"\x00"+address, time.Now())
			},
			ConnectDone: func(network, address string, _ error) {
				if started, ok := connectStarted.LoadAndDelete(network + "\x00" + address); ok {
					if d, dbg := time.Since(started.(time.Time)), u.dbg; dbg != nil {
						debugRecordDuration(&dbg.connectNanos, &dbg.connectCount, &dbg.connectMaxNanos, d)
					}
				}
			},
			TLSHandshakeStart: func() {
				tlsStartedAt.Store(time.Now().UnixNano())
			},
			TLSHandshakeDone: func(_ tls.ConnectionState, _ error) {
				if startedAt := tlsStartedAt.Swap(0); startedAt > 0 {
					if d, dbg := time.Since(time.Unix(0, startedAt)), u.dbg; dbg != nil {
						debugRecordDuration(&dbg.tlsNanos, &dbg.tlsCount, &dbg.tlsMaxNanos, d)
					}
				}
			},
			WroteHeaders: func() {
				timing.headers.CompareAndSwap(0, time.Now().UnixNano())
			},
			WroteRequest: func(info httptrace.WroteRequestInfo) {
				var elapsed time.Duration
				if info.Err == nil {
					now := time.Now()
					if timing.written.CompareAndSwap(0, now.UnixNano()) {
						wroteRequestMono.CompareAndSwap(0, monotonicNowNS())
						if startedAt := timing.headers.Load(); startedAt > 0 && contentLength > 0 {
							elapsed = now.Sub(time.Unix(0, startedAt))
							if dbg := u.dbg; dbg != nil {
								debugRecordDuration(&dbg.bodySendNanos, &dbg.bodySendCount, &dbg.bodySendMaxNanos, elapsed)
							}
						}
						if ui != nil {
							ui.bodyRequestWritten(contentLength)
						}
					}
				}
				if contentLength != u.opts.chunkSize {
					elapsed = 0
				}
				uploadBodyLease.finishWrite(elapsed)
			},
		})
	}
	var releaseRoute func()
	var before routeCircuitState
	for {
		if err := u.waitUploadCooldown(ctx, target); err != nil {
			return "", 0, &requestError{cause: err, route: target.rawURL, fallback: target.fallback, master: target.master}
		}
		routeWaitStarted := time.Now()
		releaseRoute, err = u.routeLimits.acquireTarget(ctx, target)
		if d, dbg := time.Since(routeWaitStarted), u.dbg; dbg != nil {
			debugRecordDuration(&dbg.routeWaitNanos, &dbg.routeWaitCount, &dbg.routeWaitMaxNanos, d)
		}
		if err != nil {
			return "", 0, &requestError{cause: err, route: target.rawURL, fallback: target.fallback, master: target.master}
		}
		bodyGateStarted := time.Now()
		uploadBodyLease, err = u.acquireUploadBody(ctx, chunkIndex)
		if d, dbg := time.Since(bodyGateStarted), u.dbg; dbg != nil {
			debugRecordDuration(&dbg.bodyGateNanos, &dbg.bodyGateCount, &dbg.bodyGateMaxNanos, d)
		}
		if err != nil {
			releaseRoute()
			return "", 0, &requestError{cause: err, route: target.rawURL, fallback: target.fallback, master: target.master}
		}
		// A cooldown may have appeared while this worker was queued. Never hold
		// scarce route/body permits across that delay: return both, wait at the
		// top of the loop, then reacquire and recheck at the dispatch boundary.
		if u.cooldowns != nil && u.cooldowns.remaining(target, time.Now()) > 0 {
			uploadBodyLease.releaseRequest()
			releaseRoute()
			uploadBodyLease = nil
			continue
		}
		// Other PUTs can trip the circuit while we wait for either permit.
		// The master is the last resort even when its own circuit is open.
		before = u.routes.snapshot(routeOriginKey(target.rawURL))
		if !target.master && before.blockedUntil.After(time.Now()) {
			uploadBodyLease.releaseRequest()
			releaseRoute()
			uploadBodyLease = nil
			target, err = u.selectUploadRoute(src, chunkIndex)
			if err != nil {
				return "", 0, &requestError{cause: err}
			}
			u.routeLimits.configure([]uploadRouteTarget{target})
			continue
		}
		break
	}
	defer releaseRoute()
	defer uploadBodyLease.releaseRequest()
	// A part may have waited for a permit while the source changed. Check
	// at dispatch, including buffered parts read from a redirected file.
	if err := src.checkInput(); err != nil {
		return "", 0, err
	}
	client := u.clientForUpload(chunkIndex, uploadBodyLease)
	if client == nil {
		return "", 0, errors.New("missing HTTP client")
	}
	// Scheduler and cooldown waits are complete. Start the network deadline only
	// now so Retry-After never consumes it before request construction/dispatch.
	slowLink := contentLength > 0 && (uploadBodyLease.writers == 1 || u.opts.uploadBodyConcurrency == 1)
	parent := ctx
	var progress *transferIdleTimer
	if requestTimeout > 0 {
		explicit := u.opts.requestTimeoutSet
		if finalChunk {
			explicit = u.opts.finalChunkTimeoutSet
		}
		var cancel context.CancelFunc
		var progressBudget time.Duration
		if slowLink && !explicit {
			progressBudget = 10 * time.Minute
		}
		ctx, cancel, progress = transferRequestContext(ctx, requestTimeout, progressBudget)
		defer cancel()
	}
	if (ui != nil || progress != nil) && body != nil && body != http.NoBody && contentLength > 0 {
		body = &transferBodyProgressReader{
			reader:        body,
			ui:            ui,
			fileRead:      src.readerAt != nil,
			tracker:       ui.bodyProgressTracker(chunkIndex),
			contentLength: contentLength,
			progress:      progress,
		}
	}
	buildStarted := time.Now()
	req, err := u.newUploadPUTRequest(ctx, body, target)
	if err != nil {
		if d, dbg := time.Since(buildStarted), u.dbg; dbg != nil {
			debugRecordDuration(&dbg.reqBuildNanos, &dbg.reqBuildCount, &dbg.reqBuildMaxNanos, d)
		}
		return "", 0, err
	}
	req.ContentLength = contentLength
	req.Header.Set(headerContentType, contentTypeOctetStream)
	req.Header.Set(headerUploadKey, u.opts.uploadKey)
	if slowLink {
		req.Header.Set(headerUploadSlowLink, "1")
	}
	if contentRange != "" {
		req.Header.Set("Content-Range", contentRange)
	}
	if setFinalChunkHeader {
		req.Header.Set(headerUploadWaitStored, "1")
		if finalChunk {
			req.Header.Set(headerUploadFinalChunk, "1")
		}
	}
	if target.fallback || target.master {
		req.Header.Set("X-Upload-Fallback", "1")
	}
	if u.opts.speedtest {
		req.Header.Set(headerUploadSpeedtest, "1")
	}
	if u.opts.password != "" {
		req.Header.Set(headerUploadPassword, u.opts.password)
	}
	if u.opts.downloadLimit > 0 {
		req.Header.Set(headerUploadDownloadLimit, strconv.FormatInt(u.opts.downloadLimit, 10))
	}
	if d, dbg := time.Since(buildStarted), u.dbg; dbg != nil {
		debugRecordDuration(&dbg.reqBuildNanos, &dbg.reqBuildCount, &dbg.reqBuildMaxNanos, d)
	}

	// One receipt per completed chunk PUT attempt, success or failure, when
	// the IDOUD_RANGE_RECEIPTS=1 opt-in is active, so the strict acceptance
	// runner can attribute every byte range to a host and a CLOCK_MONOTONIC
	// window. Transport failures report status 0. Ordinary transfers skip the
	// timestamp, header formatting and deferred write entirely.
	var receiptStatus int
	var receiptHeader http.Header
	if chunkIndex >= 0 && u.opts.rangeReceipts {
		receiptStart := monotonicNowNS()
		defer func() {
			end := wroteRequestMono.Load()
			if end <= 0 {
				end = monotonicNowNS()
			}
			// net/http reports WroteRequest only after the body is fully
			// written, so a completed write means the whole chunk reached the
			// transport; an aborted write reports zero because the transport
			// exposes no partial body count.
			sent := int64(0)
			if timing.written.Load() > 0 {
				sent = contentLength
			}
			start, endExclusive := receiptContentRange(contentRange)
			emitRangeReceipt(rangeReceipt{
				op:       "PUT",
				host:     req.URL.Hostname(),
				start:    start,
				end:      endExclusive,
				status:   receiptStatus,
				bytes:    sent,
				cache:    receiptCacheStatus(receiptHeader),
				pop:      receiptPop(receiptHeader),
				tStartNS: receiptStart,
				tEndNS:   end,
				chunk:    chunkIndex,
				attempt:  attempt,
			})
		}()
	}
	if ui != nil && chunkIndex >= 0 {
		ui.uploadRequests.Store(&timing, struct{}{})
	}
	httpStarted := time.Now()
	resp, err := client.Do(req)
	responseAt := time.Now()
	if ui != nil && chunkIndex >= 0 {
		ui.uploadRequests.Delete(&timing)
	}
	if resp != nil {
		receiptStatus = resp.StatusCode
		receiptHeader = resp.Header
	}
	// The progress timer cancels only this attempt. Preserve the timeout
	// classification for retry routing, but don't treat a canceled upload
	// or a losing speculative request as congestion on the shared uplink.
	if progress != nil && ctx.Err() == context.Canceled && parent.Err() == nil && errors.Is(err, context.Canceled) {
		err = context.DeadlineExceeded
	}
	if (err != nil || receiptStatus >= 400) && parent.Err() == nil {
		u.bodyWindow.failed(receiptStatus)
	}
	if d, dbg := responseAt.Sub(httpStarted), u.dbg; dbg != nil {
		debugRecordDuration(&dbg.httpNanos, &dbg.httpCount, &dbg.httpMaxNanos, d)
	}
	if err != nil {
		requestErr := &requestError{cause: redactTransportError("upload chunk", err), route: target.rawURL, fallback: target.fallback, master: target.master}
		u.debugRouteOutcome(target.rawURL, 0, requestErr)
		if u.routes != nil {
			u.routes.failure(target.rawURL, 0, requestErr)
		}
		if target.master {
			u.masterFallback.Store(true)
		}
		return "", 0, requestErr
	}
	defer resp.Body.Close()
	retryAfter, retryAfterSet := retryAfterFromResponse(resp, responseAt)
	rateBucket := uploadCooldownHeaderValue(resp.Header, "X-RateLimit-Bucket")
	rateScope := uploadCooldownHeaderValue(resp.Header, "X-RateLimit-Scope")
	if resp.StatusCode == http.StatusTooManyRequests {
		cooldownErr := &requestError{
			status:        resp.StatusCode,
			retryAfter:    retryAfter,
			retryAfterSet: retryAfterSet,
			rateBucket:    rateBucket,
			rateScope:     rateScope,
		}
		if !cooldownErr.retryAfterSet || cooldownErr.retryAfter <= 0 {
			cooldownErr.retryAfter = retryBackoff(attempt + 1)
			cooldownErr.retryAfterSet = true
		}
		u.observeUploadCooldown(target, cooldownErr, responseAt)
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if confirmation := uploadConfirmationDuration(timing.written.Load(), responseAt); confirmation > 0 {
			if d, dbg := confirmation, u.dbg; dbg != nil {
				debugRecordDuration(&dbg.providerWaitNanos, &dbg.providerWaitCount, &dbg.providerWaitMaxNanos, d)
			}
			if ui != nil {
				ui.recordRequestDuration(confirmation)
			}
		}
		u.debugRouteOutcome(target.rawURL, resp.StatusCode, nil)
		if before != (routeCircuitState{}) {
			u.routes.probeSuccess(target.rawURL, before)
		}
		// Most non-final chunk responses are empty; skip body allocation on that
		// hot path while preserving connection reuse.
		if resp.ContentLength == 0 {
			return "", resp.StatusCode, nil
		}
		respReadStarted := time.Now()
		bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
		if d, dbg := time.Since(respReadStarted), u.dbg; dbg != nil {
			debugRecordDuration(&dbg.respReadNanos, &dbg.respReadCount, &dbg.respReadMaxNanos, d)
		}
		if len(bodyBytes) == 0 {
			return "", resp.StatusCode, nil
		}
		link := strings.TrimSpace(string(bodyBytes))
		if finalChunk && setFinalChunkHeader && chunkIndex == 0 && attempt == 0 && readErr == nil &&
			len(bodyBytes) < maxResponseBodyBytes && (resp.ContentLength < 0 || resp.ContentLength == int64(len(bodyBytes))) {
			if proof, _ := ctx.Value(uploadReadyProofKey{}).(*uploadReadyProof); proof != nil &&
				u.confirmsSingleUpload(src, target, req, resp, link) {
				proof.publicURL = src.preparedPublicURL
			}
		}
		return link, resp.StatusCode, nil
	}

	respReadStarted := time.Now()
	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	if d, dbg := time.Since(respReadStarted), u.dbg; dbg != nil {
		debugRecordDuration(&dbg.respReadNanos, &dbg.respReadCount, &dbg.respReadMaxNanos, d)
	}
	respBody := strings.TrimSpace(string(bodyBytes))
	requestErr := &requestError{
		status:        resp.StatusCode,
		body:          publicUploadErrorBody(respBody),
		route:         target.rawURL,
		fallback:      target.fallback,
		master:        target.master,
		retryAfter:    retryAfter,
		retryAfterSet: retryAfterSet,
		backpressure:  uploadBackpressureResponse(resp.StatusCode, respBody, retryAfterSet),
		rateBucket:    rateBucket,
		rateScope:     rateScope,
	}
	if resp.StatusCode != http.StatusTooManyRequests {
		u.observeUploadCooldown(target, requestErr, responseAt)
	}
	u.debugRouteOutcome(target.rawURL, resp.StatusCode, requestErr)
	if u.routes != nil {
		u.routes.failure(target.rawURL, resp.StatusCode, requestErr)
	}
	if target.master {
		u.masterFallback.Store(true)
	}
	return "", resp.StatusCode, requestErr
}

func uploadConfirmationDuration(wroteRequestAt int64, responseAt time.Time) time.Duration {
	if wroteRequestAt <= 0 || responseAt.IsZero() {
		return 0
	}
	duration := responseAt.Sub(time.Unix(0, wroteRequestAt))
	if duration <= 0 {
		return 0
	}
	return duration
}

type transferBodyProgressReader struct {
	reader        io.Reader
	ui            *transferUI
	fileRead      bool
	contentLength int64
	readBytes     int64
	tracker       *atomic.Int64
	progress      *transferIdleTimer
}

func (r *transferBodyProgressReader) Read(p []byte) (int, error) {
	if r.ui != nil && r.fileRead {
		r.ui.reading.Add(1)
	}
	n, err := r.reader.Read(p)
	if r.ui != nil && r.fileRead {
		r.ui.reading.Add(-1)
	}
	if n > 0 && r.progress != nil {
		r.progress.touch()
	}
	if n > 0 && r.ui != nil {
		r.readBytes += int64(n)
		r.ui.recordBodyReadProgress(r.tracker, r.readBytes, r.contentLength, int64(n))
	}
	return n, err
}

type uploadBodyLease struct {
	writeOnce      sync.Once
	window         *uploadBodyWindow
	stream         *adaptiveStreamController
	epoch          int
	writers        int
	awaitingAck    bool // protected by window.mu
	uploadBodyGate chan struct{}
	connectionPool chan int
	connectionLane int
}

func (l *uploadBodyLease) releaseWritten() {
	l.finishWrite(0)
}

func (l *uploadBodyLease) finishWrite(elapsed time.Duration) {
	if l == nil {
		return
	}
	l.writeOnce.Do(func() {
		if l.window != nil && l.window.release(l, elapsed) && l.stream != nil {
			l.stream.writerWindowGrew()
		}
		if l.uploadBodyGate != nil {
			<-l.uploadBodyGate
		}
		// An HTTP/2 lane limits concurrent request-body writers, not requests
		// awaiting a response. Once net/http reports WroteRequest, the stream no
		// longer contributes upload bytes and the same connection can safely
		// carry the next body while the server is still confirming the chunk.
		if l.connectionPool != nil && l.connectionLane >= 0 {
			l.connectionPool <- l.connectionLane
		}
	})
}

func (l *uploadBodyLease) releaseRequest() {
	if l == nil {
		return
	}
	// WroteRequest is not guaranteed after a dial or early transport failure,
	// so the request defer remains the idempotent fallback release path.
	l.releaseWritten()
	if l.window != nil && l.stream != nil {
		l.window.acknowledge(l)
	}
}

func (u *uploader) acquireUploadBody(ctx context.Context, chunkIndex int64) (*uploadBodyLease, error) {
	lease := &uploadBodyLease{connectionLane: -1}
	if u == nil || chunkIndex < 0 {
		return lease, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if u.bodyWindow != nil {
		lease.stream = u.streamAdaptive
		if err := u.bodyWindow.acquire(ctx, lease); err != nil {
			return nil, err
		}
	}
	if u.chunkBodyLanes != nil {
		lease.connectionPool = u.chunkBodyLanes
		select {
		case lease.connectionLane = <-lease.connectionPool:
		case <-ctx.Done():
			lease.releaseRequest()
			return nil, ctx.Err()
		}
	}
	if u.uploadBodies != nil {
		lease.uploadBodyGate = u.uploadBodies
		select {
		case lease.uploadBodyGate <- struct{}{}:
		case <-ctx.Done():
			if lease.connectionPool != nil && lease.connectionLane >= 0 {
				lease.connectionPool <- lease.connectionLane
			}
			return nil, ctx.Err()
		}
	}
	return lease, nil
}

func (u *uploader) newUploadPUTRequest(ctx context.Context, body io.Reader, target uploadRouteTarget) (*http.Request, error) {
	if body == nil {
		body = http.NoBody
	}
	targetURL, targetParsed := target.rawURL, target.parsedURL
	if targetURL == "" {
		return nil, errors.New("missing upload target URL")
	}
	if u != nil && u.subdomains == nil && targetParsed != nil {
		req := &http.Request{
			Method: http.MethodPut,
			URL:    cloneURL(targetParsed),
			Header: make(http.Header, 8),
			Body:   io.NopCloser(body),
		}
		return req.WithContext(ctx), nil
	}
	return http.NewRequestWithContext(ctx, http.MethodPut, u.routeUploadURL(targetURL), body)
}

func (u *uploader) uploadChunkOnce(ctx context.Context, src *sourceFile, chunkIndex int64, finalChunk bool, attempt int) (string, int, error) {
	start := chunkIndex * u.opts.chunkSize
	if start < 0 || start >= src.size {
		return "", 0, fmt.Errorf("chunk index out of range: %d", chunkIndex)
	}
	endExclusive := start + u.opts.chunkSize
	if endExclusive > src.size {
		endExclusive = src.size
	}
	length := endExclusive - start
	if length <= 0 {
		return "", 0, fmt.Errorf("invalid chunk length for index %d", chunkIndex)
	}

	timeout := u.opts.requestTimeout
	if finalChunk {
		timeout = u.opts.finalChunkTimeout
	}
	reader := io.NewSectionReader(src.readerAt, start, length)
	contentRange := buildContentRange(start, endExclusive)
	return u.uploadPUTWithTimeout(ctx, timeout, src, reader, length, contentRange, chunkIndex, finalChunk, true, attempt)
}

func (u *uploader) uploadEmptyOnce(ctx context.Context, src *sourceFile, attempt int) (string, int, error) {
	return u.uploadPUTWithTimeout(ctx, u.opts.finalChunkTimeout, src, http.NoBody, 0, "", -1, false, false, attempt)
}

// Scoped to one known-size, single-part upload. Final PUTs are never hedged.
type uploadReadyProof struct{ publicURL string }

type uploadReadyProofKey struct{}

func (u *uploader) confirmsSingleUpload(src *sourceFile, target uploadRouteTarget, req *http.Request, resp *http.Response, link string) bool {
	if u.opts.speedtest || u.opts.password != "" || u.opts.downloadLimit > 0 || src.archive != nil || target.master || target.fallback ||
		!src.knownSize || src.readerAt == nil || src.size <= 0 || src.size > u.opts.chunkSize || req.ContentLength != src.size ||
		resp.StatusCode != http.StatusOK || resp.Request == nil || resp.Request.URL == nil || resp.Request.Response != nil {
		return false
	}
	// req already contains the scheduled origin (including any numbered
	// subdomain rewrite). Never accept the receipt from a redirect.
	if resp.Request.URL.String() != req.URL.String() {
		return false
	}
	id := extractShortIDFromURL(src.preparedPublicURL)
	values := resp.Header.Values(headerUploadReady)
	if id == "" || len(values) != 1 || values[0] != id+":"+strconv.FormatInt(src.size, 10) || extractShortIDFromURL(target.rawURL) != id {
		return false
	}
	// Nodes may return their primary URL even when the PUT used an alias.
	// The public link returned to the user is always the master's original.
	if link == src.preparedPublicURL || link == target.rawURL {
		return true
	}
	for _, route := range src.uploadRouteTargets {
		if route.nodeID != "" && route.nodeID == target.nodeID && route.rawURL == link {
			return true
		}
	}
	return false
}

func buildContentRange(start, endExclusive int64) string {
	if endExclusive <= start {
		endExclusive = start + 1
	}
	// "bytes " + start + "-" + (endExclusive-1) + "/*"
	buf := make([]byte, 0, 48)
	buf = append(buf, "bytes "...)
	buf = strconv.AppendInt(buf, start, 10)
	buf = append(buf, '-')
	buf = strconv.AppendInt(buf, endExclusive-1, 10)
	buf = append(buf, '/', '*')
	return string(buf)
}

func (u *uploader) finalizeIfNeeded(ctx context.Context, finalURL string) error {
	started := time.Now()
	finalURL = strings.TrimSpace(finalURL)
	if finalURL == "" {
		err := errors.New("server returned empty upload URL")
		u.logf("upload stage=finalize status=error duration=%s err=%v", time.Since(started), err)
		return err
	}
	if u != nil && u.opts.speedtest {
		u.logf("upload stage=finalize status=skipped duration=%s", time.Since(started))
		return nil
	}
	err := u.waitForReady(ctx, finalURL, u.opts.finalizeTimeout)
	if err != nil {
		u.logf("upload stage=finalize status=error duration=%s err=%v", time.Since(started), err)
		return err
	}
	u.logf("upload stage=finalize status=ok duration=%s", time.Since(started))
	return nil
}

func (u *uploader) waitForReady(ctx context.Context, publicURL string, timeout time.Duration) error {
	if u.ui != nil {
		u.ui.setPhase(transferPhaseFinalizing)
	}
	if u.dbg != nil {
		atomic.StoreInt64(&u.dbg.serverWaitStartUnix, time.Now().UnixNano())
	}
	ready, err := u.waitForReadyAttempt(ctx, publicURL, timeout)
	if err != nil {
		return err
	}
	if !ready {
		return errFinalizeTimeout
	}
	return nil
}

type finalizationProbeResult struct {
	ready         bool
	failed        bool
	missing       bool
	finalURL      string
	retryAfter    time.Duration
	retryAfterSet bool
}

func (u *uploader) finalizationRetryAfter(target uploadRouteTarget, resp *http.Response, responseAt time.Time) (time.Duration, bool) {
	retryAfter, retryAfterSet := retryAfterFromResponse(resp, responseAt)
	if resp.StatusCode == http.StatusTooManyRequests && (!retryAfterSet || retryAfter <= 0) {
		retryAfter, retryAfterSet = u.finalizationRateLimitDelay(), true
	}
	if retryAfterSet && retryAfter > 0 {
		u.observeUploadCooldown(target, &requestError{
			status:        resp.StatusCode,
			retryAfter:    retryAfter,
			retryAfterSet: true,
			rateBucket:    uploadCooldownHeaderValue(resp.Header, "X-RateLimit-Bucket"),
			rateScope:     uploadCooldownHeaderValue(resp.Header, "X-RateLimit-Scope"),
		}, responseAt)
	}
	return retryAfter, retryAfterSet
}

func (u *uploader) waitForReadyAttempt(ctx context.Context, publicURL string, timeout time.Duration) (bool, error) {
	return u.pollFinalization(ctx, publicURL, timeout, false)
}

func (u *uploader) pollFinalization(ctx context.Context, publicURL string, timeout time.Duration, afterRateLimit bool) (bool, error) {
	publicURL = strings.TrimSpace(publicURL)
	if publicURL == "" || timeout <= 0 {
		return false, nil
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	fileID := extractShortIDFromURL(publicURL)
	pollStart := time.Now()
	polls := 0

	for {
		remaining := timeout
		if deadline, ok := waitCtx.Deadline(); ok {
			remaining = time.Until(deadline)
		}
		if remaining <= 0 {
			return false, nil
		}

		polls++
		var probe finalizationProbeResult
		if fileID != "" {
			finalizeWait := remaining
			if finalizeWait > defaultMetadataWaitMax {
				finalizeWait = defaultMetadataWaitMax
			}
			// Don't long-poll for a part that only this client can resend.
			if afterRateLimit && polls == 1 {
				finalizeWait = time.Millisecond
			}
			var err error
			probe, err = u.requestFinalizeUpload(waitCtx, fileID, finalizeWait)
			if err != nil {
				return false, err
			}
			if probe.ready {
				strictMarkReady()
				if u.opts.verbose || u.opts.debug {
					stderrLogf("finalize_ready file=%s polls=%d elapsed=%s", fileID, polls, time.Since(pollStart))
				}
				return true, nil
			}
			if probe.failed {
				return false, errors.New("server marked upload as failed")
			}
			if afterRateLimit && probe.missing && !probe.retryAfterSet {
				return false, nil
			}
			if u.opts.debug && polls%5 == 0 {
				stderrLogf("finalize_poll file=%s polls=%d elapsed=%s waiting_for=finalize_api", fileID, polls, time.Since(pollStart))
			}
		} else {
			var err error
			probe, err = u.probeHead(waitCtx, publicURL)
			if err != nil {
				return false, err
			}
			if probe.ready {
				strictMarkReady()
				return true, nil
			}
			if probe.failed {
				return false, errors.New("final URL is not accessible")
			}
		}

		if deadline, ok := waitCtx.Deadline(); ok {
			remaining = time.Until(deadline)
		}
		if remaining <= 0 {
			return false, nil
		}
		sleep := u.opts.finalizePollInterval
		if sleep <= 0 {
			sleep = 100 * time.Millisecond
		}
		if probe.retryAfterSet && probe.retryAfter > sleep {
			sleep = probe.retryAfter
		}
		if sleep > remaining {
			sleep = remaining
		}
		timer := time.NewTimer(sleep)
		select {
		case <-waitCtx.Done():
			timer.Stop()
			if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
				return false, nil
			}
			return false, waitCtx.Err()
		case <-timer.C:
		}
	}
}

func (u *uploader) requestFinalizeUpload(ctx context.Context, fileID string, wait time.Duration) (finalizationProbeResult, error) {
	var result finalizationProbeResult
	if strings.TrimSpace(fileID) == "" {
		return result, nil
	}
	endpoint := buildFinalizeURLWithWait(u.opts.serverBase, fileID, wait)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return result, err
	}
	req.Header.Set(headerCacheControl, cacheControlNoStoreNoCache)
	if u.opts.uploadKey != "" {
		req.Header.Set(headerUploadKey, u.opts.uploadKey)
	}
	target := uploadRouteTarget{rawURL: endpoint, parsedURL: req.URL}
	u.ensureRouteState()
	if err := u.waitUploadCooldown(ctx, target); err != nil {
		if shouldFailFinalizeProbe(ctx, err) {
			return result, err
		}
		return result, nil
	}

	resp, err := u.client.Do(req)
	if err != nil {
		if shouldFailFinalizeProbe(ctx, err) {
			if ctx != nil && ctx.Err() != nil {
				return result, ctx.Err()
			}
			return result, redactTransportError("upload finalize", err)
		}
		// Network/API blips can happen while finalization is still in progress.
		return result, nil
	}
	defer resp.Body.Close()
	responseAt := time.Now()
	if statusMayStillFinalize(resp.StatusCode) {
		result.retryAfter, result.retryAfterSet = u.finalizationRetryAfter(target, resp, responseAt)
		result.missing = resp.StatusCode == http.StatusConflict
	}
	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes+1))

	switch {
	case resp.StatusCode == http.StatusOK:
		if readErr != nil || (resp.ContentLength > 0 && resp.ContentLength != int64(len(bodyBytes))) {
			// Poll again, without resending the already uploaded parts.
			return result, ctx.Err()
		}
		if len(bodyBytes) > maxResponseBodyBytes {
			return result, errors.New("upload finalize response too large")
		}
		bodyText := strings.TrimSpace(string(bodyBytes))
		// An empty 200 still means READY; the public link then comes from the
		// prepare plan. A non-empty body must be a safe absolute public URL.
		if bodyText != "" {
			publicURL, urlErr := validatePublicURL(bodyText)
			if urlErr != nil {
				return result, urlErr
			}
			if extractShortIDFromURL(publicURL) != fileID {
				return result, errors.New("upload finalize returned a different file")
			}
			result.finalURL = publicURL
		}
		result.ready = true
		return result, nil
	case statusMayStillFinalize(resp.StatusCode):
		return result, nil
	default:
		result.failed = true
		return result, nil
	}
}

func (u *uploader) finalizationPollDelay() time.Duration {
	if u != nil && u.opts.finalizePollInterval > 0 {
		return u.opts.finalizePollInterval
	}
	return 100 * time.Millisecond
}

func (u *uploader) finalizationRateLimitDelay() time.Duration {
	delay := u.finalizationPollDelay()
	if delay < time.Second {
		return time.Second
	}
	return delay
}

func (u *uploader) probeMetadata(ctx context.Context, fileID string, wait time.Duration) (ready bool, failed bool, err error) {
	endpoint := buildMetadataURLWithWait(u.opts.serverBase, fileID, wait)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return false, false, err
	}
	req.Header.Set(headerCacheControl, cacheControlNoStoreNoCache)
	if u.opts.password != "" {
		req.Header.Set(headerDownloadPassword, u.opts.password)
	}

	resp, err := u.client.Do(req)
	if err != nil {
		if shouldFailFinalizeProbe(ctx, err) {
			if ctx != nil && ctx.Err() != nil {
				return false, false, ctx.Err()
			}
			return false, false, redactTransportError("upload metadata", err)
		}
		return false, false, nil
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode == http.StatusOK:
		var payload fileMetadataPayload
		if decodeErr := json.NewDecoder(io.LimitReader(resp.Body, maxResponseBodyBytes)).Decode(&payload); decodeErr != nil {
			return false, false, nil
		}
		switch payload.Status {
		case 1:
			return true, false, nil
		case 2:
			return false, true, nil
		default:
			if u.opts.debug && payload.TotalBytes > 0 {
				pct := float64(payload.UploadedBytes) / float64(payload.TotalBytes) * 100
				stderrLogf("finalize_progress file=%s uploaded=%s/%s (%.1f%%)",
					fileID, formatByteSize(payload.UploadedBytes), formatByteSize(payload.TotalBytes), pct)
			}
			return false, false, nil
		}
	case statusMayStillFinalize(resp.StatusCode):
		return false, false, nil
	default:
		return false, true, nil
	}
}

func (u *uploader) probeHead(ctx context.Context, publicURL string) (finalizationProbeResult, error) {
	var result finalizationProbeResult
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, publicURL, nil)
	if err != nil {
		return result, err
	}
	req.Header.Set(headerCacheControl, cacheControlNoStoreNoCache)
	if u.opts.password != "" {
		req.Header.Set(headerDownloadPassword, u.opts.password)
	}
	target := uploadRouteTarget{rawURL: publicURL, parsedURL: req.URL}
	u.ensureRouteState()
	if err := u.waitUploadCooldown(ctx, target); err != nil {
		if shouldFailFinalizeProbe(ctx, err) {
			return result, err
		}
		return result, nil
	}

	resp, err := u.client.Do(req)
	if err != nil {
		if shouldFailFinalizeProbe(ctx, err) {
			if ctx != nil && ctx.Err() != nil {
				return result, ctx.Err()
			}
			return result, redactTransportError("upload probe", err)
		}
		return result, nil
	}
	defer resp.Body.Close()
	responseAt := time.Now()
	if statusMayStillFinalize(resp.StatusCode) {
		result.retryAfter, result.retryAfterSet = u.finalizationRetryAfter(target, resp, responseAt)
	}

	switch {
	case resp.StatusCode == http.StatusOK:
		result.ready = true
		return result, nil
	case statusMayStillFinalize(resp.StatusCode):
		return result, nil
	default:
		result.failed = true
		return result, nil
	}
}

func shouldFailFinalizeProbe(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx == nil {
		return isContextErr(err)
	}
	ctxErr := ctx.Err()
	if ctxErr == nil {
		return false
	}
	// Caller cancellation should abort immediately. Deadline expiry is handled
	// by the wait loop as a regular finalization timeout.
	return errors.Is(ctxErr, context.Canceled)
}
