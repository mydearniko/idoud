package cli

import (
	"context"
	"fmt"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

const (
	stdoutDownloadWindowBytes    = 512 << 20
	stdoutDownloadWindowMaxBytes = int64(1536 << 20)
	stdoutDownloadWindowMinBytes = int64(2 << 20)
)

type stdoutRangeBuffer struct {
	data   []byte
	offset int64
}

func (b stdoutRangeBuffer) WriteAt(p []byte, off int64) (int, error) {
	n := copy(b.data[off-b.offset:], p)
	if n != len(p) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

// The worker owns this slot until framing and trailers have been checked.
// Unlike io.ReadFull, preserve a transport error accompanying the last byte.
func (b stdoutRangeBuffer) readFrom(src io.Reader, progress func(int)) (int64, error) {
	var total int64
	for len(b.data) > 0 {
		n, err := src.Read(b.data)
		if n > 0 {
			b.data = b.data[n:]
			total += int64(n)
			if progress != nil {
				progress(n)
			}
		}
		if err == io.EOF {
			break // caller checks total against the requested size
		}
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// downloadPlanToStdout fetches complete ranges through a fixed worker set and
// writes them in file-offset order. Completed out-of-order ranges wait in a
// bounded pending window, so a blocked front range does not stop later
// fetches while the window has room, and a slow consumer cannot grow memory.
func (d *downloader) downloadPlanToStdout(ctx context.Context, plan protocol.DownloadPlan, out io.Writer) error {
	if plan.Size == 0 {
		if d.ui != nil {
			d.ui.setDownloadPlan(plan, 0)
			d.ui.setPhase(transferPhaseTransferring)
		}
		return ctx.Err()
	}
	ranges := plan.Ranges
	byOffset := func(i, j int) bool { return ranges[i].Offset < ranges[j].Offset }
	if !sort.SliceIsSorted(ranges, byOffset) {
		ranges = append([]protocol.DownloadRange(nil), ranges...)
		sort.Slice(ranges, byOffset)
	}
	largest := int64(0)
	for _, r := range ranges {
		largest = max(largest, r.Size)
	}
	window := int64(stdoutDownloadWindowBytes)
	if d.opts.downloadStdoutWindow > 0 {
		window = d.opts.downloadStdoutWindow
	}
	if window < stdoutDownloadWindowMinBytes || window > stdoutDownloadWindowMaxBytes {
		return fmt.Errorf("stdout download: window %d bytes outside 2 MiB..1536 MiB", window)
	}
	if largest > window {
		return fmt.Errorf("stdout download: %d-byte range exceeds the %d-byte buffer limit", largest, window)
	}
	slotCap := int(window / largest)
	workers := min(d.downloadWorkerCount(plan, ranges), slotCap)
	if workers < 1 {
		workers = 1
	}
	pending := min(2*workers, slotCap, len(ranges))
	d.rangeWorkers = workers
	d.remaining.Store(int64(len(ranges)))

	ctx, cancel := context.WithCancelCause(ctx)
	out, releaseOutput := interruptibleDownloadOutput(ctx, out)
	defer releaseOutput()
	var wg sync.WaitGroup
	defer func() {
		cancel(nil)
		wg.Wait()
	}()
	if d.ui != nil {
		d.ui.setDownloadPlan(plan, workers)
		d.ui.setPhase(transferPhaseConnecting)
	}
	probeStarted := time.Now()
	probes := d.launchDownloadRouteProbes(ctx, plan, ranges).join(ctx, plan)
	if d.phaseStats != nil {
		d.phaseStats.probe += time.Since(probeStarted)
	}
	if d.ui != nil {
		d.ui.setPhase(transferPhaseTransferring)
	}

	type job struct {
		index int
		r     protocol.DownloadRange
		buf   []byte
	}
	type completion struct {
		index int
		buf   []byte
	}
	jobs := make(chan job)
	completed := make(chan completion, workers)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case j := <-jobs:
					buf := stdoutRangeBuffer{data: j.buf[:j.r.Size], offset: j.r.Offset}
					_, err := d.downloadRangeWithRetry(ctx, buf, plan, j.r, probes)
					// The coordinator may be blocked writing an earlier range.
					// Cancel directly so a failed worker can interrupt that write.
					if err != nil {
						cancel(err)
						return
					}
					select {
					case completed <- completion{index: j.index, buf: j.buf}:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
	}

	// Every buffer is largest-sized so any released buffer can serve any
	// later range; total live buffers stay bounded by pending.
	buffers := make([][]byte, 0, pending)
	ready := make(map[int][]byte, pending)
	acquire := func() []byte {
		if n := len(buffers); n > 0 {
			buf := buffers[n-1]
			buffers = buffers[:n-1]
			return buf
		}
		return make([]byte, largest)
	}
	release := func(buf []byte) { buffers = append(buffers, buf) }

	next, written, inFlight := 0, 0, 0
	for written < len(ranges) {
		// Dispatch only to idle workers while the ordered-wait window has room.
		for next < len(ranges) && next-written < pending && inFlight < workers {
			j := job{index: next, r: ranges[next], buf: acquire()}
			select {
			case jobs <- j:
				next++
				inFlight++
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case c := <-completed:
			inFlight--
			ready[c.index] = c.buf
			for {
				buf, ok := ready[written]
				if !ok {
					break
				}
				delete(ready, written)
				r := ranges[written]
				if err := context.Cause(ctx); err != nil {
					return err
				}
				if d.ui != nil {
					d.ui.writing.Add(1)
				}
				n, err := out.Write(buf[:r.Size])
				if d.ui != nil {
					d.ui.writing.Add(-1)
					d.ui.addTransferred(int64(n))
				}
				if err != nil {
					if cause := context.Cause(ctx); cause != nil {
						return cause
					}
					return fmt.Errorf("stdout download: write: %w", err)
				}
				if int64(n) != r.Size {
					return fmt.Errorf("stdout download: %w", io.ErrShortWrite)
				}
				if d.ui != nil {
					d.ui.completedChunks.Add(1)
				}
				release(buf)
				written++
			}
		}
	}
	return context.Cause(ctx)
}
