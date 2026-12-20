package cli

import (
	"context"
	"net/http"
	"sync"
	"time"
)

// One window for the entire uplink, not one per route. Only writers occupy
// slots; a slow confirmation must not make an otherwise fast link look slow.
type uploadBodyWindow struct {
	mu        sync.Mutex
	ready     chan struct{}
	max       int
	limit     int
	active    int
	saturated bool
	epoch     int
	fast      int
	recoverAt time.Time

	// Only complete stream bodies retain a retry buffer while awaiting ACK.
	// Ignore old leases after backoff, even if they finish writing later.
	pending    int
	ackBudget  int
	resetEpoch int
}

func (u *uploader) configureUploadBodies(src *sourceFile) {
	parallel := u.effectiveUploadParallel()
	stream := src.stream != nil && src.readerAt == nil
	limit := effectiveUploadBodyConcurrency(parallel, u.opts.uploadBodyConcurrency, stream)
	if u.opts.uploadBodyConcurrency > 0 {
		u.uploadBodies = make(chan struct{}, limit)
		return
	}
	if lanes := cap(u.chunkBodyLanes); lanes > 0 {
		limit = min(limit, lanes)
	}
	u.bodyWindow = &uploadBodyWindow{ready: make(chan struct{}, 1), max: limit, limit: 1}
}

// Wake one queued writer, passing the wakeup on while there is spare room.
// A decrease never interrupts or discards a body already in flight.
func (w *uploadBodyWindow) notifyLocked() {
	if w.active < w.limit {
		select {
		case w.ready <- struct{}{}:
		default:
		}
	}
}

func (w *uploadBodyWindow) acquire(ctx context.Context, lease *uploadBodyLease) error {
	w.mu.Lock()
	for w.active >= w.limit {
		w.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.ready:
		}
		w.mu.Lock()
	}
	if err := ctx.Err(); err != nil {
		// Cancellation may race a wakeup. Pass the open slot to a live writer.
		w.notifyLocked()
		w.mu.Unlock()
		return err
	}
	w.active++
	w.saturated = w.saturated || w.active == w.limit
	lease.window, lease.epoch, lease.writers = w, w.epoch, w.limit
	w.notifyLocked()
	w.mu.Unlock()
	return nil
}

// A fast full part proves capacity; a short final part (often scheduled
// second) does not. Count only saturated samples from the current window so
// one burst cannot repeatedly double it. Leave ample room for mobile jitter.
func (w *uploadBodyWindow) release(lease *uploadBodyLease, elapsed time.Duration) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	// Aim for about 600 ms of bytes in flight. Leave room for queued
	// confirmations instead of doubling again near the measured rate.
	const target = 600 * time.Millisecond
	previous := w.limit
	if elapsed >= 12*time.Second && w.limit > 1 {
		// A collapse in bandwidth also affects requests from before the
		// last increase. Don't ignore a very slow write from that cohort.
		w.backoffLocked(true)
	} else if lease.epoch == w.epoch && elapsed > 0 {
		switch {
		// A healthy serial upload can take minutes per part. Only start
		// a cooldown when actually backing off, not after every slow part.
		case elapsed >= 4*time.Second && w.limit > 1:
			w.backoffLocked(false)
		case elapsed < target || (w.limit == 1 && elapsed <= 1500*time.Millisecond):
			if !w.saturated || w.limit >= w.max || time.Now().Before(w.recoverAt) {
				break
			}
			w.fast++
			if w.fast >= max(1, w.limit/4) {
				next := min(w.max, 2*w.limit)
				if elapsed > target/2 {
					next = min(next, max(2, int(target*time.Duration(w.limit)/elapsed)))
				}
				w.fast = 0
				if next == w.limit {
					break
				}
				w.limit = next
				w.epoch++
				w.saturated = false
			}
		default:
			w.fast = 0
		}
	}
	w.active--
	w.notifyLocked()
	// Keep the writer cooldown, but count fast new writes toward the
	// confirmation budget so a brief outage cannot starve the reader.
	if lease.stream != nil && elapsed > 0 && lease.epoch >= w.resetEpoch &&
		(elapsed < target || !time.Now().Before(w.recoverAt)) {
		lease.awaitingAck = true
		w.pending++
		// Leave a quarter-window of headroom before the reader runs dry.
		// A serial writer may also be ahead of several storage responses.
		if w.pending >= max(3*w.limit, w.ackBudget) {
			w.ackBudget = w.pending + max(2, w.pending/4)
			return true
		}
	}
	return w.limit > previous
}

func (w *uploadBodyWindow) acknowledge(lease *uploadBodyLease) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if lease.awaitingAck && lease.epoch >= w.resetEpoch {
		lease.awaitingAck = false
		w.pending--
		// Shrink only after the backlog has substantially drained. Small
		// fluctuations must not repeatedly free and allocate large buffers.
		if w.pending < w.ackBudget/2 {
			w.ackBudget = w.ackBudget * 3 / 4
		}
	}
}

func (w *uploadBodyWindow) backoffLocked(timeout bool) {
	now := time.Now()
	if timeout {
		w.limit = 1
	} else if now.Before(w.recoverAt) {
		// Coalesce a burst, but don't push the next decrease out forever
		// when errors keep arriving faster than the recovery interval.
		return
	} else {
		w.limit = max(1, w.limit/2)
	}
	w.recoverAt = now.Add(2 * time.Second)
	w.epoch++
	w.resetEpoch, w.pending, w.ackBudget = w.epoch, 0, 0
	w.fast = 0
	w.saturated = false
}

func (w *uploadBodyWindow) failed(status int) {
	if w == nil || (status != 0 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests && status < 500) {
		return
	}
	w.mu.Lock()
	w.backoffLocked(status == http.StatusRequestTimeout)
	w.mu.Unlock()
}

// Leave room for confirmations and one queued part even on a serial link.
// The stream pool separately reserves its one-part EOF lookahead.
func (u *uploader) streamRequestLimit(maxActive int) int {
	if u != nil && u.opts.uploadBodyConcurrency > 0 {
		return min(maxActive, 4*min(maxActive, u.opts.uploadBodyConcurrency))
	}
	if u == nil || u.bodyWindow == nil {
		return maxActive
	}
	w := u.bodyWindow
	w.mu.Lock()
	defer w.mu.Unlock()
	bootstrap := 4 * w.limit
	if w.limit > 2 {
		bootstrap = 5 * w.limit
	}
	return min(maxActive, max(bootstrap, w.limit+w.ackBudget))
}
