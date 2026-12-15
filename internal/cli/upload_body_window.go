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
func (w *uploadBodyWindow) release(epoch int, elapsed time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if elapsed >= 12*time.Second && w.limit > 1 {
		// A collapse in bandwidth also affects requests from before the
		// last increase. Don't ignore a very slow write from that cohort.
		w.backoffLocked(true)
	} else if epoch == w.epoch && elapsed > 0 {
		switch {
		case elapsed >= 4*time.Second:
			w.backoffLocked(false)
		case elapsed <= 1500*time.Millisecond && w.saturated && w.limit < w.max && time.Now().After(w.recoverAt):
			w.fast++
			if w.fast >= max(1, w.limit/4) {
				w.limit = min(w.max, 2*w.limit)
				w.epoch++
				w.fast = 0
				w.saturated = false
			}
		default:
			w.fast = 0
		}
	}
	w.active--
	w.notifyLocked()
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
	return min(maxActive, 4*w.limit)
}
