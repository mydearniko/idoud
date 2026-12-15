package cli

import (
	"context"
	"sync"
	"time"
)

// A single body may take longer than the ordinary confirmation timeout.
// Keep that timeout for stalls and for the response after the last read.
// Explicit CLI deadlines and parallel requests use a fixed deadline instead.
func uploadRequestContext(parent context.Context, timeout time.Duration, allowProgress bool) (context.Context, context.CancelFunc, *uploadIdleTimer) {
	if !allowProgress {
		ctx, cancel := context.WithTimeout(parent, timeout)
		return ctx, cancel, nil
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Minute+timeout)
	idle := &uploadIdleTimer{timeout: timeout, timer: time.AfterFunc(timeout, cancel)}
	return ctx, func() {
		// A transport may still have a body read pending after Do returns.
		idle.mu.Lock()
		idle.timer.Stop()
		idle.timer = nil
		idle.mu.Unlock()
		cancel()
	}, idle
}

type uploadIdleTimer struct {
	mu      sync.Mutex
	timeout time.Duration
	timer   *time.Timer
}

func (t *uploadIdleTimer) touch() {
	t.mu.Lock()
	if t.timer != nil {
		t.timer.Reset(t.timeout)
	}
	t.mu.Unlock()
}
