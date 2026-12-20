package cli

import (
	"context"
	"sync"
	"time"
)

// Let a progressing body outlive the default timeout, but bound both idle
// time (including headers and EOF) and the total duration of each attempt.
func transferRequestContext(parent context.Context, timeout, progressBudget time.Duration) (context.Context, context.CancelFunc, *transferIdleTimer) {
	if progressBudget == 0 {
		ctx, cancel := context.WithTimeout(parent, timeout)
		return ctx, cancel, nil
	}
	ctx, cancel := context.WithTimeout(parent, timeout+progressBudget)
	idle := &transferIdleTimer{timeout: timeout, timer: time.AfterFunc(timeout, cancel)}
	return ctx, func() {
		// A transport may still have a body read pending after Do returns.
		idle.mu.Lock()
		if idle.timer != nil {
			idle.timer.Stop()
			idle.timer = nil
		}
		idle.mu.Unlock()
		cancel()
	}, idle
}

type transferIdleTimer struct {
	mu      sync.Mutex
	timeout time.Duration
	timer   *time.Timer
}

func (t *transferIdleTimer) touch() {
	t.mu.Lock()
	if t.timer != nil {
		t.timer.Reset(t.timeout)
	}
	t.mu.Unlock()
}
