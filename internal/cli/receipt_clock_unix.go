//go:build unix

package cli

import "golang.org/x/sys/unix"

// monotonicNowNS returns raw CLOCK_MONOTONIC nanoseconds: the same clock and
// epoch the evidence runner's time.monotonic_ns() reads, so launch and
// receipt timestamps are directly comparable. It is never wall-clock time.
func monotonicNowNS() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return 0
	}
	return ts.Nano()
}
