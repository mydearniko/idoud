//go:build !unix

package cli

import "time"

// monotonicStart anchors the process-wide monotonic reading used where
// CLOCK_MONOTONIC is not exposed (Windows). time.Now carries a monotonic
// reading there, so the difference never includes wall-clock adjustments.
var monotonicStart = time.Now()

// monotonicNowNS returns monotonic nanoseconds relative to process start.
func monotonicNowNS() int64 {
	return time.Since(monotonicStart).Nanoseconds()
}
