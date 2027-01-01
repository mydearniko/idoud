//go:build !unix && !windows

package cli

import "time"

func processCPUTime() time.Duration { return -1 }
