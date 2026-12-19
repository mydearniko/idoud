//go:build linux && !android

package cli

import (
	"os"

	"golang.org/x/sys/unix"
)

// Start writeback while other ranges are still arriving. WRITE alone does
// not wait for durability; publication still requires a successful Sync.
func startDownloadWriteback(out *os.File, offset, size int64) error {
	err := unix.SyncFileRange(int(out.Fd()), offset, size, unix.SYNC_FILE_RANGE_WRITE)
	switch err {
	case unix.EIO, unix.ENOSPC, unix.EDQUOT:
		return &os.PathError{Op: "writeback", Path: out.Name(), Err: err}
	}
	return nil // An unsupported or denied hint is not a write failure.
}
