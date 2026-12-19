package cli

import (
	"os"
	"syscall"
)

// A replacement can preserve size and mtime. Device/inode identify the
// opened file; ctime also changes on in-place rewrites followed by utimes.
func inputVersion(info os.FileInfo) [4]uint64 {
	st := info.Sys().(*syscall.Stat_t)
	return [4]uint64{uint64(st.Dev), uint64(st.Ino), uint64(st.Ctim.Sec), uint64(st.Ctim.Nsec)}
}
