//go:build linux || darwin

package cli

import "golang.org/x/sys/unix"

// A path inspected as a regular file may have become a symlink or FIFO.
// Avoid following the link or blocking before we can check the descriptor.
const archiveReadFlags = unix.O_RDONLY | unix.O_NOFOLLOW | unix.O_NONBLOCK
