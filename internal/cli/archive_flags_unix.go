//go:build linux || darwin

package cli

import "golang.org/x/sys/unix"

// Never block opening a FIFO before we can inspect the descriptor. Ordinary
// uploads follow symlinks, but archive entries must still match the walk.
const uploadReadFlags = unix.O_RDONLY | unix.O_NONBLOCK | unix.O_NOCTTY
const archiveReadFlags = uploadReadFlags | unix.O_NOFOLLOW
