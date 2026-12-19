//go:build linux

package cli

import (
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

const targetStdinPipeSize = 64 * 1024 * 1024

// Inherited pipes can be blocking descriptors without Go deadline support.
// Wait only for readability, not for a full chunk. The CLI is the sole reader;
// cancellation must not close fd 0 or leave a goroutine consuming future data.
func (p *stdinPipe) readPipe(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	fd := int32(p.file.Fd())
	if fd < 0 {
		return 0, os.ErrClosed
	}
	fds := [1]unix.PollFd{{Fd: fd, Events: unix.POLLIN}}
	for {
		n, err := unix.Poll(fds[:], 100)
		if p.ctx.Err() != nil {
			return 0, p.ctx.Err()
		}
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return 0, err
		}
		if n > 0 {
			return p.file.Read(dst)
		}
	}
}

func tuneStdinPipeBuffer(file *os.File) (before int, after int, changed bool) {
	if file == nil {
		return 0, 0, false
	}
	fd := file.Fd()
	current, err := fcntlInt(fd, syscall.F_GETPIPE_SZ, 0)
	if err != nil || current <= 0 {
		return 0, 0, false
	}
	before = current
	after = current
	if current >= targetStdinPipeSize {
		return before, after, false
	}
	newSize, err := fcntlInt(fd, syscall.F_SETPIPE_SZ, targetStdinPipeSize)
	if err != nil || newSize <= 0 {
		return before, after, false
	}
	after = newSize
	return before, after, after > before
}

func fcntlInt(fd uintptr, cmd int, arg int) (int, error) {
	r0, _, e1 := syscall.Syscall(syscall.SYS_FCNTL, fd, uintptr(cmd), uintptr(arg))
	if e1 != 0 {
		return 0, e1
	}
	return int(r0), nil
}
