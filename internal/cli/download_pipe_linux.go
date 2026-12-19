package cli

import (
	"context"
	"io"
	"os"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

func interruptibleDownloadOutput(ctx context.Context, out io.Writer) (io.Writer, func()) {
	file, ok := out.(*os.File)
	if !ok {
		return out, func() {}
	}
	info, err := file.Stat()
	if err != nil || info.Mode()&os.ModeNamedPipe == 0 {
		return out, func() {}
	}
	// Inherited stdout usually blocks in the kernel. Reopen, rather than dup,
	// to avoid changing O_NONBLOCK for the shell or other users of stdout.
	var pipe *os.File
	conn, err := file.SyscallConn()
	if err == nil {
		err = conn.Control(func(fd uintptr) {
			pipe, _ = os.OpenFile("/proc/self/fd/"+strconv.FormatUint(uint64(fd), 10), os.O_WRONLY|unix.O_NONBLOCK, 0)
		})
	}
	if err != nil || pipe == nil {
		// Restricted procfs or a pipe owned by another user. With a single
		// writer, POLLOUT guarantees space for PIPE_BUF on Linux.
		return polledDownloadPipe{ctx, file}, func() {}
	}
	stop := context.AfterFunc(ctx, func() { _ = pipe.SetWriteDeadline(time.Now()) })
	return pipe, func() {
		stop()
		_ = pipe.Close()
	}
}

type polledDownloadPipe struct {
	ctx  context.Context
	file *os.File
}

func (p polledDownloadPipe) Write(data []byte) (int, error) {
	fds := []unix.PollFd{{Fd: int32(p.file.Fd()), Events: unix.POLLOUT}}
	written := 0
	for written < len(data) {
		if err := p.ctx.Err(); err != nil {
			return written, err
		}
		ready, err := unix.Poll(fds, 100)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return written, err
		}
		if ready == 0 {
			continue
		}
		n, err := p.file.Write(data[written:min(written+4096, len(data))])
		written += n
		if err != nil {
			return written, err
		}
	}
	return written, nil
}
