//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly || solaris

package cli

import (
	"errors"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// Lock a separate inode: both the part and its checkpoint can be replaced.
// Closing the descriptor releases the lock even after a crash. A leftover
// pathname can be locked again and is not by itself evidence of a live writer.
func lockDownloadOutput(path string) (func(), error) {
	const flags = os.O_RDWR | unix.O_NOFOLLOW | unix.O_NONBLOCK
	f, err := os.OpenFile(path, flags|os.O_CREATE|os.O_EXCL, 0o600)
	created := err == nil
	if os.IsExist(err) {
		f, err = os.OpenFile(path, flags, 0)
	}
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil && (!info.Mode().IsRegular() || info.Size() != 0) {
		err = errors.New("download lock path is not an empty regular file")
	}
	if err == nil {
		err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == unix.EWOULDBLOCK {
			err = errDownloadBusy
		} else if err != nil {
			err = &os.PathError{Op: "lock", Path: path, Err: err}
		}
	}
	// A prior owner may have unlinked the name between open and flock.
	if err == nil {
		if current, statErr := os.Lstat(path); statErr != nil || !os.SameFile(info, current) {
			err = errDownloadBusy
		}
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() {
		if created {
			if current, err := os.Lstat(path); err == nil && os.SameFile(info, current) {
				_ = os.Remove(path)
			}
		}
		_ = f.Close()
	}, nil
}

func prepareResumedPart(file *os.File, info os.FileInfo, mode os.FileMode) error {
	// Neither writing nor tightening permissions is safe on a shared inode.
	if info.Sys().(*syscall.Stat_t).Nlink != 1 {
		return errors.New("download part has multiple hard links")
	}
	if perm := info.Mode().Perm(); perm&^mode != 0 {
		return file.Chmod(perm & mode)
	}
	return nil
}
