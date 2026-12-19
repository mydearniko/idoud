//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly && !solaris && !windows

package cli

import "os"

func lockDownloadOutput(path string) (func(), error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if os.IsExist(err) {
		return nil, errDownloadBusy
	}
	if err != nil {
		return nil, err
	}
	return func() {
		_ = f.Close()
		_ = os.Remove(path)
	}, nil
}

func prepareResumedPart(file *os.File, info os.FileInfo, mode os.FileMode) error {
	if perm := info.Mode().Perm(); perm&^mode != 0 {
		return file.Chmod(perm & mode)
	}
	return nil
}
