package cli

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

func lockDownloadOutput(path string) (func(), error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	// The kernel removes the new file even if the process is terminated.
	h, err := windows.CreateFile(name, windows.DELETE|windows.GENERIC_WRITE, 0, nil,
		windows.CREATE_NEW, windows.FILE_FLAG_DELETE_ON_CLOSE, 0)
	if err == windows.ERROR_FILE_EXISTS || err == windows.ERROR_SHARING_VIOLATION {
		return nil, errDownloadBusy
	}
	if err != nil {
		return nil, &os.PathError{Op: "lock", Path: path, Err: err}
	}
	return func() { _ = windows.CloseHandle(h) }, nil
}

func prepareResumedPart(file *os.File, _ os.FileInfo, _ os.FileMode) error {
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(file.Fd()), &info); err != nil {
		return err
	}
	if info.NumberOfLinks > 1 {
		return errors.New("download part has multiple hard links")
	}
	return nil
}
