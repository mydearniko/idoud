package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestUploadFIFOAsFileDoesNotWaitOrSendEmptyData(t *testing.T) {
	name := filepath.Join(t.TempDir(), "input")
	requireNoError(t, unix.Mkfifo(name, 0600), "fifo: %v")
	done := make(chan error, 1)
	go func() {
		_, closeInput, err := openSource(t.Context(), name, options{})
		if closeInput != nil {
			closeInput()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "--stdin") {
			t.Fatalf("FIFO was not rejected with a streaming alternative: %v", err)
		}
	case <-time.After(time.Second):
		if peer, err := os.OpenFile(name, os.O_RDWR, 0); err == nil {
			peer.Close()
		}
		t.Fatal("file upload blocked waiting for a FIFO writer")
	}
}

func TestArchiveFileReplacedByPipe(t *testing.T) {
	name := filepath.Join(t.TempDir(), "data")
	requireNoError(t, os.WriteFile(name, []byte("old"), 0600), "fixture: %v")
	info, err := os.Lstat(name)
	requireNoError(t, err, "stat: %v")
	requireNoError(t, os.Remove(name), "remove: %v")
	requireNoError(t, unix.Mkfifo(name, 0600), "fifo: %v")
	// No producer will open the write end of this pipe.
	if err := new(archiveSlot).read(name, info, 8); err == nil {
		t.Fatal("prefetch treated a pipe as the original file")
	}
}
