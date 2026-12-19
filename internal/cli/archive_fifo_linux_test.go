package cli

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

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
