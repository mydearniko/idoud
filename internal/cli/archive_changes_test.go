package cli

import (
	"archive/tar"
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestArchiveDoesNotRoundMtimeIntoFuture(t *testing.T) {
	name := filepath.Join(t.TempDir(), "data")
	requireNoError(t, os.WriteFile(name, nil, 0600), "fixture: %v")
	stamp := time.Unix(1700000000, 900000000)
	requireNoError(t, os.Chtimes(name, stamp, stamp), "mtime: %v")
	var output bytes.Buffer
	w := tar.NewWriter(&output)
	requireNoError(t, writeTarPathSequential(t.Context(), w, name, "data"), "pack: %v")
	requireNoError(t, w.Close(), "close: %v")
	h, err := tar.NewReader(&output).Next()
	requireNoError(t, err, "read: %v")
	if !h.ModTime.Equal(stamp.Truncate(time.Second)) {
		t.Fatalf("archived timestamp %v for input %v", h.ModTime, stamp)
	}
}

func TestArchiveChangedBeforeRead(t *testing.T) {
	for _, change := range []string{"append", "truncate", "replace", "rewrite", "remove", "symlink"} {
		t.Run(change, func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "data")
			requireNoError(t, os.WriteFile(name, []byte("old"), 0600), "fixture: %v")
			specs, err := prepareArchivePaths([]string{name})
			requireNoError(t, err, "plan: %v")
			info := specs[0].initial
			switch change {
			case "append":
				requireNoError(t, os.WriteFile(name, []byte("old+new"), 0600), "grow: %v")
			case "truncate":
				requireNoError(t, os.Truncate(name, 0), "truncate: %v")
			case "replace":
				requireNoError(t, os.Rename(name, name+".old"), "move: %v")
				requireNoError(t, os.WriteFile(name, []byte("new"), 0600), "replace: %v")
				// Neither size nor timestamp distinguishes these two files.
				requireNoError(t, os.Chtimes(name, info.ModTime(), info.ModTime()), "mtime: %v")
			case "rewrite":
				requireNoError(t, os.WriteFile(name, []byte("new"), 0600), "rewrite: %v")
				later := info.ModTime().Add(time.Hour)
				requireNoError(t, os.Chtimes(name, later, later), "mtime: %v")
			case "remove":
				requireNoError(t, os.Remove(name), "remove: %v")
			case "symlink":
				requireNoError(t, os.Rename(name, name+".old"), "move: %v")
				if err := os.Symlink(name+".old", name); err != nil {
					t.Skipf("symlink creation unavailable: %v", err)
				}
			}
			if err := new(archiveSlot).read(name, info, 8); err == nil {
				t.Error("prefetch accepted a changed file")
			}
			writer := tar.NewWriter(io.Discard)
			requireNoError(t, writer.WriteHeader(&tar.Header{Name: "data", Size: info.Size()}), "header: %v")
			if err := writeArchiveFileDirect(t.Context(), writer, name, info, make([]byte, 8)); err == nil {
				t.Error("direct reader accepted a changed file")
			}
			if err := writeTarPathsSequential(t.Context(), tar.NewWriter(io.Discard), specs); err == nil {
				t.Error("walk accepted a changed operand")
			}
			policy := archivePrefetchPolicy{workers: 1, maxFileBytes: 8}
			if err := writeTarPathsPrefetched(t.Context(), tar.NewWriter(io.Discard), specs, policy); err == nil {
				t.Error("queued walk accepted a changed operand")
			}
		})
	}
}

// Change the input synchronously from the output writer, without depending
// on goroutine timing or a particular filesystem timestamp resolution.
type appendDuringTarWrite struct {
	name string
	grew bool
}

func (w *appendDuringTarWrite) Write(data []byte) (int, error) {
	if !w.grew && string(data) == "abcd" {
		w.grew = true
		if err := os.Truncate(w.name, 16); err != nil {
			return 0, err
		}
	}
	return len(data), nil
}

func TestArchiveGrowthDuringDirectCopy(t *testing.T) {
	name := filepath.Join(t.TempDir(), "data")
	requireNoError(t, os.WriteFile(name, []byte("abcdefgh"), 0600), "fixture: %v")
	info, err := os.Lstat(name)
	requireNoError(t, err, "stat: %v")
	sink := &appendDuringTarWrite{name: name}
	w := tar.NewWriter(sink)
	requireNoError(t, w.WriteHeader(&tar.Header{Name: "data", Size: info.Size()}), "header: %v")
	err = writeArchiveFileDirect(t.Context(), w, name, info, make([]byte, 4))
	if !sink.grew || err == nil || !strings.Contains(err.Error(), "changed while archiving") {
		t.Fatalf("append during copy: grew=%t err=%v", sink.grew, err)
	}
}

type truncateAfterPrefix struct {
	name string
}

func (w *truncateAfterPrefix) Write(p []byte) (int, error) {
	if w.name != "" && len(p) >= archiveCopyBufferSize {
		if err := os.Truncate(w.name, archiveCopyBufferSize); err != nil {
			return 0, err
		}
		w.name = ""
	}
	return len(p), nil
}

func TestArchiveTruncatedAfterPrefetch(t *testing.T) {
	name := filepath.Join(t.TempDir(), "data")
	requireNoError(t, os.WriteFile(name, nil, 0600), "fixture: %v")
	requireNoError(t, os.Truncate(name, 2*archiveCopyBufferSize), "size: %v")
	paths, err := prepareArchivePaths([]string{name})
	requireNoError(t, err, "prepare: %v")
	sink := &truncateAfterPrefix{name: name}
	policy := archivePrefetchPolicy{workers: 1, maxFileBytes: 2 * archiveCopyBufferSize}
	err = writeTarPathsPrefetched(t.Context(), tar.NewWriter(sink), paths, policy)
	if sink.name != "" || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncation after prefix: triggered=%t err=%v", sink.name == "", err)
	}
}

func TestArchiveAmbiguousNames(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires literal backslashes in filenames")
	}
	dir := t.TempDir()
	first := filepath.Join(dir, `a\b`)
	second := filepath.Join(dir, "a_b")
	percent := filepath.Join(dir, "a%5Cb")
	for _, name := range []string{first, second, percent} {
		requireNoError(t, os.WriteFile(name, []byte(name), 0600), "fixture: %v")
	}
	requireNoError(t, os.Mkdir(filepath.Join(dir, "a"), 0700), "dir: %v")
	requireNoError(t, os.WriteFile(filepath.Join(dir, "a", "b"), []byte("other"), 0600), "fixture: %v")
	for _, queued := range []bool{false, true} {
		var output bytes.Buffer
		w := tar.NewWriter(&output)
		var err error
		if queued {
			err = writeTarPathPrefetched(t.Context(), w, dir, "root", archivePrefetchPolicy{workers: 2, maxFileBytes: 1024})
		} else {
			err = writeTarPathSequential(t.Context(), w, dir, "root")
		}
		requireNoError(t, err, "archive")
		requireNoError(t, w.Close(), "close archive")
		reader := tar.NewReader(&output)
		entries := make(map[string]bool)
		for {
			header, readErr := reader.Next()
			if readErr == io.EOF {
				break
			}
			requireNoError(t, readErr, "read archive")
			entries[header.Name] = true
		}
		for _, want := range []string{"root/", "root/a%5Cb", "root/a_b", "root/a%255Cb", "root/a/", "root/a/b"} {
			if !entries[want] {
				t.Errorf("queued=%t: missing archive entry %q", queued, want)
			}
		}
	}
}
