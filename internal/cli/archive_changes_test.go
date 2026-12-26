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
	base := t.TempDir()
	dir := filepath.Join(base, "operands")
	requireNoError(t, os.Mkdir(dir, 0700), "dir: %v")

	rootNames := []string{`a\b`, "a_b", "a%5Cb", "a%255Cb", "100%", "file%20ok"}
	wantRoots := map[string]string{
		`a\b`:       "a%5Cb",
		"a_b":       "a_b",
		"a%5Cb":     "a%255Cb",
		"a%255Cb":   "a%25255Cb",
		"100%":      "100%",
		"file%20ok": "file%20ok",
	}
	wantContent := make(map[string]string)
	operands := make([]string, 0, len(rootNames)+1)
	for _, name := range rootNames {
		p := filepath.Join(dir, name)
		content := "content of " + name
		requireNoError(t, os.WriteFile(p, []byte(content), 0600), "fixture: %v")
		operands = append(operands, p)
		wantContent[wantRoots[name]] = content
	}

	tree := filepath.Join(base, "tree")
	requireNoError(t, os.MkdirAll(filepath.Join(tree, "a"), 0700), "dir: %v")
	requireNoError(t, os.Mkdir(filepath.Join(tree, "sub"), 0700), "dir: %v")
	operands = append(operands, tree)
	treeFiles := map[string]string{
		filepath.Join("a", "b"):              "nested a/b",
		`system-systemd\x2dcryptsetup.slice`: "systemd slice",
		"a%5Cb":                              "percent file",
		`a\b`:                                "backslash file",
	}
	for rel, content := range treeFiles {
		requireNoError(t, os.WriteFile(filepath.Join(tree, rel), []byte(content), 0600), "fixture: %v")
	}
	escapedRel := map[string]string{
		filepath.Join("a", "b"):              "a/b",
		`system-systemd\x2dcryptsetup.slice`: `system-systemd%5Cx2dcryptsetup.slice`,
		"a%5Cb":                              "a%255Cb",
		`a\b`:                                "a%5Cb",
	}
	for rel, archived := range escapedRel {
		wantContent["tree/"+archived] = treeFiles[rel]
	}

	links := map[string]string{
		"link-special":                  "./a%5Cb",
		"link-backslash":                `a\b`,
		filepath.Join("sub", "link-up"): ".././a%5Cb",
		"link-outside":                  "../outside%5C",
	}
	wantLinks := map[string]string{
		"tree/link-special":   "./a%255Cb",
		"tree/link-backslash": "a%5Cb",
		"tree/sub/link-up":    ".././a%255Cb",
		"tree/link-outside":   "../outside%5C",
	}
	requireNoError(t, os.WriteFile(filepath.Join(base, "outside%5C"), []byte("outside"), 0600), "fixture: %v")
	absTarget := filepath.Join(base, "outside%5C")
	links["link-abs"] = absTarget
	wantLinks["tree/link-abs"] = absTarget
	for name, target := range links {
		requireNoError(t, os.Symlink(target, filepath.Join(tree, name)), "symlink fixture")
	}

	for _, queued := range []bool{false, true} {
		specs, err := prepareArchivePaths(operands)
		requireNoError(t, err, "prepare: %v")
		var output bytes.Buffer
		w := tar.NewWriter(&output)
		if queued {
			err = writeTarPathsPrefetched(t.Context(), w, specs, archivePrefetchPolicy{workers: 2, maxFileBytes: 1024})
		} else {
			err = writeTarPathsSequential(t.Context(), w, specs)
		}
		requireNoError(t, err, "archive")
		requireNoError(t, w.Close(), "close archive")
		reader := tar.NewReader(&output)
		gotContent := make(map[string]string)
		gotLink := make(map[string]string)
		for {
			header, readErr := reader.Next()
			if readErr == io.EOF {
				break
			}
			requireNoError(t, readErr, "read archive")
			switch header.Typeflag {
			case tar.TypeReg:
				data, readErr := io.ReadAll(reader)
				requireNoError(t, readErr, "read entry content")
				gotContent[header.Name] = string(data)
			case tar.TypeSymlink:
				gotLink[header.Name] = header.Linkname
			}
		}
		for name, want := range wantContent {
			if got, ok := gotContent[name]; !ok || got != want {
				t.Errorf("queued=%t: entry %q content=%q present=%t, want %q", queued, name, got, ok, want)
			}
		}
		for _, name := range []string{"tree/link-special", "tree/link-backslash", "tree/sub/link-up", "tree/link-outside", "tree/link-abs"} {
			want := wantLinks[name]
			if got, ok := gotLink[name]; !ok || got != want {
				t.Errorf("queued=%t: symlink %q target=%q present=%t, want %q", queued, name, got, ok, want)
			}
		}
	}
}
