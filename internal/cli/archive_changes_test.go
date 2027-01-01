package cli

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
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

func packTestArchive(ctx context.Context, plan *archivePlan, dst io.Writer, queued bool) error {
	w := tar.NewWriter(dst)
	var err error
	if queued {
		err = writeTarPathsPrefetched(ctx, w, plan, archivePrefetchPolicy{workers: 1, maxFileBytes: 4 * archiveCopyBufferSize})
	} else {
		err = writeTarPathsSequential(ctx, w, plan)
	}
	if err != nil {
		return err
	}
	return w.Close()
}

func TestArchiveChangedBeforeRead(t *testing.T) {
	for _, change := range []string{"append", "truncate", "replace", "rewrite", "remove", "symlink"} {
		t.Run(change, func(t *testing.T) {
			dir := t.TempDir()
			name := filepath.Join(dir, "data")
			next := filepath.Join(dir, "next")
			requireNoError(t, os.WriteFile(name, []byte("old"), 0600), "fixture: %v")
			requireNoError(t, os.WriteFile(next, []byte("intact"), 0600), "fixture: %v")
			plans := make([]*archivePlan, 2)
			for i := range plans {
				plan, err := prepareArchivePaths(t.Context(), []string{name, next})
				requireNoError(t, err, "plan: %v")
				plans[i] = plan
			}
			info := plans[0].paths[0].initial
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
			want, keep := map[string]string{"append": "old+new", "truncate": "", "rewrite": "new"}[change]
			for i, plan := range plans {
				var dst bytes.Buffer
				requireNoError(t, packTestArchive(t.Context(), plan, &dst, i == 1), "pack: %v")
				tr := tar.NewReader(&dst)
				if keep {
					assertTarFile(t, tr, "data", []byte(want))
					if plan.report.changed.count != 1 || plan.report.skipped.count != 0 {
						t.Fatal("expected a changed file, not a skipped file")
					}
				} else if plan.report.skipped.count != 1 {
					t.Fatal("missing or replaced file was not reported")
				}
				assertTarFile(t, tr, "next", []byte("intact"))
			}
		})
	}
}

func assertTarFile(t *testing.T, tr *tar.Reader, name string, want []byte) {
	t.Helper()
	h, err := tr.Next()
	requireNoError(t, err, "next file: %v")
	data, err := io.ReadAll(tr)
	requireNoError(t, err, "read file: %v")
	if h.Name != name || !bytes.Equal(data, want) {
		t.Fatalf("got %q (%d bytes), want %q (%d bytes) with exact contents", h.Name, len(data), name, len(want))
	}
}

// Mutate the source synchronously once its header and first buffer are
// committed, without depending on goroutine timing or filesystem clocks.
type archiveMutationSink struct {
	bytes.Buffer
	mutate func() error
}

func (w *archiveMutationSink) Write(data []byte) (int, error) {
	if w.mutate != nil && len(data) == archiveCopyBufferSize {
		if err := w.mutate(); err != nil {
			return 0, err
		}
		w.mutate = nil
	}
	return w.Buffer.Write(data)
}

func TestArchiveFailsOnBrokenOutputOrNoEntries(t *testing.T) {
	for _, queued := range []bool{false, true} {
		name := filepath.Join(t.TempDir(), "only")
		requireNoError(t, os.WriteFile(name, []byte("data"), 0600), "fixture: %v")
		plan, err := prepareArchivePaths(t.Context(), []string{name})
		requireNoError(t, err, "plan: %v")
		r, w := io.Pipe()
		requireNoError(t, r.Close(), "close reader: %v")
		err = packTestArchive(t.Context(), plan, w, queued)
		_ = w.Close()
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("header output failure became a file warning: %v", err)
		}
		requireNoError(t, os.Remove(name), "remove: %v")
		if err := packTestArchive(t.Context(), plan, io.Discard, queued); err == nil || !strings.Contains(err.Error(), "only") {
			t.Fatalf("expected a diagnostic instead of an empty archive: %v", err)
		}
	}
}

func TestArchiveLiveFileCopy(t *testing.T) {
	for _, queued := range []bool{false, true} {
		for _, change := range []string{"grow", "shrink", "output failure", "cancel"} {
			t.Run(fmt.Sprintf("%s/queued=%t", change, queued), func(t *testing.T) {
				dir := t.TempDir()
				name := filepath.Join(dir, "wrangler-2026-12-02_18-35-08_388.log")
				next := filepath.Join(dir, "next")
				data := bytes.Repeat([]byte{0xab}, 2*archiveCopyBufferSize+37)
				requireNoError(t, os.WriteFile(name, data, 0600), "file: %v")
				requireNoError(t, os.WriteFile(next, []byte("intact"), 0600), "file: %v")
				plan, err := prepareArchivePaths(t.Context(), []string{name, next})
				requireNoError(t, err, "plan: %v")
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				const cut = archiveCopyBufferSize + 19
				sink := &archiveMutationSink{mutate: func() error {
					switch change {
					case "grow":
						return os.Truncate(name, int64(len(data)+11))
					case "shrink":
						return os.Truncate(name, cut)
					case "cancel":
						cancel()
						return nil
					default:
						return io.ErrClosedPipe
					}
				}}
				plan.diagnostics = &archiveDiagnostics{}
				err = packTestArchive(ctx, plan, sink, queued)
				if change == "output failure" || change == "cancel" {
					want := io.ErrClosedPipe
					if change == "cancel" {
						want = context.Canceled
					}
					if !errors.Is(err, want) {
						t.Fatalf("got %v, want %v", err, want)
					}
					return
				}
				requireNoError(t, err, "pack: %v")
				var warnings bytes.Buffer
				plan.report.print(&warnings)
				if change == "shrink" {
					clear(data[cut:])
					if plan.report.partial.count != 1 || !strings.Contains(warnings.String(), fmt.Sprintf("zero-filled %d", len(data)-cut)) {
						t.Fatalf("missing partial-file warning: %s", &warnings)
					}
				} else if plan.report.changed.count != 1 || plan.report.partial.count != 0 {
					t.Fatalf("expected a growth warning: %s", &warnings)
				}
				wantRead := len(data) + len("intact")
				if change == "shrink" {
					wantRead = cut + len("intact")
				}
				if got := plan.diagnostics.readBytes.Load(); got != int64(wantRead) || plan.diagnostics.entries.Load() != 2 {
					t.Fatalf("source bytes=%d, want %d without tar padding or zero-filled tail", got, wantRead)
				}
				tr := tar.NewReader(&sink.Buffer)
				assertTarFile(t, tr, filepath.Base(name), data)
				assertTarFile(t, tr, "next", []byte("intact"))
				if _, err := tr.Next(); err != io.EOF {
					t.Fatalf("end of tar: %v", err)
				}
			})
		}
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
		specs, err := prepareArchivePaths(t.Context(), operands)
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
