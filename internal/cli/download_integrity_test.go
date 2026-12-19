package cli

import (
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

func TestDownloadFileRejectsInvalidCompletion(t *testing.T) {
	for _, fault := range []string{"extra", "duplicate-range", "encoded", "stale-tag", "duplicate-tag", "lost-part", "replaced-part", "oversized-part"} {
		t.Run(fault, func(t *testing.T) {
			if runtime.GOOS == "windows" && (fault == "lost-part" || fault == "replaced-part") {
				t.Skip("requires unlinking an open file")
			}
			path := filepath.Join(t.TempDir(), "out")
			part := path + ".idoud.part"
			requireNoError(t, os.WriteFile(path, []byte("previous"), 0600), "seed destination")
			r := protocol.DownloadRange{End: 3, Size: 4}
			plan := protocol.DownloadPlan{FileID: "AbC123", FileName: "out", Size: 4, ETag: `"current"`,
				Mirrors: []protocol.DownloadMirror{{URL: "https://mirror.example/data", SupportsRange: true}},
				Ranges:  []protocol.DownloadRange{r}}
			client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				h := http.Header{"Content-Range": {"bytes 0-3/4"}}
				body := "data"
				var err error
				switch fault {
				case "extra":
					body = "Xdata"
				case "duplicate-range":
					h.Add("Content-Range", "bytes 4-7/8")
				case "encoded":
					h.Set("Content-Encoding", "gzip")
				case "stale-tag":
					h.Set("ETag", `"previous"`)
				case "duplicate-tag":
					h.Add("ETag", plan.ETag)
					h.Add("ETag", `"previous"`)
				case "lost-part":
					err = os.Remove(part)
				case "replaced-part":
					if err = os.Rename(part, part+".old"); err == nil {
						err = os.WriteFile(part, []byte("swap"), 0600)
					}
				case "oversized-part":
					err = os.Truncate(part, 5)
				}
				if err != nil {
					t.Errorf("arrange fault: %v", err)
					return nil, err
				}
				return &http.Response{StatusCode: 206, Header: h, ContentLength: -1, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}
			d := downloader{opts: options{parallel: 1, requestTimeout: time.Second}, client: client}
			if err := d.downloadPlanToFile(t.Context(), plan, &downloadDestination{path: path}); err == nil {
				t.Fatal("accepted invalid transfer")
			}
			got, err := os.ReadFile(path)
			requireNoError(t, err, "read old destination")
			if string(got) != "previous" {
				t.Fatalf("destination changed to %q", got)
			}
			if fault == "extra" || fault == "duplicate-range" || fault == "encoded" || strings.HasSuffix(fault, "-tag") {
				if loadDownloadResumeState(part + ".json").Completed[downloadRangeKey(r)] {
					t.Fatal("bad response was marked complete")
				}
			}
		})
	}
}

func TestDownloadResumeMissingETagOnOneSide(t *testing.T) {
	for _, tags := range [][2]string{{`"old"`, ""}, {"", `"new"`}} {
		path := filepath.Join(t.TempDir(), "out")
		part := path + ".idoud.part"
		requireNoError(t, os.WriteFile(part, []byte("old!"), 0600), "seed part")
		state := downloadResumeState{Version: 1, Size: 4, FileID: "AbC123", ETag: tags[0],
			Completed: map[string]bool{"0-3": true}, Digests: map[string]string{"0-3": downloadTestRangeDigest([]byte("old!"))}}
		requireNoError(t, saveDownloadResumeState(part+".json", state), "seed checkpoint")
		plan := protocol.DownloadPlan{FileID: state.FileID, FileName: "out", ETag: tags[1], Size: 4,
			Mirrors: []protocol.DownloadMirror{{URL: "https://mirror.example/data", SupportsRange: true}},
			Ranges:  []protocol.DownloadRange{{End: 3, Size: 4}}}
		client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 206, ContentLength: 4, Body: io.NopCloser(strings.NewReader("new!"))}, nil
		})}
		d := downloader{opts: options{parallel: 1, requestTimeout: time.Second}, client: client}
		requireNoError(t, d.downloadPlanToFile(t.Context(), plan, &downloadDestination{path: path}), "download")
		got, err := os.ReadFile(path)
		requireNoError(t, err, "read destination")
		if string(got) != "new!" {
			t.Fatalf("tags %q: published %q from old checkpoint", tags, got)
		}
	}
}

type fullDownloadDisk struct{}

func (fullDownloadDisk) WriteAt([]byte, int64) (int, error) {
	return 0, &os.PathError{Op: "write", Path: "test.part", Err: syscall.ENOSPC}
}

func TestDownloadFullDiskStopsRetries(t *testing.T) {
	var attempts atomic.Int32
	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		attempts.Add(1)
		return &http.Response{StatusCode: 206, ContentLength: 4, Body: io.NopCloser(strings.NewReader("data"))}, nil
	})}
	d := downloader{opts: options{parallel: 1, retries: 1, requestTimeout: time.Second}, client: client}
	r := protocol.DownloadRange{End: 3, Size: 4, MirrorIndexes: []int{0, 1}}
	plan := protocol.DownloadPlan{Size: 4, Ranges: []protocol.DownloadRange{r}, Mirrors: []protocol.DownloadMirror{
		{URL: "https://first.example/data", SupportsRange: true},
		{URL: "https://second.example/data", SupportsRange: true},
	}}
	_, err := d.downloadRangeWithRetry(t.Context(), fullDownloadDisk{}, plan, r, nil)
	if !errors.Is(err, syscall.ENOSPC) || !permanentDownloadError(err) || attempts.Load() != 1 {
		t.Fatalf("disk full: attempts=%d, err=%v", attempts.Load(), err)
	}
}

func TestDownloadDestinationConflict(t *testing.T) {
	for _, change := range []string{"create", "remove", "replace", "edit"} {
		t.Run(change, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "file")
			if change != "create" {
				requireNoError(t, os.WriteFile(path, []byte("old"), 0600), "seed file")
			}
			var gets atomic.Int32
			client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				gets.Add(1)
				if change == "remove" || change == "replace" {
					if err := os.Rename(path, path+".old"); err != nil {
						return nil, err
					}
				}
				if change != "remove" {
					if err := os.WriteFile(path, []byte("local edit"), 0600); err != nil {
						return nil, err
					}
				}
				return &http.Response{StatusCode: 206, ContentLength: 4, Body: io.NopCloser(strings.NewReader("data"))}, nil
			})}
			d := downloader{opts: options{parallel: 1, requestTimeout: time.Second}, client: client}
			plan := protocol.DownloadPlan{FileID: "AbC123", FileName: "file", Size: 4,
				Mirrors: []protocol.DownloadMirror{{URL: "https://mirror.example/data", SupportsRange: true}},
				Ranges:  []protocol.DownloadRange{{End: 3, Size: 4}}}
			dst := &downloadDestination{path: path}
			// A refreshed plan must not silently adopt the edit as its baseline.
			for range 2 {
				if err := d.downloadPlanToFile(t.Context(), plan, dst); err == nil || !permanentDownloadError(err) {
					t.Fatalf("expected a permanent destination conflict, got %v", err)
				}
			}
			got, err := os.ReadFile(path)
			if change == "remove" && !os.IsNotExist(err) || change != "remove" && string(got) != "local edit" {
				t.Fatalf("lost edit: %q, %v", got, err)
			}
			requireNoError(t, d.downloadPlanToFile(t.Context(), plan, &downloadDestination{path: path}), "explicit restart")
			got, err = os.ReadFile(path)
			if err != nil || string(got) != "data" || gets.Load() != 1 {
				t.Fatalf("restart: %q, %v, requests=%d", got, err, gets.Load())
			}
		})
	}
}

func TestDownloadReservedDestination(t *testing.T) {
	for _, name := range []string{"a.idoud.part", "a.idoud.part.json", "a.idoud.lock"} {
		path := filepath.Join(t.TempDir(), name)
		requireNoError(t, os.WriteFile(path, []byte("busy"), 0600), "seed sidecar")
		err := (&downloader{}).downloadPlanToFile(t.Context(), protocol.DownloadPlan{}, &downloadDestination{path: path})
		got, readErr := os.ReadFile(path)
		if err == nil || readErr != nil || string(got) != "busy" {
			t.Fatalf("overwrote %s: %q, %v, %v", name, got, err, readErr)
		}
	}
	dir := t.TempDir()
	if path, err := resolveDownloadOutputPath(dir, "..", "AbC123"); err != nil || path != filepath.Join(dir, "AbC123") {
		t.Fatalf("unsafe output path: %q, %v", path, err)
	}
}

func TestDownloadPrivateResume(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux permissions and link count")
	}
	path := filepath.Join(t.TempDir(), "out")
	part := path + ".idoud.part"
	requireNoError(t, os.WriteFile(path, []byte("old"), 0600), "seed destination")
	requireNoError(t, os.WriteFile(part, []byte("data"), 0600), "seed part")
	requireNoError(t, os.Chmod(part, 0644), "legacy part mode")
	requireNoError(t, os.Link(part, path+".other"), "another hard link")
	state := downloadResumeState{Version: 1, FileID: "AbC123", Size: 4,
		Completed: map[string]bool{"0-3": true}, Digests: map[string]string{"0-3": downloadTestRangeDigest([]byte("data"))}}
	requireNoError(t, saveDownloadResumeState(part+".json", state), "seed checkpoint")
	plan := protocol.DownloadPlan{FileID: state.FileID, Size: 4, Ranges: []protocol.DownloadRange{{End: 3, Size: 4}}}
	d := downloader{}
	if err := d.downloadPlanToFile(t.Context(), plan, &downloadDestination{path: path}); err == nil {
		t.Fatal("resumed a shared inode")
	}
	if info, err := os.Stat(part); err != nil || info.Mode().Perm() != 0644 {
		t.Fatalf("changed shared file: %v, %v", info, err)
	}
	requireNoError(t, os.Remove(path+".other"), "unlink")
	requireNoError(t, d.downloadPlanToFile(t.Context(), plan, &downloadDestination{path: path}), "resume")
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("private file became public: %v, %v", info, err)
	}
}
