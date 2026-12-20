package cli

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestUploadInputChanged(t *testing.T) {
	for _, fault := range []string{"during-prepare", "empty", "single-ready", "multipart", "retry", "redirected", "declared"} {
		t.Run(fault, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "file.bin")
			size := 8
			switch fault {
			case "empty":
				size = 0
			case "multipart", "declared":
				size = 3072
			}
			requireNoError(t, os.WriteFile(path, make([]byte, size), 0600), "seed file")
			h := &readyProofHarness{header: "AbC123:8", bodyURL: readyProofTestURL}
			if fault == "retry" {
				h.putStatus = 503
			}
			u := newReadyProofTestUploader(t, h)
			u.opts.parallel = 1
			var src *sourceFile
			var cleanup func()
			var err error
			if fault == "redirected" || fault == "declared" {
				f, openErr := os.Open(path)
				requireNoError(t, openErr, "open stdin")
				defer f.Close()
				if fault == "declared" {
					u.opts.stdinSize = int64(size)
				}
				src, cleanup, err = openStdinSource(t.Context(), f, u.opts)
			} else {
				src, cleanup, err = openSource(t.Context(), path, u.opts)
			}
			requireNoError(t, err, "open input")
			defer cleanup()
			transport := u.client.Transport
			var change sync.Once
			u.client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodPut && req.Body != nil {
					if _, err := io.Copy(io.Discard, req.Body); err != nil {
						return nil, err
					}
				}
				if fault == "during-prepare" || req.Method == http.MethodPut {
					change.Do(func() {
						if err := os.Truncate(path, int64(size+1)); err != nil {
							t.Error(err)
						}
					})
				}
				return transport.RoundTrip(req)
			})
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			link, err := u.upload(ctx, src)
			puts, finalizes := h.counts()
			if !errors.Is(err, errUploadInputChanged) || link != "" || finalizes != 0 {
				t.Fatalf("link=%q err=%v PUTs=%d finalizes=%d", link, err, puts, finalizes)
			}
			if fault == "during-prepare" && puts != 0 || (fault == "retry" || fault == "declared") && puts != 1 {
				t.Fatalf("continued sending changed file: %d PUTs", puts)
			}
		})
	}
}

func TestUploadInputReplacedPreservingMtime(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux upload resume identity")
	}
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	opts := options{serverBase: mustParseURL(t, "https://server.example")}
	path := filepath.Join(t.TempDir(), "file.bin")
	requireNoError(t, os.WriteFile(path, []byte("old"), 0600), "seed")
	first, cleanup, err := openSource(t.Context(), path, opts)
	requireNoError(t, err, "open original")
	defer cleanup()
	_, err = configureUploadResume(t.Context(), &opts, first)
	requireNoError(t, err, "first token")
	oldKey := opts.uploadKey
	stamp := first.input.initial.ModTime()
	requireNoError(t, os.WriteFile(path+".new", []byte("new"), 0600), "replacement")
	requireNoError(t, os.Chtimes(path+".new", stamp, stamp), "restore mtime")
	requireNoError(t, os.Rename(path+".new", path), "replace")
	if !errors.Is(first.checkInputPath(), errUploadInputChanged) {
		t.Fatal("accepted replacement")
	}
	second, cleanup, err := openSource(t.Context(), path, opts)
	requireNoError(t, err, "open replacement")
	defer cleanup()
	_, err = configureUploadResume(t.Context(), &opts, second)
	requireNoError(t, err, "second token")
	if opts.uploadKey == oldKey {
		t.Fatal("replacement would reuse previous chunks")
	}
}
