package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestRedirectedStdinRespectsPosition(t *testing.T) {
	const skipped = "header not for upload\n"
	const tail = "\x89PNG\r\n\x1a\nimage data"
	path := filepath.Join(t.TempDir(), "input")
	requireNoError(t, os.WriteFile(path, []byte(skipped+tail), 0600), "fixture: %v")
	for _, tc := range []struct {
		name   string
		offset int64
		size   int64
		want   string
	}{
		{"remaining", int64(len(skipped)), 0, tail},
		{"declared", int64(len(skipped)), 8, tail[:8]},
		{"at-eof", int64(len(skipped + tail)), 0, ""},
		{"past-eof", int64(len(skipped + tail)) + 11, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, err := os.Open(path)
			requireNoError(t, err, "open: %v")
			defer f.Close()
			_, err = f.Seek(tc.offset, io.SeekStart)
			requireNoError(t, err, "seek: %v")
			opts := options{stdin: true, stdinSize: tc.size, serverBase: mustParseURL(t, "https://node.example")}
			src, cleanup, err := openStdinSource(t.Context(), f, opts)
			requireNoError(t, err, "source: %v")
			defer cleanup()
			if !src.knownSize || src.size != int64(len(tc.want)) {
				t.Fatalf("expected %d remaining bytes, got %d", len(tc.want), src.size)
			}
			if tc.want != "" && src.uploadName != "stdin.png" {
				t.Fatalf("detected type of skipped header: %q", src.uploadName)
			}
			var input io.Reader = src.stream
			if src.readerAt != nil {
				input = io.NewSectionReader(src.readerAt, 0, src.size)
			}
			got, err := io.ReadAll(io.LimitReader(input, src.size))
			requireNoError(t, err, "read: %v")
			if string(got) != tc.want {
				t.Fatalf("uploaded %q, want %q", got, tc.want)
			}
		})
	}
}

func TestStdinSizeCannotBecomeUnbounded(t *testing.T) {
	for _, size := range []string{"0.1B", "9223372036854775808", "8.388608e6TiB"} {
		if _, _, err := parseFlags([]string{"--stdin", "--stdin-size", size}); err == nil {
			t.Fatalf("accepted invalid byte count %s", size)
		}
	}
}

func TestStdinInterruptDuringDetection(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("inherited Linux pipe")
	}
	r, w, err := os.Pipe()
	requireNoError(t, err, "pipe: %v")
	defer r.Close()
	defer w.Close()
	// Use a blocking file descriptor, as in a pipe inherited from the shell.
	_ = r.Fd()
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	opts := options{serverBase: mustParseURL(t, "https://node.example")}
	done := make(chan error, 1)
	go func() {
		_, _, err := openStdinSource(ctx, r, opts)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("detection returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("detection waited for the producer to close stdin")
	}
	// A caller that owns stdin must still be able to read it after cancel.
	_, err = w.Write([]byte("next"))
	requireNoError(t, err, "write after cancellation: %v")
	buf := make([]byte, 4)
	_, err = io.ReadFull(r, buf)
	requireNoError(t, err, "read after cancellation: %v")
	if !bytes.Equal(buf, []byte("next")) {
		t.Fatalf("lost bytes after cancellation: %q", buf)
	}
}
