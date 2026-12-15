//go:build go1.25

package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// Model a shared uplink in virtual time. Scale down the bytes, but keep the
// time to write a production-size part and the actual CLI timeout policy.
func TestUploadSharedLink(t *testing.T) {
	const part = 8192
	for _, tc := range []struct {
		name                   string
		bps                    int64
		minWriters, maxWriters int
	}{
		{"mobile", 70_000_000, 2, 2},
		{"mobile-drop", 70_000_000, 2, 2},
		{"slow", 5_000_000, 1, 1},
		{"ultra-slow", 256_000, 1, 1},
		{"fast", 6_000_000_000, 16, 96},
	} {
		for _, archive := range []bool{false, true} {
			name := "file"
			if archive {
				name = "archive"
			}
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				size := 16*part - 1
				if tc.name == "fast" {
					size = 256*part - 1
				}
				payload := make([]byte, size)
				_, _ = rand.NewChaCha8([32]byte{42}).Read(payload)
				path := filepath.Join(t.TempDir(), "data.bin")
				requireNoError(t, os.WriteFile(path, payload, 0600), "write fixture: %v")
				args := []string{"--server", "http://127.0.0.1", path}
				if archive {
					args = append([]string{"-z"}, args...)
				}
				opts, _, err := parseFlags(args)
				requireNoError(t, err, "parse flags: %v")
				opts.chunkSize, opts.speedtest, opts.streamMemory = part, true, 4<<20
				synctest.Test(t, func(t *testing.T) {
					src, closeSource, err := openSource(path, opts)
					requireNoError(t, err, "open source: %v")
					defer closeSource()
					var mu sync.Mutex
					var active, peak, attempts int
					parts := make(map[int64][]byte)
					step := time.Duration(defaultChunkSize * 8 * int64(time.Second) / tc.bps / 32)
					client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
						defer r.Body.Close()
						start, end := receiptContentRange(r.Header.Get("Content-Range"))
						trace := httptrace.ContextClientTrace(r.Context())
						trace.WroteHeaders()
						mu.Lock()
						attempts++
						attempt := attempts
						active++
						peak = max(peak, active)
						mu.Unlock()
						stepTime := step
						if tc.name == "mobile-drop" && attempt > 3 {
							stepTime *= 14 // 70 to 5 Mbit/s after the first burst
							if attempt > 5 && r.Header.Get(headerUploadSlowLink) != "1" {
								t.Error("continued parallel writes after mobile link timed out")
							}
						}
						if tc.bps == 256_000 && r.Header.Get(headerUploadSlowLink) != "1" {
							t.Error("ultra-slow body did not request extra read time")
						}
						buf := make([]byte, end-start)
						for pos := 0; pos < len(buf); pos += part / 32 {
							mu.Lock()
							writers := active
							mu.Unlock()
							time.Sleep(stepTime * time.Duration(writers))
							if err := r.Context().Err(); err != nil {
								return nil, err
							}
							if _, err := io.ReadFull(r.Body, buf[pos:min(pos+part/32, len(buf))]); err != nil {
								return nil, err
							}
						}
						mu.Lock()
						active--
						if tc.name == "mobile-drop" && attempt == 3 {
							mu.Unlock()
							trace.WroteRequest(httptrace.WroteRequestInfo{})
							return &http.Response{StatusCode: http.StatusRequestTimeout, Header: http.Header{"Retry-After": {"1"}}, Body: http.NoBody}, nil
						}
						parts[start] = buf
						mu.Unlock()
						trace.WroteRequest(httptrace.WroteRequestInfo{})
						time.Sleep(2 * time.Second) // confirmation, not bandwidth
						const result = "speedtest://complete"
						return &http.Response{StatusCode: http.StatusOK, ContentLength: int64(len(result)), Body: io.NopCloser(strings.NewReader(result))}, nil
					})}
					u := &uploader{opts: opts, client: client, planMaxParallel: 192}
					_, err = u.upload(t.Context(), src)
					requireNoError(t, err, "upload: %v")
					var received []byte
					for range len(parts) {
						received = append(received, parts[int64(len(received))]...)
					}
					if archive {
						entry := readTarLZ4Entries(t, received)["data.bin"]
						if entry == nil {
							t.Fatal("archive missing data.bin")
						}
						received = entry.body
					}
					if !bytes.Equal(received, payload) {
						t.Fatal("payload changed in transit")
					}
					t.Logf("%d parts, %d retries, peak %d writers", len(parts), attempts-len(parts), peak)
					wantRetries := 0
					if tc.name == "mobile-drop" {
						wantRetries = 1
					}
					if attempts-len(parts) != wantRetries || peak < tc.minWriters || peak > tc.maxWriters {
						t.Errorf("want %d retransmissions and %d..%d writers", wantRetries, tc.minWriters, tc.maxWriters)
					}
				})
			})
		}
	}
}

func TestUploadStallAndExplicitDeadlines(t *testing.T) {
	for _, arg := range []string{"", "-t", "-F"} {
		t.Run(fmt.Sprintf("flag=%s", arg), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				args := []string{"file.bin"}
				if arg != "" {
					args = append([]string{arg, "30s"}, args...)
				}
				opts, _, err := parseFlags(args)
				requireNoError(t, err, "parse: %v")
				opts.chunkSize = 2
				target := mustParseURL(t, "https://node.example/part")
				src := &sourceFile{uploadURL: target.String(), uploadURLParsed: target, readerAt: strings.NewReader("ab"), size: 2, knownSize: true}
				u := &uploader{opts: opts, client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					defer r.Body.Close()
					time.Sleep(20 * time.Second)
					_, _ = io.CopyN(io.Discard, r.Body, 1)
					<-r.Context().Done()
					return nil, r.Context().Err()
				})}}
				u.configureUploadBodies(src)
				start := time.Now()
				_, _, err = u.uploadChunkOnce(context.Background(), src, 0, arg == "-F", 0)
				want := 30 * time.Second
				if arg == "" {
					want = 20*time.Second + defaultChunkTimeout
				}
				if elapsed := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || elapsed != want {
					t.Fatalf("stalled body ended after %s with %v, want timeout at %s", elapsed, err, want)
				}
			})
		})
	}
}
