//go:build go1.25

package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"
)

func edgeStreamUploader(t *testing.T, input io.Reader, size int64, transport roundTripFunc) (*uploader, *sourceFile) {
	t.Helper()
	target := mustParseURL(t, "https://node.example/part")
	src := &sourceFile{stream: input, size: size, knownSize: size >= 0, uploadURL: target.String(), uploadURLParsed: target}
	u := &uploader{opts: options{chunkSize: 4, parallel: 2, streamMemory: 8, speedtest: true}, client: &http.Client{Transport: transport}}
	u.configureUploadBodies(src)
	return u, src
}

func TestStreamProducerErrorIsNotEOF(t *testing.T) {
	broken := errors.New("archive producer failed")
	for _, tc := range []struct {
		name, data string
		size       int64
		err        error
	}{
		{"partial", "ab", -1, io.ErrUnexpectedEOF},
		{"wrapped", "abcdx", -1, fmt.Errorf("file shrank: %w", io.ErrUnexpectedEOF)},
		{"boundary", "abcd", -1, broken},
		{"lookahead-byte", "abcdefghi", -1, broken},
		{"declared", "abcd", 4, broken},
		{"short-declared", "ab", 4, io.EOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Return the source error in the SAME Read as the last bytes.
			input := iotest.DataErrReader(io.MultiReader(strings.NewReader(tc.data), iotest.ErrReader(tc.err)))
			var finalized atomic.Bool
			u, src := edgeStreamUploader(t, input, tc.size, func(r *http.Request) (*http.Response, error) {
				defer r.Body.Close()
				if r.Header.Get(headerUploadFinalChunk) == "1" {
					finalized.Store(true)
				}
				return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
			})
			var link string
			var err error
			if src.knownSize {
				link, err = u.uploadKnownSizeStreamChunked(t.Context(), src)
			} else {
				link, err = u.uploadUnknownSizeStreamChunked(t.Context(), src)
			}
			want := tc.err
			if want == io.EOF {
				want = io.ErrUnexpectedEOF
			}
			if !errors.Is(err, want) || link != "" || finalized.Load() {
				t.Fatalf("got link=%q, final=%t, err=%v; want source error %v and no final PUT", link, finalized.Load(), err, want)
			}
		})
	}
}

func TestStreamFragmentedEOFWithTwoBuffers(t *testing.T) {
	for _, size := range []int{0, 1, 3, 4, 5, 7, 8, 9, 33} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			data := "0123456789abcdefghijklmnopqrstuvwxyz"[:size]
			for _, input := range []io.Reader{iotest.OneByteReader(strings.NewReader(data)), iotest.DataErrReader(strings.NewReader(data))} {
				pool := newStreamBufferPool(4, 2, 2)
				out := make(chan stdinScatterResult)
				go new(uploader).scatterReadStdin(t.Context(), input, 4, pool, out)
				var got strings.Builder
				var final bool
				for res := range out {
					if final || res.err != nil || res.eof != (size == 0) || res.chunk.start != int64(got.Len()) {
						t.Errorf("unexpected chunk at %d: %+v", got.Len(), res)
					}
					final = res.final
					got.Write(res.chunk.buf[:res.chunk.size])
					pool.release(res.chunk.buf)
				}
				if !final || got.String() != data {
					t.Fatalf("final=%t data=%q, want %q", final, got.String(), data)
				}
			}
		})
	}
}

func TestStreamTwoBuffersDoNotWaitForConfirmationAtBoundary(t *testing.T) {
	for _, tail := range []string{"", "i", "ijkl"} {
		t.Run("tail="+tail, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pool := newStreamBufferPool(4, 2, 2)
				out := make(chan stdinScatterResult, 3)
				input := iotest.DataErrReader(strings.NewReader("abcdefgh" + tail))
				go new(uploader).scatterReadStdin(t.Context(), input, 4, pool, out)
				synctest.Wait()
				if len(out) != 2 {
					t.Fatalf("%d parts before the first confirmation, want two", len(out))
				}
				var got strings.Builder
				final := false
				for res := range out {
					if res.err != nil || final {
						t.Fatalf("unexpected part: %+v", res)
					}
					got.Write(res.chunk.buf[:res.chunk.size])
					final = res.final
					pool.release(res.chunk.buf)
				}
				if !final || got.String() != "abcdefgh"+tail {
					t.Fatalf("final=%t data=%q", final, got.String())
				}
			})
		})
	}
}

func TestStreamSlowProducerCanWaitForFirstPUT(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, w := io.Pipe()
		defer w.Close()
		seen := make(chan string, 2)
		u, src := edgeStreamUploader(t, r, -1, func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			body, err := io.ReadAll(req.Body)
			seen <- string(body) + ":" + req.Header.Get(headerUploadFinalChunk)
			const result = "speedtest://complete"
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(result)), ContentLength: int64(len(result))}, err
		})
		done := make(chan error, 1)
		go func() {
			_, err := u.uploadUnknownSizeStreamChunked(t.Context(), src)
			done <- err
		}()
		_, err := io.WriteString(w, "abcde")
		requireNoError(t, err, "producer: %v")
		synctest.Wait()
		select {
		case chunk := <-seen:
			if chunk != "abcd:" {
				t.Errorf("wrong first PUT: %q", chunk)
			}
		default:
			t.Error("first PUT blocked on the rest of the second chunk")
		}
		w.Close()
		requireNoError(t, <-done, "upload: %v")
		if chunk := <-seen; chunk != "e:1" {
			t.Fatalf("wrong final PUT: %q", chunk)
		}
	})
}

func TestStreamCancelBlockedPipe(t *testing.T) {
	for _, size := range []int64{-1, 8} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, w := io.Pipe()
				defer w.Close()
				u, src := edgeStreamUploader(t, r, size, nil)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() {
					if src.knownSize {
						_, err := u.uploadKnownSizeStreamChunked(ctx, src)
						done <- err
					} else {
						_, err := u.uploadUnknownSizeStreamChunked(ctx, src)
						done <- err
					}
				}()
				_, err := io.WriteString(w, "a")
				requireNoError(t, err, "producer: %v")
				cancel()
				synctest.Wait()
				select {
				case err := <-done:
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("lost cancellation: %v", err)
					}
				default:
					t.Error("upload still waiting for the producer after cancellation")
				}
			})
		})
	}
}

func TestStreamEarlyResponseCannotReadReusedBuffer(t *testing.T) {
	var late io.ReadCloser
	u, src := edgeStreamUploader(t, strings.NewReader(""), -1, func(r *http.Request) (*http.Response, error) {
		late = r.Body // RoundTripper may close the body asynchronously.
		_, err := io.CopyN(io.Discard, late, 1)
		return &http.Response{StatusCode: 503, Body: http.NoBody}, err
	})
	buf := []byte("abcd")
	_, status, err := u.uploadPreparedChunkUnknownOnce(t.Context(), src, preparedChunk{buf: buf, size: 4}, false, 0)
	if status != 503 || err == nil {
		t.Fatalf("expected early rejection; status=%d err=%v", status, err)
	}
	defer late.Close()
	copy(buf, "WXYZ")
	if data, _ := io.ReadAll(late); len(data) != 0 {
		t.Fatalf("previous PUT read bytes from next chunk: %q", data)
	}
}

func TestStreamHedgeStopsBeforeBufferReuse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := &uploader{opts: options{hedgeDelay: time.Second}}
		var attempts atomic.Int32
		stopped := make(chan struct{})
		result, _, err := u.doChunkAttempt(t.Context(), 0, false, 0, func(ctx context.Context, _ int) (string, int, error) {
			if attempts.Add(1) == 1 {
				<-ctx.Done()
				time.Sleep(time.Millisecond) // transport cleanup still owns the body
				close(stopped)
				return "", 0, ctx.Err()
			}
			return "winner", 200, nil
		})
		if err != nil || result != "winner" {
			t.Fatalf("lost successful attempt: %q %v", result, err)
		}
		select {
		case <-stopped:
		default:
			t.Error("caller can reuse the buffer while the losing request still reads it")
		}
	})
}

func TestStreamRetryAfterEarlyHTTP2Rejection(t *testing.T) {
	data := bytes.Repeat([]byte("123456789abcdefg"), 128<<10)
	var requests atomic.Int32
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("unexpected protocol: %s", r.Proto)
		}
		if requests.Add(1) == 1 {
			// Reject before the client can write a full flow-control window.
			_, err := io.CopyN(io.Discard, r.Body, 1)
			if err != nil {
				t.Error(err)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if r.Header.Get("X-Upload-Fallback") != "1" {
			t.Error("expected the fallback to replay the rejected part")
		}
		got, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(got, data) {
			t.Errorf("retry didn't replay the whole chunk: %d bytes, %v", len(got), err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	s.EnableHTTP2 = true
	s.StartTLS()
	defer s.Close()
	target := mustParseURL(t, s.URL+"/part")
	src := &sourceFile{stream: bytes.NewReader(data), uploadURL: target.String(), uploadURLParsed: target}
	// An unqualified 503 takes the primary out of service. Serve the
	// fallback on the same local listener, with the same TLS certificate.
	opts := options{serverBase: mustParseURL(t, s.URL), chunkSize: int64(len(data)), parallel: 1, retries: 1, speedtest: true}
	ui := newTransferUI(transferUIConfig{enabled: true, kind: "upload", source: "stdin", total: int64(len(data))})
	u := &uploader{opts: opts, client: s.Client(), ui: ui}
	u.configureUploadBodies(src)
	ui.setPhase(transferPhaseTransferring)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := u.uploadPreparedChunkWithRetry(ctx, src, preparedChunk{buf: data, size: len(data)}, false, newURLCapture(src))
	requireNoError(t, err, "retry: %v")
	if requests.Load() != 2 {
		t.Fatalf("expected a rejection and one replay, got %d requests", requests.Load())
	}
	progress := ui.snapshot(time.Now(), 0)
	if progress.bodySentBytes != int64(len(data)) || progress.transferred != progress.bodySentBytes ||
		progress.bodyReadBytes <= progress.bodySentBytes || progress.retries != 1 || progress.activity.requests != 0 {
		t.Fatalf("replay traffic leaked into unique progress: %+v", progress)
	}
}

type stalledStreamReader struct{}

func (stalledStreamReader) Read([]byte) (int, error) { return 0, nil }

func TestStreamNoProgress(t *testing.T) {
	u, src := edgeStreamUploader(t, stalledStreamReader{}, -1, nil)
	if link, err := u.uploadUnknownSizeStreamChunked(t.Context(), src); !errors.Is(err, io.ErrNoProgress) || link != "" {
		t.Fatalf("stalled source returned %q, %v", link, err)
	}
}
