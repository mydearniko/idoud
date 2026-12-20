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
		{"1Mbps", 1_000_000, 1, 1},
		{"10Mbps", 10_000_000, 1, 1},
		{"50Mbps", 50_000_000, 1, 4},
		{"100Mbps", 100_000_000, 2, 4},
		{"300Mbps", 300_000_000, 2, 16},
		{"1Gbps", 1_000_000_000, 4, 32},
		{"2.5Gbps", 2_500_000_000, 4, 64},
		{"5Gbps", 5_000_000_000, 8, 96},
		{"mobile", 70_000_000, 2, 2},
		{"mobile-drop", 70_000_000, 2, 2},
		{"slow", 5_000_000, 1, 1},
		{"ultra-slow", 256_000, 1, 1},
		{"fast", 6_000_000_000, 16, 96},
		{"fast-eight-writers", 6_000_000_000, 8, 8},
		{"160kbps", 160_000, 1, 1},
		{"mobile-recovery", 1_000_000_000, 4, 32},
		{"fast-recovery", 6_000_000_000, 16, 96},
		{"radio-pause", 10_000_000, 1, 1},
		{"slow-ack", 40_000_000, 1, 1},
		{"jitter", 1_000_000_000, 4, 32},
		{"fast-two-writers", 6_000_000_000, 2, 2},
		{"10Gbps", 10_000_000_000, 16, 96},
		{"low-memory", 6_000_000_000, 1, 8},
	} {
		for _, archive := range []bool{false, true} {
			if tc.name == "low-memory" && !archive {
				continue // seekable files don't need to retain chunk buffers
			}
			name := "file"
			if archive {
				name = "archive"
			}
			t.Run(tc.name+"/"+name, func(t *testing.T) {
				size := 16*part - 1
				if tc.bps >= 1_000_000_000 {
					size = 256*part - 1
				}
				if tc.name == "fast-recovery" {
					size = 192*part - 1
				}
				if tc.name == "low-memory" {
					size -= part / 2 // leave space for framing in the last slot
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
				if tc.name == "low-memory" {
					opts.streamMemory = 9 * part // eight requests plus EOF lookahead
				}
				synctest.Test(t, func(t *testing.T) {
					src, closeSource, err := openSource(t.Context(), path, opts)
					requireNoError(t, err, "open source: %v")
					defer closeSource()
					var mu sync.Mutex
					var active, peak, attempts int
					var pending, peakPending int
					parts := make(map[int64][]byte)
					// Serialize each slice on one wire. Multiplying sleeps by a
					// snapshot of active writers lets short bursts exceed capacity.
					wire := make(chan struct{}, 1)
					var first, last time.Time
					var busy, useful, outage time.Duration
					client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
						defer r.Body.Close()
						start, end := receiptContentRange(r.Header.Get("Content-Range"))
						trace := httptrace.ContextClientTrace(r.Context())
						trace.WroteHeaders()
						mu.Lock()
						attempts++
						attempt := attempts
						active++
						pending++
						peakPending = max(peakPending, pending)
						if first.IsZero() {
							first = time.Now()
						}
						peak = max(peak, active)
						mu.Unlock()
						defer func() {
							mu.Lock()
							pending--
							mu.Unlock()
						}()
						rate := tc.bps
						if tc.name == "mobile-recovery" && attempt <= 4 {
							rate = 5_000_000
						}
						if tc.name == "mobile-drop" && attempt > 3 {
							rate = 5_000_000
							if attempt > 5 && r.Header.Get(headerUploadSlowLink) != "1" {
								t.Error("continued parallel writes after mobile link timed out")
							}
						}
						if tc.bps <= 256_000 && r.Header.Get(headerUploadSlowLink) != "1" {
							t.Error("ultra-slow body did not request extra read time")
						}
						var written time.Duration
						buf := make([]byte, end-start)
						// Even at 160 kbps there must be progress within the server's
						// 15-second idle deadline. Divide before multiplying by n.
						const slice = part / 64
						for pos := 0; pos < len(buf); pos += slice {
							n := min(slice, len(buf)-pos)
							d := time.Duration(defaultChunkSize * 8 * int64(time.Second) / rate / part * int64(n))
							wire <- struct{}{}
							if tc.name == "fast-recovery" && attempt == 32 && pos == part/2 {
								outage = 5 * time.Second
								time.Sleep(outage)
							}
							if tc.name == "radio-pause" && attempt == 4 && pos == part/2 {
								outage = 12 * time.Second
								time.Sleep(outage)
							}
							time.Sleep(d)
							busy += d
							written += d
							last = time.Now()
							<-wire
							if err := r.Context().Err(); err != nil {
								return nil, err
							}
							if _, err := io.ReadFull(r.Body, buf[pos:pos+n]); err != nil {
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
						useful += written
						mu.Unlock()
						trace.WroteRequest(httptrace.WroteRequestInfo{})
						ack := 2 * time.Second
						switch tc.name {
						case "slow-ack":
							ack = 14 * time.Second
						case "jitter":
							ack = time.Duration(1+attempt%8) * time.Second
						case "10Gbps":
							ack = time.Second
						}
						time.Sleep(ack) // confirmation, not bandwidth
						const result = "speedtest://complete"
						return &http.Response{StatusCode: http.StatusOK, ContentLength: int64(len(result)), Body: io.NopCloser(strings.NewReader(result))}, nil
					})}
					u := &uploader{opts: opts, client: client, planMaxParallel: 192}
					if tc.name == "fast-eight-writers" || tc.name == "fast-two-writers" {
						u.chunkBodyLanes = make(chan int, tc.maxWriters)
						for lane := range tc.maxWriters {
							u.chunkBodyLanes <- lane
						}
					}
					_, err = u.upload(t.Context(), src)
					requireNoError(t, err, "upload: %v")
					if u.bodyWindow.pending != 0 {
						t.Errorf("%d stale confirmations after upload", u.bodyWindow.pending)
					}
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
					// Use wire time, not bytes: a retry at 5 Mbps is much more
					// expensive than one at 70 Mbps. Exclude only the radio outage.
					span := last.Sub(first) - outage
					utilization := float64(busy) / float64(span)
					efficiency := float64(useful) / float64(span)
					if useful > busy || utilization > 1 {
						t.Fatal("inconsistent wire accounting")
					}
					if tc.name == "low-memory" {
						// Eight slots each hold a full part through its confirmation.
						// At EOF the ninth lookahead buffer can also be dispatched.
						if peakPending > 9 {
							t.Fatalf("%d requests exceeded stream memory budget", peakPending)
						}
						ideal := time.Duration(len(parts)-1) * (2*time.Second + time.Duration(defaultChunkSize*8*int64(time.Second)/tc.bps))
						efficiency = float64(ideal) / float64(8*time.Since(first))
					}
					t.Logf("%d parts, %d retries, peak %d writers / %d requests, %.2f%% wire utilization, %.2f%% of useful capacity, %s until confirmed", len(parts), attempts-len(parts), peak, peakPending, 100*utilization, 100*efficiency, time.Since(first))
					if efficiency < 0.97 || efficiency > 1.001 {
						t.Errorf("unexpected efficiency %.3f", efficiency)
					}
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

func TestUploadBodyWindowDelayedResponsesAfterBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		u := &uploader{opts: options{parallel: 192, chunkSize: 1024, streamMemory: 1 << 20}}
		u.configureUploadBodies(&sourceFile{stream: strings.NewReader("")})
		u.streamAdaptive = newAdaptiveStreamController(u, 192, 1024)
		write := func() *uploadBodyLease {
			l, err := u.acquireUploadBody(t.Context(), 0)
			requireNoError(t, err, "acquire writer: %v")
			l.finishWrite(2 * time.Second)
			return l
		}
		old := []*uploadBodyLease{write(), write(), write(), write()}
		if u.streamRequestLimit(192) <= len(old) {
			t.Fatal("reader stalled on storage with a free writer")
		}
		u.bodyWindow.failed(http.StatusTooManyRequests)
		time.Sleep(3 * time.Second)
		current := write()
		for _, l := range old {
			l.releaseRequest()
		}
		if u.bodyWindow.pending != 1 || u.streamRequestLimit(192) > 4 {
			t.Fatal("old responses modified the new confirmation window")
		}
		current.releaseRequest()
		current.releaseRequest()
		if u.bodyWindow.pending != 0 {
			t.Fatal("duplicate cleanup corrupted the confirmation window")
		}
	})
}

func TestUploadSlowBodyHardDeadline(t *testing.T) {
	// At 64 kbps a full part takes over 20 minutes. Progress must not
	// extend the request indefinitely beyond the server's 10-minute cap.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel, idle := transferRequestContext(t.Context(), defaultChunkTimeout, 10*time.Minute)
		defer cancel()
		start := time.Now()
		for ctx.Err() == nil && time.Since(start) < 20*time.Minute {
			select {
			case <-time.After(55 * time.Second):
				idle.touch()
			case <-ctx.Done():
			}
		}
		if ctx.Err() != context.DeadlineExceeded || time.Since(start) != 10*time.Minute+defaultChunkTimeout {
			t.Fatalf("slow body stopped after %s with %v", time.Since(start), ctx.Err())
		}
	})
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
