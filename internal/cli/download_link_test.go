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
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

// Model the wire time of a 10 MiB part, with a much smaller test payload.
// A blocked Read only wakes when the request (not the whole transfer) ends.
type pacedDownload struct {
	ctx     context.Context
	data    []byte
	step    time.Duration
	stallAt int
	wire    chan struct{}
	pause   time.Duration
}

func (b *pacedDownload) Read(p []byte) (int, error) {
	if len(b.data) == b.stallAt {
		if b.pause > 0 {
			select {
			case <-time.After(b.pause):
				b.stallAt = -1
				return b.Read(p)
			case <-b.ctx.Done():
				return 0, b.ctx.Err()
			}
		}
		<-b.ctx.Done()
		return 0, b.ctx.Err()
	}
	if len(b.data) == 0 {
		return 0, io.EOF
	}
	if b.wire != nil {
		select {
		case b.wire <- struct{}{}:
			defer func() { <-b.wire }()
		case <-b.ctx.Done():
			return 0, b.ctx.Err()
		}
	}
	select {
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	case <-time.After(b.step):
	}
	n := copy(p, b.data[:min(256, len(b.data))])
	b.data = b.data[n:]
	return n, nil
}

func TestDownloadSharedLink(t *testing.T) {
	const part = 64 * 256
	data := make([]byte, part)
	_, _ = rand.NewChaCha8([32]byte{17}).Read(data)
	for _, kbps := range []int64{256, 1000, 5000, 10000, 50000, 100000, 300000, 1000000, 2500000, 5000000, 10000000} {
		for _, stdout := range []bool{false, true} {
			t.Run(fmt.Sprintf("%dkbps/stdout=%t", kbps, stdout), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					step := time.Duration((10 << 20) * 8 * int64(time.Second) / (kbps * 1000 * 64))
					digest, got, err := pacedRange(t.Context(), options{requestTimeout: defaultChunkTimeout, downloadStdout: stdout}, data, step, -1)
					if err != nil || !bytes.Equal(data, got) || (!stdout && digest != downloadTestRangeDigest(data)) {
						t.Fatalf("incomplete or corrupt range: %v", err)
					}
				})
			})
		}
	}
}

func TestDownloadProgressDeadlines(t *testing.T) {
	for _, tc := range []struct {
		name     string
		stallAt  int
		explicit bool
		want     time.Duration
	}{
		{"no data", 1024, false, 2 * time.Minute},
		{"partial", 768, false, 2*time.Minute + 40*time.Second},
		{"waiting for EOF", 0, false, 2*time.Minute + 160*time.Second},
		{"explicit timeout", -1, true, 2 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				digest, _, err := pacedRange(t.Context(), options{requestTimeout: defaultChunkTimeout, requestTimeoutSet: tc.explicit}, make([]byte, 1024), 40*time.Second, tc.stallAt)
				if digest != "" || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != tc.want {
					t.Fatalf("after %v: digest %q, err %v", time.Since(start), digest, err)
				}
			})
		})
	}
}

func TestDownloadPlanResumeWindow(t *testing.T) {
	for _, tc := range []struct {
		window time.Duration
		after  string
		calls  int
		wait   time.Duration
	}{
		{time.Second, "", 1, 0},
		{10 * time.Second, "", 1, 0},
		{11 * time.Second, "60", 1, 0},
		{13 * time.Second, "12", 2, 12 * time.Second},
	} {
		synctest.Test(t, func(t *testing.T) {
			calls := 0
			d := downloader{opts: options{requestTimeout: time.Second, resumeTimeout: tc.window}}
			d.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				return &http.Response{StatusCode: 503, Header: http.Header{"Retry-After": {tc.after}}, Body: http.NoBody}, nil
			})}
			start := time.Now()
			_, err := d.download(t.Context(), "https://node.example/AbC123/file.bin")
			var status *downloadStatusError
			if !errors.As(err, &status) || status.status != 503 || calls != tc.calls || time.Since(start) != tc.wait {
				t.Errorf("window %s: %d calls after %s: %v", tc.window, calls, time.Since(start), err)
			}
		})
	}
}

func TestDownloadRangeResumeWindow(t *testing.T) {
	for _, latency := range []time.Duration{0, time.Second} {
		synctest.Test(t, func(t *testing.T) {
			d := downloader{opts: options{requestTimeout: 2 * time.Second, retries: 2}, resumeDeadline: time.Now().Add(time.Millisecond)}
			calls := 0
			d.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				time.Sleep(latency)
				return &http.Response{StatusCode: 502, Body: http.NoBody}, nil
			})}
			mirrors := []protocol.DownloadMirror{{URL: "https://a.example/file", SupportsRange: true, MaxParallel: 1}}
			r := protocol.DownloadRange{End: 2, Size: 3, MirrorIndexes: []int{0}}
			if latency > 0 {
				mirrors = append(mirrors, protocol.DownloadMirror{Index: 1, URL: "https://b.example/file", SupportsRange: true, MaxParallel: 1})
				r.MirrorIndexes = append(r.MirrorIndexes, 1)
			}
			start := time.Now()
			_, err := d.downloadRangeWithRetry(t.Context(), nil, downloadRoutingPlan(mirrors, nil), r, nil)
			var status *downloadStatusError
			if !errors.As(err, &status) || status.status != 502 || calls != 1 || time.Since(start) != latency {
				t.Errorf("%d calls after %s: %v", calls, time.Since(start), err)
			}
		})
	}
}

func TestDownloadStalledErrorBody(t *testing.T) {
	for _, major := range []int{1, 2} {
		t.Run(fmt.Sprintf("HTTP%d", major), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := downloader{opts: options{requestTimeout: defaultChunkTimeout}}
				d.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					body := &pacedDownload{ctx: r.Context(), data: []byte("error"), stallAt: 5}
					return &http.Response{ProtoMajor: major, StatusCode: 503, ContentLength: 5,
						Header: http.Header{"Retry-After": {"1"}}, Body: io.NopCloser(body)}, nil
				})}
				start := time.Now()
				_, err := d.fetchDownloadPlan(t.Context(), downloadRef{planURL: "https://node.example/plan"})
				var planStatus *downloadStatusError
				if !errors.As(err, &planStatus) || planStatus.status != 503 || time.Since(start) >= time.Second {
					t.Fatalf("stalled plan body delayed or masked status: %v after %v", err, time.Since(start))
				}
				if err := d.waitDownloadRetry(t.Context()); err != nil || time.Since(start) != time.Second {
					t.Fatalf("plan retry: %v after %v", err, time.Since(start))
				}
				start = time.Now()
				mirror := protocol.DownloadMirror{URL: "https://node.example/object"}
				_, err = d.downloadRangeOnce(t.Context(), nil, mirror, protocol.DownloadRange{Size: 1}, 1, "", 0, nil)
				var status *downloadStatusError
				if !errors.As(err, &status) || status.status != 503 || time.Since(start) >= time.Second {
					t.Fatalf("stalled body delayed or masked status: %v after %v", err, time.Since(start))
				}
				if err := d.waitDownloadRetry(t.Context()); err != nil || time.Since(start) != time.Second {
					t.Fatalf("expected Retry-After from headers, got %v after %v", err, time.Since(start))
				}
			})
		})
	}
}

func TestRouteProbeStalledErrorBody(t *testing.T) {
	for _, major := range []int{1, 2} {
		t.Run(fmt.Sprintf("HTTP%d", major), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if r.URL.Host == "a2.example" {
						return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
					}
					body := &pacedDownload{ctx: r.Context(), data: []byte("error"), stallAt: 5}
					return &http.Response{ProtoMajor: major, StatusCode: 503, ContentLength: 5, Body: io.NopCloser(body)}, nil
				})}
				d := downloader{client: client}
				plan := protocol.DownloadPlan{Mirrors: []protocol.DownloadMirror{
					{NodeID: "a", URL: "https://a.example/file", SupportsRange: true},
					{NodeID: "a", URL: "https://a1.example/file", SupportsRange: true},
				}}
				start := time.Now()
				probes := d.launchDownloadRouteProbes(t.Context(), plan, []protocol.DownloadRange{{Size: 1, MirrorIndexes: []int{0, 1}}})
				probes.join(t.Context(), plan)
				if time.Since(start) >= routeProbeJoinGrace || d.routes.available(plan.Mirrors[0].URL, time.Now()) {
					t.Fatalf("failed download probes took %v", time.Since(start))
				}
				u, src := stagedAliasPlan(t, []int{0})
				src.knownSize, src.size = true, 8*u.opts.chunkSize
				u.client = client
				start = time.Now()
				u.probeUploadRoutes(t.Context(), src)
				target, err := u.selectUploadRoute(src, 0)
				requireNoError(t, err, "select upload route")
				if target.rawURL != src.uploadAliasTargets[0][2].rawURL || time.Since(start) >= routeProbeJoinGrace {
					t.Fatalf("slow escape from failed upload probes: %v", time.Since(start))
				}
			})
		})
	}
}

// TestDownloadHealthyBestTierProbeDoesNotWaitForSameTierProbe holds the second
// same-tier health probe while the first is healthy. The primary range GET must
// start without waiting for the delayed peer or routeProbeJoinGrace; the
// synctest clock does not advance until the range completes.
func TestDownloadHealthyBestTierProbeDoesNotWaitForSameTierProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const payload = "primary-range-payload"
		releaseSlowProbe := make(chan struct{})
		defer close(releaseSlowProbe)
		var payloadRequests []string
		d := &downloader{
			opts: options{parallel: 1, retries: 0, requestTimeout: 2 * time.Second},
			client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == "/v1/health" {
					if req.URL.Host == "slow.example" {
						select {
						case <-releaseSlowProbe:
						case <-req.Context().Done():
							return nil, req.Context().Err()
						}
					}
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
				}
				start, end, ok := parseTestRange(req.Header.Get("Range"))
				if !ok || start != 0 || end != len(payload)-1 {
					return nil, fmt.Errorf("unexpected range %q", req.Header.Get("Range"))
				}
				payloadRequests = append(payloadRequests, req.URL.Host+" "+req.Header.Get("Range"))
				return &http.Response{
					StatusCode:    http.StatusPartialContent,
					ContentLength: int64(end - start + 1),
					Header:        http.Header{"Content-Range": []string{fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload))}},
					Body:          io.NopCloser(strings.NewReader(payload[start : end+1])),
				}, nil
			})},
		}
		r := protocol.DownloadRange{
			Index: 0, Offset: 0, End: int64(len(payload) - 1), Size: int64(len(payload)),
			PrimaryMirror: 0, MirrorIndexes: []int{0, 1},
		}
		plan := protocol.DownloadPlan{
			FileID: "same-tier-probe", FileName: "same-tier.bin", Size: int64(len(payload)),
			Mirrors: []protocol.DownloadMirror{
				{Index: 0, NodeID: "node-primary", URL: "https://primary.example/file", SupportsRange: true},
				{Index: 1, NodeID: "node-slow", URL: "https://slow.example/file", SupportsRange: true},
			},
			Ranges: []protocol.DownloadRange{r},
		}
		type downloadResult struct {
			err error
			got []byte
		}
		done := make(chan downloadResult, 1)
		go func() {
			probes := d.launchDownloadRouteProbes(t.Context(), plan, plan.Ranges).join(t.Context(), plan)
			buf := stdoutRangeBuffer{data: make([]byte, len(payload))}
			_, err := d.downloadRangeWithRetry(t.Context(), buf, plan, r, probes)
			done <- downloadResult{err: err, got: append([]byte(nil), buf.data...)}
		}()
		synctest.Wait()
		select {
		case result := <-done:
			if result.err != nil {
				t.Fatalf("download range: %v", result.err)
			}
			if string(result.got) != payload {
				t.Fatalf("payload=%q, want %q", result.got, payload)
			}
			wantRequest := fmt.Sprintf("primary.example bytes=0-%d", len(payload)-1)
			if len(payloadRequests) != 1 || payloadRequests[0] != wantRequest {
				t.Fatalf("payload requests=%v, want [%s]", payloadRequests, wantRequest)
			}
		default:
			t.Fatal("healthy best-tier range GET waited for delayed same-tier probe")
		}
	})
}

func TestDownloadTrickle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const size = 10 << 20
		d := downloader{opts: options{requestTimeout: defaultChunkTimeout}, rangeWorkers: 32}
		d.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			body := &trickleDownload{ctx: r.Context()}
			return &http.Response{StatusCode: 206, ContentLength: size, Body: io.NopCloser(body)}, nil
		})}
		start := time.Now()
		digest, err := d.downloadRangeOnce(t.Context(), stdoutRangeBuffer{data: make([]byte, 1024)}, protocol.DownloadMirror{URL: "https://node.example/object"}, protocol.DownloadRange{Size: size, End: size - 1}, size, "", 0, nil)
		if !errors.Is(err, context.DeadlineExceeded) || digest != "" || time.Since(start) != defaultChunkTimeout {
			t.Fatalf("trickle held range for %v, digest=%q err=%v", time.Since(start), digest, err)
		}
	})
}

type trickleDownload struct{ ctx context.Context }

func (b *trickleDownload) Read(p []byte) (int, error) {
	select {
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	case <-time.After(50 * time.Second):
		p[0] = 1
		return 1, nil
	}
}

func pacedRange(ctx context.Context, opts options, data []byte, step time.Duration, stallAt int) (string, []byte, error) {
	size := int64(len(data))
	client := &http.Client{Timeout: downloadTimeout(opts), Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body := &pacedDownload{ctx: r.Context(), data: data, step: step, stallAt: stallAt}
		return &http.Response{StatusCode: 206, ContentLength: size, Header: http.Header{"Content-Range": {fmt.Sprintf("bytes 0-%d/%d", size-1, size)}}, Body: io.NopCloser(body)}, nil
	})}
	d := downloader{opts: opts, client: client}
	buf := stdoutRangeBuffer{data: make([]byte, size)}
	digest, err := d.downloadRangeOnce(ctx, buf, protocol.DownloadMirror{URL: "https://node.example/data"}, protocol.DownloadRange{Size: size, End: size - 1}, size, "", 0, nil)
	return digest, buf.data, err
}

func TestDownloadCompetingRanges(t *testing.T) {
	const parts, part = 8, 64 * 256
	data := make([]byte, parts*part)
	_, _ = rand.NewChaCha8([32]byte{34}).Read(data)
	plan := protocol.DownloadPlan{FileID: "shared", FileName: "shared.bin", Size: int64(len(data)), Mirrors: adaptiveTestMirrors(1, parts)}
	for i := 0; i < parts; i++ {
		plan.Ranges = append(plan.Ranges, protocol.DownloadRange{Index: i, Offset: int64(i * part), Size: part, End: int64((i+1)*part - 1)})
	}
	for _, kbps := range []int64{256, 1000, 1000000} {
		t.Run(fmt.Sprintf("%dkbps", kbps), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				wire := make(chan struct{}, 1)
				step := time.Duration((10 << 20) * 8 * int64(time.Second) / (kbps * 1000 * 64))
				var gets atomic.Int32
				d := downloader{opts: options{download: true, downloadStdout: true, requestTimeout: defaultChunkTimeout}, client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if r.URL.Path == "/v1/health" {
						return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
					}
					first, last, ok := parseTestRange(r.Header.Get("Range"))
					if !ok || gets.Add(1) > parts {
						return nil, errors.New("unexpected range or retry")
					}
					body := &pacedDownload{ctx: r.Context(), data: data[first : last+1], step: step, stallAt: -1, wire: wire}
					return &http.Response{StatusCode: 206, ContentLength: part, Header: http.Header{"Content-Range": {fmt.Sprintf("bytes %d-%d/%d", first, last, len(data))}}, Body: io.NopCloser(body)}, nil
				})}}
				// A healthy transfer must keep starting fresh ranges beyond -R.
				d.resumeDeadline = time.Now().Add(time.Millisecond)
				var got bytes.Buffer
				start := time.Now()
				err := d.downloadPlanToStdout(t.Context(), plan, &got)
				if err != nil || gets.Load() != parts || !bytes.Equal(data, got.Bytes()) || time.Since(start) != parts*64*step {
					t.Fatalf("elapsed=%v GETs=%d saved=%d err=%v", time.Since(start), gets.Load(), got.Len(), err)
				}
			})
		})
	}
}

func TestDownloadSilentLastRange(t *testing.T) {
	const parts, size = 8, 4096
	data := make([]byte, parts*size)
	_, _ = rand.NewChaCha8([32]byte{49}).Read(data)
	for _, tc := range []struct {
		name string
		wait time.Duration
		gets int32
	}{
		{"headers", 30 * time.Second, 9},
		{"body", 30 * time.Second, 9},
		{"partial", time.Minute + time.Millisecond, 9},
		{"long prefix", defaultChunkTimeout + 3*time.Millisecond, 9},
		{"waiting for EOF", defaultChunkTimeout + 16*time.Millisecond, 9},
		{"slow progress", 16*20*time.Second - 16*time.Millisecond, 8},
		{"pause after prefix", 59 * time.Second, 8},
		{"restricted prefix", 70 * time.Second, 8},
		{"explicit prefix", 65 * time.Second, 8},
		{"restricted", defaultChunkTimeout, 8},
		{"explicit", 70 * time.Second, 9},
		{"two silent", defaultChunkTimeout, 10},
		{"pause", 23 * time.Second, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				plan := protocol.DownloadPlan{FileID: "silent", Size: int64(len(data)), Mirrors: adaptiveTestMirrors(2, 4)}
				for i := range parts {
					plan.Ranges = append(plan.Ranges, protocol.DownloadRange{Index: i, Offset: int64(i * size), Size: size,
						End: int64((i+1)*size - 1), PrimaryMirror: i % 2})
				}
				if tc.name == "restricted" || tc.name == "restricted prefix" {
					plan.Ranges[parts-1].MirrorIndexes = []int{1}
				}
				d := downloader{opts: options{download: true, downloadStdout: true, parallel: parts, requestTimeout: defaultChunkTimeout}}
				if tc.name == "explicit" {
					d.opts.requestTimeout, d.opts.requestTimeoutSet = tc.wait, true
				} else if tc.name == "explicit prefix" {
					d.opts.requestTimeout, d.opts.requestTimeoutSet = 70*time.Second, true
				}
				var seen [parts]atomic.Int32
				var stalledStart time.Time
				d.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if r.URL.Path == "/v1/health" {
						return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
					}
					first, last, ok := parseTestRange(r.Header.Get("Range"))
					if !ok {
						return nil, errors.New("missing range")
					}
					i := first / size
					body := &pacedDownload{ctx: r.Context(), data: data[first : last+1], step: time.Millisecond, stallAt: -1}
					firstSeen := seen[i].Add(1) == 1
					if firstSeen && i == parts-1 {
						stalledStart = time.Now()
					}
					if firstSeen && (i == parts-1 || tc.name == "two silent" && i == parts-2) {
						switch tc.name {
						case "headers":
							<-r.Context().Done()
							return nil, r.Context().Err()
						case "pause":
							time.Sleep(tc.wait)
						case "partial":
							body.stallAt = size - 256
						case "pause after prefix", "restricted prefix", "explicit prefix":
							body.stallAt, body.pause = size-256, tc.wait
						case "long prefix":
							body.stallAt = size - 3*256
						case "waiting for EOF":
							body.stallAt = 0
						case "slow progress":
							body.step = 20 * time.Second
						default:
							body.stallAt = size
						}
					}
					return &http.Response{StatusCode: 206, ContentLength: size, Body: io.NopCloser(body),
						Header: http.Header{"Content-Range": {fmt.Sprintf("bytes %d-%d/%d", first, last, len(data))}}}, nil
				})}
				start := time.Now()
				var got bytes.Buffer
				err := d.downloadPlanToStdout(t.Context(), plan, &got)
				want := tc.wait + size/256*time.Millisecond
				if tc.name == "restricted" {
					want = tc.wait
					if err == nil || !bytes.Equal(got.Bytes(), data[:len(data)-size]) {
						t.Fatalf("restricted range: %v, %d bytes", err, got.Len())
					}
				} else if err != nil || !bytes.Equal(got.Bytes(), data) {
					t.Fatalf("download: %v, %d bytes", err, got.Len())
				}
				var gets int32
				for i := range seen {
					gets += seen[i].Load()
				}
				// The immediate healthy-probe join can start the last range one
				// transfer behind a same-tier peer whose primary probe is still
				// pending. Measure the watchdog and body from this range's own GET.
				measured := start
				if tc.name == "restricted" || tc.name == "restricted prefix" {
					if stalledStart.IsZero() {
						t.Fatal("stalled range request never started")
					}
					measured = stalledStart
				}
				if elapsed := time.Since(measured); elapsed != want || gets != tc.gets {
					t.Fatalf("got %v and %d GETs, want %v and %d", elapsed, gets, want, tc.gets)
				}
			})
		})
	}
}
