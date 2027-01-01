package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"
)

func TestUploadRetryAfterBeyondWindow(t *testing.T) {
	for _, size := range []int64{0, 4} {
		target, err := url.Parse("https://node.example/Resume1/file.bin")
		requireNoError(t, err, "")
		requests := 0
		u := &uploader{
			opts: options{chunkSize: 4, uploadKey: "key", resumeTimeout: time.Second, retries: 6, requestTimeout: time.Second, finalChunkTimeout: time.Second},
			client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				requests++
				if r.Body != nil {
					r.Body.Close()
				}
				return &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": {"60"}}, Body: http.NoBody}, nil
			})},
		}
		src := &sourceFile{uploadURL: target.String(), uploadURLParsed: target, readerAt: bytes.NewReader([]byte("data")), knownSize: true, size: size}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		if size == 0 {
			err = u.uploadEmptyWithRetry(ctx, src, newURLCapture(src))
		} else {
			err = u.uploadChunkWithRetry(ctx, src, 0, false, newURLCapture(src))
		}
		cancel()
		var reqErr *requestError
		if !errors.As(err, &reqErr) || reqErr.status != http.StatusTooManyRequests || requests != 1 {
			t.Fatalf("size=%d requests=%d error=%v", size, requests, err)
		}
	}
}

func TestChunkRetryFallsBackToMasterAfterNodeOutage(t *testing.T) {
	masterBase, err := url.Parse("https://master.example")
	requireNoError(t, err, "")

	nodeTarget, err := url.Parse("https://node.example/Resume1/file.bin")
	requireNoError(t, err, "")

	var nodeRequests int
	var masterRequests int
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(req.Body)
		failIf(t, string(body) != "data", "request body=%q", body)
		switch req.URL.Host {
		case "node.example":
			nodeRequests++
			return &http.Response{StatusCode: http.StatusBadGateway, Body: io.NopCloser(strings.NewReader("node unavailable"))}, nil
		case "master.example":
			masterRequests++
			fatalIf(t, req.Header.Get("X-Upload-Fallback") != "1", "master fallback header missing")
			fatalIf(t, req.Header.Get(headerUploadWaitStored) != "1", "durable storage acknowledgement header missing")
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("https://master.example/Resume1/file.bin"))}, nil
		default:
			t.Fatalf("unexpected host %q", req.URL.Host)
			return nil, nil
		}
	})}
	u := &uploader{
		opts: options{
			serverBase:     masterBase,
			uploadKey:      "resume-key",
			chunkSize:      4,
			retries:        0,
			requestTimeout: time.Second,
			resumeTimeout:  2 * time.Second,
		},
		client: client,
	}
	src := &sourceFile{
		readerAt:                bytes.NewReader([]byte("data")),
		size:                    4,
		knownSize:               true,
		uploadURL:               nodeTarget.String(),
		uploadURLParsed:         nodeTarget,
		uploadURLs:              []string{nodeTarget.String()},
		uploadURLParsedByServer: []*url.URL{nodeTarget},
	}
	requireNoError(t, u.uploadChunkWithRetry(context.Background(), src, 0, false, newURLCapture(src)), "uploadChunkWithRetry: %v")

	failIf(t, nodeRequests != 1 || masterRequests != 1, "node requests=%d master requests=%d", nodeRequests, masterRequests)
}

func TestChunkRetryUsesAlternateRouteThenDirectStandby(t *testing.T) {
	masterBase, err := url.Parse("https://master.example")
	requireNoError(t, err, "")

	requests := make([]string, 0, 3)
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(req.Body)
		failIf(t, string(body) != "data", "request body=%q", body)
		requests = append(requests, req.URL.Host)
		switch req.URL.Host {
		case "primary-a.example", "primary-b.example":
			fatalIf(t, req.Header.Get("X-Upload-Fallback") != "", "primary request carried fallback marker")
			return &http.Response{StatusCode: http.StatusBadGateway, Body: io.NopCloser(strings.NewReader("route unavailable"))}, nil
		case "standby.example":
			fatalIf(t, req.Header.Get("X-Upload-Fallback") != "1", "direct standby request missing fallback marker")
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, ContentLength: 0}, nil
		case "master.example":
			t.Fatal("master relay used despite a healthy direct standby")
			return nil, nil
		default:
			t.Fatalf("unexpected host %q", req.URL.Host)
			return nil, nil
		}
	})}
	u := &uploader{
		opts: options{
			serverBase:     masterBase,
			uploadKey:      "resume-key",
			chunkSize:      4,
			retries:        0,
			requestTimeout: time.Second,
			resumeTimeout:  2 * time.Second,
		},
		client: client,
	}
	src := &sourceFile{
		readerAt:  bytes.NewReader([]byte("data")),
		size:      4,
		knownSize: true,
		uploadRouteTargets: []uploadRouteTarget{
			{rawURL: "https://primary-a.example/Route1/file.bin", parsedURL: mustParseURL(t, "https://primary-a.example/Route1/file.bin"), nodeID: "primary"},
			{rawURL: "https://primary-b.example/Route1/file.bin", parsedURL: mustParseURL(t, "https://primary-b.example/Route1/file.bin"), nodeID: "primary"},
		},
		uploadFallbackTargets: []uploadRouteTarget{
			{rawURL: "https://standby.example/Route1/file.bin", parsedURL: mustParseURL(t, "https://standby.example/Route1/file.bin"), nodeID: "standby", fallback: true},
		},
	}
	requireNoError(t, u.uploadChunkWithRetry(context.Background(), src, 0, false, newURLCapture(src)), "uploadChunkWithRetry: %v")

	want := []string{"primary-a.example", "primary-b.example", "standby.example"}
	failIf(t, strings.Join(requests, ",") != strings.Join(want, ","), "requests=%v want=%v", requests, want)
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	parsed, err := url.Parse(raw)
	requireNoError(t, err, "")

	return parsed
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newFinalizeTestUploader(rt roundTripFunc) *uploader {
	base, err := url.Parse("https://idoud.cc")
	if err != nil {
		panic(err)
	}
	return &uploader{
		opts: options{
			serverBase:           base,
			finalizePollInterval: 2 * time.Millisecond,
		},
		client: &http.Client{Transport: rt},
	}
}

func TestRequestFinalizeUploadIgnoresTransientProbeTimeout(t *testing.T) {
	u := newFinalizeTestUploader(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	})

	result, err := u.requestFinalizeUpload(context.Background(), "AbC123", 30*time.Millisecond)
	requireNoError(t, err, "requestFinalizeUpload error = %v, want nil")

	fatalIf(t, result.ready, "requestFinalizeUpload ready=true, want false")
	fatalIf(t, result.failed, "requestFinalizeUpload failed=true, want false")
	if result.finalURL != "" {
		t.Fatalf("requestFinalizeUpload finalURL=%q, want empty", result.finalURL)
	}
}

func TestProbeMetadataIgnoresTransientProbeTimeout(t *testing.T) {
	u := newFinalizeTestUploader(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	})

	ready, failed, err := u.probeMetadata(context.Background(), "AbC123", 30*time.Millisecond)
	requireNoError(t, err, "probeMetadata error = %v, want nil")

	fatalIf(t, ready, "probeMetadata ready=true, want false")
	fatalIf(t, failed, "probeMetadata failed=true, want false")
}

func TestRequestFinalizeUploadPropagatesCallerCancel(t *testing.T) {
	u := newFinalizeTestUploader(func(req *http.Request) (*http.Response, error) {
		return nil, req.Context().Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := u.requestFinalizeUpload(ctx, "AbC123", 30*time.Millisecond)
	failIf(t, !errors.Is(err, context.Canceled), "requestFinalizeUpload err = %v, want context.Canceled", err)
}

func TestFinalChunkRecoversFromCompletedTargetReplayResponse(t *testing.T) {
	finalizeRequests := 0
	u := newFinalizeTestUploader(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodPost || req.URL.Path != "/v1/uploads/AbC123/finalize" {
			t.Fatalf("unexpected recovery request %s %s", req.Method, req.URL.Path)
		}
		finalizeRequests++
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader("https://idoud.cc/AbC123/file.bin\n")),
		}, nil
	})
	u.opts.finalizeRecover = time.Second
	u.opts.finalizeTimeout = time.Second
	u.opts.resumeTimeout = time.Second
	u.opts.retries = 0
	urls := &urlCapture{}
	urls.set("https://idoud.cc/AbC123/file.bin")
	uploadAttempts := 0
	err := u.retryChunkUpload(context.Background(), 36, 4, true, urls, "stream-unknown", func(context.Context, int) (string, int, error) {
		uploadAttempts++
		requestErr := &requestError{status: http.StatusBadRequest, body: uploadPrepareTargetAlreadyExists}
		return "", http.StatusBadRequest, requestErr
	})
	requireNoError(t, err, "retryChunkUpload returned error: %v")

	failIf(t, uploadAttempts != 1 || finalizeRequests != 1, "uploadAttempts=%d finalizeRequests=%d, want one upload and one recovery probe", uploadAttempts, finalizeRequests)
}

func TestWaitForReadyAttemptTreatsProbeTimeoutAsTransient(t *testing.T) {
	u := newFinalizeTestUploader(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	})

	ready, err := u.waitForReadyAttempt(context.Background(), "https://idoud.cc/AbC123", 25*time.Millisecond)
	requireNoError(t, err, "waitForReadyAttempt error = %v, want nil")

	fatalIf(t, ready, "waitForReadyAttempt ready=true, want false (timed out)")
}

func TestUploadPUTMarksFinalChunkWaitStored(t *testing.T) {
	target, err := url.Parse("https://node.example/upload.bin")
	requireNoError(t, err, "")

	var gotFinal, gotWaitStored string
	u := &uploader{
		opts: options{uploadKey: "key"},
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			gotFinal = req.Header.Get(headerUploadFinalChunk)
			gotWaitStored = req.Header.Get(headerUploadWaitStored)
			return &http.Response{
				StatusCode:    http.StatusOK,
				Body:          http.NoBody,
				ContentLength: 0,
			}, nil
		})},
	}
	src := &sourceFile{uploadURL: target.String(), uploadURLParsed: target}

	_, status, err := u.uploadPUT(context.Background(), src, http.NoBody, 0, "bytes 0-0/*", 0, true, true, 0)
	requireNoError(t, err, "uploadPUT error = %v")

	if status != http.StatusOK {
		t.Fatalf("status=%d, want %d", status, http.StatusOK)
	}
	failIf(t, gotFinal != "1", "%s=%q, want 1", headerUploadFinalChunk, gotFinal)
	failIf(t, gotWaitStored != "1", "%s=%q, want 1", headerUploadWaitStored, gotWaitStored)
}

func TestWarmConnectionsUsesPreparedUploadTargets(t *testing.T) {
	targets := []string{
		"https://first.example/upload-id/file.bin",
		"https://second.example/upload-id/file.bin",
	}
	parsed := make([]*url.URL, 0, len(targets))
	for _, target := range targets {
		u, err := url.Parse(target)
		requireNoError(t, err, "")

		parsed = append(parsed, u)
	}

	requests := make(chan string, 8)
	u := &uploader{
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			requests <- req.URL.String()
			return &http.Response{
				StatusCode:    http.StatusOK,
				Body:          http.NoBody,
				ContentLength: 0,
			}, nil
		})},
	}
	src := &sourceFile{
		uploadURL:               targets[0],
		uploadURLParsed:         parsed[0],
		uploadURLs:              targets,
		uploadURLParsedByServer: parsed,
		uploadTargetSchedule:    []int{1, 0},
	}

	u.warmConnections(context.Background(), src, 4)

	got := make([]string, 0, 2)
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for len(got) < 2 {
		select {
		case requestURL := <-requests:
			got = append(got, requestURL)
		case <-timer.C:
			t.Fatalf("route probe count=%d, want 2 (%v)", len(got), got)
		}
	}
	counts := make(map[string]int, 2)
	for _, requestURL := range got {
		counts[requestURL]++
	}
	failIf(t, counts["https://first.example/v1/health"] < 1 || counts["https://second.example/v1/health"] < 1, "prepared route probes=%v, want both routes probed", counts)
	failIf(t, len(counts) != 2, "warm request targets=%v, want only prepared routes", counts)
	select {
	case requestURL := <-requests:
		t.Fatalf("unexpected redundant direct-route warm request %q", requestURL)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestUploadWarmConnectionCountMatchesUsefulWork(t *testing.T) {
	u := &uploader{
		opts:       options{parallel: 384, chunkSize: 10},
		subdomains: newUploadSubdomainPool(384),
	}

	tiny := &sourceFile{knownSize: true, size: 4, readerAt: bytes.NewReader(make([]byte, 4))}
	if got := uploadWarmConnectionCount(u, tiny, 384); got != 1 {
		t.Fatalf("tiny known upload warm count=%d, want 1", got)
	}

	finite := &sourceFile{knownSize: true, size: 250, readerAt: bytes.NewReader(make([]byte, 250))}
	if got := uploadWarmConnectionCount(u, finite, 384); got != 25 {
		t.Fatalf("finite upload warm count=%d, want 25", got)
	}
	for index := int64(0); index < 24; index++ {
		finite.markChunkCommitted(index)
	}
	if got := uploadWarmConnectionCount(u, finite, 384); got != 1 {
		t.Fatalf("nearly complete resume warm count=%d, want 1 missing part", got)
	}
	finite.markChunkCommitted(24)
	if got := uploadWarmConnectionCount(u, finite, 384); got != 0 {
		t.Fatalf("complete resume warm count=%d, want 0", got)
	}

	unknown := &sourceFile{
		knownSize: false,
		stream:    strings.NewReader("stream"),
		uploadRouteTargets: []uploadRouteTarget{
			{rawURL: "https://route-a.example/file"},
			{rawURL: "https://route-b.example/file"},
			{rawURL: "https://route-c.example/file"},
			{rawURL: "https://route-d.example/file"},
		},
	}
	if got := uploadWarmConnectionCount(u, unknown, 384); got != 1 {
		t.Fatalf("unknown upload warm count=%d, want one initial payload lane", got)
	}
	if got := uploadWarmConnectionCount(u, unknown, 2); got != 1 {
		t.Fatalf("parallel-bounded unknown warm count=%d, want 1", got)
	}

	direct := &uploader{opts: options{parallel: 384, chunkSize: 10}}
	if got := uploadWarmConnectionCount(direct, finite, 384); got != 0 {
		t.Fatalf("direct-route warm count=%d, want route probes only", got)
	}
}

func TestWarmConnectionsSkipsRouteProbeForCompleteResume(t *testing.T) {
	target := mustParseURL(t, "https://route.example/AbC123/file.bin")
	requests := 0
	u := &uploader{
		opts: options{parallel: 4, chunkSize: 10},
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			requests++
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		})},
	}
	src := &sourceFile{
		readerAt:           bytes.NewReader(make([]byte, 20)),
		size:               20,
		knownSize:          true,
		committedChunks:    map[int64]struct{}{0: {}, 1: {}},
		uploadRouteTargets: []uploadRouteTarget{{rawURL: target.String(), parsedURL: target}},
	}

	u.warmConnections(context.Background(), src, 0)
	failIf(t, requests != 0, "complete resume route probes=%d, want 0", requests)
}

func TestWarmConnectionsRewindsLegacySubdomainsToWarmedLanes(t *testing.T) {
	target := mustParseURL(t, "https://route.example/AbC123/file.bin")
	type laneRequest struct {
		lane int
		host string
		path string
	}
	var mu sync.Mutex
	requests := make([]laneRequest, 0, 3)
	clients := make([]*http.Client, 2)
	for lane := range clients {
		lane := lane
		clients[lane] = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			mu.Lock()
			requests = append(requests, laneRequest{lane: lane, host: req.URL.Host, path: req.URL.Path})
			mu.Unlock()
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, ContentLength: 0}, nil
		})}
	}
	u := &uploader{
		client:       clients[0],
		chunkClients: clients,
		subdomains:   newUploadSubdomainPool(4),
	}
	src := &sourceFile{
		uploadURL:               target.String(),
		uploadURLParsed:         target,
		uploadURLs:              []string{target.String()},
		uploadURLParsedByServer: []*url.URL{target},
	}

	u.warmConnections(context.Background(), src, 2)

	mu.Lock()
	defer mu.Unlock()
	warmed := map[int]string{}
	for _, req := range requests {
		if req.path == "/v1/health" && strings.HasSuffix(req.host, ".idoud.cc") {
			warmed[req.lane] = req.host
		}
	}
	failIf(t, warmed[0] != "1.idoud.cc" || warmed[1] != "2.idoud.cc", "warmed lane hosts=%v, want lane 0/1 on 1/2.idoud.cc", warmed)
	if got := u.routeUploadURL(target.String()); !strings.HasPrefix(got, "https://1.idoud.cc/") {
		t.Fatalf("first payload URL after warmup=%q, want rewound 1.idoud.cc", got)
	}
}

func TestWarmConnectionsProbesActiveRoutesButSkipsStandby(t *testing.T) {
	primary := mustParseURL(t, "https://primary.example/AbC123/file.bin")
	standby := mustParseURL(t, "https://standby.example/AbC123/file.bin")
	var mu sync.Mutex
	requests := make(map[string]int)
	u := &uploader{
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			mu.Lock()
			requests[req.URL.Host]++
			mu.Unlock()
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, ContentLength: 0}, nil
		})},
	}
	src := &sourceFile{
		uploadRouteTargets:    []uploadRouteTarget{{rawURL: primary.String(), parsedURL: primary, nodeID: "primary"}},
		uploadFallbackTargets: []uploadRouteTarget{{rawURL: standby.String(), parsedURL: standby, nodeID: "standby", fallback: true}},
	}

	u.warmConnections(context.Background(), src, 1)

	mu.Lock()
	defer mu.Unlock()
	if requests["primary.example"] != 1 {
		t.Fatalf("primary health requests=%d, want one route probe without redundant warmup", requests["primary.example"])
	}
	if requests["standby.example"] != 0 {
		t.Fatalf("unused standby blocked initial upload with %d probes", requests["standby.example"])
	}
}

func TestWarmConnectionsContinuesAfterFirstHealthyRoute(t *testing.T) {
	slow := mustParseURL(t, "https://slow.example/AbC123/file.bin")
	fast := mustParseURL(t, "https://fast.example/AbC123/file.bin")
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	slowDone := make(chan struct{})
	var slowOnce sync.Once
	u := &uploader{
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Host == "slow.example" {
				slowOnce.Do(func() { close(slowStarted) })
				select {
				case <-releaseSlow:
					close(slowDone)
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, ContentLength: 0}, nil
		})},
	}
	src := &sourceFile{
		uploadRouteTargets: []uploadRouteTarget{
			{rawURL: slow.String(), parsedURL: slow, nodeID: "primary"},
			{rawURL: fast.String(), parsedURL: fast, nodeID: "primary"},
		},
	}

	started := time.Now()
	u.warmConnections(context.Background(), src, 1)
	if elapsed := time.Since(started); elapsed > 200*time.Millisecond {
		t.Fatalf("warmup waited %s for a slow route after another route was healthy", elapsed)
	}
	select {
	case <-slowStarted:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("slow active route was not probed in the background")
	}
	selected, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "")

	if selected.rawURL != fast.String() {
		t.Fatalf("selected route=%q, want first healthy route %q", selected.rawURL, fast.String())
	}
	close(releaseSlow)
	select {
	case <-slowDone:
	case <-time.After(time.Second):
		t.Fatal("background slow route probe did not finish")
	}
}

func TestWarmConnectionsRoutesPayloadDirectlyToHealthyStandby(t *testing.T) {
	masterBase := mustParseURL(t, "https://master.example")
	primary := mustParseURL(t, "https://primary.example/Route2/file.bin")
	standby := mustParseURL(t, "https://standby.example/Route2/file.bin")
	var mu sync.Mutex
	primaryHealth := 0
	primaryPayload := 0
	standbyPayload := 0
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		defer mu.Unlock()
		if req.URL.Path == "/v1/health" {
			if req.URL.Host == "primary.example" {
				primaryHealth++
				return &http.Response{StatusCode: http.StatusBadGateway, Body: http.NoBody}, nil
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		}
		switch req.URL.Host {
		case "primary.example":
			primaryPayload++
			return &http.Response{StatusCode: http.StatusBadGateway, Body: http.NoBody}, nil
		case "standby.example":
			standbyPayload++
			fatalIf(t, req.Header.Get("X-Upload-Fallback") != "1", "standby payload missing failover marker")
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		case "master.example":
			t.Fatal("master received payload while direct standby was healthy")
		}
		return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
	})}
	u := &uploader{
		opts:   options{serverBase: masterBase, uploadKey: "resume-key", chunkSize: 4, retries: 0, requestTimeout: time.Second, resumeTimeout: time.Second},
		client: client,
	}
	src := &sourceFile{
		readerAt: bytes.NewReader([]byte("data")), size: 4, knownSize: true,
		uploadRouteTargets:    []uploadRouteTarget{{rawURL: primary.String(), parsedURL: primary, nodeID: "primary", maxParallel: 4}},
		uploadFallbackTargets: []uploadRouteTarget{{rawURL: standby.String(), parsedURL: standby, nodeID: "standby", maxParallel: 4, fallback: true}},
	}
	u.warmConnections(context.Background(), src, 4)
	requireNoError(t, u.uploadChunkWithRetry(context.Background(), src, 0, false, newURLCapture(src)), "uploadChunkWithRetry: %v")

	mu.Lock()
	defer mu.Unlock()
	failIf(t, primaryHealth != 1 || primaryPayload != 0 || standbyPayload != 1, "primary health=%d primary payload=%d standby payload=%d", primaryHealth, primaryPayload, standbyPayload)
}

func TestTransferBodyProgressReaderReportsAttemptOffsets(t *testing.T) {
	ui := newTransferUI(transferUIConfig{width: func() int { return 140 }})
	reader := &transferBodyProgressReader{
		reader:        bytes.NewReader([]byte("abcdefgh")),
		ui:            ui,
		tracker:       ui.bodyProgressTracker(4),
		contentLength: 8,
	}
	buf := make([]byte, 2)
	var rendered []string
	for {
		n, err := reader.Read(buf)
		if n > 0 {
			rendered = append(rendered, ui.formatProgress(transferProgressSnapshot{
				kind:          "upload",
				phase:         transferPhaseTransferring,
				total:         8,
				bodySentBytes: ui.bodySentBytes.Load(),
				inFlight:      1,
			}))
		}
		if errors.Is(err, io.EOF) {
			break
		}
		requireNoError(t, err, "")

	}
	if got := ui.bodySentBytes.Load(); got != 8 {
		t.Fatalf("unique sent bytes=%d, want 8", got)
	}
	if got := ui.bodyReadBytes.Load(); got != 8 {
		t.Fatalf("raw body bytes=%d, want 8", got)
	}
	for index, want := range []string{"sent 25.0%", "sent 50.0%", "sent 75.0%", "sent 100.0%"} {
		failIf(t, index >= len(rendered) || !strings.Contains(rendered[index], want), "rendered progress=%q, want step %d containing %q", rendered, index, want)
	}
}

func TestUploadConfirmationDurationStartsAfterRequestBody(t *testing.T) {
	wroteAt := time.Unix(100, 250*time.Millisecond.Nanoseconds())
	responseAt := wroteAt.Add(450 * time.Millisecond)
	if got := uploadConfirmationDuration(wroteAt.UnixNano(), responseAt); got != 450*time.Millisecond {
		t.Fatalf("confirmation duration=%s, want 450ms", got)
	}
	if got := uploadConfirmationDuration(0, responseAt); got != 0 {
		t.Fatalf("missing write timestamp duration=%s, want 0", got)
	}
	if got := uploadConfirmationDuration(responseAt.UnixNano(), wroteAt); got != 0 {
		t.Fatalf("negative duration=%s, want 0", got)
	}
}

const readyProofTestURL = "https://idoud.cc/AbC123/file.bin"

type readyProofHarness struct {
	mu          sync.Mutex
	header      string
	omitHeader  bool
	shortBody   bool
	duplicate   bool
	bodyURL     string
	responseURL string
	putStatus   int
	puts        int
	finalizes   int
}

func (h *readyProofHarness) set(header string, omitHeader bool) {
	h.mu.Lock()
	h.header = header
	h.omitHeader = omitHeader
	h.mu.Unlock()
}

func (h *readyProofHarness) counts() (puts, finalizes int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.puts, h.finalizes
}

func newReadyProofTestUploader(t *testing.T, h *readyProofHarness) *uploader {
	t.Helper()
	base, err := url.Parse("http://127.0.0.1:1")
	requireNoError(t, err, "")
	return &uploader{
		opts: options{
			serverBase:           base,
			uploadKey:            "key",
			noProgress:           true,
			requestTimeout:       time.Second,
			finalChunkTimeout:    time.Second,
			finalizeTimeout:      2 * time.Second,
			finalizePollInterval: time.Millisecond,
		},
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			switch {
			case req.Method == http.MethodPost && req.URL.Path == "/v1/uploads/prepare":
				data, marshalErr := json.Marshal(map[string]any{
					"url":        readyProofTestURL,
					"uploadPath": "/AbC123/file.bin",
					"fileID":     "AbC123",
					"chunkSize":  1024,
					"nodes": []map[string]any{
						{"id": "node-a", "publicUrl": "https://node.example", "weight": 1, "maxParallel": 4},
					},
				})
				requireNoError(t, marshalErr, "")
				return &http.Response{
					StatusCode:    http.StatusOK,
					Header:        http.Header{headerContentType: []string{"application/json"}},
					Body:          io.NopCloser(bytes.NewReader(data)),
					ContentLength: int64(len(data)),
				}, nil
			case req.Method == http.MethodPut:
				h.mu.Lock()
				h.puts++
				status := h.putStatus
				header, omitHeader := h.header, h.omitHeader
				bodyURL, responseURL := h.bodyURL, h.responseURL
				shortBody, duplicate := h.shortBody, h.duplicate
				h.mu.Unlock()
				if status == 0 {
					status = http.StatusOK
				}
				resp := &http.Response{
					StatusCode:    status,
					Header:        make(http.Header),
					Body:          io.NopCloser(strings.NewReader(bodyURL)),
					ContentLength: int64(len(bodyURL)),
				}
				if !omitHeader {
					resp.Header.Set(headerUploadReady, header)
				}
				if shortBody {
					resp.Body = io.NopCloser(io.MultiReader(resp.Body, iotest.ErrReader(io.ErrUnexpectedEOF)))
				}
				if duplicate {
					resp.Header.Add(headerUploadReady, header)
				}
				requestURL := req.URL
				if responseURL != "" {
					requestURL = mustParseURL(t, responseURL)
				}
				resp.Request = &http.Request{URL: requestURL}
				return resp, nil
			case req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/finalize"):
				h.mu.Lock()
				h.finalizes++
				h.mu.Unlock()
				return &http.Response{
					StatusCode:    http.StatusOK,
					Body:          io.NopCloser(strings.NewReader(readyProofTestURL)),
					ContentLength: int64(len(readyProofTestURL)),
				}, nil
			default:
				t.Fatalf("unexpected request %s %s", req.Method, req.URL)
				return nil, nil
			}
		})},
	}
}

func TestSinglePartUploadUsesMasterReadyProofOnlyOnExactMatch(t *testing.T) {
	cases := []struct {
		name         string
		header       string
		omitHeader   bool
		shortBody    bool
		duplicate    bool
		bodyURL      string
		responseURL  string
		wantFinalize bool
	}{
		{name: "valid proof", header: "AbC123:8", bodyURL: readyProofTestURL},
		{name: "node link", header: "AbC123:8", bodyURL: "https://node.example/AbC123/file.bin"},
		{name: "foreign link", header: "AbC123:8", bodyURL: "https://other.example/AbC123/file.bin", wantFinalize: true},
		{name: "incomplete response", header: "AbC123:8", bodyURL: readyProofTestURL, shortBody: true, wantFinalize: true},
		{name: "ambiguous header", header: "AbC123:8", bodyURL: readyProofTestURL, duplicate: true, wantFinalize: true},
		{name: "missing header", omitHeader: true, bodyURL: readyProofTestURL, wantFinalize: true},
		{name: "malformed header", header: "AbC123", bodyURL: readyProofTestURL, wantFinalize: true},
		{name: "wrong file id", header: "ZzZ999:8", bodyURL: readyProofTestURL, wantFinalize: true},
		{name: "wrong size", header: "AbC123:9", bodyURL: readyProofTestURL, wantFinalize: true},
		{name: "response url wrong file", header: "AbC123:8", bodyURL: "https://idoud.cc/ZzZ999/file.bin", wantFinalize: true},
		{name: "redirected request", header: "AbC123:8", bodyURL: readyProofTestURL, responseURL: "https://other.example/AbC123/file.bin", wantFinalize: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := &readyProofHarness{
				header:      tc.header,
				omitHeader:  tc.omitHeader,
				shortBody:   tc.shortBody,
				duplicate:   tc.duplicate,
				bodyURL:     tc.bodyURL,
				responseURL: tc.responseURL,
			}
			u := newReadyProofTestUploader(t, h)
			src := &sourceFile{
				readerAt:   bytes.NewReader(make([]byte, 8)),
				size:       8,
				knownSize:  true,
				uploadName: "file.bin",
			}
			finalURL, err := u.upload(context.Background(), src)
			requireNoError(t, err, "upload error: %v")
			failIf(t, finalURL != readyProofTestURL, "finalURL=%q, want prepared link", finalURL)
			puts, finalizes := h.counts()
			failIf(t, puts != 1, "PUT calls=%d, want 1", puts)
			failIf(t, (finalizes > 0) != tc.wantFinalize, "finalize calls=%d, want finalize=%t", finalizes, tc.wantFinalize)
		})
	}
}

func TestSinglePartReadyProofAcceptsScheduledSubdomainRewrite(t *testing.T) {
	h := &readyProofHarness{header: "AbC123:8", bodyURL: readyProofTestURL}
	u := newReadyProofTestUploader(t, h)
	u.subdomains = newUploadSubdomainPoolRange(1, 4)
	src := &sourceFile{
		readerAt:   bytes.NewReader(make([]byte, 8)),
		size:       8,
		knownSize:  true,
		uploadName: "file.bin",
	}
	finalURL, err := u.upload(context.Background(), src)
	requireNoError(t, err, "upload error: %v")
	failIf(t, finalURL != readyProofTestURL, "finalURL=%q, want prepared link", finalURL)
	puts, finalizes := h.counts()
	failIf(t, puts != 1, "PUT calls=%d, want 1", puts)
	failIf(t, finalizes != 0, "finalize calls=%d, want proof to skip finalize", finalizes)
}

func TestMultipartUploadKeepsFinalizeDespiteReadyHeader(t *testing.T) {
	h := &readyProofHarness{header: "AbC123:2048", bodyURL: readyProofTestURL}
	u := newReadyProofTestUploader(t, h)
	src := &sourceFile{
		readerAt:   bytes.NewReader(make([]byte, 2048)),
		size:       2048,
		knownSize:  true,
		uploadName: "file.bin",
	}
	finalURL, err := u.upload(context.Background(), src)
	requireNoError(t, err, "upload error: %v")
	failIf(t, finalURL != readyProofTestURL, "finalURL=%q, want prepared link", finalURL)
	puts, finalizes := h.counts()
	failIf(t, puts != 2, "PUT calls=%d, want 2", puts)
	failIf(t, finalizes == 0, "multipart upload skipped finalize")
}

func TestReadyProofDoesNotPersistAcrossUploads(t *testing.T) {
	h := &readyProofHarness{header: "AbC123:8", bodyURL: readyProofTestURL}
	u := newReadyProofTestUploader(t, h)
	src := &sourceFile{
		readerAt:   bytes.NewReader(make([]byte, 8)),
		size:       8,
		knownSize:  true,
		uploadName: "file.bin",
	}
	if _, err := u.upload(context.Background(), src); err != nil {
		t.Fatalf("first upload error: %v", err)
	}
	if _, finalizes := h.counts(); finalizes != 0 {
		t.Fatalf("first upload finalize calls=%d, want 0", finalizes)
	}
	h.set("", true)
	if _, err := u.upload(context.Background(), src); err != nil {
		t.Fatalf("second upload error: %v", err)
	}
	if _, finalizes := h.counts(); finalizes == 0 {
		t.Fatal("second upload reused stale ready proof instead of finalizing")
	}
}
