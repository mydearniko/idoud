package cli

import (
	"bytes"
	"context"
	"net/http"
	"sync"
	"testing"
	"time"
)

func newJoiningRouteProbeUploader() (*uploader, chan struct{}, chan struct{}) {
	releaseJoining := make(chan struct{})
	joiningDone := make(chan struct{})
	u := &uploader{
		opts: options{parallel: 2, chunkSize: 10},
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Host == "joining.example" {
				<-releaseJoining
				close(joiningDone)
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		})},
	}
	return u, releaseJoining, joiningDone
}

func TestUploadLateSuccessKeepsFailedOriginBlocked(t *testing.T) {
	u, src := aliasPlan(t, []int{1, 0})
	u.ensureRouteState()
	data := []byte("one part")
	src.readerAt = bytes.NewReader(data)
	src.knownSize = true
	src.size = int64(len(data))
	u.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		// A parallel PUT failed after this request started.
		u.routes.failure(r.URL.String(), http.StatusServiceUnavailable, nil)
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	_, _, err := u.uploadChunkOnce(t.Context(), src, 0, true, 0)
	requireNoError(t, err, "complete earlier PUT")
	next, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "choose surviving route")
	if next.parsedURL.Host != "b1.example" {
		t.Fatalf("next PUT uses %s, want healthy sibling", next.parsedURL.Host)
	}
}

func TestQueuedUploadSkipsFailedAliases(t *testing.T) {
	u, src := aliasPlan(t, []int{1, 0})
	target, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "select initial route")
	u.routeLimits.configure([]uploadRouteTarget{target})
	base, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var releases []func()
	for range target.maxParallel {
		release, err := u.routeLimits.acquireTarget(base, target)
		requireNoError(t, err, "occupy node")
		releases = append(releases, release)
	}
	var host string
	u.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		host = r.URL.Host
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	ctx := &doneCallContext{Context: base, observed: make(chan int, 1)}
	done := make(chan error, 1)
	go func() {
		_, _, err := u.uploadPUTWithTimeout(ctx, time.Second, src, bytes.NewReader([]byte("data")), 4, "bytes 0-3/*", 0, false, true, 0)
		done <- err
	}()
	select {
	case <-ctx.observed:
	case <-base.Done():
		t.Fatal("PUT did not queue")
	}
	for _, alias := range src.uploadAliasTargets[1][:2] {
		u.routes.failure(alias.rawURL, http.StatusServiceUnavailable, nil)
	}
	for _, release := range releases {
		release()
	}
	requireNoError(t, <-done, "dispatch queued PUT")
	if host != "b2.example" {
		t.Fatalf("queued PUT used %s, want b2.example", host)
	}
}

func TestSinglePartFileProbesOnlyForDistinctMaster(t *testing.T) {
	for _, tc := range []struct {
		base, want string
		status     int
	}{
		{"https://one.example", "PUT one.example;", http.StatusServiceUnavailable},
		{"https://one.example:8443", "GET one.example;PUT one.example:8443;", http.StatusOK},
	} {
		t.Run(tc.base, func(t *testing.T) {
			u := &uploader{opts: options{serverBase: mustParseURL(t, tc.base), chunkSize: 4, requestTimeout: time.Second}}
			src := &sourceFile{readerAt: bytes.NewReader([]byte("data")), size: 4, knownSize: true}
			requireNoError(t, u.applyPreparedUploadTargets(src, []string{"https://one.example/Route2/file.bin"}, nil), "set direct target")
			var calls string
			u.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls += r.Method + " " + r.URL.Host + ";"
				status := http.StatusServiceUnavailable
				if r.URL.Host == "one.example:8443" {
					status = http.StatusOK
				}
				return &http.Response{StatusCode: status, Body: http.NoBody}, nil
			})}
			u.warmConnections(t.Context(), src, 0)
			_, status, err := u.uploadChunkOnce(t.Context(), src, 0, true, 0)
			if calls != tc.want || status != tc.status || (err == nil) != (status == http.StatusOK) {
				t.Fatalf("requests=%q status=%d err=%v, want %q status=%d", calls, status, err, tc.want, tc.status)
			}
		})
	}
}

func TestSinglePartFileStartsWithScheduledPUTAndRetriesOnSibling(t *testing.T) {
	u, src := aliasPlan(t, []int{1, 0})
	data := []byte("one part")
	src.readerAt = bytes.NewReader(data)
	src.knownSize = true
	src.size = int64(len(data))
	requests := make(chan string, len(src.uploadRouteTargets)+2)
	u.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		requests <- r.Method + " " + r.URL.Host
		status := http.StatusOK
		if r.Method == http.MethodPut && r.URL.Host == "b.example" {
			status = http.StatusServiceUnavailable
		}
		return &http.Response{StatusCode: status, Body: http.NoBody}, nil
	})}
	ctx := context.Background()
	u.warmConnections(ctx, src, 0)
	if _, status, err := u.uploadChunkOnce(ctx, src, 0, true, 0); err == nil || status != http.StatusServiceUnavailable {
		t.Fatalf("first PUT status=%d err=%v", status, err)
	}
	_, _, err := u.uploadChunkOnce(ctx, src, 0, true, 1)
	requireNoError(t, err, "retry on sibling")
	for _, want := range []string{"PUT b.example", "PUT b1.example"} {
		if got := <-requests; got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
	}
}

func TestRouteProbeSinglePartUsesOnlyInitialWaveOfScheduledNode(t *testing.T) {
	u, src := aliasPlan(t, []int{1, 0})
	src.knownSize = true
	src.size = 4096
	hits := make(chan string, len(src.uploadRouteTargets))
	u.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		hits <- r.URL.Host
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	u.probeUploadRoutes(context.Background(), src)
	target, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "select upload route")
	initial := map[string]struct{}{"b.example": {}, "b1.example": {}}
	if _, ok := initial[target.parsedURL.Host]; !ok {
		t.Fatalf("part zero routed to %s, want an initial-wave host %v", target.parsedURL.Host, initial)
	}
	for range initial {
		select {
		case host := <-hits:
			if _, ok := initial[host]; !ok {
				t.Fatalf("probed unexpected host %s in initial wave", host)
			}
		case <-time.After(time.Second):
			t.Fatal("initial scheduled route was not probed")
		}
	}
	select {
	case host := <-hits:
		t.Fatalf("healthy node probed deferred sibling %s", host)
	case <-time.After(30 * time.Millisecond):
	}
}

func TestRouteProbeSkipsAliasNodeWithOnlyCommittedChunks(t *testing.T) {
	u, src := stagedAliasPlan(t, []int{0, 1})
	u.opts.chunkSize = 4
	src.knownSize = true
	src.size = 8 * u.opts.chunkSize
	src.readerAt = bytes.NewReader(make([]byte, int(src.size)))
	for _, index := range []int64{0, 2, 4, 6} {
		src.markChunkCommitted(index)
	}
	hits := make(chan string, len(src.uploadRouteTargets))
	u.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		hits <- req.URL.Host
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	u.probeUploadRoutes(context.Background(), src)
	seen := make(map[string]int)
	deadline := time.After(time.Second)
	for seen["b.example"] < 1 || seen["b1.example"] < 1 {
		select {
		case host := <-hits:
			switch host {
			case "b.example", "b1.example":
				seen[host]++
			default:
				t.Fatalf("probed idle or deferred host %s", host)
			}
		case <-deadline:
			t.Fatalf("first wave of pending node not probed: %v", seen)
		}
	}
	select {
	case host := <-hits:
		t.Fatalf("probed unexpected host %s after first wave", host)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestRouteProbeKnownSizeStreamingSourceProbesAllScheduledNodes(t *testing.T) {
	u, src := stagedAliasPlan(t, []int{0, 1})
	u.opts.chunkSize = 4
	src.knownSize = true
	src.size = 8 * u.opts.chunkSize
	for _, index := range []int64{1, 3, 5, 7} {
		src.markChunkCommitted(index)
	}
	hits := make(chan string, len(src.uploadRouteTargets))
	u.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		hits <- req.URL.Host
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	u.probeUploadRoutes(context.Background(), src)
	seen := make(map[string]int)
	deadline := time.After(time.Second)
	for seen["a.example"] < 1 || seen["a1.example"] < 1 || seen["b.example"] < 1 || seen["b1.example"] < 1 {
		select {
		case host := <-hits:
			switch host {
			case "a.example", "a1.example", "b.example", "b1.example":
				seen[host]++
			default:
				t.Fatalf("probed deferred host %s", host)
			}
		case <-deadline:
			t.Fatalf("first wave of scheduled nodes not probed: %v", seen)
		}
	}
	select {
	case host := <-hits:
		t.Fatalf("probed unexpected host %s after first wave", host)
	case <-time.After(20 * time.Millisecond):
	}
}

func TestRouteProbeRequiresHealthyAliasPerScheduledPhysicalNode(t *testing.T) {
	target := func(raw, nodeID string) uploadRouteTarget {
		parsed := mustParseURL(t, raw)
		return uploadRouteTarget{rawURL: parsed.String(), parsedURL: parsed, nodeID: nodeID}
	}
	targets := []uploadRouteTarget{
		target("https://node-a-slow.example/file", "node-a"),
		target("https://node-a-fast.example/file", "node-a"),
		target("https://node-b-slow.example/file", "node-b"),
		target("https://node-b-fast.example/file", "node-b"),
	}
	nodeBStarted := make(chan struct{})
	releaseNodeB := make(chan struct{})
	u := &uploader{client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Host {
		case "node-a-fast.example":
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		case "node-b-fast.example":
			select {
			case <-nodeBStarted:
			default:
				close(nodeBStarted)
			}
			select {
			case <-releaseNodeB:
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
		default:
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
	})}}
	src := &sourceFile{
		uploadRouteTargets:   targets,
		uploadTargetSchedule: []int{0, 2},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		u.probeUploadRoutes(ctx, src)
		close(done)
	}()

	select {
	case <-nodeBStarted:
	case <-time.After(time.Second):
		t.Fatal("second scheduled physical node was not probed")
	}
	select {
	case <-done:
		t.Fatal("probe returned after only one scheduled physical node was healthy")
	case <-time.After(40 * time.Millisecond):
	}
	close(releaseNodeB)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("probe did not become ready after both scheduled physical nodes were healthy")
	}
	cancel()
}

func TestRouteProbeBrieflyJoinsAliasesOnlyWhenReadyCapacityIsTooSmall(t *testing.T) {
	target := func(raw string) uploadRouteTarget {
		parsed := mustParseURL(t, raw)
		return uploadRouteTarget{rawURL: parsed.String(), parsedURL: parsed, nodeID: "same-node", maxParallel: 1}
	}
	targets := []uploadRouteTarget{
		target("https://fast.example/file"),
		target("https://joining.example/file"),
	}

	t.Run("large enough transfer waits for immediately joining capacity", func(t *testing.T) {
		u, releaseJoining, joiningDone := newJoiningRouteProbeUploader()
		src := &sourceFile{
			knownSize:          true,
			size:               20,
			readerAt:           bytes.NewReader(make([]byte, 20)),
			uploadRouteTargets: targets,
		}
		go func() {
			time.Sleep(20 * time.Millisecond)
			close(releaseJoining)
		}()

		started := time.Now()
		u.probeUploadRoutes(context.Background(), src)
		if elapsed := time.Since(started); elapsed >= routeProbeJoinGrace+100*time.Millisecond {
			t.Fatalf("capacity join took %s, want a tightly bounded wait", elapsed)
		}
		select {
		case <-joiningDone:
		default:
			t.Fatal("probe returned before the capacity needed by pending chunks joined")
		}
	})

	t.Run("small transfer starts on first sufficient route", func(t *testing.T) {
		u, releaseJoining, joiningDone := newJoiningRouteProbeUploader()
		src := &sourceFile{
			knownSize:          true,
			size:               10,
			readerAt:           bytes.NewReader(make([]byte, 10)),
			uploadRouteTargets: targets,
		}

		started := time.Now()
		u.probeUploadRoutes(context.Background(), src)
		if elapsed := time.Since(started); elapsed >= routeProbeJoinGrace {
			close(releaseJoining)
			t.Fatalf("small transfer waited %s for unnecessary alias capacity", elapsed)
		}
		select {
		case <-joiningDone:
			close(releaseJoining)
			t.Fatal("slow alias completed before it was released")
		default:
		}
		close(releaseJoining)
		select {
		case <-joiningDone:
		case <-time.After(time.Second):
			t.Fatal("background alias probe did not finish")
		}
	})

	t.Run("missing extra capacity never extends beyond join grace", func(t *testing.T) {
		u, releaseJoining, joiningDone := newJoiningRouteProbeUploader()
		src := &sourceFile{
			knownSize:          true,
			size:               20,
			readerAt:           bytes.NewReader(make([]byte, 20)),
			uploadRouteTargets: targets,
		}

		started := time.Now()
		u.probeUploadRoutes(context.Background(), src)
		if elapsed := time.Since(started); elapsed >= routeProbeJoinGrace+100*time.Millisecond {
			close(releaseJoining)
			t.Fatalf("missing alias delayed startup for %s, want only the bounded join grace", elapsed)
		}
		close(releaseJoining)
		select {
		case <-joiningDone:
		case <-time.After(time.Second):
			t.Fatal("timed-out background alias probe did not finish")
		}
	})
}

func stagedAliasPlan(t *testing.T, schedule []int) (*uploader, *sourceFile) {
	t.Helper()
	u, src := aliasPlan(t, schedule)
	for _, group := range src.uploadAliasTargets {
		for i := range group {
			group[i].maxParallel = 1
		}
	}
	u.planMaxParallel = 0
	u.opts.parallel = len(src.uploadRouteTargets)
	return u, src
}

func TestRouteProbeHealthyFirstWaveSkipsDeferredSiblings(t *testing.T) {
	u, src := stagedAliasPlan(t, []int{0})
	src.knownSize = true
	src.size = 8 * u.opts.chunkSize
	var mu sync.Mutex
	seen := make(map[string]int)
	u.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		seen[req.URL.Host]++
		mu.Unlock()
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	u.probeUploadRoutes(context.Background(), src)
	// The first healthy alias ends the startup barrier; the other first-wave
	// probe finishes in the background and must not pull in deferred siblings.
	deadline := time.Now().Add(time.Second)
	mu.Lock()
	for time.Now().Before(deadline) && seen["a.example"]+seen["a1.example"] < 2 {
		mu.Unlock()
		time.Sleep(time.Millisecond)
		mu.Lock()
	}
	defer mu.Unlock()
	if seen["a.example"]+seen["a1.example"] != 2 {
		t.Fatalf("initial probes=%v, want canonical and first sibling once", seen)
	}
	if seen["a2.example"] != 0 {
		t.Fatalf("healthy node probed deferred sibling: %v", seen)
	}
}

func TestRouteProbeQuickFailureEscalatesSiblingsWithoutStall(t *testing.T) {
	u, src := stagedAliasPlan(t, []int{0})
	src.knownSize = true
	src.size = 8 * u.opts.chunkSize
	started := time.Now()
	deferred := make(chan struct{}, 1)
	u.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Host {
		case "a.example", "a1.example":
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody}, nil
		case "a2.example":
			deferred <- struct{}{}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		default:
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody}, nil
		}
	})}
	ctx, cancel := context.WithTimeout(context.Background(), routeProbeEscalateAfter/2)
	defer cancel()
	u.probeUploadRoutes(ctx, src)
	select {
	case <-deferred:
	case <-time.After(time.Second):
		t.Fatal("deferred sibling was not probed after both first-tier routes failed")
	}
	if elapsed := time.Since(started); elapsed >= routeProbeEscalateAfter {
		t.Fatalf("quick failure took %s, want escalation before the stalled deadline", elapsed)
	}
	target, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "select upload route")
	if target.rawURL != src.uploadAliasTargets[0][2].rawURL {
		t.Fatalf("deferred healthy route=%s, want %s", target.rawURL, src.uploadAliasTargets[0][2].rawURL)
	}
}

func TestRouteProbeStalledFirstProbeEscalatesAfterDeadline(t *testing.T) {
	u, src := stagedAliasPlan(t, []int{0})
	src.knownSize = true
	src.size = 8 * u.opts.chunkSize
	stalled := make(chan struct{})
	deferred := make(chan struct{}, 1)
	u.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Host {
		case "a.example":
			<-req.Context().Done()
			close(stalled)
			return nil, req.Context().Err()
		case "a1.example":
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody}, nil
		case "a2.example":
			deferred <- struct{}{}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		default:
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody}, nil
		}
	})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		u.probeUploadRoutes(ctx, src)
		close(done)
	}()
	select {
	case <-deferred:
	case <-time.After(routeProbeEscalateAfter + time.Second):
		t.Fatal("stalled first probe did not escalate to deferred sibling")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("probe did not become ready from the deferred sibling")
	}
	select {
	case <-stalled:
		t.Fatal("stalled first probe was cancelled early")
	default:
	}
	cancel()
	select {
	case <-stalled:
	case <-time.After(time.Second):
		t.Fatal("stalled first probe was not cancelled with the caller")
	}
	target, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "select upload route")
	if target.rawURL != src.uploadAliasTargets[0][2].rawURL {
		t.Fatalf("deferred route=%s, want %s", target.rawURL, src.uploadAliasTargets[0][2].rawURL)
	}
}

func TestRouteProbeLateHealthCannotReopenNewerFailure(t *testing.T) {
	routes := newRouteCircuitSet()
	const origin = "https://a.example/file"
	now := time.Now()
	pending := routes.probing(origin, now.Add(routeProbeTimeout))
	routes.failure(origin, http.StatusServiceUnavailable, nil)
	if routes.probeSuccess(origin, pending) || routes.available(origin, now) {
		t.Fatal("late health success cleared the newer request failure")
	}
	pending = routes.probing(origin, now.Add(routeProbeTimeout))
	if !routes.probeSuccess(origin, pending) || !routes.available(origin, now) {
		t.Fatal("a fresh successful probe did not recover the route")
	}
}

func TestRouteProbeDeferredSiblingEligibleForSameNodeFailover(t *testing.T) {
	u, src := stagedAliasPlan(t, []int{0})
	src.knownSize = true
	src.size = 8 * u.opts.chunkSize
	var mu sync.Mutex
	probed := make(map[string]int)
	u.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		probed[req.URL.Host]++
		mu.Unlock()
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	u.probeUploadRoutes(context.Background(), src)
	group := src.uploadAliasTargets[0]
	// Wait for both first-wave probes to complete without pulling in deferred
	// siblings; then fail both first-wave circuits and retry on the same node.
	deadline := time.Now().Add(time.Second)
	mu.Lock()
	for time.Now().Before(deadline) && probed[group[0].parsedURL.Host]+probed[group[1].parsedURL.Host] < 2 {
		mu.Unlock()
		time.Sleep(time.Millisecond)
		mu.Lock()
	}
	defer mu.Unlock()
	if probed[group[2].parsedURL.Host] != 0 {
		t.Fatalf("healthy startup probed deferred sibling: %v", probed)
	}
	u.routes.failure(group[0].rawURL, http.StatusServiceUnavailable, nil)
	u.routes.failure(group[1].rawURL, http.StatusServiceUnavailable, nil)
	target, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "select deferred upload route")
	if target.rawURL != group[2].rawURL {
		t.Fatalf("deferred retry route=%s, want %s", target.rawURL, group[2].rawURL)
	}
}

func TestRouteProbeShortTransferWaitsForCanonicalAfterSiblingHealthy(t *testing.T) {
	u, src := aliasPlan(t, []int{0})
	src.knownSize = true
	src.size = u.opts.chunkSize // one part: bounded canonical join applies
	group := src.uploadAliasTargets[0]
	releaseCanonical := make(chan struct{})
	canonicalDone := make(chan struct{})
	u.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == group[0].parsedURL.Host {
			select {
			case <-releaseCanonical:
				close(canonicalDone)
			}
		}
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		u.probeUploadRoutes(ctx, src)
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("probe returned before delayed canonical completed")
	case <-time.After(40 * time.Millisecond):
	}
	close(releaseCanonical)
	select {
	case <-canonicalDone:
	case <-time.After(time.Second):
		t.Fatal("canonical probe did not complete")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("probe did not finish after canonical completed")
	}
	target, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "select upload route")
	if target.rawURL != group[0].rawURL {
		t.Fatalf("target=%s, want canonical %s", target.rawURL, group[0].rawURL)
	}
}

func TestRouteProbeBothFirstTierHungEscalatesAtDeadline(t *testing.T) {
	u, src := stagedAliasPlan(t, []int{0})
	src.knownSize = true
	src.size = 8 * u.opts.chunkSize
	group := src.uploadAliasTargets[0]
	deferred := make(chan struct{}, 1)
	u.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Host {
		case group[2].parsedURL.Host:
			deferred <- struct{}{}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		default:
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
	})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		u.probeUploadRoutes(ctx, src)
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("probe returned before the stalled deadline")
	case <-time.After(routeProbeEscalateAfter / 2):
	}
	select {
	case <-deferred:
	case <-time.After(routeProbeEscalateAfter + time.Second):
		t.Fatal("two hung first-tier probes did not escalate to deferred sibling")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("probe did not become ready from the deferred sibling")
	}
}
