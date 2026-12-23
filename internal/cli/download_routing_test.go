package cli

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

func newDownloadMirrorServer(t *testing.T, name string, hits *map[string]int, mu *sync.Mutex, delay time.Duration, failStatus int) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		mu.Lock()
		(*hits)[name]++
		mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		if failStatus != 0 {
			http.Error(w, "unavailable", failStatus)
			return
		}
		start, end, ok := parseTestRange(r.Header.Get("Range"))
		if !ok {
			http.Error(w, "range required", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		body := make([]byte, end-start+1)
		for i := range body {
			body[i] = byte('a' + (start+i)%26)
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, 26))
		w.Header().Set("Content-Length", fmt.Sprint(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(body)
	}))
}

func downloadRoutingPlan(mirrors []protocol.DownloadMirror, ranges []protocol.DownloadRange) protocol.DownloadPlan {
	return protocol.DownloadPlan{FileID: "route", FileName: "route.bin", Size: 26, Mirrors: mirrors, Ranges: ranges}
}

func TestDownloadLateSuccessPreservesNewFailure(t *testing.T) {
	const raw = "https://a.example/file"
	d := downloader{opts: options{requestTimeout: time.Second}}
	d.ensureRouteState()
	first := true
	d.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if first {
			// A parallel range fails while this response is in flight.
			d.routes.failure(raw, http.StatusServiceUnavailable, nil)
			first = false
		}
		return &http.Response{StatusCode: 206, ContentLength: 3, Header: http.Header{"Content-Range": {"bytes 0-2/26"}}, Body: io.NopCloser(strings.NewReader("abc"))}, nil
	})}
	plan := downloadRoutingPlan([]protocol.DownloadMirror{{URL: raw, SupportsRange: true}}, nil)
	f, err := os.CreateTemp(t.TempDir(), "out")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r := protocol.DownloadRange{End: 2, Size: 3, MirrorIndexes: []int{0}}
	for _, wantAvailable := range []bool{false, true} {
		if _, err := d.downloadRangeWithRetry(t.Context(), f, plan, r, nil); err != nil {
			t.Fatal(err)
		}
		if d.routes.available(raw, time.Now()) != wantAvailable {
			t.Fatalf("expected available=%v after range", wantAvailable)
		}
	}
}

func TestDownloadRetryAfterAcrossMirrors(t *testing.T) {
	var calls atomic.Int32
	var first time.Time
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			first = time.Now()
			return &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"0.06"}}, Body: http.NoBody}, nil
		}
		if gap := time.Since(first); gap < 60*time.Millisecond {
			t.Errorf("mirror retried after %s", gap)
		}
		return &http.Response{StatusCode: 206, ContentLength: 3, Header: http.Header{"Content-Range": {"bytes 0-2/26"}}, Body: io.NopCloser(strings.NewReader("abc"))}, nil
	})}
	d := downloader{opts: options{requestTimeout: time.Second}, client: client}
	plan := downloadRoutingPlan([]protocol.DownloadMirror{
		{URL: "https://a.example/file", SupportsRange: true, MaxParallel: 1},
		{Index: 1, URL: "https://b.example/file", SupportsRange: true, MaxParallel: 1},
	}, nil)
	f, err := os.CreateTemp(t.TempDir(), "out")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r := protocol.DownloadRange{End: 2, Size: 3, MirrorIndexes: []int{0, 1}}
	if _, err := d.downloadRangeWithRetry(context.Background(), f, plan, r, nil); err != nil {
		t.Fatal(err)
	}
	var got [3]byte
	if _, err := f.ReadAt(got[:], 0); err != nil || string(got[:]) != "abc" || calls.Load() != 2 {
		t.Fatalf("result %q, calls %d, err %v", got, calls.Load(), err)
	}
}

func TestDownloadPlanRetryAfterDeadlineAndCancellation(t *testing.T) {
	var calls atomic.Int32
	d := downloader{opts: options{requestTimeout: time.Second}, client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{StatusCode: 503, Header: http.Header{"Retry-After": {"60"}}, Body: http.NoBody}, nil
	})}}
	ref := downloadRef{planURL: "https://example.org/plan"}
	if _, err := d.fetchDownloadPlan(context.Background(), ref); err == nil {
		t.Fatal("accepted 503")
	}
	d.observeDownloadRetry(&http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"1"}}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := d.fetchDownloadPlan(ctx, ref); err != context.Canceled {
		t.Fatalf("cancel: %v", err)
	}
	d.resumeDeadline = time.Now().Add(2 * time.Second)
	if _, err := d.fetchDownloadPlan(context.Background(), ref); err == nil || !strings.Contains(err.Error(), "resume timeout") || calls.Load() != 1 {
		t.Fatalf("retry exceeded deadline: %v, calls %d", err, calls.Load())
	}
}

func TestDownloadSlotCancelledAfterRelease(t *testing.T) {
	m := newDownloadRouteMonitor()
	plan := protocol.DownloadPlan{Mirrors: []protocol.DownloadMirror{{URL: "https://a.example/data"}}}
	m.tryBegin("https://a.example", 1)
	v := m.slotVersion()
	first := m.subscribe(v, plan, []int{0})
	second := m.subscribe(v, plan, []int{0})
	m.end("https://a.example")
	select {
	case <-second.ready:
		t.Fatal("one release woke both workers")
	default:
	}
	// The cancelled worker selected ctx.Done instead of its ready channel.
	m.unsubscribe(first)
	select {
	case <-second.ready:
	default:
		t.Fatal("cancelled worker lost the release")
	}
}

func TestDownloadSlotOverlappingChoices(t *testing.T) {
	m := newDownloadRouteMonitor()
	plan := protocol.DownloadPlan{Mirrors: []protocol.DownloadMirror{{URL: "https://a.example/data"}, {URL: "https://b.example/data"}}}
	m.tryBegin("https://a.example", 1)
	m.tryBegin("https://b.example", 1)
	v := m.slotVersion()
	flexible := m.subscribe(v, plan, []int{0, 1})
	onlyA := m.subscribe(v, plan, []int{0})
	m.end("https://a.example")
	m.end("https://b.example")
	select {
	case <-flexible.ready:
		if !m.tryBegin("https://b.example", 1) {
			t.Fatal("expected B to be free")
		}
		m.forward(flexible.offer)
	default:
		t.Fatal("flexible worker still waiting")
	}
	select {
	case <-onlyA.ready:
	default:
		t.Fatal("A left idle after the flexible worker chose B")
	}
}

func TestDownloadSlotWakesCompatibleWaiter(t *testing.T) {
	m := newDownloadRouteMonitor()
	plan := protocol.DownloadPlan{Mirrors: []protocol.DownloadMirror{{URL: "https://a.example/data"}, {URL: "https://b.example/data"}}}
	m.tryBegin("https://b.example", 1)
	v := m.slotVersion()
	a := m.subscribe(v, plan, []int{0})
	b := m.subscribe(v, plan, []int{1})
	b2 := m.subscribe(v, plan, []int{1})
	m.end("https://b.example")
	select {
	case <-b.ready:
	default:
		t.Fatal("lost release")
	}
	select {
	case <-a.ready:
		t.Fatal("unrelated origin")
	case <-b2.ready:
		t.Fatal("woke both waiters")
	default:
	}
	if m.subscribe(v, plan, []int{1}) != nil {
		t.Fatal("missed concurrent release")
	}
	m.unsubscribe(a)
	m.signalChange()
	select {
	case <-b2.ready:
	default:
		t.Fatal("missed probe change")
	}
	select {
	case <-a.ready:
		t.Fatal("cancelled waiter still registered")
	default:
	}
}

func TestDownloadPrefersAvailableSameTierMirrorOverBusyPrimary(t *testing.T) {
	var mu sync.Mutex
	hits := map[string]int{}
	primary := newDownloadMirrorServer(t, "primary", &hits, &mu, 300*time.Millisecond, 0)
	defer primary.Close()
	secondary := newDownloadMirrorServer(t, "secondary", &hits, &mu, 0, 0)
	defer secondary.Close()

	// Pre-saturate the primary in the monitor: one in-flight slot is already
	// taken by another range worker.
	d := &downloader{opts: options{parallel: 2, retries: 0, requestTimeout: 2 * time.Second}, client: http.DefaultClient}
	d.ensureRouteState()
	d.downloadRoutes.tryBegin(routeOriginKey(primary.URL), 1)

	plan := downloadRoutingPlan(
		[]protocol.DownloadMirror{
			{Index: 0, NodeID: "node-a", URL: primary.URL + "/file", MaxParallel: 1, SupportsRange: true},
			{Index: 1, NodeID: "node-a", URL: secondary.URL + "/file", MaxParallel: 4, SupportsRange: true},
		},
		[]protocol.DownloadRange{{Index: 0, Offset: 0, End: 25, Size: 26, PrimaryMirror: 0, MirrorIndexes: []int{0, 1}}},
	)
	out := filepath.Join(t.TempDir(), "out.bin")
	if err := d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: out}); err != nil {
		t.Fatalf("downloadPlanToFile: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if hits["primary"] != 0 || hits["secondary"] != 1 {
		t.Fatalf("hits=%v, want secondary only", hits)
	}
}

func TestDownloadDoesNotBypassHealthyTierForStandbyWhenBusy(t *testing.T) {
	var mu sync.Mutex
	hits := map[string]int{}
	primary := newDownloadMirrorServer(t, "primary", &hits, &mu, 50*time.Millisecond, 0)
	defer primary.Close()
	standby := newDownloadMirrorServer(t, "standby", &hits, &mu, 0, 0)
	defer standby.Close()

	d := &downloader{opts: options{parallel: 1, retries: 0, requestTimeout: 2 * time.Second}, client: http.DefaultClient}
	d.ensureRouteState()
	d.downloadRoutes.tryBegin(routeOriginKey(primary.URL), 1)
	go func() {
		time.Sleep(100 * time.Millisecond)
		d.downloadRoutes.end(routeOriginKey(primary.URL))
	}()

	plan := downloadRoutingPlan(
		[]protocol.DownloadMirror{
			{Index: 0, NodeID: "node-a", URL: primary.URL + "/file", MaxParallel: 1, SupportsRange: true},
			{Index: 1, URL: standby.URL + "/file", FailoverPriority: 100, MaxParallel: 4, SupportsRange: true},
		},
		[]protocol.DownloadRange{{Index: 0, Offset: 0, End: 25, Size: 26, PrimaryMirror: 0, MirrorIndexes: []int{0, 1}}},
	)
	out := filepath.Join(t.TempDir(), "out.bin")
	if err := d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: out}); err != nil {
		t.Fatalf("downloadPlanToFile: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if hits["primary"] != 1 || hits["standby"] != 0 {
		t.Fatalf("hits=%v, want primary only (queued), not standby", hits)
	}
}

func TestDownloadFailsOverToStandbyWhenPreferredCircuitOpen(t *testing.T) {
	var mu sync.Mutex
	hits := map[string]int{}
	primary := newDownloadMirrorServer(t, "primary", &hits, &mu, 0, http.StatusServiceUnavailable)
	defer primary.Close()
	standby := newDownloadMirrorServer(t, "standby", &hits, &mu, 0, 0)
	defer standby.Close()

	plan := downloadRoutingPlan(
		[]protocol.DownloadMirror{
			{Index: 0, NodeID: "node-a", URL: primary.URL + "/file", MaxParallel: 4, SupportsRange: true},
			{Index: 1, URL: standby.URL + "/file", FailoverPriority: 100, MaxParallel: 4, SupportsRange: true},
		},
		[]protocol.DownloadRange{{Index: 0, Offset: 0, End: 25, Size: 26, PrimaryMirror: 0, MirrorIndexes: []int{0, 1}}},
	)
	d := &downloader{opts: options{parallel: 1, retries: 0, requestTimeout: 2 * time.Second}, client: http.DefaultClient}
	out := filepath.Join(t.TempDir(), "out.bin")
	if err := d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: out}); err != nil {
		t.Fatalf("downloadPlanToFile: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if hits["primary"] != 1 || hits["standby"] != 1 {
		t.Fatalf("hits=%v, want primary then standby", hits)
	}
}

func TestDownloadRouteProbeSuppressesOnlyOwnerContextEnd(t *testing.T) {
	const a = "https://a.example/file"
	const b = "https://b.example/file"
	waitForCtx := func(req *http.Request) (*http.Response, error) {
		<-req.Context().Done()
		return nil, req.Context().Err()
	}
	for _, tc := range []struct {
		name         string
		owner        func() (context.Context, context.CancelFunc)
		transport    func(*http.Request) (*http.Response, error)
		cancelLaunch bool
		wantFailures int
	}{
		{
			name: "owner canceled",
			owner: func() (context.Context, context.CancelFunc) {
				return context.WithCancel(context.Background())
			},
			transport:    waitForCtx,
			cancelLaunch: true,
		},
		{
			name: "owner deadline",
			owner: func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 20*time.Millisecond)
			},
			transport: waitForCtx,
		},
		{
			name: "live parent transport canceled",
			owner: func() (context.Context, context.CancelFunc) {
				return context.Background(), func() {}
			},
			transport: func(*http.Request) (*http.Response, error) {
				return nil, context.Canceled
			},
			wantFailures: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := tc.owner()
			defer cancel()
			d := &downloader{
				opts:   options{requestTimeout: time.Second},
				client: &http.Client{Transport: roundTripFunc(tc.transport)},
			}
			plan := protocol.DownloadPlan{Size: 1, Mirrors: []protocol.DownloadMirror{
				{URL: a, SupportsRange: true},
				{Index: 1, URL: b, SupportsRange: true},
			}}
			r := protocol.DownloadRange{Offset: 0, End: 0, Size: 1, MirrorIndexes: []int{0, 1}}
			state := d.launchDownloadRouteProbes(ctx, plan, []protocol.DownloadRange{r})
			if state == nil {
				t.Fatal("route probes were not launched")
			}
			if tc.cancelLaunch {
				cancel()
			}
			for origin, done := range state.probes {
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Fatalf("probe for %s did not finish", origin)
				}
				key := routeOriginKey(origin)
				d.routes.mu.Lock()
				failures := d.routes.states[key].failures
				d.routes.mu.Unlock()
				if failures != tc.wantFailures {
					t.Fatalf("route %s failures = %d, want %d", origin, failures, tc.wantFailures)
				}
			}
		})
	}
}

func TestDownloadDoesNotUseMasterWhileAuthorizedMirrorProbeIsPending(t *testing.T) {
	for _, tc := range []struct {
		name       string
		nodeStatus int
		want       string
	}{
		{"healthy", http.StatusOK, "node.example"},
		{"failed", http.StatusServiceUnavailable, "master.example"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			releaseNode := make(chan struct{})
			payloadHosts := make(chan string, 2)
			d := &downloader{client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == "/v1/health" {
					status := http.StatusOK
					if req.URL.Host == "node.example" {
						select {
						case <-releaseNode:
							status = tc.nodeStatus
						case <-req.Context().Done():
							return nil, req.Context().Err()
						}
					}
					return &http.Response{StatusCode: status, Body: http.NoBody}, nil
				}
				payloadHosts <- req.URL.Host
				return &http.Response{StatusCode: http.StatusPartialContent, ContentLength: 1, Body: io.NopCloser(strings.NewReader("x"))}, nil
			})}, opts: options{parallel: 1, requestTimeout: time.Second}}
			r := protocol.DownloadRange{Offset: 0, End: 0, Size: 1, PrimaryMirror: 0, MirrorIndexes: []int{0, 1}}
			plan := protocol.DownloadPlan{Size: 1, Mirrors: []protocol.DownloadMirror{
				{NodeID: "node", URL: "https://node.example/file", SupportsRange: true},
				{URL: "https://master.example/file?fallback=master", SupportsRange: true},
			}}
			probeState := d.launchDownloadRouteProbes(ctx, plan, []protocol.DownloadRange{r})
			probes := probeState.join(ctx, plan)
			out, err := os.Create(filepath.Join(t.TempDir(), "out"))
			if err != nil {
				t.Fatal(err)
			}
			defer out.Close()
			finished := make(chan error, 1)
			go func() {
				_, err := d.downloadRangeWithRetry(ctx, out, plan, r, probes)
				finished <- err
			}()
			select {
			case host := <-payloadHosts:
				t.Fatalf("payload reached %s before node probe completed", host)
			case <-time.After(25 * time.Millisecond):
			}
			close(releaseNode)
			if err := <-finished; err != nil {
				t.Fatal(err)
			}
			if host := <-payloadHosts; host != tc.want {
				t.Fatalf("payload reached %s, want %s", host, tc.want)
			}
		})
	}
}

// TestDownloadCheckpointSetupDoesNotWaitForRouteProbe pins the download
// setup ordering: a slow health probe must not serialize local part-file and
// checkpoint creation, and no payload GET may be issued before the probe
// result is known. The probe is held on a channel so both facts are
// deterministic rather than timing-dependent.
func TestDownloadCheckpointSetupDoesNotWaitForRouteProbe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	releaseNode := make(chan struct{})
	var mu sync.Mutex
	var payloadHosts []string
	d := &downloader{
		opts: options{parallel: 1, requestTimeout: time.Second},
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/v1/health" {
				if req.URL.Host == "node.example" {
					select {
					case <-releaseNode:
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
				}
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
			}
			mu.Lock()
			payloadHosts = append(payloadHosts, req.URL.Host)
			mu.Unlock()
			return &http.Response{StatusCode: http.StatusPartialContent, ContentLength: 1, Body: io.NopCloser(strings.NewReader("x"))}, nil
		})},
	}
	r := protocol.DownloadRange{Offset: 0, End: 0, Size: 1, PrimaryMirror: 0, MirrorIndexes: []int{0, 1}}
	plan := protocol.DownloadPlan{Size: 1, FileID: "held-probe", FileName: "held.bin", Mirrors: []protocol.DownloadMirror{
		{NodeID: "node", URL: "https://node.example/file", SupportsRange: true},
		{URL: "https://master.example/file?fallback=master", SupportsRange: true},
	}, Ranges: []protocol.DownloadRange{r}}
	out := filepath.Join(t.TempDir(), "out.bin")
	statePath := out + ".idoud.part.json"
	done := make(chan error, 1)
	go func() { done <- d.downloadPlanToFile(ctx, plan, &downloadDestination{path: out}) }()

	// While the node probe is held, the checkpoint must already be on disk.
	// The old serialized path waited at least routeProbeJoinGrace (250ms)
	// before local setup; allow ample margin for scheduling but stay well
	// below the grace so the two orderings are distinguishable.
	deadline := time.After(100 * time.Millisecond)
	for {
		state := loadDownloadResumeState(statePath)
		if state.Version == 1 && state.FileID == plan.FileID && state.Size == plan.Size {
			break
		}
		select {
		case <-deadline:
			close(releaseNode)
			<-done
			t.Fatalf("checkpoint was not written while route probe was held")
		case <-time.After(2 * time.Millisecond):
		}
	}
	mu.Lock()
	before := append([]string(nil), payloadHosts...)
	mu.Unlock()
	if len(before) != 0 {
		close(releaseNode)
		<-done
		t.Fatalf("payload GET reached %v before the node probe completed", before)
	}
	if _, statErr := os.Stat(out + ".idoud.part"); statErr != nil {
		close(releaseNode)
		<-done
		t.Fatalf("part file missing while route probe was held: %v", statErr)
	}
	close(releaseNode)
	if err := <-done; err != nil {
		t.Fatalf("downloadPlanToFile: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(payloadHosts) != 1 || payloadHosts[0] != "node.example" {
		t.Fatalf("payload hosts=%v, want exactly node.example", payloadHosts)
	}
}

func TestDownloadFileUsesNewlyHealthyPrimaryWithoutHoldingOtherRanges(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var hosts []string
	d := &downloader{opts: options{parallel: 2, requestTimeout: time.Second}}
	d.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		start, end, ok := parseTestRange(req.Header.Get("Range"))
		if !ok || start != end || start < 0 || start > 1 {
			return nil, fmt.Errorf("unexpected range")
		}
		hosts = append(hosts, req.URL.Host)
		return &http.Response{StatusCode: http.StatusPartialContent, ContentLength: 1,
			Header: http.Header{"Content-Range": []string{fmt.Sprintf("bytes %d-%d/2", start, end)}},
			Body:   io.NopCloser(strings.NewReader("ab"[start : end+1]))}, nil
	})}
	plan := protocol.DownloadPlan{FileID: "pair", FileName: "pair.bin", Size: 2}
	for i, host := range []string{"first.example", "second.example"} {
		plan.Mirrors = append(plan.Mirrors, protocol.DownloadMirror{Index: i, NodeID: host,
			URL: "https://" + host + "/file", MaxParallel: 2, SupportsRange: true})
		plan.Ranges = append(plan.Ranges, protocol.DownloadRange{Index: i, Offset: int64(i),
			End: int64(i), Size: 1, PrimaryMirror: 1, MirrorIndexes: []int{0, 1}})
	}
	out, err := os.Create(filepath.Join(t.TempDir(), plan.FileName))
	requireNoError(t, err, "create file")
	defer out.Close()
	d.ensureRouteState()
	peer := routeOriginKey(plan.Mirrors[1].URL)
	pending := d.routes.probing(peer, time.Now().Add(routeProbeTimeout))
	probes := map[string]chan struct{}{peer: make(chan struct{})}
	_, err = d.downloadRangeWithRetry(ctx, out, plan, plan.Ranges[0], probes)
	requireNoError(t, err, "use available node while primary is probing")
	// Give the first origin a real throughput advantage over the cold estimate.
	d.downloadRoutes.record(routeOriginKey(plan.Mirrors[0].URL), 10<<20, time.Second, true)
	d.routes.probeSuccess(peer, pending)
	close(probes[peer])
	_, err = d.downloadRangeWithRetry(ctx, out, plan, plan.Ranges[1], probes)
	requireNoError(t, err, "use newly verified primary")
	got, err := os.ReadFile(out.Name())
	requireNoError(t, err, "read saved file")
	if string(got) != "ab" || strings.Join(hosts, ",") != "first.example,second.example" {
		t.Fatalf("saved %q via %v", got, hosts)
	}
}

func TestDownloadJoinUsesStandbyHealthWhenGraceElapsedDuringSetup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	plan := protocol.DownloadPlan{Mirrors: []protocol.DownloadMirror{
		{NodeID: "primary", URL: "https://primary.example/file", SupportsRange: true},
		{NodeID: "standby", URL: "https://standby.example/file", FailoverPriority: 1, SupportsRange: true},
	}}
	d := &downloader{routes: newRouteCircuitSet()}
	started := time.Now().Add(-routeProbeJoinGrace)
	for _, mirror := range plan.Mirrors {
		pending := d.routes.probing(mirror.URL, started.Add(routeProbeTimeout))
		if mirror.NodeID == "standby" {
			d.routes.probeSuccess(mirror.URL, pending)
		}
	}
	// The standby has published health, but its completion notification has
	// not been consumed (or even enqueued) when local setup finishes.
	state := downloadRouteProbeState{downloader: d, eligible: []int{0, 1},
		results: make(chan string), pending: 2, started: started}
	state.join(ctx, plan)
	if err := ctx.Err(); err != nil {
		t.Fatalf("join waited for notification despite a healthy standby and expired grace: %v", err)
	}
}

func TestDownloadJoinAcceptsStandbyAfterGrace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	plan := protocol.DownloadPlan{Mirrors: []protocol.DownloadMirror{
		{NodeID: "primary", URL: "https://primary.example/file", SupportsRange: true},
		{NodeID: "standby", URL: "https://standby.example/file", FailoverPriority: 1, SupportsRange: true},
	}}
	d := &downloader{routes: newRouteCircuitSet()}
	started := time.Now().Add(-routeProbeJoinGrace)
	deadline := started.Add(routeProbeTimeout)
	d.routes.probing(plan.Mirrors[0].URL, deadline)
	standby := routeOriginKey(plan.Mirrors[1].URL)
	pending := d.routes.probing(standby, deadline)
	state := downloadRouteProbeState{downloader: d, eligible: []int{0, 1},
		results: make(chan string, 1), pending: 2, started: started}
	go func() {
		// Leave the primary pending after the one-shot grace check.
		time.Sleep(20 * time.Millisecond)
		d.routes.probeSuccess(standby, pending)
		state.results <- standby
	}()
	state.join(ctx, plan)
	if ctx.Err() != nil || !d.routes.available(standby, time.Now()) {
		t.Fatal("join did not release the transfer when the standby became ready")
	}
}

func TestDownloadHonorsAuthorizedRangeSubset(t *testing.T) {
	var mu sync.Mutex
	hits := map[string]int{}
	primary := newDownloadMirrorServer(t, "primary", &hits, &mu, 0, 0)
	defer primary.Close()
	standby := newDownloadMirrorServer(t, "standby", &hits, &mu, 0, 0)
	defer standby.Close()

	plan := downloadRoutingPlan(
		[]protocol.DownloadMirror{
			{Index: 0, NodeID: "node-a", URL: primary.URL + "/file", MaxParallel: 4, SupportsRange: true},
			{Index: 1, URL: standby.URL + "/file", FailoverPriority: 100, MaxParallel: 4, SupportsRange: true},
		},
		[]protocol.DownloadRange{{Index: 0, Offset: 0, End: 25, Size: 26, PrimaryMirror: 0, MirrorIndexes: []int{1}}},
	)
	d := &downloader{opts: options{parallel: 1, retries: 0, requestTimeout: 2 * time.Second}, client: http.DefaultClient}
	out := filepath.Join(t.TempDir(), "out.bin")
	if err := d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: out}); err != nil {
		t.Fatalf("downloadPlanToFile: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if hits["primary"] != 0 || hits["standby"] != 1 {
		t.Fatalf("hits=%v, want authorized standby only", hits)
	}
}

func TestDownloadResumeProbesOnlyMirrorsForMissingRanges(t *testing.T) {
	complete := protocol.DownloadRange{Index: 0, Offset: 0, End: 0, Size: 1, MirrorIndexes: []int{0}}
	missing := protocol.DownloadRange{Index: 1, Offset: 1, End: 1, Size: 1, PrimaryMirror: 1, MirrorIndexes: []int{1, 2}}
	plan := protocol.DownloadPlan{Size: 2, FileID: "ResumeScope", Ranges: []protocol.DownloadRange{complete, missing}, Mirrors: []protocol.DownloadMirror{
		{NodeID: "already-complete", URL: "https://complete.example/file", SupportsRange: true},
		{NodeID: "eligible", URL: "https://eligible.example/file", SupportsRange: true},
		{URL: "https://master.example/file?fallback=master", SupportsRange: true},
	}}
	var mu sync.Mutex
	contacts := make(map[string]int)
	d := &downloader{opts: options{parallel: 2, requestTimeout: time.Second}, client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		contacts[req.URL.Host+req.URL.Path]++
		mu.Unlock()
		if req.URL.Path == "/v1/health" {
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		}
		if req.Header.Get("Range") != "bytes=1-1" {
			return &http.Response{StatusCode: http.StatusRequestedRangeNotSatisfiable, Body: http.NoBody}, nil
		}
		return &http.Response{StatusCode: http.StatusPartialContent, ContentLength: 1, Body: io.NopCloser(strings.NewReader("b"))}, nil
	})}}
	out := filepath.Join(t.TempDir(), "out.bin")
	part := out + ".idoud.part"
	requireNoError(t, os.WriteFile(part, []byte{'a', 0}, 0o600), "seed partial file")
	requireNoError(t, saveDownloadResumeState(part+".json", downloadResumeState{Version: 1, FileID: plan.FileID, Size: plan.Size,
		Completed: map[string]bool{downloadRangeKey(complete): true},
		Digests:   map[string]string{downloadRangeKey(complete): downloadTestRangeDigest([]byte("a"))}}), "seed checkpoint")
	requireNoError(t, d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: out}), "resume download")
	got, err := os.ReadFile(out)
	requireNoError(t, err, "read published file")
	mu.Lock()
	defer mu.Unlock()
	if string(got) != "ab" || contacts["complete.example/v1/health"] != 0 || contacts["complete.example/file"] != 0 ||
		contacts["eligible.example/v1/health"] != 1 || contacts["eligible.example/file"] != 1 || contacts["master.example/file"] != 0 {
		t.Fatalf("published=%q contacts=%v; want resumed bytes with only authorized non-master data", got, contacts)
	}
}

func TestDownloadRejectsMisalignedEqualLengthContentRange(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Range", "bytes 8-25/26")
		w.Header().Set("Content-Length", "18")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("misaligned response"))
	}))
	defer srv.Close()
	out := filepath.Join(t.TempDir(), "part.bin")
	f, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	d := &downloader{opts: options{requestTimeout: time.Second}, client: srv.Client()}
	_, err = d.downloadRangeOnce(context.Background(), f, protocol.DownloadMirror{URL: srv.URL}, protocol.DownloadRange{Offset: 0, End: 17, Size: 18}, 26, "", 0, nil)
	if err == nil {
		t.Fatal("misaligned 206 accepted")
	}
}

func TestDownloadResumeRejectsTruncatedPartFile(t *testing.T) {
	payload := []byte("abcdefghijklmnopqrstuvwxyz")
	var mu sync.Mutex
	requests := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests[r.Header.Get("Range")]++
		mu.Unlock()
		start, end, ok := parseTestRange(r.Header.Get("Range"))
		if !ok {
			http.Error(w, "range required", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.Header().Set("Content-Length", fmt.Sprint(end-start+1))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}))
	defer srv.Close()
	plan := downloadRoutingPlan(
		[]protocol.DownloadMirror{{Index: 0, URL: srv.URL, MaxParallel: 2, SupportsRange: true}},
		[]protocol.DownloadRange{
			{Index: 0, Offset: 0, End: 12, Size: 13, PrimaryMirror: 0},
			{Index: 1, Offset: 13, End: 25, Size: 13, PrimaryMirror: 0},
		},
	)
	dir := t.TempDir()
	out := filepath.Join(dir, "resume.bin")
	// Claim both ranges complete but leave a truncated part file on disk.
	if err := os.WriteFile(out+".idoud.part", payload[:10], 0o644); err != nil {
		t.Fatal(err)
	}
	if err := saveDownloadResumeState(out+".idoud.part.json", downloadResumeState{
		Version: 1, FileID: plan.FileID, Size: plan.Size,
		Completed: map[string]bool{downloadRangeKey(plan.Ranges[0]): true, downloadRangeKey(plan.Ranges[1]): true},
	}); err != nil {
		t.Fatal(err)
	}
	d := &downloader{opts: options{parallel: 2, retries: 0, requestTimeout: time.Second}, client: srv.Client()}
	if err := d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: out}); err != nil {
		t.Fatalf("downloadPlanToFile: %v", err)
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(payload) {
		t.Fatalf("output=%q, want %q", got, payload)
	}
	mu.Lock()
	defer mu.Unlock()
	if requests["bytes=0-12"] != 1 || requests["bytes=13-25"] != 1 {
		t.Fatalf("requests=%v, want both ranges re-downloaded", requests)
	}
}

func TestDownloadSpeedFeedbackPrefersFastSameTierMirror(t *testing.T) {
	var mu sync.Mutex
	hits := map[string]int{}
	slow := newDownloadMirrorServer(t, "slow", &hits, &mu, 250*time.Millisecond, 0)
	defer slow.Close()
	fast := newDownloadMirrorServer(t, "fast", &hits, &mu, 0, 0)
	defer fast.Close()

	plan := downloadRoutingPlan(
		[]protocol.DownloadMirror{
			{Index: 0, NodeID: "node-a", URL: slow.URL + "/file", MaxParallel: 4, SupportsRange: true},
			{Index: 1, NodeID: "node-a", URL: fast.URL + "/file", MaxParallel: 4, SupportsRange: true},
		},
		[]protocol.DownloadRange{
			{Index: 0, Offset: 0, End: 12, Size: 13, PrimaryMirror: 0, MirrorIndexes: []int{0, 1}},
			{Index: 1, Offset: 13, End: 25, Size: 13, PrimaryMirror: 0, MirrorIndexes: []int{0, 1}},
		},
	)
	d := &downloader{opts: options{parallel: 1, retries: 0, requestTimeout: 3 * time.Second}, client: http.DefaultClient}
	out := filepath.Join(t.TempDir(), "out.bin")
	if err := d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: out}); err != nil {
		t.Fatalf("downloadPlanToFile: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	// The unmeasured primary wins the first range; observed speed then moves
	// the next range to the fast peer without changing failover priority.
	if hits["fast"] < 1 || hits["slow"] > 1 {
		t.Fatalf("hits=%v, want speed feedback to move work to fast mirror", hits)
	}
}

func TestDownloadLimitsQueueOnSaturatedPrimary(t *testing.T) {
	var mu sync.Mutex
	var active, maxActive int
	hits := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		hits["primary"]++
		mu.Unlock()
		time.Sleep(60 * time.Millisecond)
		mu.Lock()
		active--
		mu.Unlock()
		start, end, ok := parseTestRange(r.Header.Get("Range"))
		if !ok {
			http.Error(w, "range required", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		body := make([]byte, end-start+1)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/26", start, end))
		w.Header().Set("Content-Length", fmt.Sprint(len(body)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	ranges := make([]protocol.DownloadRange, 4)
	for i := range ranges {
		off := int64(i * 6)
		ranges[i] = protocol.DownloadRange{Index: i, Offset: off, End: off + 5, Size: 6, PrimaryMirror: 0, MirrorIndexes: []int{0}}
	}
	plan := downloadRoutingPlan(
		[]protocol.DownloadMirror{{Index: 0, NodeID: "node-a", URL: srv.URL + "/file", MaxParallel: 2, SupportsRange: true}},
		ranges,
	)
	d := &downloader{opts: options{parallel: 2, retries: 0, requestTimeout: 3 * time.Second}, client: srv.Client()}
	out := filepath.Join(t.TempDir(), "out.bin")
	if err := d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: out}); err != nil {
		t.Fatalf("downloadPlanToFile: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if maxActive > 2 {
		t.Fatalf("maxActive=%d, want <= 2", maxActive)
	}
	if hits["primary"] != 4 {
		t.Fatalf("hits=%v, want 4", hits)
	}
}

func TestDownloadResumeRejectsChangedETag(t *testing.T) {
	payload := []byte("abcdefghijklmnopqrstuvwxyz")
	var mu sync.Mutex
	requests := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests[r.Header.Get("Range")]++
		mu.Unlock()
		start, end, ok := parseTestRange(r.Header.Get("Range"))
		if !ok {
			http.Error(w, "range required", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.Header().Set("Content-Length", fmt.Sprint(end-start+1))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}))
	defer srv.Close()

	plan := downloadRoutingPlan(
		[]protocol.DownloadMirror{{Index: 0, URL: srv.URL, MaxParallel: 2, SupportsRange: true}},
		[]protocol.DownloadRange{
			{Index: 0, Offset: 0, End: 12, Size: 13, PrimaryMirror: 0},
			{Index: 1, Offset: 13, End: 25, Size: 13, PrimaryMirror: 0},
		},
	)
	plan.ETag = `"new-digest"`
	dir := t.TempDir()
	out := filepath.Join(dir, "etag.bin")
	if err := os.WriteFile(out+".idoud.part", payload, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := saveDownloadResumeState(out+".idoud.part.json", downloadResumeState{
		Version: 1, FileID: plan.FileID, Size: plan.Size, ETag: `"old-digest"`,
		Completed: map[string]bool{downloadRangeKey(plan.Ranges[0]): true, downloadRangeKey(plan.Ranges[1]): true},
	}); err != nil {
		t.Fatal(err)
	}
	d := &downloader{opts: options{parallel: 2, retries: 0, requestTimeout: time.Second}, client: srv.Client()}
	if err := d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: out}); err != nil {
		t.Fatalf("downloadPlanToFile: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if requests["bytes=0-12"] != 1 || requests["bytes=13-25"] != 1 {
		t.Fatalf("requests=%v, want full re-download after ETag change", requests)
	}
}

func TestDownloadRankingPreservesTiesAndRetryEligibility(t *testing.T) {
	plan := protocol.DownloadPlan{Mirrors: adaptiveTestMirrors(4, 2)}
	r := protocol.DownloadRange{PrimaryMirror: 2, MirrorIndexes: []int{0, 1, 2, 3}}
	d := new(downloader)
	d.ensureRouteState()
	for i, speed := range []int64{10, 20, 20, 30} {
		d.downloadRoutes.record(routeOriginKey(plan.Mirrors[i].URL), speed, time.Second, true)
	}
	indexes := eligibleDownloadMirrors(plan, r)
	tried := make(map[int]struct{})
	for _, want := range []int{3, 2, 1, 0} {
		candidates := d.downloadCandidatesForAttempt(t.Context(), plan, indexes, tried)
		got := d.reserveDownloadMirror(plan, r, candidates)
		if got != want {
			t.Fatalf("after %v reserved %d, want %d", tried, got, want)
		}
		d.downloadRoutes.end(routeOriginKey(plan.Mirrors[got].URL))
		tried[got] = struct{}{}
	}
	if fmt.Sprint(indexes) != "[2 0 1 3]" {
		t.Fatalf("mutated eligible mirrors: %v", indexes)
	}
}

func TestDownloadConcurrentReservationsShareOriginLimit(t *testing.T) {
	plan := protocol.DownloadPlan{Mirrors: []protocol.DownloadMirror{
		{URL: "https://a.example/one", MaxParallel: 2, NodeID: "a"},
		{URL: "https://a.example/two", MaxParallel: 8, NodeID: "a"},
		{URL: "https://b.example/three", MaxParallel: 3, NodeID: "b"},
	}}
	d := new(downloader)
	d.ensureRouteState()
	for _, mirror := range plan.Mirrors {
		d.downloadRoutes.setOriginCap(routeOriginKey(mirror.URL), mirror.MaxParallel)
	}
	// Hold all admitted slots until every worker has selected a route.
	const workers = 32
	start := make(chan struct{})
	chosen := make(chan int, workers)
	for range workers {
		go func() {
			<-start
			chosen <- d.reserveDownloadMirror(plan, protocol.DownloadRange{}, []int{0, 1, 2})
		}()
	}
	close(start)
	var a, b int
	for range workers {
		switch idx := <-chosen; idx {
		case 0, 1:
			a++
		case 2:
			b++
		case -1:
		default:
			t.Fatalf("unexpected mirror %d", idx)
		}
	}
	if a != 2 || b != 3 {
		t.Fatalf("admitted %d requests to A and %d to B, want 2 and 3", a, b)
	}
	d.downloadRoutes.end("https://a.example")
	if got := d.reserveDownloadMirror(plan, protocol.DownloadRange{}, []int{1, 2}); got != 1 {
		t.Fatalf("reserved %d after A released one slot, want its authorized alias", got)
	}
}

func TestDownloadMasterFallbackIsLastTierWithStaleNodeID(t *testing.T) {
	plan := protocol.DownloadPlan{Mirrors: []protocol.DownloadMirror{
		{NodeID: "node", URL: "https://node.example/file", FailoverPriority: 0, SupportsRange: true},
		{NodeID: "stale", URL: "https://master.example/file?fallback=master", FailoverPriority: 0, SupportsRange: true},
	}}
	r := protocol.DownloadRange{Index: 0, Offset: 0, End: 0, Size: 1, PrimaryMirror: 1, MirrorIndexes: []int{1, 0}}
	got := eligibleDownloadMirrors(plan, r)
	if len(got) != 2 || got[0] != 0 || got[1] != 1 {
		t.Fatalf("eligible=%v, want node (0) before master fallback (1)", got)
	}
}

func TestDownloadEscapedMasterKeyStaysLast(t *testing.T) {
	plan := protocol.DownloadPlan{Mirrors: adaptiveTestMirrors(2, 1)}
	plan.Mirrors[0].URL += "?part=1&fall%62ack=MASTER"
	plan.Mirrors[1].URL += "?part=1"
	got := eligibleDownloadMirrors(plan, protocol.DownloadRange{PrimaryMirror: 0})
	if len(got) != 2 || got[0] != 1 || got[1] != 0 {
		t.Fatalf("eligible=%v, want node before master", got)
	}
}

func TestAppendEligibleDownloadMirrorsDeduplicatesExplicitList(t *testing.T) {
	plan := protocol.DownloadPlan{Mirrors: make([]protocol.DownloadMirror, 4)}
	for i := range plan.Mirrors {
		plan.Mirrors[i].SupportsRange = true
	}
	r := protocol.DownloadRange{MirrorIndexes: []int{3, 3, 1, 3, 1, -1, 9, 0}}
	got := appendEligibleDownloadMirrors(nil, plan, r)
	if len(got) != 3 || got[0] != 3 || got[1] != 1 || got[2] != 0 {
		t.Fatalf("eligible=%v, want unique [3 1 0]", got)
	}
	dst := []int{2}
	got = appendEligibleDownloadMirrors(dst, plan, r)
	if len(got) != 4 || got[0] != 2 || got[1] != 3 || got[2] != 1 || got[3] != 0 {
		t.Fatalf("eligible with existing dst=%v, want [2 3 1 0]", got)
	}
}

func adaptiveTestMirrors(count, maxParallel int) []protocol.DownloadMirror {
	mirrors := make([]protocol.DownloadMirror, count)
	for i := range mirrors {
		mirrors[i] = protocol.DownloadMirror{
			Index: i, NodeID: fmt.Sprintf("node-%d", i),
			URL:         fmt.Sprintf("https://node-%d.example/file", i),
			MaxParallel: maxParallel, SupportsRange: true,
		}
	}
	return mirrors
}

func adaptiveTestRanges(count int) []protocol.DownloadRange {
	ranges := make([]protocol.DownloadRange, count)
	for i := range ranges {
		ranges[i] = protocol.DownloadRange{Index: i, Offset: int64(i), End: int64(i), Size: 1, PrimaryMirror: i}
	}
	return ranges
}

func TestAdaptiveDownloadParallelAdvertisedBounds(t *testing.T) {
	for _, tc := range []struct {
		name            string
		mirrors, ranges int
		want            int
	}{
		{"advertised 40", 10, 40, 40},
		{"advertised 100", 25, 100, 100},
		{"advertised 200", 50, 200, 200},
		{"clamped above 200", 60, 240, 200},
		{"below legacy", 1, 4, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := protocol.DownloadPlan{Mirrors: adaptiveTestMirrors(tc.mirrors, 4), Ranges: adaptiveTestRanges(tc.ranges)}
			if got := adaptiveDownloadParallel(plan, plan.Ranges); got != tc.want {
				t.Fatalf("adaptive workers=%d, want %d", got, tc.want)
			}
		})
	}
}

func TestAdaptiveDownloadParallelMetadataControls(t *testing.T) {
	node := func(maxParallel int, supports bool) protocol.DownloadMirror {
		return protocol.DownloadMirror{Index: 0, NodeID: "node", URL: "https://node.example/file", MaxParallel: maxParallel, SupportsRange: supports}
	}
	standby := protocol.DownloadMirror{Index: 1, URL: "https://standby.example/file", MaxParallel: 100, SupportsRange: true, FailoverPriority: 10}
	master := protocol.DownloadMirror{Index: 2, URL: "https://master.example/file?fallback=master", MaxParallel: 100, SupportsRange: true}
	rangeOne := func(index int) []protocol.DownloadRange {
		return []protocol.DownloadRange{{Index: 0, Offset: 0, End: 0, Size: 1, MirrorIndexes: []int{index}}}
	}
	for _, tc := range []struct {
		name    string
		mirrors []protocol.DownloadMirror
		ranges  []protocol.DownloadRange
		want    int
	}{
		{"node beats standby and master", []protocol.DownloadMirror{node(4, true), standby, master},
			[]protocol.DownloadRange{{Index: 0, Offset: 0, End: 0, Size: 1, MirrorIndexes: []int{0, 1, 2}}}, 4},
		{"master only", []protocol.DownloadMirror{master}, rangeOne(0), defaultDownloadParallel},
		{"standby only", []protocol.DownloadMirror{standby}, rangeOne(0), 100},
		{"legacy missing cap", []protocol.DownloadMirror{node(0, true)}, rangeOne(0), defaultDownloadParallel},
		{"negative cap", []protocol.DownloadMirror{node(-1, true)}, rangeOne(0), defaultDownloadParallel},
		{"unsupported only", []protocol.DownloadMirror{node(4, false)}, rangeOne(0), defaultDownloadParallel},
		{"unsupported excluded", []protocol.DownloadMirror{node(4, true), protocol.DownloadMirror{Index: 1, NodeID: "other", URL: "https://other.example/file", MaxParallel: 100, SupportsRange: false}},
			[]protocol.DownloadRange{{Index: 0, Offset: 0, End: 0, Size: 1, MirrorIndexes: []int{0, 1}}}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := protocol.DownloadPlan{Mirrors: tc.mirrors, Ranges: tc.ranges}
			if got := adaptiveDownloadParallel(plan, tc.ranges); got != tc.want {
				t.Fatalf("adaptive workers=%d, want %d", got, tc.want)
			}
		})
	}
}

func TestAdaptiveDownloadParallelRangeSubsetsAndAliases(t *testing.T) {
	plan := protocol.DownloadPlan{Mirrors: adaptiveTestMirrors(4, 4), Ranges: []protocol.DownloadRange{
		{Index: 0, Offset: 0, End: 0, Size: 1, MirrorIndexes: []int{0, 1}},
		{Index: 1, Offset: 1, End: 1, Size: 1, MirrorIndexes: []int{2}},
		{Index: 2, Offset: 2, End: 2, Size: 1, MirrorIndexes: []int{2, 0, 0, 99, -1}},
	}}
	if got := adaptiveDownloadParallel(plan, plan.Ranges); got != 12 {
		t.Fatalf("subset adaptive workers=%d, want 12 (only origins 0,1,2)", got)
	}
	alias := protocol.DownloadPlan{Mirrors: []protocol.DownloadMirror{
		{Index: 0, NodeID: "a", URL: "https://alias.example/one", MaxParallel: 4, SupportsRange: true},
		{Index: 1, NodeID: "b", URL: "https://alias.example/two", MaxParallel: 4, SupportsRange: true},
	}, Ranges: []protocol.DownloadRange{{Index: 0, Offset: 0, End: 0, Size: 1, MirrorIndexes: []int{0, 1}}}}
	if got := adaptiveDownloadParallel(alias, alias.Ranges); got != 4 {
		t.Fatalf("alias adaptive workers=%d, want one origin cap of 4", got)
	}
	conflict := alias
	conflict.Mirrors = append([]protocol.DownloadMirror(nil), alias.Mirrors...)
	conflict.Mirrors[1].MaxParallel = 8
	if got := adaptiveDownloadParallel(conflict, conflict.Ranges); got != defaultDownloadParallel {
		t.Fatalf("conflicting alias caps adaptive workers=%d, want legacy %d", got, defaultDownloadParallel)
	}
	if got := adaptiveDownloadParallel(protocol.DownloadPlan{Mirrors: adaptiveTestMirrors(4, 4)}, nil); got != defaultDownloadParallel {
		t.Fatalf("empty pending adaptive workers=%d, want legacy %d", got, defaultDownloadParallel)
	}
	noMirrors := protocol.DownloadPlan{Ranges: plan.Ranges}
	if got := adaptiveDownloadParallel(noMirrors, noMirrors.Ranges); got != defaultDownloadParallel {
		t.Fatalf("no mirrors adaptive workers=%d, want legacy %d", got, defaultDownloadParallel)
	}
}

func TestDownloadWorkerCountHonorsExplicitAndPending(t *testing.T) {
	plan := protocol.DownloadPlan{Mirrors: adaptiveTestMirrors(10, 4), Ranges: adaptiveTestRanges(40)}
	explicit := &downloader{opts: options{download: true, parallel: 7, parallelExplicit: true}}
	if got := explicit.downloadWorkerCount(plan, plan.Ranges); got != 7 {
		t.Fatalf("explicit workers=%d, want 7", got)
	}
	if got := downloadTransportParallel(explicit.opts); got != 7 {
		t.Fatalf("explicit transport=%d, want 7", got)
	}
	explicitDefault := &downloader{opts: options{download: true, parallel: defaultDownloadParallel, parallelExplicit: true}}
	if got := explicitDefault.downloadWorkerCount(plan, plan.Ranges); got != defaultDownloadParallel {
		t.Fatalf("explicit default workers=%d, want %d", got, defaultDownloadParallel)
	}
	if got := downloadTransportParallel(explicitDefault.opts); got != defaultDownloadParallel {
		t.Fatalf("explicit default transport=%d, want %d", got, defaultDownloadParallel)
	}
	legacy := &downloader{opts: options{parallel: 2}}
	if got := legacy.downloadWorkerCount(plan, plan.Ranges); got != 2 {
		t.Fatalf("legacy workers=%d, want 2", got)
	}
	if got := downloadTransportParallel(legacy.opts); got != 2 {
		t.Fatalf("legacy transport=%d, want 2", got)
	}
	adaptive := &downloader{opts: options{download: true, parallel: defaultDownloadParallel}}
	if got := adaptive.downloadWorkerCount(plan, plan.Ranges); got != 40 {
		t.Fatalf("adaptive workers=%d, want 40", got)
	}
	if got := downloadTransportParallel(adaptive.opts); got != maxAdaptiveDownloadParallel {
		t.Fatalf("adaptive transport=%d, want %d", got, maxAdaptiveDownloadParallel)
	}
	if got := adaptive.downloadWorkerCount(plan, plan.Ranges[:3]); got != 3 {
		t.Fatalf("pending-bound workers=%d, want 3", got)
	}
	zero := &downloader{opts: options{}}
	if got := zero.downloadWorkerCount(plan, plan.Ranges); got != 1 {
		t.Fatalf("zero-value workers=%d, want 1", got)
	}
}

func TestDownloadProgressReportsAdaptiveWorkers(t *testing.T) {
	plan := protocol.DownloadPlan{FileID: "ui", FileName: "ui.bin", Size: 40, Mirrors: adaptiveTestMirrors(10, 4), Ranges: adaptiveTestRanges(40)}
	for _, tc := range []struct {
		pending []protocol.DownloadRange
		want    string
	}{
		{plan.Ranges, "40 workers"},
		{plan.Ranges[:3], "3 workers"},
		{nil, "0 workers"},
	} {
		ui := newTransferUI(transferUIConfig{enabled: true, writer: io.Discard, width: func() int { return 200 }})
		d := &downloader{opts: options{download: true, parallel: defaultDownloadParallel}, ui: ui}
		d.configureDownloadProgress(plan, tc.pending)
		ui.detailsMu.RLock()
		detail := ui.planDetail
		ui.detailsMu.RUnlock()
		if !strings.Contains(detail, tc.want) {
			t.Fatalf("pending=%d plan detail=%q, want %q", len(tc.pending), detail, tc.want)
		}
	}
}

func TestDownloadAdaptiveWorkersReachAdvertisedConcurrency(t *testing.T) {
	for _, workers := range []int{100, 200} {
		t.Run(fmt.Sprintf("%d", workers), func(t *testing.T) {
			origins := workers / 4
			payload := make([]byte, workers)
			for i := range payload {
				payload[i] = byte(i)
			}
			mirrors := make([]protocol.DownloadMirror, origins)
			for i := range mirrors {
				mirrors[i] = protocol.DownloadMirror{Index: i, NodeID: fmt.Sprintf("node-%d", i),
					URL: fmt.Sprintf("https://node-%d.example/file", i), MaxParallel: 4, SupportsRange: true}
			}
			ranges := make([]protocol.DownloadRange, workers)
			for i := range ranges {
				ranges[i] = protocol.DownloadRange{Index: i, Offset: int64(i), End: int64(i), Size: 1, PrimaryMirror: i % origins}
			}
			plan := protocol.DownloadPlan{FileID: "adaptive-concurrency", FileName: "adaptive.bin", Size: int64(workers), Mirrors: mirrors, Ranges: ranges}
			var active, maxActive, requests atomic.Int64
			reached := make(chan struct{}, 1)
			release := make(chan struct{})
			transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == "/v1/health" {
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
				}
				start, end, ok := parseTestRange(req.Header.Get("Range"))
				if !ok || start != end || start < 0 || end >= len(payload) {
					return nil, fmt.Errorf("unexpected range %q", req.Header.Get("Range"))
				}
				requests.Add(1)
				n := active.Add(1)
				for {
					old := maxActive.Load()
					if n <= old || maxActive.CompareAndSwap(old, n) {
						break
					}
				}
				if int(n) == workers {
					select {
					case reached <- struct{}{}:
					default:
					}
				}
				<-release
				active.Add(-1)
				body := payload[start : end+1]
				return &http.Response{
					StatusCode:    http.StatusPartialContent,
					ContentLength: int64(len(body)),
					Header:        http.Header{"Content-Range": []string{fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload))}},
					Body:          io.NopCloser(bytes.NewReader(body)),
				}, nil
			})
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			d := &downloader{opts: options{download: true, parallel: defaultDownloadParallel, retries: 0, requestTimeout: 30 * time.Second},
				client: &http.Client{Transport: transport}}
			out := filepath.Join(t.TempDir(), "out.bin")
			done := make(chan error, 1)
			go func() { done <- d.downloadPlanToFile(ctx, plan, &downloadDestination{path: out}) }()
			select {
			case <-reached:
			case <-ctx.Done():
				cancel()
				close(release)
				<-done
				t.Fatalf("concurrency stopped at %d, want %d", maxActive.Load(), workers)
			}
			if got := maxActive.Load(); got != int64(workers) {
				close(release)
				<-done
				t.Fatalf("peak concurrency=%d, want %d", got, workers)
			}
			close(release)
			if err := <-done; err != nil {
				t.Fatalf("downloadPlanToFile: %v", err)
			}
			got, err := os.ReadFile(out)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("downloaded bytes differ: got %d bytes", len(got))
			}
			if requests.Load() != int64(workers) {
				t.Fatalf("range requests=%d, want %d", requests.Load(), workers)
			}
		})
	}
}

func TestDownloadProbeLeadAndBound(t *testing.T) {
	const bURL = "https://b.example/file"
	const aURL = "https://a.example/file"
	d := &downloader{routes: newRouteCircuitSet()}
	plan := protocol.DownloadPlan{
		Mirrors: []protocol.DownloadMirror{
			{Index: 0, NodeID: "node-b", URL: bURL, SupportsRange: true},
			{Index: 1, NodeID: "node-a", URL: aURL, SupportsRange: true},
		},
		Ranges: []protocol.DownloadRange{
			{Index: 4, PrimaryMirror: 0},
			{Index: 7, PrimaryMirror: 1},
		},
	}
	// The B primary is held by a probe, so the A primary must lead the wave.
	d.routes.probing(bURL, time.Now().Add(time.Minute))
	wave := []protocol.DownloadRange{plan.Ranges[0], plan.Ranges[1]}
	if lead := d.downloadProbeLead(plan, wave); lead != 7 {
		t.Fatalf("downloadProbeLead=%d, want 7", lead)
	}

	blocked := map[string]chan struct{}{routeOriginKey(bURL): make(chan struct{})}
	waitBounded := func(name string, call func()) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			call()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatalf("waitDownloadPrimary did not return (%s)", name)
		}
	}
	// A canceled context releases the wait even with a long deadline.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	waitBounded("canceled context", func() {
		waitDownloadPrimary(ctx, plan, plan.Ranges[0], blocked, time.Now().Add(time.Hour))
	})
	// A short deadline fires even though the probe channel stays stuck.
	waitBounded("short deadline", func() {
		until := time.Now().Add(10 * time.Millisecond)
		waitDownloadPrimary(context.Background(), plan, plan.Ranges[0], blocked, until)
		if time.Now().Before(until) {
			t.Error("returned before deadline while probe was pending")
		}
	})
}
