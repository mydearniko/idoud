package cli

import (
	"bytes"
	"context"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

func TestCanonicalAliasOriginValidation(t *testing.T) {
	valid := map[string]string{
		"https://a.example":      "https://a.example",
		"HTTPS://A.EXAMPLE:443/": "https://a.example",
		"https://a.example:8443": "https://a.example:8443",
	}
	for raw, want := range valid {
		got, err := canonicalAliasOrigin(raw)
		requireNoError(t, err, "")
		if got != want {
			t.Fatalf("canonicalAliasOrigin(%q)=%q, want %q", raw, got, want)
		}
	}
	for _, raw := range []string{
		"http://a.example", "ftp://a.example", "https://user@a.example",
		"https://a.example/path", "https://a.example?x=1", "https://a.example#frag",
	} {
		if _, err := canonicalAliasOrigin(raw); err == nil {
			t.Fatalf("canonicalAliasOrigin(%q) accepted invalid alias", raw)
		}
	}
}

func TestAliasPlanDedupesByCanonicalOriginAndRetainsPublicURL(t *testing.T) {
	base, err := url.Parse("https://idoud.cc")
	requireNoError(t, err, "")
	u := &uploader{opts: options{serverBase: base, chunkSize: defaultChunkSize}}
	src := &sourceFile{uploadName: "file.bin"}
	err = u.applyUploadPreparePlan(src, protocol.UploadPrepareResponse{
		URL: "https://idoud.cc/AbC123/file.bin", UploadPath: "/AbC123/file.bin",
		ChunkSize: defaultChunkSize,
		Nodes: []protocol.UploadPrepareNode{{
			ID: "node-a", PublicURL: "https://a.example", MaxParallel: 2,
			UploadURLs: []string{"https://a1.example", "HTTPS://A.EXAMPLE:443/", "https://a1.example:443/"},
		}},
	})
	requireNoError(t, err, "")
	if len(src.uploadAliasTargets[0]) != 2 {
		t.Fatalf("aliases=%d, want 2 (deduped) %v", len(src.uploadAliasTargets[0]), src.uploadAliasTargets[0])
	}
	if got := src.uploadAliasTargets[0][0].parsedURL.Host; got != "a.example" {
		t.Fatalf("retained public URL host=%q, want a.example", got)
	}
}

// 40 MiB at the production chunk size is five parts, so it stays on the
// canonical origin when healthy; a failure still tries the sibling alias.
func TestFortyMiBKeepsCanonicalThenSiblingAlias(t *testing.T) {
	u, src := aliasPlan(t, []int{0, 1})
	src.knownSize = true
	u.opts.chunkSize = 10485689
	src.size = 40 * 1024 * 1024
	group := src.uploadAliasTargets[0]
	u.ensureRouteState()
	target, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "")
	if target.rawURL != group[0].rawURL {
		t.Fatalf("40 MiB target=%s, want canonical %s", target.rawURL, group[0].rawURL)
	}
	u.routes.failure(group[0].rawURL, http.StatusServiceUnavailable, nil)
	target, err = u.selectUploadRoute(src, 0)
	requireNoError(t, err, "")
	if target.rawURL != group[1].rawURL {
		t.Fatalf("retry target=%s, want sibling alias %s", target.rawURL, group[1].rawURL)
	}
}

// A serial stream still fails over to a sibling of its assigned node.
func TestP1UsesCanonicalWithAliasFailover(t *testing.T) {
	u, src := aliasPlan(t, []int{1, 0})
	u.opts.parallel = 1
	u.ensureRouteState()
	// Chunk 0 is scheduled on physical node 1.
	group := src.uploadAliasTargets[1]
	target, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "")
	if target.rawURL != group[0].rawURL {
		t.Fatalf("p1 target=%s, want canonical %s", target.rawURL, group[0].rawURL)
	}
	u.routes.failure(group[0].rawURL, http.StatusServiceUnavailable, nil)
	target, err = u.selectUploadRoute(src, 0)
	requireNoError(t, err, "")
	if target.rawURL != group[1].rawURL {
		t.Fatalf("p1 retry=%s, want sibling alias %s", target.rawURL, group[1].rawURL)
	}
}

func TestConfiguredGatesAreNotResetByDuplicateConfigure(t *testing.T) {
	_, src := aliasPlan(t, []int{0})
	limits := newRouteLimiterSet()
	limits.configure(allUploadRouteTargets(src))
	releases := make([]func(), 0, len(src.uploadAliasTargets[0]))
	for _, target := range src.uploadAliasTargets[0][:2] {
		release, err := limits.acquireTarget(context.Background(), target)
		requireNoError(t, err, "")
		releases = append(releases, release)
	}
	limits.configure(allUploadRouteTargets(src))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err := limits.acquireTarget(ctx, src.uploadAliasTargets[0][0])
	if err == nil {
		cancel()
		t.Fatal("duplicate configure reset an occupied gate")
	}
	for _, release := range releases {
		release()
	}
}

func TestAliasPlanDisablesSpeculativeHedge(t *testing.T) {
	u, _ := aliasPlan(t, []int{0})
	u.opts.hedgeDelay = time.Nanosecond
	var calls atomic.Int64
	fn := func(context.Context, int) (string, int, error) {
		calls.Add(1)
		return "", http.StatusOK, nil
	}
	_, _, err := u.doChunkAttempt(context.Background(), 0, false, 0, fn)
	requireNoError(t, err, "")
	if got := calls.Load(); got != 1 {
		t.Fatalf("alias plan hedge calls=%d, want 1", got)
	}
}

func TestFallbackAliasesSharePhysicalLimit(t *testing.T) {
	base, err := url.Parse("https://idoud.cc")
	requireNoError(t, err, "")
	u := &uploader{opts: options{serverBase: base, chunkSize: defaultChunkSize}}
	src := &sourceFile{uploadName: "file.bin"}
	err = u.applyUploadPreparePlan(src, protocol.UploadPrepareResponse{
		URL: "https://idoud.cc/AbC123/file.bin", UploadPath: "/AbC123/file.bin",
		ChunkSize: defaultChunkSize,
		Nodes: []protocol.UploadPrepareNode{{
			ID: "primary", PublicURL: "https://primary.example", MaxParallel: 2,
		}},
		FallbackNodes: []protocol.UploadPrepareNode{{
			ID: "standby", PublicURL: "https://standby.example", MaxParallel: 1,
			UploadURLs: []string{"https://standby.example", "https://standby2.example"},
		}},
	})
	requireNoError(t, err, "")
	limits := newRouteLimiterSet()
	limits.configure(allUploadRouteTargets(src))
	release, err := limits.acquireTarget(context.Background(), src.uploadFallbackTargets[0])
	requireNoError(t, err, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err = limits.acquireTarget(ctx, src.uploadFallbackTargets[1])
	if err == nil {
		cancel()
		release()
		t.Fatal("fallback aliases bypassed shared physical limit")
	}
	release()
}

func TestLegacyHTTPPublicURLRetainedWithoutAliases(t *testing.T) {
	u := &uploader{opts: options{chunkSize: defaultChunkSize}}
	src := &sourceFile{uploadName: "file.bin"}
	err := u.applyUploadPreparePlan(src, protocol.UploadPrepareResponse{
		URL: "http://master.example/AbC123/file.bin", UploadPath: "/AbC123/file.bin",
		ChunkSize: defaultChunkSize,
		Nodes: []protocol.UploadPrepareNode{{
			ID: "legacy", PublicURL: "http://node.example", MaxParallel: 2,
		}},
	})
	requireNoError(t, err, "")
	if len(src.uploadRouteTargets) != 1 || !strings.HasPrefix(src.uploadRouteTargets[0].rawURL, "http://node.example/") {
		t.Fatalf("legacy HTTP route lost: %+v", src.uploadRouteTargets)
	}
	if u.aliasPlan || len(src.uploadAliasTargets) != 0 {
		t.Fatal("no-alias plan enabled alias mode")
	}
}

func TestSingleNodeAliasPlanKeepsCanonicalWithoutExplicitRing(t *testing.T) {
	u := &uploader{opts: options{chunkSize: defaultChunkSize, parallel: 2}}
	src := &sourceFile{uploadName: "file.bin"}
	requireNoError(t, u.applyUploadPreparePlan(src, protocol.UploadPrepareResponse{
		URL: "https://idoud.cc/AbC123/file.bin", UploadPath: "/AbC123/file.bin",
		ChunkSize: defaultChunkSize, TargetSchedule: []int{0},
		Nodes: []protocol.UploadPrepareNode{{
			ID: "a", PublicURL: "https://a.example", MaxParallel: 2,
			UploadURLs: []string{"https://a1.example", "https://a2.example"},
		}},
	}), "")
	u.ensureRouteState()
	canonical := src.uploadAliasTargets[0][0].rawURL
	for i := int64(0); i < 6; i++ {
		target, err := u.selectUploadRoute(src, i)
		requireNoError(t, err, "")
		failIf(t, target.rawURL != canonical, "chunk %d selected %s instead of the public origin", i, target.rawURL)
	}
}

func TestBlankNodeIDAliasGroupHasStableKey(t *testing.T) {
	base, err := url.Parse("https://idoud.cc")
	requireNoError(t, err, "")
	u := &uploader{opts: options{serverBase: base, chunkSize: defaultChunkSize}}
	src := &sourceFile{uploadName: "file.bin"}
	err = u.applyUploadPreparePlan(src, protocol.UploadPrepareResponse{
		URL: "https://idoud.cc/AbC123/file.bin", UploadPath: "/AbC123/file.bin",
		ChunkSize: defaultChunkSize,
		Nodes: []protocol.UploadPrepareNode{{
			ID: "", PublicURL: "https://a.example", MaxParallel: 2,
			UploadURLs: []string{"https://a.example", "https://a2.example"},
		}},
	})
	requireNoError(t, err, "")
	group := src.uploadAliasTargets[0]
	if group[0].nodeID == "" || group[0].nodeID != group[1].nodeID {
		t.Fatalf("blank node ID aliases lost shared key: %q / %q", group[0].nodeID, group[1].nodeID)
	}
	limits := newRouteLimiterSet()
	limits.configure(allUploadRouteTargets(src))
	release, err := limits.acquireTarget(context.Background(), group[0])
	requireNoError(t, err, "")
	defer release()
	releaseSecond, err := limits.acquireTarget(context.Background(), group[1])
	requireNoError(t, err, "")
	defer releaseSecond()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	unexpectedRelease, err := limits.acquireTarget(ctx, group[1])
	if err == nil {
		unexpectedRelease()
		t.Fatal("blank node ID aliases bypassed shared node cap")
	}
}

func TestFallbackOnlyAliasesDisableHedge(t *testing.T) {
	base, err := url.Parse("https://idoud.cc")
	requireNoError(t, err, "")
	u := &uploader{opts: options{serverBase: base, chunkSize: defaultChunkSize, hedgeDelay: time.Nanosecond}}
	src := &sourceFile{uploadName: "file.bin"}
	err = u.applyUploadPreparePlan(src, protocol.UploadPrepareResponse{
		URL: "https://idoud.cc/AbC123/file.bin", UploadPath: "/AbC123/file.bin",
		ChunkSize: defaultChunkSize,
		Nodes: []protocol.UploadPrepareNode{{
			ID: "primary", PublicURL: "https://primary.example", MaxParallel: 2,
		}},
		FallbackNodes: []protocol.UploadPrepareNode{{
			ID: "standby", PublicURL: "https://standby.example", MaxParallel: 2,
			UploadURLs: []string{"https://standby.example", "https://standby2.example"},
		}},
	})
	requireNoError(t, err, "")
	if !u.aliasPlan {
		t.Fatal("fallback-only aliases did not activate alias mode")
	}
	var calls atomic.Int64
	fn := func(context.Context, int) (string, int, error) {
		calls.Add(1)
		return "", http.StatusOK, nil
	}
	_, _, err = u.doChunkAttempt(context.Background(), 0, false, 0, fn)
	requireNoError(t, err, "")
	if got := calls.Load(); got != 1 {
		t.Fatalf("fallback-only hedge calls=%d, want 1", got)
	}
}

func aliasPlan(t *testing.T, schedule []int) (*uploader, *sourceFile) {
	t.Helper()
	base, err := url.Parse("https://idoud.cc")
	requireNoError(t, err, "")
	u := &uploader{opts: options{serverBase: base, parallel: 8, chunkSize: defaultChunkSize}}
	src := &sourceFile{uploadName: "file.bin"}
	err = u.applyUploadPreparePlan(src, protocol.UploadPrepareResponse{
		URL:            "https://idoud.cc/AbC123/file.bin",
		UploadPath:     "/AbC123/file.bin",
		ChunkSize:      defaultChunkSize,
		TargetSchedule: schedule,
		Nodes: []protocol.UploadPrepareNode{
			{
				ID: "node-a", PublicURL: "https://a.example", MaxParallel: 2,
				UploadURLs: []string{"https://a.example", "https://a1.example", "https://a2.example"},
			},
			{
				ID: "node-b", PublicURL: "https://b.example", MaxParallel: 2,
				UploadURLs: []string{"https://b.example", "https://b1.example", "https://b2.example"},
			},
		},
	})
	requireNoError(t, err, "")
	return u, src
}

func TestAliasPlanPreservesScheduleAndPhysicalLimits(t *testing.T) {
	u, src := aliasPlan(t, []int{1, 0})
	if !u.aliasPlan || len(src.uploadRouteTargets) != 6 || len(src.uploadAliasTargets) != 2 {
		t.Fatalf("alias plan targets=%d groups=%d aliasPlan=%t", len(src.uploadRouteTargets), len(src.uploadAliasTargets), u.aliasPlan)
	}
	if got := u.effectiveUploadParallel(); got != 4 {
		t.Fatalf("effective parallel=%d, want 4 (physical node limits, not per-alias)", got)
	}
	if len(src.uploadTargetSchedule) != 2 || src.uploadTargetSchedule[0] != 1 || src.uploadTargetSchedule[1] != 0 {
		t.Fatalf("schedule mutated: %v", src.uploadTargetSchedule)
	}
	// All aliases of a physical node share the node ID.
	for nodeIndex, group := range src.uploadAliasTargets {
		for _, target := range group {
			if target.nodeIndex != nodeIndex || target.nodeID != src.uploadAliasTargets[nodeIndex][0].nodeID {
				t.Fatalf("target %s lost physical identity: %+v", target.rawURL, target)
			}
		}
	}
}

func TestAliasPlanUsesCanonicalOriginOfScheduledNode(t *testing.T) {
	u, src := aliasPlan(t, []int{0, 1})
	src.knownSize = true
	src.size = 16 * u.opts.chunkSize
	u.opts.parallel = 4
	u.ensureRouteState()
	for i := int64(0); i < 8; i++ {
		target, err := u.selectUploadRoute(src, i)
		requireNoError(t, err, "")
		want := src.uploadAliasTargets[i%2][0]
		failIf(t, target.rawURL != want.rawURL, "chunk %d selected %s, want %s", i, target.rawURL, want.rawURL)
	}
}

func TestAliasPlanFailureSwitchesAliasBeforeNode(t *testing.T) {
	u, src := aliasPlan(t, []int{0})
	u.ensureRouteState()
	// Kill one alias origin of node-a. The next attempt must use the sibling
	// alias, not node-b, fallback or master.
	first := src.uploadAliasTargets[0][0]
	u.routes.failure(first.rawURL, http.StatusBadGateway, nil)
	target, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "")
	if target.rawURL == first.rawURL || target.nodeID != "node-a" || target.fallback || target.master {
		t.Fatalf("retry target=%+v, want healthy sibling alias of node-a", target)
	}
	// Kill every remaining alias; only then may the scheduler leave the node.
	for _, sibling := range src.uploadAliasTargets[0][1:] {
		u.routes.failure(sibling.rawURL, http.StatusBadGateway, nil)
	}
	target, err = u.selectUploadRoute(src, 0)
	requireNoError(t, err, "")
	if target.nodeID == "node-a" {
		t.Fatalf("retry stayed on fully unhealthy node-a: %+v", target)
	}
}

func TestAliasPlanLimitsConcurrencyAcrossAliases(t *testing.T) {
	_, src := aliasPlan(t, []int{0})
	limits := newRouteLimiterSet()
	limits.configure(allUploadRouteTargets(src))
	release1, err := limits.acquireTarget(context.Background(), src.uploadAliasTargets[0][0])
	requireNoError(t, err, "")
	release2, err := limits.acquireTarget(context.Background(), src.uploadAliasTargets[0][1])
	requireNoError(t, err, "")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err = limits.acquireTarget(ctx, src.uploadAliasTargets[0][0])
	failIf(t, err == nil, "node-wide limit was bypassed by a third alias")
	release1()
	release2()
}

func TestAliasCooldownCannotBeBypassedBySiblingAlias(t *testing.T) {
	u, src := aliasPlan(t, []int{0})
	u.ensureRouteState()
	first := src.uploadAliasTargets[0][0]
	reqErr := &requestError{
		status: http.StatusTooManyRequests, retryAfter: 200 * time.Millisecond,
		retryAfterSet: true, rateScope: "shared", rateBucket: "bucket-a",
	}
	u.observeUploadCooldown(first, reqErr, time.Now())
	for _, sibling := range src.uploadAliasTargets[0] {
		if got := u.cooldowns.remaining(sibling, time.Now()); got <= 0 {
			t.Fatalf("alias %s bypassed the shared Retry-After cooldown", sibling.rawURL)
		}
	}
}

func TestLegacyPlanKeepsPerOriginCooldownAndRoute(t *testing.T) {
	base, err := url.Parse("https://idoud.cc")
	requireNoError(t, err, "")
	u := &uploader{opts: options{serverBase: base, parallel: 8, chunkSize: defaultChunkSize}}
	src := &sourceFile{uploadName: "file.bin"}
	err = u.applyUploadPreparePlan(src, protocol.UploadPrepareResponse{
		URL: "https://idoud.cc/AbC123/file.bin", UploadPath: "/AbC123/file.bin",
		ChunkSize: defaultChunkSize, TargetSchedule: []int{0, 1},
		Nodes: []protocol.UploadPrepareNode{
			{ID: "node-a", PublicURL: "https://a.example", MaxParallel: 2},
			{ID: "node-b", PublicURL: "https://b.example", MaxParallel: 2},
		},
	})
	requireNoError(t, err, "")
	failIf(t, u.aliasPlan, "legacy plan enabled alias mode")
	if got := len(src.uploadRouteTargets); got != 2 {
		t.Fatalf("legacy target count=%d, want 2", got)
	}
	u.ensureRouteState()
	first := src.uploadRouteTargets[0]
	u.observeUploadCooldown(first, &requestError{
		status: http.StatusTooManyRequests, retryAfter: 200 * time.Millisecond,
		retryAfterSet: true, rateScope: "shared", rateBucket: "bucket-a",
	}, time.Now())
	if got := u.cooldowns.remaining(src.uploadRouteTargets[1], time.Now()); got != 0 {
		t.Fatalf("legacy plan leaked node-wide cooldown to unrelated node: %s", got)
	}
}

func TestAliasPlanHedgeDoesNotDuplicatePUT(t *testing.T) {
	u, src := aliasPlan(t, []int{0})
	u.ensureRouteState()
	var hosts atomic.Int64
	u.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		hosts.Add(1)
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// A single PUT must go to exactly one alias, never a speculative duplicate.
	_, _, err := u.uploadPUT(ctx, src, bytes.NewReader([]byte("data")), 4, "bytes 0-3/*", 0, false, true, 0)
	requireNoError(t, err, "")
	if got := hosts.Load(); got != 1 {
		t.Fatalf("PUTs=%d, want exactly one", got)
	}
}

func TestAliasPlanMasterRemainsLastResort(t *testing.T) {
	u, src := aliasPlan(t, []int{0})
	u.ensureRouteState()
	for _, group := range src.uploadAliasTargets {
		for _, target := range group {
			u.routes.failure(target.rawURL, http.StatusBadGateway, nil)
		}
	}
	for _, target := range src.uploadFallbackTargets {
		u.routes.failure(target.rawURL, http.StatusBadGateway, nil)
	}
	target, err := u.selectUploadRoute(src, 0)
	requireNoError(t, err, "")
	failIf(t, !target.master, "master route not selected last: %+v", target)
}

func TestRetryAfterDoesNotWidenLegacyNonAliasPlan(t *testing.T) {
	base, err := url.Parse("https://idoud.cc")
	requireNoError(t, err, "")
	u := &uploader{opts: options{serverBase: base, chunkSize: defaultChunkSize}}
	src := &sourceFile{uploadName: "file.bin"}
	err = u.applyUploadPreparePlan(src, protocol.UploadPrepareResponse{
		URL: "https://idoud.cc/AbC123/file.bin", UploadPath: "/AbC123/file.bin",
		ChunkSize: defaultChunkSize, TargetSchedule: []int{0},
		Nodes: []protocol.UploadPrepareNode{
			{ID: "node-a", PublicURL: "https://a.example", MaxParallel: 2},
			{ID: "node-b", PublicURL: "https://b.example", MaxParallel: 2},
		},
	})
	requireNoError(t, err, "")
	u.ensureRouteState()
	first := src.uploadRouteTargets[0]
	other := src.uploadRouteTargets[1]
	u.observeUploadCooldown(first, &requestError{
		status: http.StatusTooManyRequests, retryAfter: 10 * time.Second,
		retryAfterSet: true, rateScope: "shared", rateBucket: "global",
	}, time.Now())
	if got := u.cooldowns.remaining(other, time.Now()); got != 0 {
		t.Fatalf("non-alias plan widened cooldown to another node: %s", got)
	}
	if got := u.effectiveUploadParallel(); got != 1 {
		t.Fatalf("legacy parallel=%d, want unchanged 1", got)
	}
}
