//go:build idoud_ab && linux

// Reproducible, opt-in A/B harness for CLI transfer behavior.
//
// Build tag `idoud_ab` keeps this file out of `go test ./...`. All endpoints
// are local TLS mock servers; no production request is ever made.
//
// From cli/ (Linux with GNU time):
//
//	go test -tags idoud_ab ./internal/cli -run 'TestABHarness/quick' -count=1 -v
//	IDOUD_AB_CANDIDATE=<bin> go test -tags idoud_ab ./internal/cli \
//	    -run 'TestABHarness/ab' -count=1 -v -timeout 30m
//	IDOUD_AB_HOST=127.0.0.1 IDOUD_AB_SINK=disk IDOUD_AB_ALIASES=5 \
//	    IDOUD_AB_SIZE=134217728 IDOUD_AB_CHUNK=524288 IDOUD_AB_REPS=1 \
//	    IDOUD_AB_RANGE_DELAY=50ms IDOUD_AB_SWEEP='40:7,70:7,70:4' \
//	    go test -tags idoud_ab ./internal/cli \
//	    -run 'TestABHarness/download-sweep' -count=1 -v -timeout 5m
//
// Env: IDOUD_AB_BASELINE (default /usr/local/bin/idoud, SHA pinned),
// IDOUD_AB_BASELINE_SHA256, IDOUD_AB_CANDIDATE (empty => build cli module),
// IDOUD_AB_WORK, IDOUD_AB_PARALLEL (same explicit -p both binaries),
// IDOUD_AB_REPS, IDOUD_AB_SIZE, IDOUD_AB_CHUNK, IDOUD_AB_ALIASES,
// IDOUD_AB_SCENARIOS (comma-separated subset of the named scenarios),
// IDOUD_AB_HOST (local bind only), IDOUD_AB_SLOW_RTT, IDOUD_AB_SLOW_BYTESPS,
// IDOUD_AB_RANGE_DELAY (fixture Range hold, default 0, max 1s).
// The upload-ack control adds IDOUD_AB_COMMIT_DELAYS (comma-separated Go
// durations, default 0,100ms) and IDOUD_AB_ACK_REPS (pairs per setting).
//
// Sink: IDOUD_AB_SINK=disk|ram (default disk), IDOUD_AB_DISK_BASE (default
// /var/tmp), IDOUD_AB_RAM_BASE (default /dev/shm). The base is verified from
// /proc/self/mountinfo; a disk sink refuses tmpfs and a RAM sink requires it.
// IDOUD_AB_WORK overrides the whole choice and is reported as explicit.
//
// Plan-cap measurement: IDOUD_AB_MIRROR_MAX_PARALLEL=N advertises N slots on
// every download mirror and authorizes every mirror for every range. N=0
// (default) preserves the legacy fixture: cfg.parallel slots per mirror and
// two authorized mirrors per range.
//
// Download sweep: IDOUD_AB_SWEEP='40:7,70:7,70:4' runs candidate-only
// downloads with --parallel:mirrorSlots per point and reports command-to-file,
// SHA read time, plan slots, observed peak/average concurrency, and plan
// rounds. IDOUD_AB_SWEEP_BIN=baseline|both widens the run. IDOUD_AB_RANGE_DELAY
// holds each fixture Range GET before its body for a bounded, request-canceled
// duration; the hold is inside the active-range gauge. With a delay set, the
// sweep also requires the candidate peak to reach min(parallel, planSlots,
// ranges), which makes 40/70, 70/70, and 70/40 deterministic. This is a local
// loopback fixture bound, never a deployment claim.
//
// Fixture: two physical nodes, each with 2..N HTTPS alias origins; each alias
// origin advertises its own MaxParallel slots. The canonical alias of node 0
// is advertised first and is the slow/dead one in differential scenarios. Both
// binaries receive the identical plan.
// "cold" = fresh process and fixture with a first-range delay per origin.
// "warm-cache" = no first-range delay; no upload chunks pre-committed.
// "resume" = all chunks pre-committed (explicitly labeled resume, not warm).
// "slow" = bounded RTT and/or body rate on the canonical alias only.
// "dead" = canonical alias 503, healthy alias available for gain.
//
// Correctness gates: uploaded bytes assembled by offset must SHA-256 match the
// source; downloaded file SHA-256 must match; READY is validated independently
// by the harness (server-side committed bytes) after each binary's run, not by
// trusting the CLI exit code alone.
//
// Measurements are simulation bounds only: p50/p95 wall, client CPU,
// peak child RSS, request/error/retry/master-fallback counts, and bounded binned
// phase timings parsed from existing verbose logs. No production maximum is
// claimed.
package cli

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

const (
	defaultBaselinePath = "/usr/local/bin/idoud"
	defaultBaselineSHA  = "2ae7c03d498fcd47703e6ebda5419055e60e7a5237f3463198871721e3175f3e"
	maxRangeDelay       = time.Second
)

type abConfig struct {
	baseline, baselineSHA, candidate, work string
	parallel, reps, aliases                int
	size, chunk                            int64
	host                                   string
	slowRTT, slowBytesPS                   time.Duration
	rangeDelay                             time.Duration
	commitDelays                           []time.Duration
	ackReps                                int
	mirrorMaxParallel                      int
	sinkKind, sinkFS                       string
}

// mirrorSlots is the advertised MaxParallel for each download mirror. The
// default preserves the legacy fixture value (the explicit worker count).
func (c abConfig) mirrorSlots() int {
	if c.mirrorMaxParallel > 0 {
		return c.mirrorMaxParallel
	}
	return c.parallel
}

// planCapMode switches the download plan to production shape: every range is
// authorized on every mirror, so the advertised per-origin slots, not the
// two-mirror fixture rotation, bound concurrency.
func (c abConfig) planCapMode() bool { return c.mirrorMaxParallel > 0 }

func (c abConfig) sinkDesc() string {
	return fmt.Sprintf("sink=%s fs=%s work=%s", c.sinkKind, c.sinkFS, c.work)
}

var (
	abStageRE   = regexp.MustCompile(`upload stage=([a-z]+) status=([a-z]+) duration=([^ ]+)`)
	abProbeRE   = regexp.MustCompile(`route probe (start|ready|failed|node unavailable|exhausted)[^\n]*elapsed=([^ ]+)`)
	abFinalRE   = regexp.MustCompile(`finalize_ready file=\S+ polls=(\d+) elapsed=([^ ]+)`)
	abWarmRE    = regexp.MustCompile(`upload warm start connections=(\d+)`)
	abRetryRE   = regexp.MustCompile(`(?:chunk|empty upload|upload prepare) retry attempt=`)
	abBackoffRE = regexp.MustCompile(`delay=([^ ]+)`)
	abMasterRE  = regexp.MustCompile(`master_fallback=true`)
	// Client-clock transport phases from the CLI's own debug summary. Parsed
	// from the final "debug summary" line only; these are averages/maxima over
	// chunks observed by the client and are never joined to fixture timestamps.
	abClientRE = regexp.MustCompile(`stage_(queue_wait|conn_acquire_total|body_send|provider_wait_success)_(avg|max|n)=([^ ]+)`)
)

func envStr(k, d string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return d
}
func envInt(k string, d int) int {
	v, err := strconv.Atoi(envStr(k, ""))
	if err != nil || v <= 0 {
		return d
	}
	return v
}
func envInt64(k string, d int64) int64 {
	v, err := strconv.ParseInt(envStr(k, ""), 10, 64)
	if err != nil || v <= 0 {
		return d
	}
	return v
}

func loadCfg(t *testing.T, quick bool) abConfig {
	t.Helper()
	c := abConfig{
		baseline:          envStr("IDOUD_AB_BASELINE", defaultBaselinePath),
		baselineSHA:       envStr("IDOUD_AB_BASELINE_SHA256", defaultBaselineSHA),
		candidate:         envStr("IDOUD_AB_CANDIDATE", ""),
		work:              envStr("IDOUD_AB_WORK", ""),
		parallel:          envInt("IDOUD_AB_PARALLEL", 4),
		aliases:           envInt("IDOUD_AB_ALIASES", 2),
		host:              envStr("IDOUD_AB_HOST", detectLocalHost()),
		mirrorMaxParallel: envInt("IDOUD_AB_MIRROR_MAX_PARALLEL", 0),
	}
	if quick {
		c.reps, c.size, c.chunk = 1, 64<<10, 16<<10
	} else {
		c.reps = envInt("IDOUD_AB_REPS", 3)
		c.size = envInt64("IDOUD_AB_SIZE", 2<<20)
		c.chunk = envInt64("IDOUD_AB_CHUNK", 64<<10)
	}
	if c.aliases < 2 {
		c.aliases = 2
	}
	c.slowRTT = time.Duration(envInt64("IDOUD_AB_SLOW_RTT", int64(40*time.Millisecond)))
	c.slowBytesPS = time.Duration(envInt64("IDOUD_AB_SLOW_BYTESPS", 0))
	if raw := envStr("IDOUD_AB_RANGE_DELAY", ""); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 || d > maxRangeDelay {
			t.Fatalf("invalid IDOUD_AB_RANGE_DELAY %q: want duration in [0, %s]", raw, maxRangeDelay)
		}
		c.rangeDelay = d
	}
	c.ackReps = envInt("IDOUD_AB_ACK_REPS", 1)
	for _, token := range strings.Split(envStr("IDOUD_AB_COMMIT_DELAYS", "0,100ms"), ",") {
		d, err := time.ParseDuration(strings.TrimSpace(token))
		if err != nil || d < 0 {
			t.Fatalf("invalid IDOUD_AB_COMMIT_DELAYS entry %q: %v", token, err)
		}
		c.commitDelays = append(c.commitDelays, d)
	}
	if len(c.commitDelays) == 0 {
		t.Fatal("empty IDOUD_AB_COMMIT_DELAYS")
	}
	if c.work == "" {
		c.work, c.sinkKind, c.sinkFS = newSinkWorkDir(t)
	} else {
		c.sinkKind = "explicit"
		c.sinkFS = "unknown"
		if fs, err := mountFS(c.work); err == nil {
			c.sinkFS = fs
		}
	}
	if err := os.MkdirAll(c.work, 0o755); err != nil {
		t.Fatal(err)
	}
	if free, err := freeBytes(c.work); err == nil && free < uint64(3*c.size) {
		t.Logf("sink space warning: %s free=%dMiB payload=%dMiB; a disk sink needs fixture, input, and output copies",
			c.work, free>>20, c.size>>20)
	}
	return c
}

// newSinkWorkDir creates the fixture directory on a verified sink. /tmp is
// commonly tmpfs; a "disk" run must not silently measure RAM, so the base
// mount's filesystem type is checked before MkdirTemp.
func newSinkWorkDir(t *testing.T) (work, kind, fs string) {
	t.Helper()
	kind = strings.ToLower(envStr("IDOUD_AB_SINK", "disk"))
	var base string
	switch kind {
	case "disk":
		base = envStr("IDOUD_AB_DISK_BASE", "/var/tmp")
	case "ram":
		base = envStr("IDOUD_AB_RAM_BASE", "/dev/shm")
	default:
		t.Fatalf("IDOUD_AB_SINK=%q: want disk or ram", kind)
	}
	fs, err := mountFS(base)
	if err != nil {
		t.Fatalf("sink base %s: %v", base, err)
	}
	switch {
	case kind == "disk" && (fs == "tmpfs" || fs == "ramfs"):
		t.Fatalf("IDOUD_AB_SINK=disk base=%s is %s; choose a non-tmpfs IDOUD_AB_DISK_BASE or IDOUD_AB_SINK=ram", base, fs)
	case kind == "ram" && fs != "tmpfs":
		t.Fatalf("IDOUD_AB_SINK=ram base=%s is %s, want tmpfs", base, fs)
	}
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatalf("sink base %s: %v", base, err)
	}
	work, err = os.MkdirTemp(base, "idoud-ab-")
	if err != nil {
		t.Fatalf("sink base %s: %v", base, err)
	}
	return work, kind, fs
}

// mountFS returns the filesystem type of the longest mountinfo entry that
// contains path. It intentionally reads the kernel mount table instead of
// shelling out, so sink verification has no extra tool dependency.
func mountFS(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		abs = resolved
	}
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return "", err
	}
	best, fs := "", ""
	for _, line := range strings.Split(string(data), "\n") {
		sep := strings.Index(line, " - ")
		if sep < 0 {
			continue
		}
		fields := strings.Fields(line[:sep])
		if len(fields) < 5 {
			continue
		}
		mp := unescapeMountPath(fields[4])
		if !pathWithin(abs, mp) || len(mp) < len(best) {
			continue
		}
		rest := strings.Fields(line[sep+3:])
		if len(rest) == 0 {
			continue
		}
		best, fs = mp, rest[0]
	}
	if best == "" {
		return "", fmt.Errorf("no mountinfo entry for %s", abs)
	}
	return fs, nil
}

func pathWithin(path, mountPoint string) bool {
	if mountPoint == "/" {
		return strings.HasPrefix(path, "/")
	}
	return path == mountPoint || strings.HasPrefix(path, mountPoint+"/")
}

func unescapeMountPath(path string) string {
	return strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`).Replace(path)
}

func freeBytes(path string) (uint64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), nil
}

// detectLocalHost returns a local non-loopback IPv4 when available; no remote
// or production host is ever contacted.
func detectLocalHost() string {
	addrs, err := net.InterfaceAddrs()
	if err == nil {
		for _, a := range addrs {
			if n, ok := a.(*net.IPNet); ok && n.IP != nil && n.IP.To4() != nil && !n.IP.IsLoopback() {
				return n.IP.String()
			}
		}
	}
	return "127.0.0.1"
}

func shaFile(t *testing.T, p string) (string, int64) {
	t.Helper()
	f, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil)), n
}

// ---------------------------------------------------------------------------
// Mock server.
// ---------------------------------------------------------------------------

type impairment int

const (
	impHealthy impairment = iota
	impSlow
	impDead
)

type counts struct {
	prepare, health, put, putBytes, finalize, plan, rangeGET, rangeBytes int64
	errors4xx, errors5xx, masterPUT, masterPUTBytes                      int64
}

// planInfo is the served download plan's concurrency shape. SlotsPerMirror is
// -1 when mirrors advertise different limits.
type planInfo struct {
	Mirrors, SlotsPerMirror, PlanSlots, Ranges, RangeMirrors int
	Chunk, Bytes                                             int64
}

// convSnap is measured on the fixture side from actual Range GET handler
// entry/exit, independent of what the plan advertised.
type convSnap struct {
	Peak   int64
	Avg    float64
	Waves  int64
	Active time.Duration
}

// concurrencyGauge tracks simultaneous range GETs. Peak uses CAS because
// handlers enter concurrently; busyNanos is the integral of concurrency over
// time, so Avg = busyNanos / (last exit - first entry).
type concurrencyGauge struct {
	inflight  atomic.Int64
	peak      atomic.Int64
	waves     atomic.Int64
	busyNanos atomic.Int64
	firstNano atomic.Int64
	lastNano  atomic.Int64
}

func (g *concurrencyGauge) enter(start time.Time) {
	n := g.inflight.Add(1)
	if n == 1 {
		g.waves.Add(1)
	}
	for {
		peak := g.peak.Load()
		if n <= peak || g.peak.CompareAndSwap(peak, n) {
			break
		}
	}
	if g.firstNano.Load() == 0 {
		g.firstNano.CompareAndSwap(0, start.UnixNano())
	}
}

func (g *concurrencyGauge) leave(start, now time.Time) {
	g.busyNanos.Add(int64(now.Sub(start)))
	g.inflight.Add(-1)
	for {
		last := g.lastNano.Load()
		if now.UnixNano() <= last || g.lastNano.CompareAndSwap(last, now.UnixNano()) {
			break
		}
	}
}

func (g *concurrencyGauge) snapshot() convSnap {
	snap := convSnap{Peak: g.peak.Load(), Waves: g.waves.Load()}
	first, last := g.firstNano.Load(), g.lastNano.Load()
	if first > 0 && last > first {
		snap.Active = time.Duration(last - first)
		snap.Avg = float64(g.busyNanos.Load()) / float64(last-first)
	}
	return snap
}

func (g *concurrencyGauge) reset() {
	g.inflight.Store(0)
	g.peak.Store(0)
	g.waves.Store(0)
	g.busyNanos.Store(0)
	g.firstNano.Store(0)
	g.lastNano.Store(0)
}

type mockState struct {
	mu             sync.Mutex
	fileID, name   string
	payload        []byte
	received       map[int64][]byte
	committed      map[int64]bool
	committedBytes int64
	ready          bool
	// commitEvents records the fixture clock for each accepted PUT:
	// body-complete -> commit -> reply. It never mixes with the client clock.
	commitEvents []commitEvent
}

func newMockState(id, name string, payload []byte) *mockState {
	return &mockState{fileID: id, name: name, payload: payload,
		received: make(map[int64][]byte), committed: make(map[int64]bool)}
}

type mockServer struct {
	name         string
	alias        bool // true for alias origins; false for master
	imp          impairment
	rtt          time.Duration
	bytesPS      time.Duration
	commitDelay  time.Duration // independent fixed post-body/pre-commit delay
	recordPhases bool          // only upload-ack collects fixture-clock events
	srv          *httptest.Server
	baseURL      string
	c            *counts
	st           *mockState
	set          *mockSet
	warmCache    bool
	coldRange    sync.Once
	gauge        concurrencyGauge
}

func (m *mockServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if m.imp == impSlow && m.rtt > 0 {
		time.Sleep(m.rtt)
	}
	if m.imp == impDead && r.URL.Path != "/v1/health" {
		atomic.AddInt64(&m.c.errors5xx, 1)
		http.Error(w, "dead canonical", http.StatusServiceUnavailable)
		return
	}
	switch {
	case r.URL.Path == "/v1/health":
		atomic.AddInt64(&m.c.health, 1)
		_, _ = io.WriteString(w, "ok")
	case r.URL.Path == "/v1/uploads/prepare" && r.Method == http.MethodPost:
		m.prepare(w, r)
	case strings.HasPrefix(r.URL.Path, "/upload/") && r.Method == http.MethodPut:
		m.put(w, r)
	case strings.HasPrefix(r.URL.Path, "/v1/uploads/") && strings.HasSuffix(r.URL.Path, "/finalize") && r.Method == http.MethodPost:
		m.finalize(w, r)
	case strings.HasPrefix(r.URL.Path, "/v1/files/") && strings.HasSuffix(r.URL.Path, "/download-plan") && r.Method == http.MethodGet:
		m.plan(w, r)
	case strings.HasPrefix(r.URL.Path, "/data/") && r.Method == http.MethodGet:
		if !m.warmCache {
			m.coldRange.Do(func() { time.Sleep(8 * time.Millisecond) })
		}
		m.rangeGet(w, r)
	default:
		atomic.AddInt64(&m.c.errors4xx, 1)
		http.Error(w, "unexpected path", http.StatusNotFound)
	}
}

func (m *mockServer) prepare(w http.ResponseWriter, r *http.Request) {
	atomic.AddInt64(&m.c.prepare, 1)
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var req protocol.UploadPrepareRequest
	if json.Unmarshal(body, &req) != nil || strings.TrimSpace(r.Header.Get("X-Upload-Key")) == "" {
		atomic.AddInt64(&m.c.errors4xx, 1)
		http.Error(w, "invalid prepare", http.StatusBadRequest)
		return
	}
	set := m.set
	chunk := set.chunk
	total := (int64(len(m.st.payload)) + chunk - 1) / chunk
	if total <= 0 {
		total = 1
	}
	// Node 0: shared ID and MaxParallel; canonical URL first.
	node := protocol.UploadPrepareNode{
		ID:          "node-alias-1",
		PublicURL:   set.nodes[0][0].baseURL,
		Weight:      1,
		MaxParallel: set.parallel,
		UploadURLs:  set.aliasURLs(),
	}
	// A second physical node keeps the explicit target schedule non-empty and
	// provides cross-node failover in addition to same-node alias failover.
	node2 := protocol.UploadPrepareNode{
		ID:          "node-alias-2",
		PublicURL:   set.nodes[1][0].baseURL,
		Weight:      1,
		MaxParallel: set.parallel,
		UploadURLs:  set.node2URLs(),
	}
	resp := protocol.UploadPrepareResponse{
		URL:            set.publicURL,
		UploadPath:     "/upload/" + m.st.fileID,
		FileID:         m.st.fileID,
		FileName:       m.st.name,
		ChunkSize:      chunk,
		FinalizeURL:    set.master.baseURL + "/v1/uploads/" + m.st.fileID + "/finalize",
		AssignmentMode: "multi-node-v1",
		Nodes:          []protocol.UploadPrepareNode{node, node2},
	}
	for i := int64(0); i < total; i++ {
		resp.TargetSchedule = append(resp.TargetSchedule, int(i%2))
	}
	if set.resume {
		for i := int64(0); i < total; i++ {
			resp.CommittedChunks = append(resp.CommittedChunks, i)
		}
		resp.CommittedBytes = int64(len(m.st.payload))
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (m *mockServer) put(w http.ResponseWriter, r *http.Request) {
	if !m.alias {
		atomic.AddInt64(&m.c.masterPUT, 1)
	}
	atomic.AddInt64(&m.c.put, 1)
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<30))
	if err != nil {
		atomic.AddInt64(&m.c.errors5xx, 1)
		http.Error(w, "body read failed", http.StatusInternalServerError)
		return
	}
	bodyComplete := time.Now()
	n := int64(len(body))
	atomic.AddInt64(&m.c.putBytes, n)
	if !m.alias {
		atomic.AddInt64(&m.c.masterPUTBytes, n)
	}
	if m.bytesPS > 0 && n > 0 {
		time.Sleep(time.Duration(float64(n) / float64(m.bytesPS) * float64(time.Second)))
	}
	raw := strings.TrimSpace(r.Header.Get("Content-Range"))
	if !strings.HasPrefix(raw, "bytes ") {
		atomic.AddInt64(&m.c.errors4xx, 1)
		http.Error(w, "no range", http.StatusBadRequest)
		return
	}
	spec := strings.TrimSpace(strings.TrimPrefix(raw, "bytes "))
	parts := strings.Split(spec, "-")
	start, e1 := strconv.ParseInt(parts[0], 10, 64)
	endExclusive, e2 := strconv.ParseInt(strings.Split(parts[1], "/")[0], 10, 64)
	if e1 != nil || e2 != nil || endExclusive+1 != start+n {
		atomic.AddInt64(&m.c.errors4xx, 1)
		http.Error(w, "range mismatch", http.StatusBadRequest)
		return
	}
	st := m.st
	st.mu.Lock()
	if endExclusive > int64(len(st.payload)) {
		st.mu.Unlock()
		atomic.AddInt64(&m.c.errors4xx, 1)
		http.Error(w, "beyond payload", http.StatusBadRequest)
		return
	}
	// The control delay is independent of routing and byte-rate settings:
	// after the complete body is read and validated, but before the chunk is
	// marked committed. READY still depends on all expected commits.
	if m.commitDelay > 0 {
		st.mu.Unlock()
		time.Sleep(m.commitDelay)
		st.mu.Lock()
	}
	st.received[start] = append([]byte(nil), body...)
	idx := start / m.set.chunk
	if !st.committed[idx] {
		st.committed[idx] = true
		st.committedBytes += n
	}
	st.ready = st.committedBytes >= int64(len(st.payload))
	commitDone := time.Now()
	var eventIdx int
	if m.recordPhases {
		eventIdx = len(st.commitEvents)
		st.commitEvents = append(st.commitEvents, commitEvent{
			Origin: m.name, Start: start, N: n,
			BodyDone: bodyComplete, CommitDone: commitDone,
		})
	}
	st.mu.Unlock()
	w.Header().Set("Content-Type", "text/plain")
	_, _ = io.WriteString(w, m.set.publicURL)
	if m.recordPhases {
		st.mu.Lock()
		st.commitEvents[eventIdx].ReplyDone = time.Now()
		st.mu.Unlock()
	}
}

func (m *mockServer) finalize(w http.ResponseWriter, r *http.Request) {
	atomic.AddInt64(&m.c.finalize, 1)
	st := m.st
	st.mu.Lock()
	ready := st.ready || st.committedBytes >= int64(len(st.payload))
	st.mu.Unlock()
	if !ready {
		w.Header().Set("Retry-After", "0")
		w.WriteHeader(http.StatusAccepted)
		return
	}
	_, _ = io.WriteString(w, m.set.publicURL)
}

func (m *mockServer) plan(w http.ResponseWriter, r *http.Request) {
	atomic.AddInt64(&m.c.plan, 1)
	st := m.st
	st.mu.Lock()
	size, name, id := int64(len(st.payload)), st.name, st.fileID
	st.mu.Unlock()
	set := m.set
	mirrors := make([]protocol.DownloadMirror, 0, len(set.nodes[0])+len(set.nodes[1]))
	for nodeIdx, g := range set.nodes {
		for _, a := range g {
			mirrors = append(mirrors, protocol.DownloadMirror{
				Index: len(mirrors), NodeID: fmt.Sprintf("node-%d", nodeIdx), URL: a.baseURL + "/data/" + id,
				MaxParallel: set.cfg.mirrorSlots(), SupportsRange: true,
			})
		}
	}
	allMirrors := make([]int, len(mirrors))
	for i := range mirrors {
		allMirrors[i] = i
	}
	ranges := make([]protocol.DownloadRange, 0)
	for start := int64(0); start < size; start += set.chunk {
		end := start + set.chunk - 1
		if end >= size {
			end = size - 1
		}
		// The legacy fixture authorizes only a rotating pair. Plan-cap mode
		// matches production, where every primary-tier mirror may serve every
		// range, so the advertised per-origin slots are the binding limit.
		indexes := allMirrors
		if !set.cfg.planCapMode() {
			indexes = []int{len(ranges) % len(mirrors), (len(ranges) + 1) % len(mirrors)}
		}
		ranges = append(ranges, protocol.DownloadRange{
			Index: len(ranges), Offset: start, End: end, Size: end - start + 1,
			PrimaryMirror: len(ranges) % len(mirrors),
			MirrorIndexes: indexes,
		})
	}
	pi := planInfo{Mirrors: len(mirrors), SlotsPerMirror: -1, Ranges: len(ranges), Chunk: set.chunk, Bytes: size}
	if len(mirrors) > 0 {
		pi.SlotsPerMirror = mirrors[0].MaxParallel
		for _, mirror := range mirrors {
			pi.PlanSlots += mirror.MaxParallel
			if mirror.MaxParallel != pi.SlotsPerMirror {
				pi.SlotsPerMirror = -1
			}
		}
	}
	if len(ranges) > 0 {
		pi.RangeMirrors = len(ranges[0].MirrorIndexes)
		if pi.RangeMirrors == 0 {
			pi.RangeMirrors = len(mirrors)
		}
	}
	set.setPlanInfo(pi)
	p := protocol.DownloadPlan{Version: "1", FileID: id, FileName: name, Size: size,
		ChunkSize: set.chunk, ChunkCount: int64(len(ranges)), PublicURL: set.publicURL,
		DownloadURL:  set.master.baseURL + "/v1/files/" + id + "/download-plan",
		AcceptRanges: "bytes", AssignmentMode: "multi-node-v1", Mirrors: mirrors, Ranges: ranges}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(p)
}

// waitRangeDelay holds a fixture Range handler for a bounded duration. It is
// a no-op unless IDOUD_AB_RANGE_DELAY is set, and it returns false when the
// request is canceled so shutdown never waits out a full hold. The caller
// enters the active-range gauge before this wait.
func waitRangeDelay(d time.Duration, canceled <-chan struct{}) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-canceled:
		return false
	}
}

func (m *mockServer) rangeGet(w http.ResponseWriter, r *http.Request) {
	atomic.AddInt64(&m.c.rangeGET, 1)
	started := time.Now()
	m.gauge.enter(started)
	m.set.conv.enter(started)
	defer func() {
		now := time.Now()
		m.gauge.leave(started, now)
		m.set.conv.leave(started, now)
	}()
	raw := r.Header.Get("Range")
	if !strings.HasPrefix(raw, "bytes=") {
		atomic.AddInt64(&m.c.errors4xx, 1)
		http.Error(w, "no range", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	spec := strings.TrimSpace(strings.TrimPrefix(raw, "bytes="))
	parts := strings.Split(spec, "-")
	start, e1 := strconv.ParseInt(parts[0], 10, 64)
	end, e2 := strconv.ParseInt(parts[1], 10, 64)
	if e1 != nil || e2 != nil || start < 0 || end < start {
		atomic.AddInt64(&m.c.errors4xx, 1)
		http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	m.st.mu.Lock()
	payload := m.st.payload
	m.st.mu.Unlock()
	if end >= int64(len(payload)) {
		end = int64(len(payload)) - 1
	}
	// The optional hold is inside the gauge entered above, so peak and busy
	// time include it, and it cancels with the request.
	if !waitRangeDelay(m.set.cfg.rangeDelay, r.Context().Done()) {
		return
	}
	data := payload[start : end+1]
	atomic.AddInt64(&m.c.rangeBytes, int64(len(data)))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
	w.Header().Set("Accept-Ranges", "bytes")
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(data)
}

type mockSet struct {
	t           *testing.T
	cfg         abConfig
	commitDelay time.Duration
	fileID      string
	name        string
	chunk       int64
	parallel    int
	warmCache   bool
	resume      bool
	master      *mockServer
	nodes       [][]*mockServer // physical node -> aliases
	c           *counts
	st          *mockState
	publicURL   string
	planMu      sync.Mutex
	planInfo    planInfo
	conv        concurrencyGauge
}

func (s *mockSet) aliasURLs() []string {
	out := make([]string, 0, len(s.nodes[0]))
	for _, a := range s.nodes[0] {
		out = append(out, a.baseURL)
	}
	return out
}

func (s *mockSet) node2URLs() []string {
	out := make([]string, 0, len(s.nodes[1]))
	for _, a := range s.nodes[1] {
		out = append(out, a.baseURL)
	}
	return out
}

func newMockSet(t *testing.T, cfg abConfig, warmCache, resume bool, canonical impairment, payload []byte) *mockSet {
	t.Helper()
	return newMockSetOpts(t, cfg, warmCache, resume, canonical, payload, 0, false)
}

// newMockSetDelay builds a fixture with an independent fixed post-body,
// pre-commit delay applied to every eligible origin. It does not change the
// slow-route RTT or byte-rate settings and is zero for the default harness.
func newMockSetDelay(t *testing.T, cfg abConfig, warmCache, resume bool, canonical impairment, payload []byte, commitDelay time.Duration) *mockSet {
	return newMockSetOpts(t, cfg, warmCache, resume, canonical, payload, commitDelay, true)
}

// newMockSetOpts builds a fixture with phase recording gated explicitly; the
// default harness path performs no timestamp or event bookkeeping.
func newMockSetOpts(t *testing.T, cfg abConfig, warmCache, resume bool, canonical impairment, payload []byte, commitDelay time.Duration, recordPhases bool) *mockSet {
	t.Helper()
	s := &mockSet{t: t, cfg: cfg, commitDelay: commitDelay, fileID: "aB3xY9", name: "abfixture.bin", chunk: cfg.chunk,
		parallel: cfg.parallel, warmCache: warmCache, resume: resume, c: &counts{}}
	s.st = newMockState(s.fileID, s.name, payload)
	if resume {
		for start := int64(0); start < int64(len(payload)); start += s.chunk {
			end := min(start+s.chunk, int64(len(payload)))
			s.st.received[start] = payload[start:end]
			s.st.committed[start/s.chunk] = true
		}
		s.st.committedBytes = int64(len(payload))
		s.st.ready = true
	}
	mk := func(name string, imp impairment, alias bool) *mockServer {
		m := &mockServer{name: name, imp: imp, alias: alias, c: s.c, st: s.st, set: s,
			commitDelay: commitDelay, recordPhases: recordPhases,
			warmCache: warmCache}
		ln, err := net.Listen("tcp4", cfg.host+":0")
		if err != nil {
			t.Fatalf("listen %s: %v", cfg.host, err)
		}
		m.srv = httptest.NewUnstartedServer(m)
		m.srv.Listener = ln
		m.srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
		m.srv.StartTLS()
		m.baseURL = m.srv.URL
		return m
	}
	s.master = mk("master", impHealthy, false)
	for nodeIdx := range 2 {
		group := make([]*mockServer, 0, cfg.aliases)
		for i := range cfg.aliases {
			imp := impHealthy
			if nodeIdx == 0 && i == 0 {
				imp = canonical
			}
			a := mk(fmt.Sprintf("node%d-alias%d", nodeIdx, i), imp, true)
			if imp == impSlow {
				a.rtt = cfg.slowRTT
				a.bytesPS = time.Duration(cfg.slowBytesPS)
			}
			group = append(group, a)
		}
		s.nodes = append(s.nodes, group)
	}
	s.publicURL = s.master.baseURL + "/" + s.fileID + "/" + s.name
	return s
}

func (s *mockSet) close() {
	s.master.srv.Close()
	for _, g := range s.nodes {
		for _, a := range g {
			a.srv.Close()
		}
	}
}

func (s *mockSet) serverURLs() string {
	parts := []string{s.master.baseURL}
	for _, g := range s.nodes {
		for _, a := range g {
			parts = append(parts, a.baseURL)
		}
	}
	return strings.Join(parts, ",")
}

type countsSnap struct {
	Prepare, Health, PUT, PUTBytes, Finalize, Plan, RangeGET, RangeBytes int64
	Errors4xx, Errors5xx, MasterPUT, MasterPUTBytes                      int64
}

func (c countsSnap) since(b countsSnap) countsSnap {
	return countsSnap{
		Prepare: c.Prepare - b.Prepare, Health: c.Health - b.Health,
		PUT: c.PUT - b.PUT, PUTBytes: c.PUTBytes - b.PUTBytes,
		Finalize: c.Finalize - b.Finalize, Plan: c.Plan - b.Plan,
		RangeGET: c.RangeGET - b.RangeGET, RangeBytes: c.RangeBytes - b.RangeBytes,
		Errors4xx: c.Errors4xx - b.Errors4xx, Errors5xx: c.Errors5xx - b.Errors5xx,
		MasterPUT: c.MasterPUT - b.MasterPUT, MasterPUTBytes: c.MasterPUTBytes - b.MasterPUTBytes,
	}
}

func (s *mockSet) snapshot() countsSnap {
	return countsSnap{
		Prepare: atomic.LoadInt64(&s.c.prepare), Health: atomic.LoadInt64(&s.c.health),
		PUT: atomic.LoadInt64(&s.c.put), PUTBytes: atomic.LoadInt64(&s.c.putBytes),
		Finalize: atomic.LoadInt64(&s.c.finalize), Plan: atomic.LoadInt64(&s.c.plan),
		RangeGET: atomic.LoadInt64(&s.c.rangeGET), RangeBytes: atomic.LoadInt64(&s.c.rangeBytes),
		Errors4xx: atomic.LoadInt64(&s.c.errors4xx), Errors5xx: atomic.LoadInt64(&s.c.errors5xx),
		MasterPUT: atomic.LoadInt64(&s.c.masterPUT), MasterPUTBytes: atomic.LoadInt64(&s.c.masterPUTBytes),
	}
}

func (s *mockSet) setPlanInfo(pi planInfo) {
	s.planMu.Lock()
	s.planInfo = pi
	s.planMu.Unlock()
}

func (s *mockSet) planStats() planInfo {
	s.planMu.Lock()
	defer s.planMu.Unlock()
	return s.planInfo
}

// concurrency returns aggregate range-GET concurrency and per-origin peaks.
func (s *mockSet) concurrency() (convSnap, map[string]int64) {
	s.waitConcurrencyIdle()
	peaks := make(map[string]int64)
	for _, g := range s.nodes {
		for _, a := range g {
			if peak := a.gauge.peak.Load(); peak > 0 {
				peaks[a.name] = peak
			}
		}
	}
	return s.conv.snapshot(), peaks
}

// waitConcurrencyIdle closes the race between child exit and a handler's
// deferred decrement, so a snapshot or reset never observes a half-finished
// request or leaves a negative in-flight count for the next repetition.
func (s *mockSet) waitConcurrencyIdle() {
	deadline := time.Now().Add(2 * time.Second)
	for s.conv.inflight.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
}

// resetConcurrency clears fixture counters between sweep repetitions. It must
// only be called when no range GET is in flight.
func (s *mockSet) resetConcurrency() {
	s.waitConcurrencyIdle()
	s.conv.reset()
	for _, g := range s.nodes {
		for _, a := range g {
			a.gauge.reset()
		}
	}
}

// readyIndependent validates durability from server-side committed state, not
// from CLI success output.
func (s *mockSet) readyIndependent(payload []byte) bool {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	if s.st.committedBytes != int64(len(payload)) {
		return false
	}
	for i := int64(0); i < (int64(len(payload))+s.chunk-1)/s.chunk; i++ {
		if !s.st.committed[i] {
			return false
		}
	}
	return true
}

func (s *mockSet) assembled() []byte {
	s.st.mu.Lock()
	defer s.st.mu.Unlock()
	out := make([]byte, len(s.st.payload))
	for off, b := range s.st.received {
		if off >= 0 && off+int64(len(b)) <= int64(len(out)) {
			copy(out[off:], b)
		}
	}
	return out
}

// ---------------------------------------------------------------------------
// Child process + measurements.
// ---------------------------------------------------------------------------

type result struct {
	binary, scenario, op                                     string
	pair                                                     int
	wall                                                     time.Duration
	fileWall, shaWall                                        time.Duration
	fileObserved                                             bool
	exit                                                     int
	cpuUser, cpuSys                                          time.Duration
	rssKB                                                    int64
	counts                                                   countsSnap
	conv                                                     convSnap
	peaks                                                    map[string]int64
	plan                                                     planInfo
	phases                                                   map[string]time.Duration
	probeCount, warmStart, retry, maxBackoffN, finalizePolls int
	masterFallback, readyOK, shaOK                           bool
	clientPhases                                             map[string]time.Duration
	stdout, stderr                                           string
}

func runChild(t *testing.T, cfg abConfig, bin, scenario, op string, pair int, args []string, home string) result {
	return runChildWatch(t, cfg, bin, scenario, op, pair, args, home, "", 0)
}

// runChildWatch optionally polls watchPath for watchSize bytes while the child
// runs, recording process-start-to-published-file. The watcher is deliberately
// fixture-side: it never parses CLI output, and a missing observation is
// reported as such instead of being replaced by the process wall time.
func runChildWatch(t *testing.T, cfg abConfig, bin, scenario, op string, pair int, args []string, home, watchPath string, watchSize int64) result {
	t.Helper()
	r := result{binary: filepath.Base(bin), scenario: scenario, op: op, pair: pair,
		phases: make(map[string]time.Duration), clientPhases: make(map[string]time.Duration)}
	usagePath := filepath.Join(home, op+".usage")
	// A small exec'd parent prevents the TLS fixture's resident pages at
	// fork from setting an artificial floor on the client's peak RSS.
	cmd := exec.Command("/usr/bin/time", append([]string{"-f", "%U %S %M", "-o", usagePath, "--", bin}, args...)...)
	cmd.Env = append(os.Environ(), "LC_ALL=C", "NO_COLOR=1", "IDOUD_PROGRESS=none",
		"HOME="+home, "XDG_CONFIG_HOME="+filepath.Join(home, ".config"))
	var so, se bytes.Buffer
	cmd.Stdout, cmd.Stderr = &so, &se
	started := time.Now()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var watchDone, watchStop chan struct{}
	fileCh := make(chan time.Duration, 1)
	if watchPath != "" && watchSize > 0 {
		watchDone, watchStop = make(chan struct{}), make(chan struct{})
		go func() {
			defer close(watchDone)
			ticker := time.NewTicker(250 * time.Microsecond)
			defer ticker.Stop()
			for {
				select {
				case <-watchStop:
					return
				case <-ticker.C:
					if info, statErr := os.Stat(watchPath); statErr == nil && info.Size() >= watchSize {
						select {
						case fileCh <- time.Since(started):
						default:
						}
						return
					}
				}
			}
		}()
	}
	err := cmd.Wait()
	r.wall = time.Since(started)
	if watchDone != nil {
		close(watchStop)
		<-watchDone
		select {
		case d := <-fileCh:
			r.fileWall = d
			r.fileObserved = true
		default:
		}
	}
	if err == nil {
		usage, usageErr := os.ReadFile(usagePath)
		if usageErr != nil {
			t.Fatal(usageErr)
		}
		var user, system float64
		if _, usageErr = fmt.Sscan(string(usage), &user, &system, &r.rssKB); usageErr != nil || r.rssKB <= 0 {
			t.Fatalf("invalid child resource usage %q: %v", usage, usageErr)
		}
		r.cpuUser, r.cpuSys = time.Duration(user*float64(time.Second)), time.Duration(system*float64(time.Second))
	}
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			r.exit = ee.ExitCode()
		} else {
			r.exit = -1
		}
	}
	r.stdout, r.stderr = so.String(), se.String()
	parseVerbose(&r)
	return r
}

func parseVerbose(r *result) {
	// The CLI's debug summary reports AGGREGATE averages/maxima over all
	// chunks in a transfer, not per-range measurements. These fields are
	// reported as aggregate evidence only. Only the final summary line
	// carries the complete client-clock sample.
	summary := ""
	for _, line := range strings.Split(r.stderr, "\n") {
		if strings.HasPrefix(line, "debug summary ") {
			summary = line
		}
	}
	samples := make(map[string]int64)
	for _, m := range abClientRE.FindAllStringSubmatch(summary, -1) {
		if m[2] == "n" {
			samples[m[1]], _ = strconv.ParseInt(m[3], 10, 64)
		}
	}
	for _, m := range abClientRE.FindAllStringSubmatch(summary, -1) {
		if m[2] == "n" || samples[m[1]] <= 0 {
			continue // zero observations are unobserved, not a measured zero
		}
		if d, err := time.ParseDuration(m[3]); err == nil {
			r.clientPhases["client."+m[1]+"."+m[2]] = d
		}
	}
	for _, m := range abStageRE.FindAllStringSubmatch(r.stderr, -1) {
		if d, err := time.ParseDuration(m[3]); err == nil {
			r.phases["stage="+m[1]+"/"+m[2]] = d
		}
	}
	for _, m := range abProbeRE.FindAllStringSubmatch(r.stderr, -1) {
		if m[1] == "start" || m[1] == "ready" {
			if d, err := time.ParseDuration(m[2]); err == nil {
				r.phases["probe."+m[1]] = d
			}
			if m[1] == "ready" {
				r.probeCount++
			}
		}
	}
	if m := abFinalRE.FindStringSubmatch(r.stderr); m != nil {
		if d, err := time.ParseDuration(m[2]); err == nil {
			r.phases["finalizeReady"] = d
		}
		r.finalizePolls, _ = strconv.Atoi(m[1])
	}
	if m := abWarmRE.FindStringSubmatch(r.stderr); m != nil {
		r.warmStart, _ = strconv.Atoi(m[1])
	}
	r.retry = len(abRetryRE.FindAllString(r.stderr, -1))
	for _, m := range abBackoffRE.FindAllStringSubmatch(r.stderr, -1) {
		if d, err := time.ParseDuration(m[1]); err == nil && int(d) > r.maxBackoffN {
			r.maxBackoffN = int(d)
		}
	}
	r.masterFallback = abMasterRE.MatchString(r.stderr)
}

func prepareCandidate(t *testing.T, cfg abConfig) string {
	t.Helper()
	cand := cfg.candidate
	if cand == "" {
		// Build from cli module root (two levels up from internal/cli).
		root, err := filepath.Abs("../..")
		if err != nil {
			t.Fatal(err)
		}
		cand = filepath.Join(cfg.work, "idoud-candidate")
		build := exec.Command("go", "build", "-trimpath", "-o", cand, ".")
		build.Dir = root
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("candidate build: %v\n%s", err, out)
		}
	}
	if _, err := os.Stat(cand); err != nil {
		t.Fatalf("candidate missing: %v", err)
	}
	return cand
}

func prepareBinaries(t *testing.T, cfg abConfig) (string, string) {
	t.Helper()
	if _, err := os.Stat(cfg.baseline); err != nil {
		t.Fatalf("baseline missing: %v", err)
	}
	if h, _ := shaFile(t, cfg.baseline); !strings.EqualFold(h, cfg.baselineSHA) {
		t.Fatalf("baseline SHA mismatch: %s", h)
	}
	return cfg.baseline, prepareCandidate(t, cfg)
}

func uploadArgs(cfg abConfig, s *mockSet, key, file string) []string {
	return []string{"--server", s.serverURLs(), "--parallel", strconv.Itoa(cfg.parallel),
		"--chunk-size", strconv.FormatInt(cfg.chunk, 10), "--upload-key", key,
		"--output", "none", "--no-progress", "--verbose", "--insecure",
		"--request-timeout", "5s", "--final-request-timeout", "5s",
		"--finalize-timeout", "5s", "--finalize-poll-interval", "20ms",
		"--resume-timeout", "1s", "--retries", "2", file}
}

// ackUploadArgs adds --debug so the CLI emits its client-clock transport
// phase summary. The default harness's uploadArgs is intentionally unchanged.
func ackUploadArgs(cfg abConfig, s *mockSet, key, file string) []string {
	return []string{"--server", s.serverURLs(), "--parallel", strconv.Itoa(cfg.parallel),
		"--chunk-size", strconv.FormatInt(cfg.chunk, 10), "--upload-key", key,
		"--output", "none", "--no-progress", "--verbose", "--debug", "--insecure",
		"--request-timeout", "5s", "--final-request-timeout", "5s",
		"--finalize-timeout", "5s", "--finalize-poll-interval", "20ms",
		"--resume-timeout", "1s", "--retries", "2", file}
}

func downloadArgs(cfg abConfig, s *mockSet, out string) []string {
	return []string{"--download", s.publicURL, "--server", s.master.baseURL,
		"--parallel", strconv.Itoa(cfg.parallel), "--download-output", out,
		"--output", "none", "--no-progress", "--verbose", "--insecure",
		"--request-timeout", "5s", "--resume-timeout", "1s", "--retries", "2"}
}

type scenario struct {
	name              string
	warmCache, resume bool
	canonical         impairment
}

var scenarios = []scenario{
	{name: "small"},
	{name: "cold"},
	{name: "warm-cache", warmCache: true},
	{name: "resume", resume: true},
	{name: "slow", canonical: impSlow},
	{name: "dead", canonical: impDead},
}

func runTrial(t *testing.T, cfg abConfig, sc scenario, bin, role string, pair int, payload []byte) (result, result) {
	t.Helper()
	set := newMockSet(t, cfg, sc.warmCache, sc.resume, sc.canonical, payload)
	defer set.close()
	home := filepath.Join(cfg.work, "home", role, sc.name, fmt.Sprintf("p%d", pair))
	if err := os.MkdirAll(home, 0o755); err != nil {
		t.Fatal(err)
	}
	input := filepath.Join(home, "input.bin")
	if err := os.WriteFile(input, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	key := fmt.Sprintf("ab-%s-%s-%d", role, sc.name, pair)
	up := runChild(t, cfg, bin, sc.name, "upload", pair,
		uploadArgs(cfg, set, key, input), home)
	up.counts = set.snapshot()
	expected := fmt.Sprintf("%x", sha256.Sum256(payload))
	up.shaOK = fmt.Sprintf("%x", sha256.Sum256(set.assembled())) == expected
	up.readyOK = set.readyIndependent(payload)

	out := filepath.Join(home, "downloaded.bin")
	down := runChildWatch(t, cfg, bin, sc.name, "download", pair,
		downloadArgs(cfg, set, out), home, out, int64(len(payload)))
	down.counts = set.snapshot().since(up.counts)
	if down.exit == 0 {
		shaStarted := time.Now()
		h, _ := shaFile(t, out)
		down.shaWall = time.Since(shaStarted)
		if h == expected {
			down.shaOK = true
		}
	}
	down.conv, down.peaks = set.concurrency()
	down.plan = set.planStats()
	down.readyOK = set.readyIndependent(payload)
	return up, down
}

func pct(vals []time.Duration, p float64) time.Duration {
	if len(vals) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), vals...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	i := int(math.Ceil(p/100*float64(len(s)))) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(s) {
		i = len(s) - 1
	}
	return s[i]
}

func rd(d time.Duration) time.Duration {
	if d < time.Microsecond {
		return d
	}
	return d.Round(time.Microsecond)
}

func pctInt64(vals []int64, p float64) int64 {
	if len(vals) == 0 {
		return 0
	}
	s := append([]int64(nil), vals...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	i := int(math.Ceil(p/100*float64(len(s)))) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(s) {
		i = len(s) - 1
	}
	return s[i]
}

// fmtPlanConv reports the served plan shape next to fixture-observed
// concurrency. roundsPlan is the minimum full waves at the advertised slots;
// roundsPeak uses the observed peak and is an empirical packing estimate.
func fmtPlanConv(plan planInfo, conv convSnap, peaks map[string]int64) string {
	names := make([]string, 0, len(peaks))
	for name := range peaks {
		names = append(names, name)
	}
	sort.Strings(names)
	per := make([]string, 0, len(names))
	for _, name := range names {
		per = append(per, fmt.Sprintf("%s=%d", name, peaks[name]))
	}
	roundsPlan, roundsPeak := 0, 0
	if plan.PlanSlots > 0 {
		roundsPlan = (plan.Ranges + plan.PlanSlots - 1) / plan.PlanSlots
	}
	if conv.Peak > 0 {
		roundsPeak = (plan.Ranges + int(conv.Peak) - 1) / int(conv.Peak)
	}
	return fmt.Sprintf("plan(mirrors=%d slotsPerMirror=%d planSlots=%d ranges=%d rangeMirrors=%d chunk=%d bytes=%d) conv(peak=%d avg=%.2f waves=%d active=%s perOrigin=[%s] roundsPlan=%d roundsPeak=%d)",
		plan.Mirrors, plan.SlotsPerMirror, plan.PlanSlots, plan.Ranges, plan.RangeMirrors, plan.Chunk, plan.Bytes,
		conv.Peak, conv.Avg, conv.Waves, rd(conv.Active), strings.Join(per, " "), roundsPlan, roundsPeak)
}

func fmtResult(r result) string {
	ph := make([]string, 0, len(r.phases))
	for k, v := range r.phases {
		ph = append(ph, fmt.Sprintf("%s=%s", k, rd(v)))
	}
	sort.Strings(ph)
	extra := ""
	if r.plan.Ranges > 0 || r.counts.RangeGET > 0 || r.fileObserved || r.shaWall > 0 {
		extra = fmt.Sprintf(" file=%s fileObserved=%t sha=%s %s",
			rd(r.fileWall), r.fileObserved, rd(r.shaWall), fmtPlanConv(r.plan, r.conv, r.peaks))
	}
	return fmt.Sprintf("%s/%s pair=%d wall=%s exit=%d cpu=(u=%s,s=%s) rssKB=%d PUT=%d GET=%d putBytes=%d rangeBytes=%d health=%d prep=%d fin=%d plan=%d masterPUT=%d err4=%d err5=%d retries=%d maxBackoff=%s probes=%d warm=%d polls=%d masterFB=%t ready=%t sha=%t phases=[%s]%s",
		r.binary, r.op, r.pair, rd(r.wall), r.exit, rd(r.cpuUser), rd(r.cpuSys), r.rssKB,
		r.counts.PUT, r.counts.RangeGET, r.counts.PUTBytes, r.counts.RangeBytes, r.counts.Health, r.counts.Prepare, r.counts.Finalize,
		r.counts.Plan, r.counts.MasterPUT, r.counts.Errors4xx, r.counts.Errors5xx,
		r.retry, rd(time.Duration(r.maxBackoffN)), r.probeCount, r.warmStart,
		r.finalizePolls, r.masterFallback, r.readyOK, r.shaOK, strings.Join(ph, " "), extra)
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

// upload-ack control records. Fields are exported so the JSON result file is
// a complete, machine-readable report.
type ackTrial struct {
	Setting          string
	Pair             int
	OrderIndex       int
	Role             string
	Binary           string
	SHA256           string
	Wall             time.Duration
	Exit             int
	Ready, SHA       bool
	Counts           countsSnap
	ClientPhases     map[string]time.Duration
	FixturePhases    map[string]time.Duration
	FixtureEvents    []commitEvent
	CommitEventCount int
}

type ackSetting struct {
	Delay  time.Duration
	Trials []ackTrial
	Base   []ackTrial
	Cand   []ackTrial
}

// commitEvent fields are exported for the report; timestamps stay in UTC and
// belong only to the fixture clock.
type commitEvent struct {
	Origin     string
	Start      int64
	N          int64
	BodyDone   time.Time
	CommitDone time.Time
	ReplyDone  time.Time
}

type sweepPoint struct{ parallel, slots int }

func parseSweep(t *testing.T, raw string) []sweepPoint {
	t.Helper()
	var points []sweepPoint
	for _, token := range strings.Split(raw, ",") {
		token = strings.TrimSpace(token)
		if token == "" {
			continue
		}
		parts := strings.Split(token, ":")
		if len(parts) != 2 {
			t.Fatalf("IDOUD_AB_SWEEP entry %q: want parallel:mirrorSlots", token)
		}
		p, errP := strconv.Atoi(strings.TrimSpace(parts[0]))
		s, errS := strconv.Atoi(strings.TrimSpace(parts[1]))
		if errP != nil || errS != nil || p < 1 || s < 1 {
			t.Fatalf("IDOUD_AB_SWEEP entry %q: want positive parallel:mirrorSlots", token)
		}
		points = append(points, sweepPoint{p, s})
	}
	if len(points) == 0 {
		t.Fatalf("empty IDOUD_AB_SWEEP")
	}
	return points
}

func TestABHarness(t *testing.T) {
	t.Run("download-sweep", func(t *testing.T) {
		raw := envStr("IDOUD_AB_SWEEP", "")
		if raw == "" {
			t.Skip("set IDOUD_AB_SWEEP='parallel:mirrorSlots,...' to run the local download sweep")
		}
		cfg := loadCfg(t, false)
		points := parseSweep(t, raw)
		var bins []struct{ role, path string }
		switch envStr("IDOUD_AB_SWEEP_BIN", "candidate") {
		case "candidate":
			bins = append(bins, struct{ role, path string }{"candidate", prepareCandidate(t, cfg)})
		case "baseline":
			base, _ := prepareBinaries(t, cfg)
			bins = append(bins, struct{ role, path string }{"baseline", base})
		case "both":
			base, cand := prepareBinaries(t, cfg)
			bins = append(bins,
				struct{ role, path string }{"baseline", base},
				struct{ role, path string }{"candidate", cand})
		default:
			t.Fatalf("IDOUD_AB_SWEEP_BIN=%q: want candidate, baseline, or both", envStr("IDOUD_AB_SWEEP_BIN", ""))
		}
		payload := make([]byte, cfg.size)
		if _, err := rand.Read(payload); err != nil {
			t.Fatal(err)
		}
		expected := fmt.Sprintf("%x", sha256.Sum256(payload))
		expectedRanges := (cfg.size + cfg.chunk - 1) / cfg.chunk
		t.Logf("download-sweep config: %s payload=%d chunk=%d ranges=%d aliases=%d reps=%d bins=%d rangeDelay=%s",
			cfg.sinkDesc(), cfg.size, cfg.chunk, expectedRanges, cfg.aliases, cfg.reps, len(bins), cfg.rangeDelay)
		for _, point := range points {
			func() {
				pc := cfg
				pc.parallel = point.parallel
				pc.mirrorMaxParallel = point.slots
				set := newMockSet(t, pc, false, false, impHealthy, payload)
				defer set.close()
				for _, b := range bins {
					var fileW, shaW []time.Duration
					var peakV []int64
					var avgV []float64
					var wavesV []int64
					var plan planInfo
					observed := 0
					for rep := range cfg.reps {
						set.resetConcurrency()
						base := set.snapshot()
						home := filepath.Join(cfg.work, "download-sweep",
							fmt.Sprintf("p%d-s%d", point.parallel, point.slots), b.role, fmt.Sprintf("r%d", rep))
						if err := os.MkdirAll(home, 0o755); err != nil {
							t.Fatal(err)
						}
						out := filepath.Join(home, "out.bin")
						down := runChildWatch(t, cfg, b.path, "download-sweep", "download", rep,
							downloadArgs(pc, set, out), home, out, cfg.size)
						down.counts = set.snapshot().since(base)
						down.conv, down.peaks = set.concurrency()
						down.plan = set.planStats()
						if down.plan.Ranges > 0 {
							plan = down.plan
						}
						if down.exit == 0 {
							shaStarted := time.Now()
							h, _ := shaFile(t, out)
							down.shaWall = time.Since(shaStarted)
							down.shaOK = h == expected
						}
						fw := down.fileWall
						if down.fileObserved {
							observed++
						} else {
							fw = down.wall
						}
						if down.exit != 0 || !down.shaOK {
							t.Errorf("download-sweep correctness p=%d slots=%d role=%s rep=%d: %s",
								point.parallel, point.slots, b.role, rep, fmtResult(down))
						}
						if down.counts.RangeGET != expectedRanges || down.counts.RangeBytes != cfg.size {
							t.Errorf("download-sweep accounting p=%d slots=%d role=%s rep=%d: GET=%d want=%d bytes=%d want=%d",
								point.parallel, point.slots, b.role, rep,
								down.counts.RangeGET, expectedRanges, down.counts.RangeBytes, cfg.size)
						}
						if down.counts.Errors4xx != 0 || down.counts.Errors5xx != 0 || down.masterFallback {
							t.Errorf("download-sweep errors p=%d slots=%d role=%s rep=%d: err4=%d err5=%d masterFB=%t",
								point.parallel, point.slots, b.role, rep,
								down.counts.Errors4xx, down.counts.Errors5xx, down.masterFallback)
						}
						if down.plan.PlanSlots > 0 && down.conv.Peak > int64(down.plan.PlanSlots) {
							t.Errorf("download-sweep plan cap violated p=%d slots=%d role=%s rep=%d: peak=%d planSlots=%d",
								point.parallel, point.slots, b.role, rep, down.conv.Peak, down.plan.PlanSlots)
						}
						for name, peak := range down.peaks {
							if peak > int64(point.slots) {
								t.Errorf("download-sweep origin slot violated origin=%s peak=%d slots=%d",
									name, peak, point.slots)
							}
						}
						if down.plan.Ranges > 0 && int64(down.plan.Ranges) < 2*int64(point.parallel) {
							t.Logf("download-sweep fixture limit: ranges=%d < 2*parallel=%d; raise IDOUD_AB_SIZE or lower IDOUD_AB_CHUNK",
								down.plan.Ranges, 2*point.parallel)
						}
						fileW = append(fileW, fw)
						shaW = append(shaW, down.shaWall)
						peakV = append(peakV, down.conv.Peak)
						avgV = append(avgV, down.conv.Avg)
						wavesV = append(wavesV, down.conv.Waves)
						t.Logf("download-sweep trial: %s", fmtResult(down))
					}
					fileP50, fileP95 := pct(fileW, 50), pct(fileW, 95)
					shaP50 := pct(shaW, 50)
					peakP50 := pctInt64(peakV, 50)
					if cfg.rangeDelay > 0 && b.role == "candidate" && plan.PlanSlots > 0 && plan.Ranges > 0 {
						want := min(point.parallel, plan.PlanSlots, plan.Ranges)
						if peakP50 < int64(want) {
							t.Errorf("download-sweep delayed overlap p=%d slots=%d role=%s: peakP50=%d want>=%d delay=%s; raise IDOUD_AB_RANGE_DELAY or IDOUD_AB_ALIASES",
								point.parallel, point.slots, b.role, peakP50, want, cfg.rangeDelay)
						}
					}
					var avgSum float64
					for _, v := range avgV {
						avgSum += v
					}
					avg := 0.0
					if len(avgV) > 0 {
						avg = avgSum / float64(len(avgV))
					}
					mibps := 0.0
					if fileP50 > 0 {
						mibps = (float64(cfg.size) / (1 << 20)) / fileP50.Seconds()
					}
					roundsPlan := 0
					if plan.PlanSlots > 0 {
						roundsPlan = (plan.Ranges + plan.PlanSlots - 1) / plan.PlanSlots
					}
					t.Logf("download-sweep point: role=%s parallel=%d slotsPerMirror=%d mirrors=%d planSlots=%d ranges=%d chunk=%d file(p50=%s,p95=%s,MiB/s@p50=%.2f,observed=%d/%d) sha(p50=%s) peak(p50=%d) avg=%.2f roundsPlan=%d waves=%v",
						b.role, point.parallel, point.slots, plan.Mirrors, plan.PlanSlots, plan.Ranges, cfg.chunk,
						rd(fileP50), rd(fileP95), mibps, observed, cfg.reps, rd(shaP50), peakP50, avg, roundsPlan, wavesV)
				}
			}()
		}
		t.Logf("download-sweep fixture limits: loopback TLS, no WAN RTT, no provider/Discord; chunk=%d, rangeDelay=%s, and advertised slots are fixture inputs, not deployment limits", cfg.chunk, cfg.rangeDelay)
	})

	t.Run("quick", func(t *testing.T) {
		cfg := loadCfg(t, true)
		payload := make([]byte, cfg.size)
		if _, err := rand.Read(payload); err != nil {
			t.Fatal(err)
		}
		bin := cfg.candidate
		if bin == "" {
			_, bin = prepareBinaries(t, cfg)
		}
		set := newMockSet(t, cfg, false, false, impHealthy, payload)
		defer set.close()
		home := filepath.Join(cfg.work, "quick-home")
		_ = os.MkdirAll(home, 0o755)
		input := filepath.Join(home, "in.bin")
		_ = os.WriteFile(input, payload, 0o644)
		key := "ab-quick"
		up := runChild(t, cfg, bin, "small", "upload", 0,
			uploadArgs(cfg, set, key, input), home)
		up.counts = set.snapshot()
		expected := fmt.Sprintf("%x", sha256.Sum256(payload))
		up.shaOK = fmt.Sprintf("%x", sha256.Sum256(set.assembled())) == expected
		up.readyOK = set.readyIndependent(payload)
		if up.exit != 0 {
			t.Fatalf("upload failed: %s", fmtResult(up))
		}
		if !up.shaOK || !up.readyOK {
			t.Fatalf("upload correctness: %s", fmtResult(up))
		}
		out := filepath.Join(home, "out.bin")
		down := runChild(t, cfg, bin, "small", "download", 0,
			downloadArgs(cfg, set, out), home)
		if down.exit == 0 {
			if h, _ := shaFile(t, out); h == expected {
				down.shaOK = true
			}
		}
		if down.exit != 0 || !down.shaOK {
			t.Fatalf("download failed: %s", fmtResult(down))
		}
		t.Logf("quick OK: %s | %s", fmtResult(up), fmtResult(down))
	})

	t.Run("ab", func(t *testing.T) {
		cfg := loadCfg(t, false)
		base, cand := prepareBinaries(t, cfg)
		payload := make([]byte, cfg.size)
		if _, err := rand.Read(payload); err != nil {
			t.Fatal(err)
		}
		t.Logf("config: base=%s cand=%s p=%d slotsPerMirror=%d reps=%d size=%d chunk=%d aliases=%d host=%s %s",
			base, cand, cfg.parallel, cfg.mirrorSlots(), cfg.reps, cfg.size, cfg.chunk, cfg.aliases, cfg.host, cfg.sinkDesc())
		type summary struct {
			name   string
			br, cr []result
		}
		sums := make([]summary, 0, len(scenarios))
		selection := envStr("IDOUD_AB_SCENARIOS", "")
		for _, sc := range scenarios {
			if selection != "" && !strings.Contains(","+selection+",", ","+sc.name+",") {
				continue
			}
			trialPayload := payload
			if sc.name == "small" {
				trialPayload = payload[:min(len(payload), 4096)]
			}
			var br, cr []result
			for pair := range cfg.reps {
				order := []string{base, cand}
				if pair%2 == 1 {
					order = []string{cand, base}
				}
				for _, bin := range order {
					role := "baseline"
					if bin == cand {
						role = "candidate"
					}
					up, down := runTrial(t, cfg, sc, bin, role, pair, trialPayload)
					t.Logf("trial: %s", fmtResult(up))
					t.Logf("trial: %s", fmtResult(down))
					// Require both binaries to succeed meaningfully.
					if up.exit != 0 || !up.shaOK || !up.readyOK {
						t.Errorf("upload correctness: %s", fmtResult(up))
					}
					if down.exit != 0 || !down.shaOK {
						t.Errorf("download correctness: %s", fmtResult(down))
					}
					if bin == base {
						br = append(br, up, down)
					} else {
						cr = append(cr, up, down)
					}
				}
			}
			sums = append(sums, summary{sc.name, br, cr})
		}
		if len(sums) == 0 {
			t.Fatalf("no benchmark scenarios selected by %q", selection)
		}
		t.Log("=== A/B summary (simulation observations; no production maximum) ===")
		for _, s := range sums {
			for _, op := range []string{"upload", "download"} {
				var bw, cw []time.Duration
				usefulBytes := cfg.size
				if s.name == "small" {
					usefulBytes = min(usefulBytes, 4096)
				} else if op == "upload" && s.name == "resume" {
					usefulBytes = 0 // already committed before this invocation
				}
				for _, r := range s.br {
					if r.op == op {
						bw = append(bw, r.wall)
					}
				}
				for _, r := range s.cr {
					if r.op == op {
						cw = append(cw, r.wall)
					}
				}
				bp50, bp95 := pct(bw, 50), pct(bw, 95)
				cp50, cp95 := pct(cw, 50), pct(cw, 95)
				winner := "baseline"
				if cp50 < bp50 {
					winner = "candidate"
				}
				if bp50 == 0 && cp50 == 0 {
					winner = "none/failed"
				}
				bp, cp, bm, cm := 0, 0, 0, 0
				for _, r := range s.br {
					if r.op == op {
						bp += int(r.counts.Health)
						bm += int(r.counts.MasterPUT)
					}
				}
				for _, r := range s.cr {
					if r.op == op {
						cp += int(r.counts.Health)
						cm += int(r.counts.MasterPUT)
					}
				}
				mib := float64(usefulBytes) / (1 << 20)
				t.Logf("scenario=%s op=%s n=%d base(p50=%s,p95=%s,MiB/s@p50=%.2f,health=%d,masterPUT=%d) cand(p50=%s,p95=%s,MiB/s@p50=%.2f,health=%d,masterPUT=%d) winner=%s",
					s.name, op, len(bw), rd(bp50), rd(bp95), mib/bp50.Seconds(), bp, bm, rd(cp50), rd(cp95), mib/cp50.Seconds(), cp, cm, winner)
				if op == "download" {
					var bf, cf, bs, cs []time.Duration
					var plan planInfo
					for _, r := range s.br {
						if r.op != op {
							continue
						}
						if r.fileObserved {
							bf = append(bf, r.fileWall)
						}
						if r.shaWall > 0 {
							bs = append(bs, r.shaWall)
						}
					}
					for _, r := range s.cr {
						if r.op != op {
							continue
						}
						if r.fileObserved {
							cf = append(cf, r.fileWall)
						}
						if r.shaWall > 0 {
							cs = append(cs, r.shaWall)
						}
						if plan.Ranges == 0 {
							plan = r.plan
						}
					}
					cf50 := pct(cf, 50)
					mibps := 0.0
					if cf50 > 0 {
						mibps = mib / cf50.Seconds()
					}
					t.Logf("scenario=%s op=download file(baseP50=%s,candP50=%s,MiB/s@candFile=%.2f,observed=%d/%d) sha(baseP50=%s,candP50=%s) plan(mirrors=%d slotsPerMirror=%d planSlots=%d ranges=%d rangeMirrors=%d)",
						s.name, rd(pct(bf, 50)), rd(cf50), mibps, len(cf), len(cw),
						rd(pct(bs, 50)), rd(pct(cs, 50)),
						plan.Mirrors, plan.SlotsPerMirror, plan.PlanSlots, plan.Ranges, plan.RangeMirrors)
				}
			}
		}
	})

	// upload-ack is the independently controlled upload attribution test.
	// Both binaries see the same payload, plan, chunk size, physical aliases,
	// and explicit -p. The only fixture change between settings is a fixed
	// post-body/pre-commit delay applied to every eligible origin. Client and
	// fixture phases are reported separately; their timestamps are never
	// subtracted or summed into a single cross-host interval.
	t.Run("upload-ack", func(t *testing.T) {
		cfg := loadCfg(t, false)
		if cfg.parallel != 4 {
			t.Fatalf("upload-ack requires -p 4 (IDOUD_AB_PARALLEL=4), got %d", cfg.parallel)
		}
		base, cand := prepareBinaries(t, cfg)
		baseSHA, _ := shaFile(t, base)
		candSHA, _ := shaFile(t, cand)
		payload := make([]byte, cfg.size)
		if _, err := rand.Read(payload); err != nil {
			t.Fatal(err)
		}
		expected := fmt.Sprintf("%x", sha256.Sum256(payload))
		t.Logf("upload-ack config: base=%s sha256=%s cand=%s sha256=%s p=%d reps=%d size=%d chunk=%d aliases=%d host=%s delays=%v",
			base, baseSHA, cand, candSHA, cfg.parallel, cfg.ackReps, cfg.size, cfg.chunk, cfg.aliases, cfg.host, cfg.commitDelays)

		settings := make([]ackSetting, 0, len(cfg.commitDelays))

		for _, delay := range cfg.commitDelays {
			settingName := delay.String()
			st := ackSetting{Delay: delay}
			for pair := range cfg.ackReps {
				order := []string{base, cand}
				if pair%2 == 1 {
					order = []string{cand, base}
				}
				for orderIndex, bin := range order {
					role := "baseline"
					if bin == cand {
						role = "candidate"
					}
					// Fresh fixture per client run; identical planned ranges and
					// physical assignment for both roles and both orderings.
					set := newMockSetDelay(t, cfg, false, false, impHealthy, payload, delay)
					home := filepath.Join(cfg.work, "upload-ack", settingName,
						fmt.Sprintf("p%d", pair), fmt.Sprintf("o%d", orderIndex), role)
					if err := os.MkdirAll(home, 0o755); err != nil {
						t.Fatal(err)
					}
					input := filepath.Join(home, "input.bin")
					if err := os.WriteFile(input, payload, 0o644); err != nil {
						t.Fatal(err)
					}
					key := fmt.Sprintf("ab-ack-%s-p%d-o%d", settingName, pair, orderIndex)
					up := runChild(t, cfg, bin, "upload-ack", "upload", pair,
						ackUploadArgs(cfg, set, key, input), home)
					if err := os.WriteFile(filepath.Join(home, "upload.stdout"), []byte(up.stdout), 0o644); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(home, "upload.stderr"), []byte(up.stderr), 0o644); err != nil {
						t.Fatal(err)
					}
					up.counts = set.snapshot()
					up.shaOK = fmt.Sprintf("%x", sha256.Sum256(set.assembled())) == expected
					up.readyOK = set.readyIndependent(payload)

					// Gates: correctness and absence of extra or failed work.
					expectedPUT := (int64(len(payload)) + cfg.chunk - 1) / cfg.chunk
					if up.exit != 0 || !up.shaOK || !up.readyOK {
						t.Errorf("upload-ack correctness %s delay=%s pair=%d order=%d: %s",
							role, settingName, pair, orderIndex, fmtResult(up))
					}
					if up.counts.PUT != expectedPUT || up.counts.PUTBytes != int64(len(payload)) {
						t.Errorf("upload-ack PUT accounting %s delay=%s pair=%d order=%d: PUT=%d want=%d bytes=%d want=%d",
							role, settingName, pair, orderIndex, up.counts.PUT, expectedPUT, up.counts.PUTBytes, len(payload))
					}
					if up.counts.Errors4xx != 0 || up.counts.Errors5xx != 0 || up.counts.MasterPUT != 0 {
						t.Errorf("upload-ack error/master accounting %s delay=%s pair=%d order=%d: err4=%d err5=%d masterPUT=%d",
							role, settingName, pair, orderIndex, up.counts.Errors4xx, up.counts.Errors5xx, up.counts.MasterPUT)
					}

					set.st.mu.Lock()
					events := append([]commitEvent(nil), set.st.commitEvents...)
					set.st.mu.Unlock()
					// Validate fixture event count and phase ordering before
					// using any derived phase as evidence.
					if int64(len(events)) != expectedPUT {
						t.Errorf("upload-ack fixture events %s pair=%d order=%d role=%s: got=%d want=%d",
							settingName, pair, orderIndex, role, len(events), expectedPUT)
					}
					for i, e := range events {
						if e.N <= 0 || e.BodyDone.After(e.CommitDone) || e.CommitDone.After(e.ReplyDone) {
							t.Errorf("upload-ack fixture event %d ordering %s pair=%d order=%d role=%s: %+v",
								i, settingName, pair, orderIndex, role, e)
						}
					}
					fp := make(map[string]time.Duration)
					var bodyToCommitSum, commitToReplySum time.Duration
					for _, e := range events {
						bodyToCommitSum += e.CommitDone.Sub(e.BodyDone)
						commitToReplySum += e.ReplyDone.Sub(e.CommitDone)
					}
					if len(events) > 0 {
						fp["fixture.body_to_commit.avg"] = bodyToCommitSum / time.Duration(len(events))
						fp["fixture.commit_to_reply.avg"] = commitToReplySum / time.Duration(len(events))
						fp["fixture.body_to_commit.max"] = fp["fixture.body_to_commit.avg"]
						fp["fixture.commit_to_reply.max"] = fp["fixture.commit_to_reply.avg"]
						for _, e := range events {
							if d := e.CommitDone.Sub(e.BodyDone); d > fp["fixture.body_to_commit.max"] {
								fp["fixture.body_to_commit.max"] = d
							}
							if d := e.ReplyDone.Sub(e.CommitDone); d > fp["fixture.commit_to_reply.max"] {
								fp["fixture.commit_to_reply.max"] = d
							}
						}
					}

					// Hash by role using the full configured paths: two builds
					// can share a basename, so basename comparison is invalid.
					bh := candSHA
					if role == "baseline" {
						bh = baseSHA
					}
					trial := ackTrial{
						Setting: settingName, Pair: pair, OrderIndex: orderIndex, Role: role,
						Binary: bin, SHA256: bh, Wall: up.wall, Exit: up.exit,
						Ready: up.readyOK, SHA: up.shaOK, Counts: up.counts,
						ClientPhases: up.clientPhases, FixturePhases: fp, FixtureEvents: events,
						CommitEventCount: len(events),
					}
					st.Trials = append(st.Trials, trial)
					if role == "baseline" {
						st.Base = append(st.Base, trial)
					} else {
						st.Cand = append(st.Cand, trial)
					}
					t.Logf("upload-ack trial: setting=%s pair=%d order=%d role=%s binary=%s sha256=%s wall=%s ready=%t sha=%t PUT=%d bytes=%d err4=%d err5=%d masterPUT=%d client=[%s] fixture=[%s]",
						settingName, pair, orderIndex, role, trial.Binary, bh, rd(trial.Wall), trial.Ready, trial.SHA,
						up.counts.PUT, up.counts.PUTBytes, up.counts.Errors4xx, up.counts.Errors5xx, up.counts.MasterPUT,
						joinPhases(trial.ClientPhases), joinPhases(fp))
					set.close()
				}
			}
			settings = append(settings, st)
		}

		// Per-setting comparison and conservative attribution. A stage is an
		// optimization target only if its gap repeats within a setting AND
		// follows the client binary across order reversals. Cross-host clock
		// subtraction is never used as evidence.
		t.Log("=== upload-ack comparison (client and fixture clocks kept separate) ===")
		for _, st := range settings {
			bw, cw := make([]time.Duration, 0, len(st.Base)), make([]time.Duration, 0, len(st.Cand))
			for _, tr := range st.Base {
				bw = append(bw, tr.Wall)
			}
			for _, tr := range st.Cand {
				cw = append(cw, tr.Wall)
			}
			t.Logf("setting=%s base(p50=%s,p95=%s) cand(p50=%s,p95=%s) candMinusBaseP50=%s",
				st.Delay, rd(pct(bw, 50)), rd(pct(bw, 95)), rd(pct(cw, 50)), rd(pct(cw, 95)),
				rd(pct(cw, 50)-pct(bw, 50)))
			for _, phase := range []string{
				"client.queue_wait.avg", "client.conn_acquire_total.avg",
				"client.body_send.avg", "client.provider_wait_success.avg",
				"client.queue_wait.max", "client.conn_acquire_total.max",
				"client.body_send.max", "client.provider_wait_success.max",
			} {
				gap, repeat, follows := phaseEvidence(st, phase)
				if gap != 0 {
					// With n=2 per setting, a repeatable sign is not enough to
					// name an optimization target. Report evidence only; the
					// bounded run does not establish a repeatable client gap.
					t.Logf("setting=%s phase=%s candMinusBase=%s repeatWithinSetting=%t followsClientAcrossOrder=%t (aggregate client sample; n=%d pairs)",
						st.Delay, phase, rd(gap), repeat, follows, cfg.ackReps)
				}
			}
		}

		type ackReport struct {
			Base, Candidate  string
			BaseSHA, CandSHA string
			Parallel, Reps   int
			Size, Chunk      int64
			CommitDelays     []time.Duration
			PayloadSHA256    string
			Settings         []ackSetting
		}
		report := ackReport{
			Base: base, Candidate: cand, BaseSHA: baseSHA, CandSHA: candSHA,
			Parallel: cfg.parallel, Reps: cfg.ackReps, Size: cfg.size, Chunk: cfg.chunk,
			CommitDelays: cfg.commitDelays, PayloadSHA256: expected, Settings: settings,
		}
		resultPath := filepath.Join(cfg.work, "upload-ack", "result.json")
		if err := os.MkdirAll(filepath.Dir(resultPath), 0o755); err != nil {
			t.Fatal(err)
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(resultPath, append(data, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("upload-ack result path: %s", resultPath)
	})
}

func joinPhases(m map[string]time.Duration) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, rd(m[k])))
	}
	return strings.Join(parts, " ")
}

// phaseEvidence reports the candidate-minus-baseline gap for one client-clock
// phase, whether that gap has the same sign in every pair of a setting, and
// whether it follows the client binary when the launch order is reversed.
// All inputs come from the same clock; no fixture timestamp is involved.
func phaseEvidence(st ackSetting, phase string) (gap time.Duration, repeat, follows bool) {
	// Average per role over all pairs.
	mean := func(role string) (time.Duration, bool) {
		var total time.Duration
		var n int
		for _, tr := range st.Trials {
			if tr.Role != role {
				continue
			}
			v, ok := tr.ClientPhases[phase]
			if !ok {
				continue
			}
			total += v
			n++
		}
		if n == 0 {
			return 0, false
		}
		return total / time.Duration(n), true
	}
	baseMean, bok := mean("baseline")
	candMean, cok := mean("candidate")
	if !bok || !cok {
		return 0, false, false
	}
	gap = candMean - baseMean
	if gap == 0 {
		return 0, false, false
	}
	positive := gap > 0

	// repeat: sign of the candidate-minus-baseline gap is the same in every
	// pair within this setting.
	repeat = true
	pairs := make(map[int]bool)
	for _, tr := range st.Trials {
		pairs[tr.Pair] = true
	}
	for pair := range pairs {
		var bv, cv time.Duration
		var haveB, haveC bool
		for _, tr := range st.Trials {
			if tr.Pair != pair {
				continue
			}
			v, ok := tr.ClientPhases[phase]
			if !ok {
				continue
			}
			if tr.Role == "baseline" {
				bv, haveB = v, true
			} else {
				cv, haveC = v, true
			}
		}
		if !haveB || !haveC || (cv-bv > 0) != positive {
			repeat = false
			break
		}
	}

	// follows: compute the candidate-minus-baseline gap separately for pairs
	// where the candidate launched first (order 0) and where it launched second
	// (order 1). A client-side gap keeps its sign across the reversal; a
	// launch-order artifact would flip or vanish.
	orderGap := func(candidateFirst bool) (time.Duration, bool) {
		var bv, cv time.Duration
		var haveB, haveC bool
		for _, tr := range st.Trials {
			v, ok := tr.ClientPhases[phase]
			if !ok {
				continue
			}
			first := tr.OrderIndex == 0
			candidateFirstInPair := (tr.Role == "candidate") == first
			if candidateFirstInPair != candidateFirst {
				continue
			}
			if tr.Role == "baseline" {
				bv, haveB = v, true
			} else {
				cv, haveC = v, true
			}
		}
		if !haveB || !haveC {
			return 0, false
		}
		return cv - bv, true
	}
	follows = true
	for _, cf := range []bool{true, false} {
		g, ok := orderGap(cf)
		if !ok || g == 0 || (g > 0) != positive {
			follows = false
			break
		}
	}
	return gap, repeat, follows
}
