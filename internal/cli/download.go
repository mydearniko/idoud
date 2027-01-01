package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

type downloader struct {
	opts           options
	client         *http.Client
	ui             *transferUI
	routeInit      sync.Once
	routes         *routeCircuitSet
	downloadRoutes *downloadRouteMonitor
	phaseStats     *downloadPhaseStats
	retryMu        sync.Mutex
	retryAt        time.Time
	resumeDeadline time.Time
	rangeWorkers   int // fixed before starting workers, including the stdout buffer cap
	remaining      atomic.Int64
}

// The public download quota is per IP, not per alias. Publish the longest
// pause as soon as headers arrive, before draining an error body.
func (d *downloader) observeDownloadRetry(resp *http.Response) {
	if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode != http.StatusServiceUnavailable {
		return
	}
	now := time.Now()
	delay, ok := retryAfterFromResponse(resp, now)
	if !ok && resp.StatusCode == http.StatusTooManyRequests {
		delay = time.Second
	}
	if delay > 0 {
		until := now.Add(delay)
		d.retryMu.Lock()
		if until.After(d.retryAt) {
			d.retryAt = until
		}
		d.retryMu.Unlock()
	}
}

// Only retries are bounded: an uninterrupted download may take longer
// than the resume window, including the first GET of a later range.
func (d *downloader) retryFits(delay time.Duration) bool {
	if d.resumeDeadline.IsZero() {
		return true
	}
	d.retryMu.Lock()
	until := d.retryAt
	d.retryMu.Unlock()
	return until.Before(d.resumeDeadline) && delay < time.Until(d.resumeDeadline)
}

func (d *downloader) waitDownloadRetry(ctx context.Context) error {
	for {
		d.retryMu.Lock()
		until := d.retryAt
		d.retryMu.Unlock()
		if until.IsZero() {
			return nil
		}
		if !d.resumeDeadline.IsZero() && !until.Before(d.resumeDeadline) {
			return errors.New("download resume timeout: Retry-After exceeds retry window")
		}
		delay := time.Until(until)
		if delay <= 0 {
			return nil
		}
		if err := d.ui.waitForRetry(ctx, delay); err != nil {
			return err
		}
	}
}

// downloadPhaseStats holds bounded, additive phase totals for one top-level
// download call. Every counter is an aggregate (not a per-range trace), so a
// resumed download over many ranges produces exactly one bounded summary
// line. The atomic fields are written by range workers and read once at the
// end; the plain fields are set by the single planning goroutine.
type downloadPhaseStats struct {
	plan       time.Duration
	probe      time.Duration
	transfer   atomic.Int64 // ns across range attempts
	queue      atomic.Int64 // ns waiting for route slots
	checkpoint atomic.Int64 // ns writing resume checkpoints
	masterGET  atomic.Int64
	sync       time.Duration
	publish    time.Duration
}

func downloadPhaseNanos(c *atomic.Int64) time.Duration {
	return time.Duration(c.Load())
}

func (s *downloadPhaseStats) addQueue(d time.Duration) {
	if s != nil && d > 0 {
		s.queue.Add(int64(d))
	}
}

func (s *downloadPhaseStats) addTransfer(d time.Duration) {
	if s != nil && d > 0 {
		s.transfer.Add(int64(d))
	}
}

func (s *downloadPhaseStats) addCheckpoint(d time.Duration) {
	if s != nil && d > 0 {
		s.checkpoint.Add(int64(d))
	}
}

// log emits one bounded summary line. It is the only place download phase
// totals are written to stderr, and it is a no-op unless verbose is set.
func (s *downloadPhaseStats) log(opts options) {
	if s == nil || !opts.verbose {
		return
	}
	stderrLogf("download phase=summary plan=%s probe=%s transfer=%s queue=%s checkpoint=%s sync=%s publish=%s master_get=%d",
		s.plan, s.probe, downloadPhaseNanos(&s.transfer), downloadPhaseNanos(&s.queue),
		downloadPhaseNanos(&s.checkpoint), s.sync, s.publish, s.masterGET.Load())
}

func (d *downloader) ensureRouteState() {
	if d == nil {
		return
	}
	d.routeInit.Do(func() {
		if d.routes == nil {
			d.routes = newRouteCircuitSet()
		}
		if d.downloadRoutes == nil {
			d.downloadRoutes = newDownloadRouteMonitor()
		}
	})
}

// downloadRouteLoad is the download client's own view of a mirror origin. The
// monitor enforces the origin's advertised maxParallel atomically and feeds
// observed throughput back into the next choice. Aliases of exactly the same
// origin share one conservative positive cap.
type downloadRouteLoad struct {
	inFlight    int
	cap         int
	bytesPerSec float64
	lastSuccess time.Time
	updates     int
}

type downloadRouteMonitor struct {
	mu      sync.Mutex
	loads   map[string]*downloadRouteLoad
	version uint64
	waiters []*slotWaiter
}

func newDownloadRouteMonitor() *downloadRouteMonitor {
	return &downloadRouteMonitor{loads: make(map[string]*downloadRouteLoad)}
}

type slotWaiter struct {
	origins []string
	ready   chan struct{}
	offer   string // Published before closing ready; not a reservation.
}

func (m *downloadRouteMonitor) slotVersion() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.version
}

func (m *downloadRouteMonitor) signalChange() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.version++
	for _, w := range m.waiters {
		close(w.ready)
	}
	clear(m.waiters)
	m.waiters = m.waiters[:0]
}

// Register only if no slot or probe changed while selecting candidates.
func (m *downloadRouteMonitor) subscribe(version uint64, plan protocol.DownloadPlan, candidates []int) *slotWaiter {
	w := &slotWaiter{ready: make(chan struct{}), origins: make([]string, len(candidates))}
	for i, idx := range candidates {
		w.origins[i] = routeOriginKey(plan.Mirrors[idx].URL)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if version != m.version {
		return nil
	}
	m.waiters = append(m.waiters, w)
	return w
}

func (m *downloadRouteMonitor) removeLocked(i int) {
	copy(m.waiters[i:], m.waiters[i+1:])
	m.waiters[len(m.waiters)-1] = nil
	m.waiters = m.waiters[:len(m.waiters)-1]
}

func (m *downloadRouteMonitor) unsubscribe(w *slotWaiter) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, other := range m.waiters {
		if other == w {
			m.removeLocked(i)
			return
		}
	}
	// Timeout or cancellation raced a release.
	m.forwardLocked(w.offer)
}

func (s *downloadRouteLoad) canStart(limit int) bool {
	if s == nil {
		return true
	}
	if s.cap > 0 && (limit < 1 || s.cap < limit) {
		limit = s.cap
	}
	return limit < 1 || s.inFlight < limit
}

// setOriginCap records an origin's advertised parallel limit before workers
// start. Aliases of exactly the same origin contribute their most
// conservative positive cap, so duplicate URLs never multiply the budget.
func (m *downloadRouteMonitor) setOriginCap(origin string, maxParallel int) {
	if m == nil || origin == "" || maxParallel < 1 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	state := m.loads[origin]
	if state == nil {
		state = &downloadRouteLoad{}
		m.loads[origin] = state
	}
	if state.cap < 1 || maxParallel < state.cap {
		state.cap = maxParallel
	}
}

// tryBegin atomically reserves a slot on the origin. It returns false when
// the route is already at its advertised parallel limit, so a contending
// worker can reselect a free peer instead of quietly joining a saturated
// primary's queue. Aliases of one origin share the most conservative cap
// declared by the plan, so duplicate URLs cannot multiply the budget.
func (m *downloadRouteMonitor) tryBegin(origin string, maxParallel int) bool {
	if m == nil {
		return true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tryBeginLocked(origin, maxParallel)
}

func (m *downloadRouteMonitor) tryBeginLocked(origin string, maxParallel int) bool {
	state := m.loads[origin]
	if state == nil {
		state = &downloadRouteLoad{}
		m.loads[origin] = state
	}
	if !state.canStart(maxParallel) {
		return false
	}
	if maxParallel > 0 && (state.cap < 1 || maxParallel < state.cap) {
		state.cap = maxParallel
	}
	state.inFlight++
	return true
}

func (m *downloadRouteMonitor) end(origin string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if state := m.loads[origin]; state != nil && state.inFlight > 0 {
		state.inFlight--
		m.version++
		m.forwardLocked(origin)
	}
	m.mu.Unlock()
}

func (m *downloadRouteMonitor) forwardLocked(origin string) {
	state := m.loads[origin]
	if state == nil || state.cap > 0 && state.inFlight >= state.cap {
		return
	}
	for i, w := range m.waiters {
		for _, key := range w.origins {
			if key == origin {
				m.removeLocked(i)
				w.offer = origin
				close(w.ready)
				return
			}
		}
	}
}

func (m *downloadRouteMonitor) forward(origin string) {
	if origin == "" {
		return
	}
	m.mu.Lock()
	m.forwardLocked(origin)
	m.mu.Unlock()
}

func (m *downloadRouteMonitor) record(origin string, bytes int64, elapsed time.Duration, success bool) {
	if m == nil || bytes <= 0 || elapsed <= 0 {
		return
	}
	speed := float64(bytes) / elapsed.Seconds()
	m.mu.Lock()
	state := m.loads[origin]
	if state == nil {
		state = &downloadRouteLoad{}
		m.loads[origin] = state
	}
	state.updates++
	weight := 0.25
	if state.updates == 1 {
		weight = 1
	}
	if success {
		state.bytesPerSec += (speed - state.bytesPerSec) * weight
		state.lastSuccess = time.Now()
	} else {
		// A failed range is a strong signal that this route's recent speed
		// estimate was optimistic; let a same-tier peer win the next choice.
		state.bytesPerSec *= 0.5
		state.lastSuccess = time.Time{}
	}
	m.mu.Unlock()
}

func (s *downloadRouteLoad) score() float64 {
	const unmeasured = 64 << 10
	if s == nil {
		return unmeasured
	}
	speed := s.bytesPerSec
	if speed <= 0 {
		speed = unmeasured
	}
	return speed / (1 + float64(s.inFlight))
}

type downloadRef struct {
	base    *url.URL
	fileID  string
	name    string
	planURL string
}

type downloadRangeWriter struct {
	out     io.WriterAt
	offset  int64
	onWrite func(int)
	digest  io.Writer
	ui      *transferUI
}

const downloadCopySize = 32 << 10

var downloadCopyBuffers = sync.Pool{New: func() any { return new([downloadCopySize]byte) }}

func copyDownloadRange(dst *downloadRangeWriter, src io.Reader, size int64) (int64, error) {
	if buf, ok := dst.out.(stdoutRangeBuffer); ok && dst.digest == nil && dst.offset == buf.offset && size == int64(len(buf.data)) {
		return buf.readFrom(src, dst.onWrite)
	}
	limited := io.LimitReader(src, size)
	if size < downloadCopySize {
		// io.Copy sizes the scratch buffer to the short tail.
		return io.Copy(dst, limited)
	}
	buf := downloadCopyBuffers.Get().(*[downloadCopySize]byte)
	n, err := io.CopyBuffer(dst, limited, buf[:])
	downloadCopyBuffers.Put(buf)
	return n, err
}

type downloadResumeState struct {
	Version   int               `json:"version"`
	FileID    string            `json:"fileID"`
	Size      int64             `json:"size"`
	ETag      string            `json:"etag,omitempty"`
	Completed map[string]bool   `json:"completed,omitempty"`
	Digests   map[string]string `json:"digests,omitempty"`

	PendingAtStart int `json:"pendingAtStart,omitempty"`
}

// downloadStatusError is the public classification of a non-success mirror or
// plan response. It deliberately carries no response text: the status is the
// only server-controlled fact the CLI may print.
type downloadStatusError struct {
	status int
	prefix string
}

func (e *downloadStatusError) Error() string {
	if e == nil {
		return "download request failed"
	}
	prefix := strings.TrimSpace(e.prefix)
	if prefix == "" {
		prefix = "http status"
	} else {
		prefix += " http status"
	}
	return fmt.Sprintf("%s %d", prefix, e.status)
}

// The errno wrapped by a path or rename error can also satisfy net.Error.
// Neither another mirror nor refreshing the plan fixes a local write failure.
func downloadFileError(err error) bool {
	var pathErr *os.PathError
	var linkErr *os.LinkError
	return errors.As(err, &pathErr) || errors.As(err, &linkErr)
}

func permanentDownloadError(err error) bool {
	var statusErr *downloadStatusError
	if errors.As(err, &statusErr) && statusErr != nil {
		switch statusErr.status {
		case 0, http.StatusRequestTimeout, http.StatusConflict, http.StatusTooEarly, http.StatusTooManyRequests,
			http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout,
			520, 522, 524:
			return false
		default:
			return true
		}
	}
	if downloadFileError(err) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return true
}

type transferNetworkReader struct {
	reader io.Reader
	ui     *transferUI
}

func (r *transferNetworkReader) Read(p []byte) (int, error) {
	r.ui.reading.Add(1)
	n, err := r.reader.Read(p)
	r.ui.reading.Add(-1)
	return n, err
}

func (w *downloadRangeWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if w.ui != nil {
		w.ui.writing.Add(1)
	}
	n, err := w.out.WriteAt(p, w.offset)
	if w.ui != nil {
		w.ui.writing.Add(-1)
	}
	w.offset += int64(n)
	if n > 0 {
		if w.digest != nil {
			_, _ = w.digest.Write(p[:n])
		}
		if w.onWrite != nil {
			w.onWrite(n)
		}
	}
	return n, err
}

func (d *downloader) download(ctx context.Context, raw string) (output string, retErr error) {
	ref, err := parseDownloadRef(raw, d.opts.serverBase)
	if err != nil {
		return "", err
	}
	displayName := ref.name
	if strings.TrimSpace(displayName) == "" {
		displayName = ref.fileID
	}
	destination := "destination"
	if d.opts.downloadStdout {
		destination = "stdout"
	}
	progress := newTransferUI(terminalTransferUIConfig(d.opts, "download", destination, displayName, -1, -1))
	if progress.enabled {
		d.ui = progress
		progress.start()
		defer func() { progress.stop(retErr == nil) }()
	}
	startedAt := time.Now()
	if d.opts.resumeTimeout > 0 {
		d.resumeDeadline = startedAt.Add(d.opts.resumeTimeout)
	}
	var dest downloadDestination
	var lastErr error
	stats := &downloadPhaseStats{}
	defer stats.log(d.opts)
	for {
		if lastErr != nil && !d.retryFits(0) {
			return "", fmt.Errorf("download resume timeout: %w", lastErr)
		}
		if d.ui != nil {
			d.ui.setPhase(transferPhasePlanning)
		}
		planStarted := time.Now()
		plan, planErr := d.fetchDownloadPlan(ctx, ref)
		if planErr == nil {
			planErr = validateDownloadPlan(plan)
		}
		if planErr == nil && plan.FileID != ref.fileID {
			planErr = errors.New("download plan is for a different file")
		}
		if d.opts.downloadStdout {
			stats.plan += time.Since(planStarted)
			if planErr != nil {
				return "", planErr
			}
			d.phaseStats = stats
			if d.ui != nil {
				d.ui.setDestination("stdout")
			}
			return "", d.downloadPlanToStdout(ctx, plan, os.Stdout)
		}
		if planErr == nil && dest.path == "" {
			dest.path, planErr = resolveDownloadOutputPath(d.opts.downloadOutput, plan.FileName, ref.fileID)
			if planErr == nil && d.ui != nil {
				d.ui.setDestination(dest.path)
			}
		}
		stats.plan += time.Since(planStarted)
		if planErr == nil {
			d.phaseStats = stats
			if downloadErr := d.downloadPlanToFile(ctx, plan, &dest); downloadErr == nil {
				strictMarkIntact()
				return dest.path, nil
			} else {
				planErr = downloadErr
			}
		}
		lastErr = planErr
		if permanentDownloadError(planErr) || (ctx != nil && ctx.Err() != nil) {
			return "", planErr
		}
		// Wait once for both backoff and the shared quota, then recheck
		// the deadline at loop entry in case the timer fired late.
		d.retryMu.Lock()
		delay := max(10*time.Second, time.Until(d.retryAt))
		d.retryMu.Unlock()
		if !d.resumeDeadline.IsZero() && delay >= time.Until(d.resumeDeadline) {
			return "", fmt.Errorf("download resume timeout: %w", lastErr)
		}
		if d.opts.verbose {
			stderrLogf("download interrupted; refreshing plan and resuming in %s: %v", delay, lastErr)
		}
		if d.ui != nil {
			d.ui.retried()
		}
		if err := d.ui.waitForRetry(ctx, delay); err != nil {
			return "", err
		}
	}
}

// A missing, null or repeated size must not turn a malformed plan into
// permission to replace a local file with an empty one.
type downloadPlanSize struct {
	value int64
	set   bool
}

func (s *downloadPlanSize) UnmarshalJSON(data []byte) error {
	if s.set {
		return errors.New("duplicate download size")
	}
	n, err := strconv.ParseInt(string(data), 10, 64)
	if err != nil || n < 0 {
		return errors.New("invalid download size")
	}
	s.value, s.set = n, true
	return nil
}

func (d *downloader) fetchDownloadPlan(ctx context.Context, ref downloadRef) (protocol.DownloadPlan, error) {
	if d == nil || d.client == nil {
		return protocol.DownloadPlan{}, errors.New("missing download client")
	}
	if strings.TrimSpace(ref.planURL) == "" {
		return protocol.DownloadPlan{}, errors.New("missing download plan URL")
	}
	if err := d.waitDownloadRetry(ctx); err != nil {
		return protocol.DownloadPlan{}, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, d.opts.requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, ref.planURL, nil)
	if err != nil {
		return protocol.DownloadPlan{}, fmt.Errorf("build download plan request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Idoud-Implicit-Mirrors", "1")
	if d.opts.password == "" && !d.opts.downloadStdout && !d.opts.parallelExplicit {
		req.Header.Set("X-Idoud-Upload-Affinity", "1")
	}
	req.Header.Set(headerCacheControl, cacheControlNoStoreNoCache)
	if d.opts.password != "" {
		req.Header.Set(headerDownloadPassword, d.opts.password)
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return protocol.DownloadPlan{}, transportErrorf("download plan", err)
	}
	defer resp.Body.Close()
	d.observeDownloadRetry(resp)
	if resp.StatusCode != http.StatusOK {
		drainHTTPError(resp, cancel)
		return protocol.DownloadPlan{}, &downloadStatusError{status: resp.StatusCode}
	}
	body, readErr := readDownloadPlanBody(resp.Body, resp.ContentLength)
	if readErr != nil {
		return protocol.DownloadPlan{}, fmt.Errorf("read download plan: %w", readErr)
	}
	var response struct {
		protocol.DownloadPlan
		Size downloadPlanSize `json:"size"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return protocol.DownloadPlan{}, fmt.Errorf("decode download plan: %w", err)
	}
	if !response.Size.set {
		return protocol.DownloadPlan{}, errors.New("download plan is missing file size")
	}
	response.DownloadPlan.Size = response.Size.value
	return response.DownloadPlan, nil
}

func readDownloadPlanBody(body io.Reader, length int64) ([]byte, error) {
	limit := int64(maxPlanBodyBytes)
	if length > limit {
		return nil, fmt.Errorf("download plan body exceeds %d bytes", limit)
	}
	var buf bytes.Buffer
	if length > 0 {
		limit = length
		// Leave room for ReadFrom's EOF check without doubling the buffer.
		buf.Grow(int(length) + bytes.MinRead)
	}
	n, err := buf.ReadFrom(io.LimitReader(body, limit+1))
	if err != nil {
		return nil, err
	}
	if n < length {
		return nil, io.ErrUnexpectedEOF
	}
	if n > limit {
		return nil, fmt.Errorf("download plan body exceeds %d bytes", limit)
	}
	return buf.Bytes(), nil
}

func validateDownloadPlan(plan protocol.DownloadPlan) error {
	if strings.TrimSpace(plan.FileID) == "" {
		return errors.New("download plan is missing file id")
	}
	if strings.TrimSpace(plan.FileName) == "" {
		return errors.New("download plan is missing file name")
	}
	if plan.Size < 0 {
		return errors.New("download plan has invalid size")
	}
	if plan.Size == 0 && plan.ChunkCount != 0 {
		return errors.New("download plan lists chunks for an empty file")
	}
	if plan.Size > 0 && len(plan.Ranges) == 0 {
		return errors.New("download plan has no ranges")
	}
	if len(plan.Mirrors) == 0 {
		return errors.New("download plan has no mirrors")
	}
	for _, mirror := range plan.Mirrors {
		if strings.TrimSpace(mirror.URL) == "" {
			return errors.New("download plan has an empty mirror URL")
		}
	}
	for _, r := range plan.Ranges {
		if r.Offset < 0 || r.End < r.Offset || r.Size <= 0 || r.End-r.Offset+1 != r.Size {
			return fmt.Errorf("download plan has invalid range %d", r.Index)
		}
		if r.End >= plan.Size {
			return fmt.Errorf("download plan range %d exceeds file size", r.Index)
		}
	}
	return validateDownloadRanges(plan)
}

var errDownloadBusy = errors.New("another download is already writing to this destination")

// Keep the first observation across plan refreshes. The lock coordinates
// downloaders, not editors or other programs that may save to the same path.
type downloadDestination struct {
	path    string
	initial os.FileInfo
	checked bool
}

func (dst *downloadDestination) check() error {
	info, err := os.Lstat(dst.path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if info != nil && !info.Mode().IsRegular() {
		return errors.New("download destination is not a regular file; choose another path with -O")
	}
	if !dst.checked {
		name := strings.ToLower(filepath.Base(dst.path))
		if strings.HasSuffix(name, ".idoud.part") || strings.HasSuffix(name, ".idoud.part.json") || strings.HasSuffix(name, ".idoud.lock") {
			return errors.New("download destination uses a reserved suffix; choose another path with -O")
		}
		dst.initial, dst.checked = info, true
		return nil
	}
	old := dst.initial
	if (old == nil) != (info == nil) || old != nil && (!os.SameFile(old, info) || old.Mode() != info.Mode() ||
		old.Size() != info.Size() || !old.ModTime().Equal(info.ModTime()) || inputVersion(old) != inputVersion(info)) {
		return errors.New("download destination changed during transfer; check the local file before retrying")
	}
	return nil
}

func (d *downloader) downloadPlanToFile(ctx context.Context, plan protocol.DownloadPlan, dst *downloadDestination) error {
	outputPath := dst.path
	partPath := outputPath + ".idoud.part"
	statePath := partPath + ".json"
	if err := ctx.Err(); err != nil {
		return err
	}
	// Hold through publication and checkpoint removal. In particular, never
	// discard a mismatched checkpoint belonging to another active download.
	unlock, err := lockDownloadOutput(outputPath + ".idoud.lock")
	if err != nil {
		return err
	}
	defer unlock()
	if err := dst.check(); err != nil {
		return err
	}
	if info, err := os.Lstat(statePath); err == nil && !info.Mode().IsRegular() {
		return errors.New("download checkpoint is not a regular file")
	} else if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("stat download checkpoint: %w", err)
	}
	state := loadDownloadResumeState(statePath)
	savedRanges := len(state.Completed)
	part, err := os.Lstat(partPath)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("stat download part: %w", err)
	}
	if part != nil && !part.Mode().IsRegular() {
		return errors.New("download part is not a regular file")
	}
	// An absent ETag is only compatible with another untagged plan. A local
	// digest proves the saved bytes, not which remote version they came from.
	canResume := state.Version == 1 && state.FileID == plan.FileID && state.Size == plan.Size &&
		state.ETag == plan.ETag && part != nil && part.Size() >= plan.Size
	if canResume {
		// Upload affinity only applies to a fresh full-file attempt, never
		// to resumed batches or refetches after checkpoint verification.
		plan.UploadNodeCycle = nil
	}
	flags := os.O_RDWR
	if !canResume {
		if part != nil {
			if err := os.Remove(partPath); err != nil {
				return fmt.Errorf("discard stale download part: %w", err)
			}
		}
		flags = os.O_CREATE | os.O_EXCL | os.O_WRONLY
	}
	// Do not make a private destination readable through its partial file
	// or the replacement. OpenFile also applies the process umask.
	mode := os.FileMode(0o666)
	if dst.initial != nil {
		mode &= dst.initial.Mode().Perm()
	}
	out, err := os.OpenFile(partPath, flags, mode)
	if err != nil {
		return fmt.Errorf("open output: %w", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = out.Close()
		}
	}()
	if d.ui != nil {
		d.ui.configure(plan.FileName, plan.Size, int64(len(plan.Ranges)))
		d.ui.setBaseline(0, 0)
	}
	var overlapVerify bool
	var verifyRanges []protocol.DownloadRange
	if canResume {
		// Verify and update the very same file. Never extend a shortened
		// part with zeroes and then trust its checkpoint.
		info, err := out.Stat()
		if err != nil {
			return fmt.Errorf("stat output: %w", err)
		}
		if !os.SameFile(info, part) || info.Size() < plan.Size {
			return errors.New("download part changed before resume")
		}
		if dst.initial != nil && os.SameFile(info, dst.initial) {
			return errors.New("download part and destination are the same file")
		}
		if err := prepareResumedPart(out, info, mode); err != nil {
			return fmt.Errorf("prepare download part: %w", err)
		}
		// A partial resume with both completed and missing ranges can verify
		// the completed ranges while the missing-range batch transfers. The
		// read-only verifier never mutates state maps; reconciliation waits
		// until it has joined.
		if len(state.Completed) != 0 {
			completedCount := 0
			for _, r := range plan.Ranges {
				if state.Completed[downloadRangeKey(r)] {
					completedCount++
				}
			}
			if completedCount > 0 && completedCount < len(plan.Ranges) {
				overlapVerify = true
				verifyRanges = make([]protocol.DownloadRange, 0, completedCount)
				for _, r := range plan.Ranges {
					if state.Completed[downloadRangeKey(r)] {
						verifyRanges = append(verifyRanges, r)
					}
				}
			}
		}
		if !overlapVerify && len(state.Completed) > 0 {
			d.ui.setPhase(transferPhaseVerifying)
			if err := verifyDownloadCheckpoint(ctx, out, plan, &state, d.ui); err != nil {
				return err
			}
		}
	}
	if !canResume {
		state = downloadResumeState{Version: 1, FileID: plan.FileID, Size: plan.Size, ETag: plan.ETag}
	}
	// Workers and probes only read the plan. Filter into a separate slice
	// only when a checkpoint has ranges to skip.
	pendingRanges := plan.Ranges
	if len(state.Completed) != 0 {
		pendingRanges = make([]protocol.DownloadRange, 0, len(plan.Ranges))
		for _, r := range plan.Ranges {
			if !state.Completed[downloadRangeKey(r)] {
				pendingRanges = append(pendingRanges, r)
			}
		}
	}
	// Report the workers this attempt will actually start. On resume the
	// pending set can be smaller than the plan, so configuring from
	// plan.Ranges would overstate concurrency.
	d.configureDownloadProgress(plan, pendingRanges)
	if len(pendingRanges) == 0 {
		// Empty and fully verified files need neither probes nor a checkpoint rewrite.
		if err := ctx.Err(); err != nil {
			return err
		}
		d.ui.setPhase(transferPhaseSaving)
		if canResume && part.Size() > plan.Size {
			if err := out.Truncate(plan.Size); err != nil {
				return fmt.Errorf("size output: %w", err)
			}
		}
		closed, err = d.publishDownloadPart(out, plan.Size, dst, statePath)
		return err
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	probeCtx, cancelProbes := context.WithCancel(runCtx)
	defer cancelProbes()
	if d.ui != nil {
		d.ui.setPhase(transferPhaseConnecting)
	}
	probeState := d.launchDownloadRouteProbes(probeCtx, plan, pendingRanges)
	if err := out.Truncate(plan.Size); err != nil {
		return fmt.Errorf("size output: %w", err)
	}
	// An interrupted attempt that saved no new range may have spread a
	// slow link too thin. This hint never authorizes reuse of any bytes.
	stalled := canResume && state.PendingAtStart == len(pendingRanges)
	state.PendingAtStart = len(pendingRanges)
	checkpointStarted := time.Now()
	checkpoint, err := newDownloadCheckpoint(state, plan.Ranges)
	if err != nil {
		return fmt.Errorf("prepare download checkpoint: %w", err)
	}
	// Verification can only remove completed ranges. A stalled retry with
	// no invalidations already has this state on disk, regardless of key order.
	if !stalled || len(state.Completed) != savedRanges {
		if err := writeResumeCheckpoint(statePath, checkpoint.bytes); err != nil {
			return fmt.Errorf("save download checkpoint: %w", err)
		}
	}
	d.phaseStats.addCheckpoint(time.Since(checkpointStarted))
	var verifier *downloadCheckpointVerifier
	if overlapVerify {
		verifier = startDownloadCheckpointVerification(runCtx, out, verifyRanges, state.Completed, state.Digests, d.ui)
		defer func() {
			cancelRun()
			verifier.wait()
		}()
	}
	// Join only after local setup completes. Workers need probe results
	// before issuing any payload GET, but nothing above this point should
	// wait on network health. The join retains the original launch-time
	// grace/deadline so setup time cannot extend fallback behavior.
	var probes map[string]chan struct{}
	if len(pendingRanges) > 0 {
		probeWaitStarted := time.Now()
		probes = probeState.join(ctx, plan)
		if d.phaseStats != nil {
			d.phaseStats.probe += time.Since(probeWaitStarted)
		}
	}
	d.ui.setPhase(transferPhaseTransferring)

	commits := downloadCheckpointQueue{checkpoint: &checkpoint, path: statePath, stats: d.phaseStats}
	var overlapMu sync.Mutex
	var overlapCompleted map[string]string
	var onComplete func(protocol.DownloadRange, string)
	if overlapVerify {
		onComplete = func(r protocol.DownloadRange, digest string) {
			overlapMu.Lock()
			if overlapCompleted == nil {
				overlapCompleted = make(map[string]string)
			}
			overlapCompleted[downloadRangeKey(r)] = digest
			overlapMu.Unlock()
		}
	}
	if err := d.runDownloadRangeBatch(runCtx, cancelRun, out, plan, pendingRanges, probes, &commits, stalled, onComplete); err != nil {
		return err
	}
	if verifier != nil {
		d.ui.setPhase(transferPhaseVerifying)
		invalid, verifyErr := verifier.wait()
		if verifyErr != nil {
			return verifyErr
		}
		if len(invalid) > 0 {
			invalidSet := make(map[string]struct{}, len(invalid))
			for _, key := range invalid {
				invalidSet[key] = struct{}{}
				delete(state.Completed, key)
				delete(state.Digests, key)
			}
			overlapMu.Lock()
			for key, digest := range overlapCompleted {
				if _, bad := invalidSet[key]; bad {
					continue
				}
				if state.Completed == nil {
					state.Completed = make(map[string]bool)
				}
				if state.Digests == nil {
					state.Digests = make(map[string]string)
				}
				state.Completed[key] = true
				state.Digests[key] = digest
			}
			overlapMu.Unlock()

			refetchRanges := make([]protocol.DownloadRange, 0, len(invalidSet))
			for _, r := range plan.Ranges {
				if _, bad := invalidSet[downloadRangeKey(r)]; bad {
					refetchRanges = append(refetchRanges, r)
				}
			}
			// Rebuild the durable checkpoint without invalid entries, keeping
			// every verified initial and successful first-batch completion.
			state.PendingAtStart = len(refetchRanges)
			checkpoint, err = newDownloadCheckpoint(state, plan.Ranges)
			if err != nil {
				return fmt.Errorf("prepare download checkpoint: %w", err)
			}
			checkpointStarted := time.Now()
			if err := writeResumeCheckpoint(statePath, checkpoint.bytes); err != nil {
				return fmt.Errorf("save download checkpoint: %w", err)
			}
			d.phaseStats.addCheckpoint(time.Since(checkpointStarted))
			d.ui.setPhase(transferPhaseConnecting)

			// Stop and join the first probe wave before starting the refetch
			// wave so a stale probe cannot publish a result into the new wave's
			// route state.
			cancelProbes()
			if probeState != nil {
				probeState.wait()
			}
			refetchProbeCtx, cancelRefetchProbes := context.WithCancel(runCtx)
			defer cancelRefetchProbes()
			var refetchProbes map[string]chan struct{}
			if refetchState := d.launchDownloadRouteProbes(refetchProbeCtx, plan, refetchRanges); refetchState != nil {
				refetchProbes = refetchState.join(runCtx, plan)
			}
			d.ui.setPhase(transferPhaseTransferring)
			commits = downloadCheckpointQueue{checkpoint: &checkpoint, path: statePath, stats: d.phaseStats}
			if err := d.runDownloadRangeBatch(runCtx, cancelRun, out, plan, refetchRanges, refetchProbes, &commits, false, nil); err != nil {
				return err
			}
		}
	}
	if d.ui != nil {
		d.ui.setPhase(transferPhaseSaving)
	}
	closed, err = d.publishDownloadPart(out, plan.Size, dst, statePath)
	return err
}

// runDownloadRangeBatch runs one disjoint set of ranges through the shared
// route and checkpoint machinery. cancel cancels the caller's batch context
// on the first worker error so concurrent verification stops promptly.
func (d *downloader) runDownloadRangeBatch(
	ctx context.Context,
	cancel context.CancelFunc,
	out *os.File,
	plan protocol.DownloadPlan,
	pendingRanges []protocol.DownloadRange,
	probes map[string]chan struct{},
	commits *downloadCheckpointQueue,
	stalled bool,
	onComplete func(protocol.DownloadRange, string),
) error {
	workers := d.downloadWorkerCount(plan, pendingRanges)
	picker := newDownloadRangePicker(d.opts, plan, pendingRanges, workers, stalled)
	d.rangeWorkers = workers
	d.remaining.Store(int64(len(pendingRanges)))
	jobs := make(chan protocol.DownloadRange)
	errCh := make(chan error, 1)
	// Two 10 MiB ranges fit in the two-second grace at 100 Mbit/s.
	const recoveryWidth = 2
	var recovered chan struct{}
	var signalRecovery func()
	if stalled && !d.opts.parallelExplicit && workers > recoveryWidth {
		recovered = make(chan struct{})
		signalRecovery = sync.OnceFunc(func() { close(recovered) })
	}
	var until time.Time
	lead := -1
	// Short striped plans: one range starts at once on a responsive node
	// while the others briefly wait for their primary's health check. The
	// deadline is shared by the wave so recovery stays bounded.
	if workers > 1 && len(plan.Ranges) <= 10 && len(probes) > 1 && !stalled {
		lead = d.downloadProbeLead(plan, pendingRanges[:workers])
		until = time.Now().Add(25 * time.Millisecond)
	}
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for r := range jobs {
				if !until.IsZero() && r.Index != lead {
					waitDownloadPrimary(ctx, plan, r, probes, until)
				}
				digest, err := d.downloadRangeWithRetryAssigned(ctx, out, plan, &r, probes, picker)
				if err == nil && len(pendingRanges) > 1 && r.Size >= 1<<20 {
					err = startDownloadWriteback(out, r.Offset, r.Size)
				}
				if err != nil {
					select {
					case errCh <- err:
						cancel()
					default:
					}
					return
				}
				commits.enqueue(r, digest)
				if saveErr := commits.flush(); saveErr != nil {
					select {
					case errCh <- fmt.Errorf("save download checkpoint: %w", saveErr):
						cancel()
					default:
					}
					return
				}
				if onComplete != nil {
					onComplete(r, digest)
				}
				if signalRecovery != nil {
					signalRecovery()
				}
			}
		}()
	}

sendJobs:
	for i, r := range pendingRanges {
		if i == recoveryWidth && recovered != nil {
			// Don't strand the other mirrors behind a single stalled origin.
			select {
			case <-ctx.Done():
				break sendJobs
			case <-recovered:
			case <-time.After(2 * time.Second):
			}
		}
		select {
		case <-ctx.Done():
			break sendJobs
		case jobs <- r:
		}
	}
	close(jobs)
	wg.Wait()

	select {
	case err := <-errCh:
		return err
	default:
	}
	return ctx.Err()
}

// downloadRangePicker holds two monotonic cursors over a canonical chunk
// layout paired with the two node IDs that uploaded even and odd chunks.
// Unclaimed indices are exactly the remaining progression terms, so claims
// never duplicate and use O(1) memory.
type downloadRangePicker struct {
	mu      sync.Mutex
	next    [2]int
	count   int
	nodeIDs [2]string
}

// newDownloadRangePicker enables upload-affinity claims only for a fresh,
// non-stalled implicit-mirror disk batch on a canonical chunk layout whose
// best eligible node tier holds exactly the two hinted physical nodes.
// Fallback tiers are ignored here and keep their ordinary reserve priority.
func newDownloadRangePicker(opts options, plan protocol.DownloadPlan, pending []protocol.DownloadRange, workers int, stalled bool) *downloadRangePicker {
	if opts.parallelExplicit || opts.downloadStdout || opts.password != "" || stalled ||
		len(plan.Ranges) != len(pending) || len(pending) <= workers || workers <= 1 ||
		plan.Size <= 0 || plan.ChunkSize <= 0 || len(plan.UploadNodeCycle) != 2 {
		return nil
	}
	nodeIDs := [2]string{strings.TrimSpace(plan.UploadNodeCycle[0]), strings.TrimSpace(plan.UploadNodeCycle[1])}
	if nodeIDs[0] == "" || nodeIDs[1] == "" || nodeIDs[0] == nodeIDs[1] {
		return nil
	}
	offset := int64(0)
	for i, r := range plan.Ranges {
		remaining := plan.Size - offset
		if remaining <= 0 {
			return nil
		}
		size := min(plan.ChunkSize, remaining)
		pr := pending[i]
		if r.Index != i || pr.Index != i || len(r.MirrorIndexes) != 0 || len(pr.MirrorIndexes) != 0 ||
			r.Offset != offset || r.End != offset+size-1 || r.Size != size ||
			pr.Offset != r.Offset || pr.End != r.End || pr.Size != r.Size {
			return nil
		}
		offset += size
	}
	if offset != plan.Size {
		return nil
	}
	eligible := appendEligibleDownloadMirrors(make([]int, 0, len(plan.Mirrors)), plan, protocol.DownloadRange{})
	bestTier := downloadPreferredTier(plan, eligible)
	if bestTier.kind != downloadTierNode {
		return nil
	}
	var seen [2]bool
	for _, idx := range eligible {
		if downloadMirrorTierOf(plan.Mirrors[idx], idx, plan) != bestTier {
			continue
		}
		switch id := strings.TrimSpace(plan.Mirrors[idx].NodeID); id {
		case nodeIDs[0]:
			seen[0] = true
		case nodeIDs[1]:
			seen[1] = true
		default:
			return nil
		}
	}
	if !seen[0] || !seen[1] {
		return nil
	}
	return &downloadRangePicker{next: [2]int{0, 1}, count: len(plan.Ranges), nodeIDs: nodeIDs}
}

// claim takes one unclaimed range for an already-reserved mirror without
// blocking on slots: the mirror node's parity first, otherwise the lowest
// remaining index. Master and unknown mirrors always take the lowest index.
func (p *downloadRangePicker) claim(plan protocol.DownloadPlan, mirrorIndex int) (int, bool) {
	parity := -1
	mirror := plan.Mirrors[mirrorIndex]
	if downloadMirrorTierOf(mirror, mirrorIndex, plan).kind == downloadTierNode {
		switch id := strings.TrimSpace(mirror.NodeID); id {
		case p.nodeIDs[0]:
			parity = 0
		case p.nodeIDs[1]:
			parity = 1
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if parity >= 0 && p.next[parity] < p.count {
		idx := p.next[parity]
		p.next[parity] += 2
		return idx, true
	}
	if p.next[0] >= p.count && p.next[1] >= p.count {
		return 0, false
	}
	pick := 0
	if p.next[1] < p.next[0] {
		pick = 1
	}
	idx := p.next[pick]
	p.next[pick] += 2
	return idx, true
}

func downloadRangeKey(r protocol.DownloadRange) string {
	var key [41]byte // Two signed decimal int64 values and a separator.
	b := strconv.AppendInt(key[:0], r.Offset, 10)
	b = append(b, '-')
	return string(strconv.AppendInt(b, r.End, 10))
}

// invalidDownloadCheckpointRanges hashes only the completed ranges in ranges
// and returns the keys whose local bytes do not match their recorded digest.
// It never mutates completed or digests, so a caller can run it alongside
// writes to disjoint ranges.
func invalidDownloadCheckpointRanges(ctx context.Context, file io.ReaderAt, ranges []protocol.DownloadRange, completed map[string]bool, digests map[string]string, ui *transferUI) ([]string, error) {
	// Keep reads near the sequential frontier and cap scratch space at 512 KiB.
	workers := min(4, runtime.GOMAXPROCS(0), len(completed), len(ranges))
	var next atomic.Int64
	var mu sync.Mutex
	var invalid []string
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			buf := make([]byte, 128<<10)
			hasher := sha256.New()
			for ctx.Err() == nil {
				i := next.Add(1) - 1
				if i >= int64(len(ranges)) {
					return
				}
				r := ranges[i]
				key := downloadRangeKey(r)
				if !completed[key] {
					continue
				}
				if downloadRangeDigestMatches(ctx, file, r, digests[key], buf, hasher) {
					ui.verifiedRange(r.Size)
				} else {
					mu.Lock()
					invalid = append(invalid, key)
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ui.reportResume()
	return invalid, nil
}

// Old checkpoints without digests and mismatching local bytes are refetched.
func verifyDownloadCheckpoint(ctx context.Context, file *os.File, plan protocol.DownloadPlan, state *downloadResumeState, ui *transferUI) error {
	invalid, err := invalidDownloadCheckpointRanges(ctx, file, plan.Ranges, state.Completed, state.Digests, ui)
	if err != nil {
		return err
	}
	for _, key := range invalid {
		delete(state.Completed, key)
		delete(state.Digests, key)
	}
	return nil
}

type downloadCheckpointVerifier struct {
	wg      sync.WaitGroup
	invalid []string
	err     error
}

func startDownloadCheckpointVerification(ctx context.Context, file io.ReaderAt, ranges []protocol.DownloadRange, completed map[string]bool, digests map[string]string, ui *transferUI) *downloadCheckpointVerifier {
	v := &downloadCheckpointVerifier{}
	v.wg.Add(1)
	go func() {
		defer v.wg.Done()
		v.invalid, v.err = invalidDownloadCheckpointRanges(ctx, file, ranges, completed, digests, ui)
	}()
	return v
}

func (v *downloadCheckpointVerifier) wait() ([]string, error) {
	if v == nil {
		return nil, nil
	}
	v.wg.Wait()
	return v.invalid, v.err
}

// downloadRangeDigestMatches hashes only the range's bytes from the opened
// part file. It runs on resume only; the clean path computes the same digest
// inline while the range is written.
func downloadRangeDigestMatches(ctx context.Context, file io.ReaderAt, r protocol.DownloadRange, want string, buf []byte, hasher hash.Hash) bool {
	var expected [sha256.Size]byte
	if len(want) != hex.EncodedLen(len(expected)) {
		return false
	}
	if _, err := hex.Decode(expected[:], []byte(want)); err != nil {
		return false
	}
	hasher.Reset()
	src := contextReader{ctx: ctx, reader: io.NewSectionReader(file, r.Offset, r.Size)}
	if n, err := io.CopyBuffer(hasher, &src, buf); err != nil || n != r.Size {
		return false
	}
	return bytes.Equal(hasher.Sum(buf[:0]), expected[:])
}

// publishDownloadPart syncs a fully written part file, closes it, atomically
// renames it into place, and drops the resume checkpoint. It reports whether
// the handle was closed so a caller's deferred close guard stays accurate when
// an earlier step fails.
func (d *downloader) publishDownloadPart(out *os.File, size int64, dst *downloadDestination, statePath string) (bool, error) {
	syncStarted := time.Now()
	if err := out.Sync(); err != nil {
		return false, fmt.Errorf("sync output: %w", err)
	}
	if d.phaseStats != nil {
		d.phaseStats.sync += time.Since(syncStarted)
	}
	info, err := out.Stat()
	if err != nil {
		return false, fmt.Errorf("stat output: %w", err)
	}
	if err := out.Close(); err != nil {
		return true, fmt.Errorf("close output: %w", err)
	}
	publishStarted := time.Now()
	partPath := out.Name()
	part, err := os.Lstat(partPath)
	if err != nil {
		return true, fmt.Errorf("stat download part: %w", err)
	}
	if !os.SameFile(info, part) || part.Size() != size {
		return true, errors.New("download part changed before publication")
	}
	if err := dst.check(); err != nil {
		return true, err
	}
	// Never unlink the previous output to work around a failed rename.
	if err := os.Rename(partPath, dst.path); err != nil {
		return true, fmt.Errorf("finish output: %w", err)
	}
	_ = os.Remove(statePath)
	if d.phaseStats != nil {
		d.phaseStats.publish += time.Since(publishStarted)
	}
	return true, nil
}

func loadDownloadResumeState(path string) downloadResumeState {
	var state downloadResumeState
	data, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &state) != nil {
		return downloadResumeState{}
	}
	return state
}

// Every completed range still gets an atomic v1 JSON checkpoint. Build its
// two maps in completion order instead of sorting, encoding and reading back
// thousands of unchanged entries for each range. Only validated, disjoint
// plan ranges can enter these maps.
type downloadCheckpoint struct {
	digests   []byte
	completed []byte
}

type downloadCheckpointEntry struct {
	r      protocol.DownloadRange
	digest string
}

// While a replacement is in progress other workers can queue their digests.
// The next writer persists all queued ranges at once. Every worker still waits
// for its own range to be saved before taking another job, including on cancel.
type downloadCheckpointQueue struct {
	mu      sync.Mutex
	pending []downloadCheckpointEntry

	writeMu    sync.Mutex
	checkpoint *downloadCheckpoint
	path       string
	stats      *downloadPhaseStats
	err        error
}

func (q *downloadCheckpointQueue) enqueue(r protocol.DownloadRange, digest string) {
	q.mu.Lock()
	q.pending = append(q.pending, downloadCheckpointEntry{r, digest})
	q.mu.Unlock()
}

func (q *downloadCheckpointQueue) flush() error {
	q.writeMu.Lock()
	defer q.writeMu.Unlock()
	if q.err != nil {
		return q.err
	}
	q.mu.Lock()
	pending := len(q.pending) > 0
	q.mu.Unlock()
	if !pending {
		return nil // An earlier writer included this worker's range.
	}
	started := time.Now()
	// Other workers can enqueue while the temporary file is being opened.
	// Only the writer holding writeMu can drain the queue.
	q.err = writeResumeCheckpoint(q.path, q.snapshot)
	q.stats.addCheckpoint(time.Since(started))
	return q.err
}

func (q *downloadCheckpointQueue) snapshot() []byte {
	q.mu.Lock()
	for _, entry := range q.pending {
		q.checkpoint.add(downloadRangeKey(entry.r), entry.digest)
	}
	q.pending = q.pending[:0]
	q.mu.Unlock()
	return q.checkpoint.bytes()
}

func newDownloadCheckpoint(state downloadResumeState, ranges []protocol.DownloadRange) (downloadCheckpoint, error) {
	completed, digests := state.Completed, state.Digests
	state.Completed, state.Digests = nil, nil
	header, err := json.Marshal(state)
	if err != nil {
		return downloadCheckpoint{}, err
	}
	c := downloadCheckpoint{digests: append(header[:len(header)-1], `,"digests":{`...)}
	if len(completed) != 0 {
		// Reserve both JSON maps in the snapshot and the separate completed
		// suffix for typical 11-digit offsets. Bound the estimate by the plan.
		n := min(len(completed), len(ranges))
		c.digests = slices.Grow(c.digests, n*128)
		c.completed = make([]byte, 0, n*32)
		for _, r := range ranges {
			key := downloadRangeKey(r)
			if completed[key] {
				c.add(key, digests[key])
			}
		}
	}
	return c, nil
}

// appendDownloadCheckpointString appends a JSON-quoted string. Keys are
// decimal byte bounds and digests are normally hex SHA-256, but a resumed
// checkpoint can contain arbitrary digest text; escaping it keeps the next
// snapshot valid JSON.
func appendDownloadCheckpointString(dst []byte, value string) []byte {
	for i := range len(value) {
		c := value[i]
		if c < 0x20 || c == '"' || c == '\\' || c >= 0x7f {
			quoted, _ := json.Marshal(value)
			return append(dst, quoted...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, value...)
	return append(dst, '"')
}

func (c *downloadCheckpoint) add(key, digest string) {
	if len(c.completed) != 0 {
		c.digests = append(c.digests, ',')
		c.completed = append(c.completed, ',')
	}
	c.digests = appendDownloadCheckpointString(c.digests, key)
	c.digests = append(c.digests, ':')
	c.digests = appendDownloadCheckpointString(c.digests, digest)
	c.completed = appendDownloadCheckpointString(c.completed, key)
	c.completed = append(c.completed, `:true`...)
}

func (c *downloadCheckpoint) bytes() []byte {
	// Reuse the suffix space on the next save, keeping only the growing
	// prefix. No pending worker retains the serialized image.
	data := append(c.digests, `},"completed":{`...)
	data = append(data, c.completed...)
	data = append(data, '}', '}')
	c.digests = data[:len(c.digests)]
	return data
}

func writeResumeCheckpoint(path string, snapshot func() []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".idoud-checkpoint-*")
	if err != nil {
		return err
	}
	_, err = tmp.Write(snapshot())
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
	}
	return err
}

// Give other planned nodes a brief chance to finish their existing health
// checks while one range starts immediately on a responsive node.
func (d *downloader) downloadProbeLead(plan protocol.DownloadPlan, wave []protocol.DownloadRange) int {
	now := time.Now()
	for _, m := range plan.Mirrors {
		if m.NodeID == "" || m.FailoverPriority != 0 || !d.routes.available(m.URL, now) {
			continue
		}
		for _, r := range wave {
			if i := r.PrimaryMirror; i >= 0 && i < len(plan.Mirrors) && plan.Mirrors[i].NodeID == m.NodeID {
				return r.Index
			}
		}
	}
	return wave[0].Index
}

func waitDownloadPrimary(ctx context.Context, plan protocol.DownloadPlan, r protocol.DownloadRange, probes map[string]chan struct{}, until time.Time) {
	if r.PrimaryMirror < 0 || r.PrimaryMirror >= len(plan.Mirrors) || !time.Now().Before(until) {
		return
	}
	m := plan.Mirrors[r.PrimaryMirror]
	if m.NodeID == "" || m.FailoverPriority != 0 {
		return
	}
	done := probes[routeOriginKey(m.URL)]
	if done == nil {
		return
	}
	select {
	case <-done:
		return
	default:
	}
	select {
	case <-done:
	case <-ctx.Done():
	case <-time.After(time.Until(until)):
	}
}

func (d *downloader) downloadRangeWithRetry(ctx context.Context, out io.WriterAt, plan protocol.DownloadPlan, r protocol.DownloadRange, probes map[string]chan struct{}) (string, error) {
	return d.downloadRangeWithRetryAssigned(ctx, out, plan, &r, probes, nil)
}

// downloadRangeWithRetryAssigned downloads the caller's assigned range. When
// picker is non-nil, the first successful mirror reservation replaces *assigned
// with one claimed range that every later retry or failover keeps using.
func (d *downloader) downloadRangeWithRetryAssigned(ctx context.Context, out io.WriterAt, plan protocol.DownloadPlan, assigned *protocol.DownloadRange, probes map[string]chan struct{}, picker *downloadRangePicker) (string, error) {
	d.ensureRouteState()
	if d.ui != nil {
		d.ui.chunkStarted()
	}
	success := false
	var offer string
	defer func() {
		d.downloadRoutes.forward(offer)
		if d.ui != nil {
			// stdout ranges are only complete once the ordered writer accepts them.
			d.ui.chunkFinished(success && !d.opts.downloadStdout)
		}
	}()
	r := *assigned
	mirrorIndexes := eligibleDownloadMirrors(plan, r)
	var lastErr error
	for attempt := 0; attempt <= d.opts.retries; attempt++ {
		tried := make(map[int]struct{}, len(mirrorIndexes))
		for {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			if err := d.waitDownloadRetry(ctx); err != nil {
				return "", err
			}
			if lastErr != nil && !d.retryFits(0) {
				return "", fmt.Errorf("range %d resume timeout: %w", r.Index, lastErr)
			}
			version := d.downloadRoutes.slotVersion()
			// Sample pending probes before route eligibility. A completed probe
			// publishes its circuit result before closing its channel.
			pending := pendingDownloadMirrorProbe(plan, mirrorIndexes, tried, probes)
			candidates := d.downloadCandidatesForAttempt(ctx, plan, mirrorIndexes, tried)
			if pending && (len(candidates) == 0 || !d.routes.available(plan.Mirrors[candidates[0]].URL, time.Now()) ||
				downloadMirrorTierOf(plan.Mirrors[candidates[0]], candidates[0], plan).kind == downloadTierMaster) {
				// A startup grace timeout is not evidence that the nodes are
				// down. Wait for the existing bounded probes, not a master GET.
				candidates = nil
			} else {
				pending = false
			}
			next := d.reserveDownloadMirror(plan, r, candidates)
			// Reselection can prefer a different peer. Don't strand workers
			// that can only use the released origin.
			if offer != "" {
				if next < 0 || routeOriginKey(plan.Mirrors[next].URL) != offer {
					d.downloadRoutes.forward(offer)
				}
				offer = ""
			}
			if next < 0 {
				if len(candidates) == 0 && !pending {
					break
				}
				waitStarted := time.Now()
				w := d.downloadRoutes.subscribe(version, plan, candidates)
				if w == nil {
					continue
				}
				select {
				case <-w.ready:
					offer = w.offer
					d.phaseStats.addQueue(time.Since(waitStarted))
					continue
				case <-time.After(250 * time.Millisecond):
					// A circuit may recover just by its backoff expiring.
					d.downloadRoutes.unsubscribe(w)
					d.phaseStats.addQueue(time.Since(waitStarted))
					continue
				case <-ctx.Done():
					d.downloadRoutes.unsubscribe(w)
					d.phaseStats.addQueue(time.Since(waitStarted))
					return "", ctx.Err()
				}
			}
			mirror := plan.Mirrors[next]
			origin := routeOriginKey(mirror.URL)
			if picker != nil {
				idx, ok := picker.claim(plan, next)
				if !ok {
					// Release this reservation and fail rather than silently
					// treating an unclaimed job as complete.
					d.downloadRoutes.end(origin)
					return "", errors.New("download range picker exhausted")
				}
				nextRange := plan.Ranges[idx]
				if nextRange.PrimaryMirror != r.PrimaryMirror {
					mirrorIndexes = eligibleDownloadMirrors(plan, nextRange)
				}
				r = nextRange
				*assigned = r
				picker = nil
			}
			tried[next] = struct{}{}
			if lastErr != nil {
				d.ui.retried()
			}
			before := d.routes.snapshot(origin)
			started := time.Now()
			if d.phaseStats != nil && downloadIsMasterFallback(mirror.URL) {
				d.phaseStats.masterGET.Add(1)
			}
			var canSwitch func() bool
			currentTier := downloadMirrorTierOf(mirror, next, plan)
			canSwitchPeer := len(candidates) > 1
			if !canSwitchPeer && currentTier.kind == downloadTierNode {
				// A same-tier probe may still be in flight when the first
				// healthy result released the wave. Keep the final-range
				// watchdog armed for it without widening the tier.
				for _, idx := range mirrorIndexes {
					if idx != next && downloadMirrorTierOf(plan.Mirrors[idx], idx, plan) == currentTier {
						canSwitchPeer = true
						break
					}
				}
			}
			if attempt == 0 && len(tried) == 1 && canSwitchPeer && !d.opts.requestTimeoutSet &&
				currentTier.kind == downloadTierNode {
				canSwitch = func() bool {
					// Startup probes that were still in flight may have become
					// healthy since this attempt started. Re-evaluate the
					// current tier only: a lower tier or master fallback must
					// not preempt an in-flight same-tier GET.
					refreshed := d.downloadCandidatesForAttempt(ctx, plan, mirrorIndexes, nil)
					if len(refreshed) == 0 ||
						downloadMirrorTierOf(plan.Mirrors[refreshed[0]], refreshed[0], plan) != currentTier {
						return false
					}
					return d.hasDownloadPeer(plan, refreshed, origin, started)
				}
			}
			digest, err := d.downloadRangeOnce(ctx, out, mirror, r, plan.Size, plan.ETag, attempt, canSwitch)
			attemptElapsed := time.Since(started)
			d.phaseStats.addTransfer(attemptElapsed)
			if err != nil && downloadFileError(err) {
				d.downloadRoutes.end(origin)
				return "", fmt.Errorf("write download range %d: %w", r.Index, err)
			}
			d.downloadRoutes.record(origin, r.Size, attemptElapsed, err == nil)
			if err == nil {
				if before != (routeCircuitState{}) {
					d.routes.probeSuccess(mirror.URL, before)
				}
				d.downloadRoutes.end(origin)
				d.remaining.Add(-1)
				success = true
				return digest, nil
			}
			lastErr = err
			status := 0
			var statusErr *downloadStatusError
			if errors.As(err, &statusErr) && statusErr != nil {
				status = statusErr.status
			}
			d.routes.failure(mirror.URL, status, err)
			d.downloadRoutes.end(origin)
			d.downloadRoutes.signalChange()
			// A permanent file-level error (401/403/404) will not improve by
			// repeating other mirrors in the same attempt. Preserve failover
			// for the first round, then stop retrying the whole set.
			if permanentDownloadError(err) && len(tried) >= len(mirrorIndexes) {
				return "", fmt.Errorf("range %d failed: %w", r.Index, err)
			}
		}
		if attempt >= d.opts.retries {
			break
		}
		delay := retryBackoff(attempt + 1)
		if !d.retryFits(delay) {
			break
		}
		if d.opts.verbose {
			stderrLogf("download range retry index=%d attempt=%d/%d delay=%s err=%v", r.Index, attempt+1, d.opts.retries, delay, lastErr)
		}
		backoffStarted := time.Now()
		if err := d.ui.waitForRetry(ctx, delay); err != nil {
			d.phaseStats.addQueue(time.Since(backoffStarted))
			return "", err
		}
		d.phaseStats.addQueue(time.Since(backoffStarted))
	}
	if lastErr == nil {
		lastErr = errors.New("no usable download mirror")
	}
	return "", fmt.Errorf("range %d failed: %w", r.Index, lastErr)
}

// downloadRouteProbeState holds the immutable result of selecting which
// origins to probe. Launching is deliberately separate from joining: local
// part/checkpoint setup must not sit behind a slow health probe.
type downloadRouteProbeState struct {
	downloader *downloader
	eligible   []int
	results    chan string
	probes     map[string]chan struct{}
	pending    int
	started    time.Time
}

func (d *downloader) launchDownloadRouteProbes(ctx context.Context, plan protocol.DownloadPlan, pending []protocol.DownloadRange) *downloadRouteProbeState {
	if d == nil {
		return nil
	}
	d.ensureRouteState()
	// Probe only origins that can serve at least one unfinished range. Keep
	// original plan indexes so legacy tier classification and authorization
	// remain identical to those used by the range workers.
	eligible := make([]int, 0, len(plan.Mirrors))
	used := make([]bool, len(plan.Mirrors))
	var indexes []int
	for _, r := range pending {
		indexes = appendEligibleDownloadMirrors(indexes[:0], plan, r)
		for _, i := range indexes {
			if !used[i] {
				used[i] = true
				eligible = append(eligible, i)
			}
		}
		if len(eligible) == len(plan.Mirrors) {
			break
		}
	}
	origins := make([]string, 0, len(eligible))
	seen := make(map[string]struct{}, len(eligible))
	for _, i := range eligible {
		mirror := plan.Mirrors[i]
		key := routeOriginKey(mirror.URL)
		if key == "" {
			continue
		}
		d.downloadRoutes.setOriginCap(key, mirror.MaxParallel)
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		origins = append(origins, key)
	}
	// A single-origin plan has nowhere to fail over and probing would only add
	// latency. Multi-origin plans are probed once so all range workers share the
	// result instead of rediscovering the same outage independently.
	if len(origins) < 2 || d.client == nil {
		return nil
	}
	state := &downloadRouteProbeState{
		downloader: d,
		eligible:   eligible,
		results:    make(chan string, len(origins)),
		probes:     make(map[string]chan struct{}, len(origins)),
		pending:    len(origins),
		started:    time.Now(),
	}
	probeDeadline := state.started.Add(routeProbeTimeout)
	for _, origin := range origins {
		pending := d.routes.probing(origin, probeDeadline)
		done := make(chan struct{})
		state.probes[origin] = done
		go func(origin string, done chan struct{}) {
			defer func() {
				// Close done before publishing the result so a worker woken by
				// this probe observes it as complete rather than pending. Route
				// health is already published by the probe body.
				close(done)
				state.results <- origin
				d.downloadRoutes.signalChange()
			}()
			health, err := url.Parse(origin + "/v1/health")
			if err != nil {
				d.routes.failure(origin, http.StatusServiceUnavailable, err)
				return
			}
			probeCtx, cancel := context.WithTimeout(ctx, routeProbeTimeout)
			defer cancel()
			req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, health.String(), nil)
			if err != nil {
				d.routes.failure(origin, http.StatusServiceUnavailable, err)
				return
			}
			resp, err := d.client.Do(req)
			if err != nil {
				// The owning context ending cancels the probe, whether from the
				// caller or its deadline. That is not evidence the origin is
				// unhealthy; a probe's own timeout leaves the parent live.
				if ctx.Err() != nil {
					return
				}
				d.routes.failure(origin, 0, err)
				return
			}
			if !routeProbeOK(resp, cancel) {
				d.routes.failure(origin, http.StatusServiceUnavailable, &downloadStatusError{status: resp.StatusCode, prefix: "health probe returned"})
				return
			}
			d.routes.probeSuccess(origin, pending)
		}(origin, done)
	}
	return state
}

// wait joins every probe in this wave. Callers cancel the wave's context
// first so an in-flight probe stops instead of holding the join to its
// deadline.
func (s *downloadRouteProbeState) wait() {
	if s == nil {
		return
	}
	for _, done := range s.probes {
		<-done
	}
}

func (s *downloadRouteProbeState) join(ctx context.Context, plan protocol.DownloadPlan) map[string]chan struct{} {
	if s == nil {
		return nil
	}
	preferUntil := s.started.Add(routeProbeJoinGrace)
	grace := time.NewTimer(time.Until(preferUntil))
	defer grace.Stop()
	deadline := time.NewTimer(time.Until(s.started.Add(routeProbeTimeout)))
	defer deadline.Stop()
	d := s.downloader
	eligible := s.eligible
	results := s.results
	probes := s.probes
	bestTier := downloadPreferredTier(plan, eligible)
	remaining := s.pending
	for remaining > 0 {
		select {
		case origin := <-results:
			remaining--
			// The first usable standby may answer after the grace timer fired.
			now := time.Now()
			if (!now.Before(preferUntil) && d.routes.available(origin, now)) || tierHealthy(d.routes, plan, eligible, bestTier, now) {
				return probes
			}
		case <-grace.C:
			// Local setup can outlast the grace period. Check the circuits
			// directly: a probe publishes health before notifying this join.
			now := time.Now()
			for _, i := range eligible {
				if d.routes.available(plan.Mirrors[i].URL, now) {
					return probes
				}
			}
		case <-deadline.C:
			return probes
		case <-ctx.Done():
			return probes
		}
	}
	return probes
}

func pendingDownloadMirrorProbe(plan protocol.DownloadPlan, indexes []int, tried map[int]struct{}, probes map[string]chan struct{}) bool {
	if len(probes) == 0 {
		return false
	}
	for _, idx := range indexes {
		mirror := plan.Mirrors[idx]
		if _, done := tried[idx]; done || downloadMirrorTierOf(mirror, idx, plan).kind == downloadTierMaster {
			continue
		}
		if done := probes[routeOriginKey(mirror.URL)]; done != nil {
			select {
			case <-done:
			default:
				return true
			}
		}
	}
	return false
}

// downloadPreferredTier returns the best tier authorized by unfinished ranges.
func downloadPreferredTier(plan protocol.DownloadPlan, eligible []int) downloadMirrorTier {
	best := downloadMirrorTier{kind: downloadTierMaster, priority: len(plan.Mirrors)}
	for _, i := range eligible {
		if tier := downloadMirrorTierOf(plan.Mirrors[i], i, plan); downloadMirrorTierRank(tier, best) < 0 {
			best = tier
		}
	}
	return best
}

func tierHealthy(routes *routeCircuitSet, plan protocol.DownloadPlan, eligible []int, tier downloadMirrorTier, now time.Time) bool {
	for _, i := range eligible {
		mirror := plan.Mirrors[i]
		if downloadMirrorTierRank(downloadMirrorTierOf(mirror, i, plan), tier) == 0 &&
			routes != nil && routes.available(mirror.URL, now) {
			return true
		}
	}
	return false
}

func validDownloadETag(tags []string, planETag string) bool {
	return len(tags) == 0 || len(tags) == 1 && (planETag == "" || strings.TrimSpace(tags[0]) == planETag)
}

// A healthy probe is not proof that a peer can serve this file. Require a
// successful range since this GET started, on a different free origin from
// the same authorized tier. Never issue a parallel copy of the request.
func (d *downloader) hasDownloadPeer(plan protocol.DownloadPlan, candidates []int, origin string, started time.Time) bool {
	if d.remaining.Load() != 1 {
		return false
	}
	for _, idx := range candidates {
		mirror := plan.Mirrors[idx]
		key := routeOriginKey(mirror.URL)
		if key == origin || !d.routes.available(mirror.URL, time.Now()) {
			continue
		}
		m := d.downloadRoutes
		m.mu.Lock()
		state := m.loads[key]
		ready := state != nil && state.lastSuccess.After(started) && state.canStart(mirror.MaxParallel)
		m.mu.Unlock()
		if ready {
			return true
		}
	}
	return false
}

func (d *downloader) downloadRangeOnce(ctx context.Context, out io.WriterAt, mirror protocol.DownloadMirror, r protocol.DownloadRange, planSize int64, planETag string, attempt int, canSwitch func() bool) (digest string, retErr error) {
	// Sharing a 256 kbit/s link between eight ranges can take 44 minutes
	// even when all readers make steady progress. Scale only the hard cap,
	// not the idle time or a user-specified deadline. Never scale by file size.
	var progressBudget time.Duration
	if !d.opts.requestTimeoutSet {
		workers := min(max(d.rangeWorkers, 1), maxAdaptiveDownloadParallel)
		progressBudget = max(10*time.Minute, time.Duration(workers)*6*time.Minute)
	}
	reqCtx, cancel, idle := transferRequestContext(ctx, d.opts.requestTimeout, progressBudget)
	defer cancel()
	// An isolated silent GET can use the normal failover path early. A
	// short prefix gets a longer grace period; never replay a large body.
	var startup *time.Timer
	if canSwitch != nil {
		startup = time.AfterFunc(30*time.Second, func() {
			if canSwitch() {
				cancel()
			}
		})
		defer startup.Stop()
	}
	defer func() {
		// Both inactivity timers can cancel a live parent's attempt. Preserve the
		// timeout classification for retry routing, not a user interruption.
		if idle != nil && reqCtx.Err() == context.Canceled && ctx.Err() == nil && errors.Is(retErr, context.Canceled) {
			retErr = context.DeadlineExceeded
		}
	}()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, mirror.URL, nil)
	if err != nil {
		return "", errors.New("invalid download mirror URL")
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", r.Offset, r.End))
	req.Header.Set("Accept-Encoding", "identity")
	if d.opts.password != "" {
		req.Header.Set(headerDownloadPassword, d.opts.password)
	}
	// One receipt per completed range GET attempt, success or failure, carrying
	// the status and bytes actually read off the wire. Only built for the
	// IDOUD_RANGE_RECEIPTS=1 opt-in; ordinary transfers never take a timestamp,
	// format a header or install the defer.
	var receipt func(status int, bytes int64, cache, pop string)
	if d.opts.rangeReceipts {
		receiptStart := monotonicNowNS()
		receipt = func(status int, bytes int64, cache, pop string) {
			emitRangeReceipt(rangeReceipt{
				op:       "GET",
				host:     req.URL.Hostname(),
				start:    r.Offset,
				end:      r.End + 1,
				status:   status,
				bytes:    bytes,
				cache:    cache,
				pop:      pop,
				tStartNS: receiptStart,
				tEndNS:   monotonicNowNS(),
				chunk:    int64(r.Index),
				attempt:  attempt,
			})
		}
	}
	if d.ui != nil {
		d.ui.downloadRequests.Add(1)
		defer d.ui.downloadRequests.Add(-1)
		d.ui.reading.Add(1)
	}
	resp, err := d.client.Do(req)
	if d.ui != nil {
		d.ui.reading.Add(-1)
	}
	if err != nil {
		if receipt != nil {
			receipt(0, 0, "", "")
		}
		return "", redactTransportError("download range", err)
	}
	defer resp.Body.Close()
	d.observeDownloadRetry(resp)
	// Deferred so every exit path below reports the same fields; it runs
	// before the body is closed.
	received := int64(0)
	if receipt != nil {
		defer func() {
			receipt(resp.StatusCode, received, receiptCacheStatus(resp.Header), receiptPop(resp.Header))
		}()
	}
	if resp.StatusCode != http.StatusPartialContent {
		received = drainHTTPError(resp, cancel)
		return "", &downloadStatusError{status: resp.StatusCode, prefix: "mirror returned"}
	}
	if resp.ContentLength >= 0 && resp.ContentLength != r.Size {
		return "", fmt.Errorf("mirror returned %d bytes for %d-byte range", resp.ContentLength, r.Size)
	}
	// Legacy mirrors may omit ETag. If supplied, it identifies the same
	// whole file as the plan, even for a single range. Reject before writing.
	tags := resp.Header.Values("ETag")
	if !validDownloadETag(tags, planETag) {
		return "", errors.New("mirror returned a conflicting ETag")
	}
	// We request one range. A multipart envelope is not file data, even
	// when its wire length happens to match the requested length.
	for _, value := range resp.Header.Values("Content-Type") {
		mediaType, _, _ := strings.Cut(value, ";")
		if strings.EqualFold(strings.TrimSpace(mediaType), "multipart/byteranges") {
			return "", errors.New("mirror returned multiple ranges for a single range")
		}
	}
	encoding := strings.TrimSpace(resp.Header.Get("Content-Encoding"))
	if resp.Uncompressed || len(resp.Header.Values("Content-Encoding")) > 1 || encoding != "" && !strings.EqualFold(encoding, "identity") {
		return "", errors.New("mirror returned an encoded range")
	}
	header := strings.TrimSpace(resp.Header.Get("Content-Range"))
	if len(resp.Header.Values("Content-Range")) > 1 {
		return "", errors.New("mirror returned multiple Content-Range headers")
	}
	if d.opts.downloadStdout {
		_, total, _ := strings.Cut(header, "/")
		if header == "" || strings.TrimSpace(total) == "*" {
			return "", errors.New("mirror did not return an exact Content-Range for stdout")
		}
	}
	// Durable mode keeps accepting a 206 without Content-Range for legacy mirrors.
	if header != "" {
		if err := validateDownloadContentRange(header, r, planSize); err != nil {
			return "", err
		}
	}
	attemptBytes := int64(0)
	var lastProgress int64
	success := false
	trackFile := d.ui != nil && !d.opts.downloadStdout
	if trackFile {
		defer func() {
			if !success && attemptBytes > 0 {
				d.ui.addTransferred(-attemptBytes)
			}
		}()
	}
	track := func(n int) {
		attemptBytes += int64(n)
		if startup != nil && n > 0 {
			// Only rearm a pending timer, never one already firing. Stop
			// checking once the prefix exceeds one copy buffer or 1/8 part.
			if startup.Stop() && attemptBytes <= min(downloadCopySize, r.Size/8) {
				startup.Reset(time.Minute)
			} else {
				startup = nil
			}
		}
		// A byte every minute must not occupy a worker for hours. Even
		// 200 readers at 256 kbit/s share about 19 KiB each per timeout.
		// Always give a complete body its own window for EOF and trailers.
		if idle != nil && (attemptBytes-lastProgress >= 256 || attemptBytes == r.Size) {
			lastProgress = attemptBytes
			idle.touch()
		}
		if trackFile {
			d.ui.addTransferred(int64(n))
		}
	}
	// io.CopyN hides a reader error when the byte count is exact. Use an
	// explicit limit so a transport error on the final read still fails the
	// range instead of marking it resumable.
	writer := &downloadRangeWriter{out: out, offset: r.Offset, onWrite: track}
	var hasher hash.Hash
	if !d.opts.downloadStdout {
		writer.ui = d.ui
		hasher = sha256.New()
		writer.digest = hasher
	}
	networkBody := io.Reader(resp.Body)
	if d.ui != nil {
		networkBody = &transferNetworkReader{reader: resp.Body, ui: d.ui}
	}
	n, err := copyDownloadRange(writer, networkBody, r.Size)
	received = n
	if err != nil {
		return "", err
	}
	if n != r.Size {
		return "", fmt.Errorf("mirror returned %d bytes for %d-byte range: %w", n, r.Size, io.ErrUnexpectedEOF)
	}
	// A LimitReader cannot tell us whether the HTTP message ended cleanly.
	// Check the framing before committing a digest or releasing stdout bytes.
	var extra [1]byte
	read, err := io.ReadFull(networkBody, extra[:])
	received += int64(read)
	if read != 0 {
		return "", errors.New("mirror returned trailing bytes after range")
	}
	if err != io.EOF {
		return "", err
	}
	// net/http populates trailers only at EOF, including unannounced ones.
	// A trailer cannot redefine how the body was decoded or positioned.
	if len(resp.Trailer) != 0 {
		late := resp.Trailer.Values("ETag")
		if len(late) > 0 && (len(tags) > 0 || !validDownloadETag(late, planETag)) {
			return "", errors.New("mirror returned a conflicting ETag trailer")
		}
		if len(resp.Trailer.Values("Content-Range")) > 0 || len(resp.Trailer.Values("Content-Encoding")) > 0 {
			return "", errors.New("mirror returned range metadata in trailers")
		}
	}
	success = true
	if hasher == nil {
		return "", nil
	}
	return hex.EncodeToString(hasher.Sum(nil)), nil
}

func validateDownloadContentRange(value string, r protocol.DownloadRange, planSize int64) error {
	bad := func() error { return errors.New("mirror returned an invalid Content-Range") }
	unit, spec, ok := strings.Cut(value, " ")
	if !ok || !strings.EqualFold(unit, "bytes") {
		return bad()
	}
	span, totalText, ok := strings.Cut(spec, "/")
	if !ok {
		return bad()
	}
	first, last, ok := strings.Cut(span, "-")
	if !ok {
		return bad()
	}
	start, err := strconv.ParseUint(first, 10, 63)
	if err != nil {
		return bad()
	}
	end, err := strconv.ParseUint(last, 10, 63)
	if err != nil {
		return bad()
	}
	if int64(start) != r.Offset || int64(end) != r.End || end < start {
		return fmt.Errorf("mirror returned a mismatched Content-Range for bytes=%d-%d", r.Offset, r.End)
	}
	if totalText == "*" {
		return nil
	}
	total, err := strconv.ParseUint(totalText, 10, 63)
	if err != nil || total <= end || (planSize > 0 && int64(total) != planSize) {
		return bad()
	}
	return nil
}

// validateDownloadRanges checks that plan ranges exactly tile [0, size) with
// no gaps or overlaps. The common ordered case is a single linear pass; the
// unsorted case falls back to sorting copies. This protects range-targeted
// writes from a plan that would silently leave holes in the resumed file.
func validateDownloadRanges(plan protocol.DownloadPlan) error {
	if plan.Size <= 0 {
		return nil
	}
	ranges := plan.Ranges
	ordered := true
	for i := 1; i < len(ranges); i++ {
		if ranges[i].Offset < ranges[i-1].End {
			ordered = false
			break
		}
	}
	if !ordered {
		ranges = append([]protocol.DownloadRange(nil), ranges...)
		sort.Slice(ranges, func(i, j int) bool { return ranges[i].Offset < ranges[j].Offset })
	}
	next := int64(0)
	for _, r := range ranges {
		if r.Offset != next || r.End < r.Offset || r.End >= plan.Size {
			return fmt.Errorf("download ranges leave gap or overlap near byte %d (range %d)", next, r.Index)
		}
		next = r.End + 1
	}
	if next != plan.Size {
		return fmt.Errorf("download ranges cover %d of %d bytes", next, plan.Size)
	}
	return nil
}

// downloadTransportParallel is the HTTP connection budget for the download
// client. An explicit --parallel keeps its exact value, including 32. The
// implicit download default may use the adaptive worker ceiling, so its
// transport must allow that global bound; per-origin admission still enforces
// each mirror's advertised maxParallel.
func downloadTransportParallel(opts options) int {
	if !opts.parallelExplicit && opts.download && opts.parallel == defaultDownloadParallel {
		return maxAdaptiveDownloadParallel
	}
	return opts.parallel
}

// downloadWorkerCount returns the range workers for one plan attempt. An
// explicit --parallel is honored exactly as before. Without one, a trusted
// plan may raise the legacy default up to the advertised capacity of the
// preferred non-master tier; anything incomplete or unusable keeps 32.
func (d *downloader) downloadWorkerCount(plan protocol.DownloadPlan, pending []protocol.DownloadRange) int {
	workers := d.opts.parallel
	adaptive := !d.opts.parallelExplicit &&
		(d.opts.download || workers == defaultDownloadParallel) &&
		(workers <= 0 || workers == defaultDownloadParallel)
	if adaptive {
		workers = adaptiveDownloadParallel(plan, pending)
	}
	if workers < 1 {
		workers = 1
	}
	if len(pending) > 0 && workers > len(pending) {
		workers = len(pending)
	}
	return workers
}

// adaptiveDownloadParallel derives a conservative worker bound from advertised
// per-origin capacity, not measured throughput. Only origins authorized for at
// least one pending range and present in the best non-master tier contribute.
// Duplicate origin aliases count once. Omitted, negative, conflicting, or
// unsupported caps fall back to the legacy default. The aggregate is capped
// before the caller bounds it by pending ranges.
func adaptiveDownloadParallel(plan protocol.DownloadPlan, pending []protocol.DownloadRange) int {
	if len(pending) == 0 || len(plan.Mirrors) == 0 {
		return defaultDownloadParallel
	}
	mirrorCount := len(plan.Mirrors)
	// Cache tier and origin per mirror once; per-range eligibility must not
	// re-parse URLs or allocate a duplicate-suppression bitmap.
	tiers := make([]downloadMirrorTier, mirrorCount)
	origins := make([]string, mirrorCount)
	for i := range plan.Mirrors {
		tiers[i] = downloadMirrorTierOf(plan.Mirrors[i], i, plan)
		origins[i] = routeOriginKey(plan.Mirrors[i].URL)
	}
	eligible := make([]bool, mirrorCount)
	candidates := make([]int, 0, mirrorCount)
	seen := make([]bool, mirrorCount)
	for _, r := range pending {
		candidates = candidates[:0]
		if len(r.MirrorIndexes) == 0 {
			for i := 0; i < mirrorCount; i++ {
				candidates = append(candidates, i)
			}
		} else {
			for _, i := range r.MirrorIndexes {
				if i >= 0 && i < mirrorCount && !seen[i] {
					seen[i] = true
					candidates = append(candidates, i)
				}
			}
			for _, i := range candidates {
				seen[i] = false
			}
		}
		if len(candidates) > 1 {
			supported := 0
			for _, i := range candidates {
				if plan.Mirrors[i].SupportsRange {
					supported++
				}
			}
			if supported > 0 && supported < len(candidates) {
				n := 0
				for _, i := range candidates {
					if plan.Mirrors[i].SupportsRange {
						candidates[n] = i
						n++
					}
				}
				candidates = candidates[:n]
			}
		}
		for _, i := range candidates {
			eligible[i] = true
		}
	}
	best := downloadMirrorTier{kind: downloadTierMaster, priority: mirrorCount}
	haveBest := false
	for i := range eligible {
		if !eligible[i] || tiers[i].kind == downloadTierMaster {
			continue
		}
		if !haveBest || downloadMirrorTierRank(tiers[i], best) < 0 {
			best = tiers[i]
			haveBest = true
		}
	}
	if !haveBest {
		// A master-only plan is the emergency relay, not extra capacity.
		return defaultDownloadParallel
	}
	originCaps := make(map[string]int, mirrorCount)
	total := 0
	for i := range eligible {
		if !eligible[i] || downloadMirrorTierRank(tiers[i], best) != 0 {
			continue
		}
		mirror := plan.Mirrors[i]
		if mirror.MaxParallel <= 0 || !mirror.SupportsRange {
			return defaultDownloadParallel
		}
		origin := origins[i]
		if origin == "" {
			return defaultDownloadParallel
		}
		if existing, ok := originCaps[origin]; ok {
			if existing != mirror.MaxParallel {
				return defaultDownloadParallel
			}
			continue
		}
		originCaps[origin] = mirror.MaxParallel
		if total < maxAdaptiveDownloadParallel {
			if mirror.MaxParallel >= maxAdaptiveDownloadParallel-total {
				total = maxAdaptiveDownloadParallel
			} else {
				total += mirror.MaxParallel
			}
		}
	}
	if total < 1 {
		return defaultDownloadParallel
	}
	return total
}

func (d *downloader) configureDownloadProgress(plan protocol.DownloadPlan, pending []protocol.DownloadRange) {
	if d == nil || d.ui == nil {
		return
	}
	workers := 0
	if len(pending) > 0 {
		workers = d.downloadWorkerCount(plan, pending)
	}
	d.ui.setDownloadPlan(plan, workers)
}

func (ui *transferUI) setDownloadPlan(plan protocol.DownloadPlan, workers int) {
	ui.configure(plan.FileName, plan.Size, int64(len(plan.Ranges)))
	detail := fmt.Sprintf("%d %s · %d %s · %d %s",
		len(plan.Mirrors),
		pluralizeProgress(len(plan.Mirrors), "mirror", "mirrors"),
		workers,
		pluralizeProgress(workers, "worker", "workers"),
		len(plan.Ranges),
		pluralizeProgress(len(plan.Ranges), "part", "parts"),
	)
	ui.setPlan(detail)
}

// downloadTier is the failover cohort a mirror belongs to. Node mirrors are
// grouped by FailoverPriority (the smallest value is the preferred tier).
// The URL query (fallback=master), not the index or NodeID, identifies the
// master fallback; it is always the last tier even when a stale NodeID is
// present. Standby mirrors are node-less mirrors with an explicit failover
// priority. A plan with a single ordinary mirror uses it normally.
type downloadTier int

const (
	downloadTierNode downloadTier = iota
	downloadTierStandby
	downloadTierMaster
)

type downloadMirrorTier struct {
	kind     downloadTier
	priority int
}

func downloadMirrorTierOf(mirror protocol.DownloadMirror, index int, plan protocol.DownloadPlan) downloadMirrorTier {
	isMaster := downloadIsMasterFallback(mirror.URL)
	// The fallback marker wins over NodeID: a master URL is always the last
	// tier even when a plan carries a stale node label on it.
	if isMaster {
		return downloadMirrorTier{kind: downloadTierMaster, priority: index}
	}
	if strings.TrimSpace(mirror.NodeID) != "" {
		priority := mirror.FailoverPriority
		if priority == 0 && len(plan.Mirrors) > 1 {
			// Legacy plans omit FailoverPriority. Keep all node mirrors in the
			// same tier instead of treating a missing value as a special tier.
			priority = -1
		}
		return downloadMirrorTier{kind: downloadTierNode, priority: priority}
	}
	if len(plan.Mirrors) == 1 && mirror.FailoverPriority == 0 {
		return downloadMirrorTier{kind: downloadTierMaster, priority: index}
	}
	// A node-less mirror with an explicit failover priority is a standby,
	// not the canonical master fallback.
	return downloadMirrorTier{kind: downloadTierStandby, priority: mirror.FailoverPriority}
}

func downloadIsMasterFallback(raw string) bool {
	// An escaped key needs the full query decoder, even for a master URL
	// labelled as a node. Ordinary node URLs need no parsing here.
	_, query, ok := strings.Cut(raw, "?")
	if !ok || (!strings.Contains(query, "fallback=") && !strings.Contains(query, "%")) {
		return false
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return false
	}
	return strings.EqualFold(parsed.Query().Get("fallback"), "master")
}

// downloadMirrorTierRank orders tiers from the preferred node cohort through
// standby cohorts to the canonical master fallback.
func downloadMirrorTierRank(a, b downloadMirrorTier) int {
	if a.kind != b.kind {
		return int(a.kind) - int(b.kind)
	}
	if a.priority < b.priority {
		return -1
	}
	if a.priority > b.priority {
		return 1
	}
	return 0
}

// eligibleDownloadMirrors returns the range's authorized mirror subset in
// failover-tier order. A range with an explicit MirrorIndexes list is limited
// to that list, preserving the server's authorization decision. Mirrors with
// range support disabled are skipped when alternatives exist.
func eligibleDownloadMirrors(plan protocol.DownloadPlan, r protocol.DownloadRange) []int {
	count := len(plan.Mirrors)
	if len(r.MirrorIndexes) > 0 {
		count = min(count, len(r.MirrorIndexes))
	}
	indexes := appendEligibleDownloadMirrors(make([]int, 0, count), plan, r)
	if len(indexes) < 2 {
		return indexes
	}
	slices.SortFunc(indexes, func(i, j int) int {
		a := downloadMirrorTierOf(plan.Mirrors[i], i, plan)
		b := downloadMirrorTierOf(plan.Mirrors[j], j, plan)
		if rank := downloadMirrorTierRank(a, b); rank != 0 {
			return rank
		}
		// Within a tier, prefer the range's own primary, then plan order.
		if i != j {
			if i == r.PrimaryMirror {
				return -1
			}
			if j == r.PrimaryMirror {
				return 1
			}
		}
		return i - j
	})
	return indexes
}

// appendEligibleDownloadMirrors is shared by probe admission and data routing.
// A caller that only needs the union can reuse dst and skip sorting by tier.
func appendEligibleDownloadMirrors(dst []int, plan protocol.DownloadPlan, r protocol.DownloadRange) []int {
	start := len(dst)
	if len(r.MirrorIndexes) == 0 {
		for i := range plan.Mirrors {
			dst = append(dst, i)
		}
	} else {
		// Bounded bitmap for duplicate suppression: plan indexes are normally
		// small and the explicit list is short, so this stays linear instead of
		// rescanning dst for every listed index.
		seen := make([]bool, len(plan.Mirrors))
		for _, i := range r.MirrorIndexes {
			if i >= 0 && i < len(plan.Mirrors) && !seen[i] {
				seen[i] = true
				dst = append(dst, i)
			}
		}
	}
	if len(dst)-start > 1 {
		n := start
		for _, i := range dst[start:] {
			if plan.Mirrors[i].SupportsRange {
				dst[n] = i
				n++
			}
		}
		if n > start {
			dst = dst[:n]
		}
	}
	return dst
}

// downloadCandidatesForAttempt groups eligible mirrors by failover tier and
// selects the best tier with at least one healthy route. A busy mirror is
// still preferred over a lower-priority tier: capacity pressure within the
// tier is handled by admission fallback, not by bypassing the server's
// failover order.
func (d *downloader) downloadCandidatesForAttempt(ctx context.Context, plan protocol.DownloadPlan, indexes []int, tried map[int]struct{}) []int {
	if len(indexes) == 0 {
		return nil
	}
	now := time.Now()
	// Walk tiers in order; indexes are already sorted by tier.
	flush := func(tier []int) []int {
		healthy := make([]int, 0, len(tier))
		for _, idx := range tier {
			if _, done := tried[idx]; done {
				continue
			}
			if d.routes == nil || d.routes.available(plan.Mirrors[idx].URL, now) {
				healthy = append(healthy, idx)
			}
		}
		return healthy
	}
	for first := 0; first < len(indexes); {
		idx := indexes[first]
		tierRank := downloadMirrorTierOf(plan.Mirrors[idx], idx, plan)
		end := first + 1
		for end < len(indexes) {
			idx = indexes[end]
			if downloadMirrorTierOf(plan.Mirrors[idx], idx, plan) != tierRank {
				break
			}
			end++
		}
		if candidates := flush(indexes[first:end]); len(candidates) > 0 {
			return candidates
		}
		first = end
	}
	// Every eligible route is in cooldown: permit one recovery attempt on the
	// preferred mirror, matching the original single-origin behavior.
	if err := ctx.Err(); err != nil {
		return nil
	}
	for _, idx := range indexes {
		if _, done := tried[idx]; !done {
			return []int{idx}
		}
	}
	return nil
}

// Pick and reserve a free slot under one lock. A score from before a peer's
// admission can be stale by the time we reserve it. Ties keep tier order.
func (d *downloader) reserveDownloadMirror(plan protocol.DownloadPlan, r protocol.DownloadRange, candidates []int) int {
	m := d.downloadRoutes
	if len(candidates) == 0 {
		return -1
	}
	if len(candidates) == 1 {
		idx := candidates[0]
		mirror := plan.Mirrors[idx]
		if m.tryBegin(routeOriginKey(mirror.URL), mirror.MaxParallel) {
			return idx
		}
		return -1
	}
	// Keep URL parsing outside the critical section. Stdout favors the
	// planned physical lane among the free addresses in this tier.
	primaryNode := ""
	if d.opts.downloadStdout {
		primaryNode = downloadRangePrimaryPhysicalNode(plan, r)
	}
	// An idle, unmeasured primary gets one sample before speed ranking.
	first := candidates[0]
	samplePrimary := primaryNode == "" && first == r.PrimaryMirror &&
		downloadMirrorTierOf(plan.Mirrors[first], first, plan).kind == downloadTierNode
	type route struct {
		origin    string
		preferred bool
	}
	var local [16]route
	routes := local[:0]
	if len(candidates) > len(local) {
		routes = make([]route, 0, len(candidates))
	}
	for _, idx := range candidates {
		mirror := plan.Mirrors[idx]
		preferred := primaryNode != "" && uploadPhysicalNodeKey(uploadRouteTarget{rawURL: mirror.URL, nodeID: mirror.NodeID}) == primaryNode
		routes = append(routes, route{routeOriginKey(mirror.URL), preferred})
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	best := -1
	var bestScore float64
	for i, candidate := range routes {
		idx := candidates[i]
		mirror := plan.Mirrors[idx]
		state := m.loads[candidate.origin]
		if !state.canStart(mirror.MaxParallel) {
			continue
		}
		if i == 0 && samplePrimary && (state == nil || state.updates == 0 && state.inFlight == 0) {
			best = i
			break
		}
		score := state.score()
		if best < 0 || (candidate.preferred && !routes[best].preferred) ||
			(candidate.preferred == routes[best].preferred && score > bestScore) {
			best, bestScore = i, score
		}
	}
	if best < 0 {
		return -1
	}
	idx := candidates[best]
	if !m.tryBeginLocked(routes[best].origin, plan.Mirrors[idx].MaxParallel) {
		return -1
	}
	return idx
}

// downloadRangePrimaryPhysicalNode returns the physical lane the server
// planned as the range's primary. Stdout workers prefer it over a different
// lane that merely has free capacity.
func downloadRangePrimaryPhysicalNode(plan protocol.DownloadPlan, r protocol.DownloadRange) string {
	if r.PrimaryMirror < 0 || r.PrimaryMirror >= len(plan.Mirrors) {
		return ""
	}
	mirror := plan.Mirrors[r.PrimaryMirror]
	return uploadPhysicalNodeKey(uploadRouteTarget{rawURL: mirror.URL, nodeID: mirror.NodeID})
}

func parseDownloadRef(raw string, defaultBase *url.URL) (downloadRef, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return downloadRef{}, errors.New("missing download URL or file id")
	}
	if parsed, err := url.Parse(value); err == nil && parsed.Scheme != "" && parsed.Host != "" {
		fileID, name, err := downloadRefPathParts(parsed.EscapedPath())
		if err != nil {
			return downloadRef{}, err
		}
		base := &url.URL{Scheme: parsed.Scheme, Host: parsed.Host}
		return downloadRef{
			base:    base,
			fileID:  fileID,
			name:    name,
			planURL: buildDownloadPlanURL(base, fileID),
		}, nil
	}
	if defaultBase == nil {
		return downloadRef{}, errors.New("missing server base")
	}
	fileID := strings.Trim(value, "/")
	if fileID == "" || strings.Contains(fileID, "/") {
		return downloadRef{}, errors.New("download input must be a URL or file id")
	}
	return downloadRef{
		base:    defaultBase,
		fileID:  fileID,
		planURL: buildDownloadPlanURL(defaultBase, fileID),
	}, nil
}

func downloadRefPathParts(escapedPath string) (string, string, error) {
	parts := strings.Split(strings.Trim(escapedPath, "/"), "/")
	if len(parts) >= 3 && parts[0] == "v1" && parts[1] == "files" {
		id, err := url.PathUnescape(parts[2])
		if err != nil {
			return "", "", err
		}
		return id, "", nil
	}
	if len(parts) < 1 || strings.TrimSpace(parts[0]) == "" {
		return "", "", errors.New("download URL is missing file id")
	}
	id, err := url.PathUnescape(parts[0])
	if err != nil {
		return "", "", err
	}
	name := ""
	if len(parts) >= 2 {
		name, _ = url.PathUnescape(parts[1])
	}
	return id, name, nil
}

func buildDownloadPlanURL(base *url.URL, fileID string) string {
	cloned := *base
	cloned.Path = strings.TrimRight(base.Path, "/") + "/v1/files/" + url.PathEscape(fileID) + "/download-plan"
	cloned.RawPath = ""
	cloned.RawQuery = ""
	cloned.Fragment = ""
	return cloned.String()
}

func resolveDownloadOutputPath(raw string, fileName string, fileID string) (string, error) {
	name := safeDownloadFileName(fileName)
	if name == "" {
		name = safeDownloadFileName(fileID)
	}
	if name == "" {
		name = "download.bin"
	}
	target := strings.TrimSpace(raw)
	if target == "" {
		return name, nil
	}
	if info, err := os.Stat(target); err == nil && info.IsDir() {
		return filepath.Join(target, name), nil
	}
	return target, nil
}

func safeDownloadFileName(name string) string {
	cleaned := strings.ReplaceAll(strings.TrimSpace(name), "\\", "/")
	base := filepath.Base(cleaned)
	switch base {
	case "", ".", "..", "/":
		return ""
	default:
		return base
	}
}

func downloadTimeout(opts options) time.Duration {
	// Probes and plans have their own context deadlines. A fixed client
	// timeout would also interrupt a range that is still making progress.
	if opts.requestTimeoutSet {
		return opts.requestTimeout
	}
	return 0
}
