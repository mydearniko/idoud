package cli

import (
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/clipperhouse/displaywidth"
	"golang.org/x/term"
)

type transferPhase uint32

const (
	transferPhasePlanning transferPhase = iota
	transferPhaseConnecting
	transferPhaseVerifying
	transferPhaseTransferring
	transferPhaseFinalizing
	transferPhaseSaving
)

type transferUIConfig struct {
	enabled     bool
	plain       bool
	lines       bool
	terminal    bool
	tabProgress bool
	color       bool
	unicode     bool
	writer      io.Writer
	width       func() int
	kind        string
	source      string
	name        string
	total       int64
	totalChunks int64
}

// transferUI keeps upload transport and durability progress separate. Smooth
// request-body progress is retry-safe and explicitly labeled as sent, while
// stored bytes advance only after confirmation. Download progress counts only
// bytes actually written to the destination file.
type transferUI struct {
	enabled     bool
	plain       bool
	lines       bool
	terminal    bool
	tabProgress bool
	color       bool
	unicode     bool
	writer      io.Writer
	width       func() int
	kind        string
	source      string
	directInput bool
	started     time.Time

	detailsMu        sync.RWMutex
	name             string
	destination      string
	planDetail       string
	phase            transferPhase
	phaseSince       time.Time
	phaseBase        int64
	transferStart    time.Time
	baselineBytes    int64 // already verified, never sampled as throughput
	priorWrites      int64 // fresh bytes written before a plan refresh
	summaryFinalized bool

	total              atomic.Int64
	totalChunks        atomic.Int64
	transferred        atomic.Int64 // new bytes only, excluding the resume baseline
	readBytes          atomic.Int64
	bodyReadBytes      atomic.Int64
	bodySentBytes      atomic.Int64
	bodyWritten        atomic.Int64
	bodyRequests       atomic.Int64
	completedChunks    atomic.Int64
	inFlight           atomic.Int64
	retries            atomic.Int64
	retryWaiters       atomic.Int64
	inputClosed        atomic.Bool
	requestNanos       atomic.Int64
	requestCount       atomic.Int64
	reading            atomic.Int64
	writing            atomic.Int64
	downloadRequests   atomic.Int64
	uploadRequests     sync.Map // *uploadRequestTiming, only while Do is running
	bodyProgress       sync.Map // chunk index -> highest offset across attempts
	archiveDiagnostics *archiveDiagnostics
	resources          transferResourceSampler
	bottleneckState    bottleneckHysteresis

	outputMu         sync.Mutex
	lastLineWidth    int
	lastRenderedLine string
	lastRenderedAt   time.Time
	tabProgressSet   bool
	tabProgressState terminalTabProgressState
	tabProgressValue int
	destinationShown bool // read by the caller only after stop has joined the renderer

	stopOnce sync.Once
	stopCh   chan bool
	doneCh   chan struct{}
}

type transferProgressSnapshot struct {
	kind                 string
	source               string
	directInput          bool
	phase                transferPhase
	phaseSince           time.Time
	phaseBase            int64
	priorWrites          int64
	retryWaiters         int64
	total                int64
	transferred          int64
	readBytes            int64
	archiveReadBytes     int64
	archiveEntries       int64
	totalChunks          int64
	completedChunks      int64
	inFlight             int64
	retries              int64
	rate                 float64
	readRate             float64
	stalled              bool
	inputClosed          bool
	confirmationLatency  time.Duration
	phaseElapsed         time.Duration
	elapsed              time.Duration
	baselineBytes        int64
	bodyReadBytes        int64
	bodySentBytes        int64
	bodyWritten          int64
	bodyRequests         int64
	sendRate             float64
	activity             transferActivity
	bottleneck           string
	bottleneckConfidence string
	bottleneckEvidence   string
	tick                 int
}

type progressRateSample struct {
	at    time.Time
	bytes int64
}

type progressRateEstimator struct {
	base        progressRateSample
	advances    []progressRateSample
	smoothed    float64
	lastBytes   int64
	lastAdvance time.Time
}

func terminalTransferUIConfig(opts options, kind, source, name string, total, totalChunks int64) transferUIConfig {
	mode := resolvedTransferProgressMode(opts)
	enabled := mode != progressModeNone
	plain := mode == progressModePlain
	lines := mode == progressModeLines
	stderrTTY := term.IsTerminal(int(os.Stderr.Fd()))
	return transferUIConfig{
		enabled:     enabled,
		plain:       plain,
		lines:       lines,
		terminal:    stderrTTY,
		tabProgress: enabled && !plain && terminalTabProgressEnabled(stderrTTY, os.Getenv),
		color:       enabled && !plain && colorOutputEnabled(),
		unicode:     strings.TrimSpace(os.Getenv("IDOUD_ASCII")) == "",
		writer:      os.Stderr,
		width:       stderrTerminalWidth,
		kind:        kind,
		source:      source,
		name:        name,
		total:       total,
		totalChunks: totalChunks,
	}
}

func newTransferUI(config transferUIConfig) *transferUI {
	now := time.Now()
	if config.writer == nil {
		config.writer = io.Discard
	}
	if config.width == nil {
		config.width = func() int { return 96 }
	}
	ui := &transferUI{
		enabled:     config.enabled,
		plain:       config.plain,
		lines:       config.lines,
		terminal:    config.terminal,
		tabProgress: config.tabProgress && !config.plain,
		color:       config.color,
		unicode:     config.unicode,
		writer:      config.writer,
		width:       config.width,
		kind:        strings.TrimSpace(config.kind),
		source:      strings.TrimSpace(config.source),
		name:        strings.TrimSpace(config.name),
		started:     now,
		phase:       transferPhasePlanning,
		phaseSince:  now,
		stopCh:      make(chan bool, 1),
		doneCh:      make(chan struct{}),
	}
	ui.total.Store(config.total)
	ui.totalChunks.Store(config.totalChunks)
	return ui
}

func transferProgressEnabled(opts options) bool {
	return resolvedTransferProgressMode(opts) != progressModeNone
}

func resolvedTransferProgressMode(opts options) progressMode {
	if opts.noProgress {
		return progressModeNone
	}
	if strings.TrimSpace(os.Getenv("IDOUD_NO_PROGRESS")) != "" {
		return progressModeNone
	}
	mode := opts.progressMode
	if mode == "" {
		mode = progressModeAuto
	}
	if mode == progressModeLines || mode == progressModePlain || mode == progressModeNone {
		return mode
	}
	if opts.debug || opts.verbose || opts.rangeReceipts {
		return progressModeNone
	}
	termName := strings.ToLower(strings.TrimSpace(os.Getenv("TERM")))
	if termName == "dumb" {
		return progressModeNone
	}
	if !term.IsTerminal(int(os.Stderr.Fd())) {
		return progressModeNone
	}
	return progressModeAuto
}

func stderrTerminalWidth() int {
	width, _, err := term.GetSize(int(os.Stderr.Fd()))
	if err != nil || width <= 0 {
		if envWidth, parseErr := strconv.Atoi(strings.TrimSpace(os.Getenv("COLUMNS"))); parseErr == nil && envWidth > 0 {
			width = envWidth
		} else {
			width = 96
		}
	}
	return width
}

// Slow path checks and stdin detection can block before an upload has a
// name. Join the one-shot notification before starting the regular UI.
func watchSourcePreparation(opts options) func() {
	done := make(chan struct{})
	timer := time.AfterFunc(750*time.Millisecond, func() {
		defer close(done)
		if opts.archive {
			ui := newTransferUI(terminalTransferUIConfig(opts, "upload", "archive", "", -1, -1))
			ui.emitInfo("archive", "checking input paths")
			return
		}
		ui := newTransferUI(terminalTransferUIConfig(opts, "upload", "stdin", "", -1, -1))
		if ui.plain {
			ui.writePlainLine(time.Now(), "info", `label="input"`, `detail="waiting for stdin type detection"`, `bottleneck="input"`, `bottleneck_confidence="high"`, `bottleneck_evidence="stdin prefix"`)
		} else if ui.enabled {
			ui.writeStyledLineLocked(time.Now(), ui.accentLight("focus input")+"  waiting for stdin type detection")
		}
	})
	return func() {
		if !timer.Stop() {
			<-done
		}
	}
}

func (ui *transferUI) start() {
	if ui == nil || !ui.enabled {
		return
	}
	now := time.Now()
	if ui.plain {
		ui.writePlainStart(now)
		go ui.loop()
		return
	}
	go ui.loop()
}

func (ui *transferUI) loop() {
	defer close(ui.doneCh)
	interval := 200 * time.Millisecond
	var draw func(time.Time, transferProgressSnapshot, bool)
	if ui.plain {
		interval = 250 * time.Millisecond
		draw = ui.plainDrawer()
	} else {
		draw = func(now time.Time, snapshot transferProgressSnapshot, _ bool) {
			ui.renderTabProgress(snapshot)
			ui.renderDynamic(now, ui.formatProgress(snapshot))
		}
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var rates transferRates
	tick := 0
	sample := func(now time.Time) transferProgressSnapshot {
		snapshot := ui.snapshot(now, tick)
		rates.observe(now, &snapshot)
		return snapshot
	}

	now := time.Now()
	draw(now, sample(now), true)
	for {
		select {
		case success := <-ui.stopCh:
			now := time.Now()
			snapshot := sample(now)
			// By now the workers and timers have exited. Don't render their
			// absence as a fresh start or clear a warning before the error.
			if success {
				draw(now, snapshot, true)
			} else if ui.plain {
				ui.writePlainSnapshot(now, snapshot, "stopped")
			}
			ui.finishLine(success, snapshot, now)
			return
		case <-ticker.C:
			tick++
			now := time.Now()
			draw(now, sample(now), false)
		}
	}
}

// Use the very same counters as the rendered snapshot. Verification of a
// saved range can finish while fresh bytes are arriving on another worker.
type transferRates struct {
	archiveReadBytes, archiveEntries int64
	archiveAdvance                   time.Time
	phaseSince                       time.Time
	confirmed, input, sent           progressRateEstimator
}

func (r *transferRates) observe(now time.Time, s *transferProgressSnapshot) {
	if s.phase != transferPhaseTransferring {
		return
	}
	if r.phaseSince != s.phaseSince {
		r.phaseSince = s.phaseSince
		r.confirmed.reset(s.phaseSince, s.phaseBase)
		r.input.reset(s.phaseSince, 0)
		r.sent.reset(s.phaseSince, s.baselineBytes)
	}
	s.rate, s.stalled = r.confirmed.observe(now, s.transferred-s.baselineBytes)
	if s.kind == "upload" {
		s.readRate, _ = r.input.observe(now, s.readBytes)
		s.sendRate, _ = r.sent.observe(now, s.bodySentBytes)
	}
	if s.archiveReadBytes != r.archiveReadBytes || s.archiveEntries != r.archiveEntries {
		r.archiveReadBytes, r.archiveEntries = s.archiveReadBytes, s.archiveEntries
		r.archiveAdvance = now
	}
	s.stalled = s.stalled && s.sendRate == 0 && s.readRate == 0 && (s.total < 0 || s.transferred < s.total) &&
		(r.archiveAdvance.IsZero() || now.Sub(r.archiveAdvance) >= progressStallDelay)
}

// plainDrawer returns the delta-gated plain renderer. It emits a snapshot only
// when an observable field changed, on the two-second heartbeat, and on the
// forced first and final ticks.
func (ui *transferUI) plainDrawer() func(time.Time, transferProgressSnapshot, bool) {
	lastPhase := transferPhase(^uint32(0))
	lastTransferred := int64(-1)
	lastCompleted := int64(-1)
	lastRetries := int64(-1)
	lastActive := int64(-1)
	lastBodyRead := int64(-1)
	lastInput := int64(-1)
	var lastArchiveBytes, lastEntries int64
	lastBodySent := int64(-1)
	lastBodyWritten := int64(-1)
	lastInputClosed := false
	lastFocus, lastState := "", ""
	lastEmit := time.Time{}
	return func(now time.Time, snapshot transferProgressSnapshot, force bool) {
		bodyReadAdvanced := lastBodyRead < 0 || snapshot.bodyReadBytes-lastBodyRead >= 8*1024*1024
		state := plainProgressState(snapshot)
		changed := snapshot.phase != lastPhase || state != lastState || snapshot.bottleneck != lastFocus ||
			snapshot.transferred != lastTransferred ||
			snapshot.readBytes != lastInput ||
			snapshot.archiveReadBytes != lastArchiveBytes || snapshot.archiveEntries != lastEntries ||
			snapshot.completedChunks != lastCompleted ||
			snapshot.retries != lastRetries ||
			snapshot.activity.requests != lastActive ||
			snapshot.bodySentBytes != lastBodySent ||
			snapshot.bodyWritten != lastBodyWritten ||
			snapshot.inputClosed != lastInputClosed || bodyReadAdvanced
		heartbeat := lastEmit.IsZero() || now.Sub(lastEmit) >= 2*time.Second
		if !force && !changed && !heartbeat {
			return
		}
		ui.writePlainSnapshot(now, snapshot, state)
		lastPhase = snapshot.phase
		lastState, lastFocus = state, snapshot.bottleneck
		lastTransferred = snapshot.transferred
		lastInput = snapshot.readBytes
		lastArchiveBytes, lastEntries = snapshot.archiveReadBytes, snapshot.archiveEntries
		lastCompleted = snapshot.completedChunks
		lastRetries = snapshot.retries
		lastActive = snapshot.activity.requests
		lastBodyRead = snapshot.bodyReadBytes
		lastBodySent = snapshot.bodySentBytes
		lastBodyWritten = snapshot.bodyWritten
		lastInputClosed = snapshot.inputClosed
		lastEmit = now
	}
}

func (ui *transferUI) stop(success bool) {
	if ui == nil || !ui.enabled {
		return
	}
	ui.stopOnce.Do(func() {
		ui.stopCh <- success
		<-ui.doneCh
	})
}

func (ui *transferUI) setPhase(phase transferPhase) {
	if ui == nil || !ui.enabled {
		return
	}
	now := time.Now()
	ui.detailsMu.Lock()
	if ui.phase != phase {
		ui.phase = phase
		ui.phaseSince = now
		if phase == transferPhaseTransferring {
			ui.phaseBase = ui.transferred.Load()
			if ui.transferStart.IsZero() {
				ui.transferStart = now
			}
		}
	}
	ui.detailsMu.Unlock()
	if phase == transferPhaseTransferring {
		ui.finalizeSummary(now)
	}
}

func (ui *transferUI) configure(name string, total, totalChunks int64) {
	if ui == nil {
		return
	}
	ui.detailsMu.Lock()
	if strings.TrimSpace(name) != "" {
		ui.name = strings.TrimSpace(name)
	}
	ui.detailsMu.Unlock()
	ui.total.Store(total)
	ui.totalChunks.Store(totalChunks)
}

func (ui *transferUI) setPlan(detail string) {
	if ui == nil || !ui.enabled || strings.TrimSpace(detail) == "" {
		return
	}
	detail = strings.TrimSpace(detail)
	// Convert only the generated plan, never the filename sharing its line.
	if !ui.unicode && !ui.plain {
		detail = asciiPlan.Replace(detail)
	}
	ui.detailsMu.Lock()
	changed := detail != ui.planDetail
	ui.planDetail = detail
	finalized := ui.summaryFinalized
	ui.detailsMu.Unlock()
	if !changed {
		return
	}
	if ui.plain || finalized {
		ui.emitInfo("plan", detail)
		return
	}
	if width := ui.currentWidth(); width >= 5 {
		ui.renderDynamic(time.Now(), ui.formatTransferSummary(width))
	}
}

func (ui *transferUI) setDestination(path string) {
	if ui == nil || !ui.enabled || strings.TrimSpace(path) == "" {
		return
	}
	// Logs retain a separate destination event. The live heading has room
	// for the resolved path instead, even if the URL supplied only an ID.
	if ui.plain || ui.lines {
		ui.emitInfo("save", path)
		return
	}
	ui.detailsMu.Lock()
	ui.destination = terminalText(path)
	ui.detailsMu.Unlock()
}

func (ui *transferUI) setBaseline(bytes, chunks int64) {
	if ui == nil {
		return
	}
	ui.detailsMu.Lock()
	ui.priorWrites += ui.transferred.Swap(0)
	ui.baselineBytes = bytes
	ui.bodySentBytes.Store(bytes)
	ui.completedChunks.Store(chunks)
	ui.detailsMu.Unlock()
	if bytes > 0 {
		ui.reportResume()
	}
}

func (ui *transferUI) verifiedRange(size int64) {
	if ui == nil {
		return
	}
	ui.detailsMu.Lock()
	ui.baselineBytes += size
	ui.completedChunks.Add(1)
	ui.detailsMu.Unlock()
}

func (ui *transferUI) reportResume() {
	if ui == nil || !ui.enabled {
		return
	}
	ui.detailsMu.RLock()
	verified := ui.baselineBytes
	ui.detailsMu.RUnlock()
	if verified > 0 {
		ui.emitInfo("resume", formatByteSize(verified)+" already verified")
	}
}

func (ui *transferUI) addBodyRead(bytes int64) {
	if ui != nil && bytes > 0 {
		ui.bodyReadBytes.Add(bytes)
		ui.bodySentBytes.Add(bytes)
	}
}

func (ui *transferUI) recordBodyRead(chunkIndex, attemptBytes, contentLength, bytes int64) {
	if ui == nil || bytes <= 0 {
		return
	}
	if chunkIndex < 0 || contentLength <= 0 {
		ui.bodyReadBytes.Add(bytes)
		ui.bodySentBytes.Add(bytes)
		return
	}
	ui.recordBodyReadProgress(ui.bodyProgressTracker(chunkIndex), attemptBytes, contentLength, bytes)
}

func (ui *transferUI) bodyProgressTracker(chunkIndex int64) *atomic.Int64 {
	if ui == nil || chunkIndex < 0 {
		return nil
	}
	candidate := &atomic.Int64{}
	value, _ := ui.bodyProgress.LoadOrStore(chunkIndex, candidate)
	tracker, _ := value.(*atomic.Int64)
	return tracker
}

func (ui *transferUI) recordBodyReadProgress(tracker *atomic.Int64, attemptBytes, contentLength, bytes int64) {
	if ui == nil || bytes <= 0 {
		return
	}
	ui.bodyReadBytes.Add(bytes)
	if tracker == nil || contentLength <= 0 {
		ui.bodySentBytes.Add(bytes)
		return
	}
	if attemptBytes < 0 {
		attemptBytes = 0
	}
	if attemptBytes > contentLength {
		attemptBytes = contentLength
	}
	for {
		previous := tracker.Load()
		if attemptBytes <= previous {
			return
		}
		if tracker.CompareAndSwap(previous, attemptBytes) {
			ui.bodySentBytes.Add(attemptBytes - previous)
			return
		}
	}
}

func (ui *transferUI) bodyRequestWritten(bytes int64) {
	if ui == nil {
		return
	}
	if bytes > 0 {
		ui.bodyWritten.Add(bytes)
	}
	ui.bodyRequests.Add(1)
}

func (ui *transferUI) addTransferred(bytes int64) {
	if ui == nil || bytes == 0 {
		return
	}
	for {
		current := ui.transferred.Load()
		next := current + bytes
		if next < 0 {
			next = 0
		}
		if ui.transferred.CompareAndSwap(current, next) {
			return
		}
	}
}

func (ui *transferUI) addRead(bytes int64) {
	if ui != nil && bytes > 0 {
		ui.readBytes.Add(bytes)
	}
}

func (ui *transferUI) markInputClosed() {
	if ui != nil {
		ui.inputClosed.Store(true)
	}
}

func (ui *transferUI) chunkStarted() {
	if ui != nil {
		ui.inFlight.Add(1)
	}
}

func (ui *transferUI) chunkFinished(success bool) {
	if ui == nil {
		return
	}
	ui.inFlight.Add(-1)
	if success {
		ui.completedChunks.Add(1)
	}
}

func (ui *transferUI) retried() {
	if ui != nil {
		ui.retries.Add(1)
	}
}

// A retry count is historical. A timer belongs to a single worker and must
// stop affecting the display immediately when it fires or is canceled.
func (ui *transferUI) waitForRetry(ctx context.Context, delay time.Duration) error {
	if ui != nil && delay > 0 {
		ui.retryWaiters.Add(1)
		defer ui.retryWaiters.Add(-1)
	}
	return sleepContext(ctx, delay)
}

func (s transferProgressSnapshot) waitingForRetry() bool {
	a := s.activity
	return s.retryWaiters > 0 && a.requests+a.sending+a.confirming+a.reading+a.writing == 0
}

func (ui *transferUI) recordRequestDuration(duration time.Duration) {
	if ui == nil || duration <= 0 {
		return
	}
	ui.requestNanos.Add(duration.Nanoseconds())
	ui.requestCount.Add(1)
}

func (ui *transferUI) emitInfo(label, detail string) {
	now := time.Now()
	if ui.plain {
		ui.writePlainLine(now, "info",
			"label="+plainQuote(label),
			"detail="+plainQuote(detail),
		)
		return
	}
	ui.outputMu.Lock()
	defer ui.outputMu.Unlock()
	if !ui.lines {
		ui.clearDynamicLocked()
	} else {
		ui.lastRenderedLine = ""
	}
	ui.writeStyledLineLocked(now, ui.dim(label)+"  "+terminalText(detail))
}

func (ui *transferUI) formatTransferSummary(width int) string {
	if ui == nil {
		return ""
	}
	ui.detailsMu.RLock()
	name := strings.TrimSpace(ui.name)
	destination := ui.destination
	plan := strings.TrimSpace(ui.planDetail)
	ui.detailsMu.RUnlock()
	if name == "" {
		name = "unnamed"
	}

	sep := ui.separator()
	heading := ui.accent("idoud")
	if ui.kind != "" {
		heading += ui.dim(sep + ui.kind)
	}
	source := ui.source
	name = terminalText(name)
	prefixWidth := visibleTerminalWidth(heading) + 3
	if destination != "" {
		// Drop the source and then the prefix before cutting the actual path.
		remaining := width - visibleTerminalWidth(destination) - prefixWidth
		if remaining < 0 {
			return ui.trimVisible(destination, width)
		}
		arrow := " → "
		if !ui.unicode {
			arrow = " -> "
		}
		if (source == "stdout" || filepath.Base(destination) != name) && visibleTerminalWidth(name)+visibleTerminalWidth(arrow) <= remaining {
			name += arrow + destination
		} else {
			name = destination
		}
	} else if width < prefixWidth+7 {
		return ui.trimVisible(name, width)
	}
	if (source == "stdin" || source == "archive") && !strings.HasPrefix(name, source+".") {
		name = source + " " + name
	}
	heading += sep + name
	if total := ui.total.Load(); total >= 0 {
		heading = ui.fitProgressFields(width, heading, formatByteSize(total))
	}
	if plan != "" {
		heading = ui.fitProgressFields(width, heading, strings.Split(terminalText(plan), sep)...)
	}
	return ui.trimVisible(heading, width)
}

func (ui *transferUI) formatTransferSummaryStatus(status string, width int) string {
	available := width - visibleTerminalWidth(status) - 3
	if available < 20 {
		return "  " + status
	}
	return ui.formatTransferSummary(available) + ui.dim(ui.separator()) + status
}

func (ui *transferUI) finalizeSummary(now time.Time) {
	if ui == nil || !ui.enabled || ui.plain {
		return
	}
	ui.detailsMu.Lock()
	if ui.summaryFinalized {
		ui.detailsMu.Unlock()
		return
	}
	ui.summaryFinalized = true
	destination := ui.destination
	ui.detailsMu.Unlock()

	width := ui.currentWidth()
	if width < 5 {
		return
	}
	line := ui.formatTransferSummary(width)
	ui.outputMu.Lock()
	defer ui.outputMu.Unlock()
	if ui.lines {
		if line != ui.lastRenderedLine {
			ui.writeStyledLineLocked(now, line)
		}
		ui.lastRenderedLine = ""
		return
	}
	ui.clearDynamicLocked()
	// Use the width that produced the permanent heading, not the terminal
	// width at the end of a potentially long transfer.
	_, err := fmt.Fprintln(ui.writer, line)
	ui.destinationShown = err == nil && ui.terminal && destination != "" && visibleTerminalWidth(destination) <= width
}

func (ui *transferUI) snapshot(now time.Time, tick int) transferProgressSnapshot {
	requestCount := ui.requestCount.Load()
	confirmationLatency := time.Duration(0)
	if requestCount > 0 {
		confirmationLatency = time.Duration(ui.requestNanos.Load() / requestCount)
	}
	ui.detailsMu.RLock()
	started := ui.transferStart
	if started.IsZero() {
		started = ui.started
	}
	snapshot := transferProgressSnapshot{
		kind:                ui.kind,
		source:              ui.source,
		directInput:         ui.directInput,
		phase:               ui.phase,
		phaseSince:          ui.phaseSince,
		phaseBase:           ui.phaseBase,
		total:               ui.total.Load(),
		transferred:         ui.baselineBytes + ui.transferred.Load(),
		baselineBytes:       ui.baselineBytes,
		priorWrites:         ui.priorWrites,
		readBytes:           ui.readBytes.Load(),
		bodyReadBytes:       ui.bodyReadBytes.Load(),
		bodySentBytes:       ui.bodySentBytes.Load(),
		bodyWritten:         ui.bodyWritten.Load(),
		bodyRequests:        ui.bodyRequests.Load(),
		totalChunks:         ui.totalChunks.Load(),
		completedChunks:     ui.completedChunks.Load(),
		inFlight:            ui.inFlight.Load(),
		retries:             ui.retries.Load(),
		retryWaiters:        ui.retryWaiters.Load(),
		inputClosed:         ui.inputClosed.Load(),
		confirmationLatency: confirmationLatency,
		phaseElapsed:        max(0, now.Sub(ui.phaseSince)),
		elapsed:             max(0, now.Sub(started)),
		tick:                tick,
	}
	ui.detailsMu.RUnlock()
	if d := ui.archiveDiagnostics; d != nil {
		snapshot.archiveReadBytes = d.readBytes.Load()
		snapshot.archiveEntries = d.entries.Load()
	}
	if snapshot.source == "stdin" && ui.directInput {
		// Redirected regular files use ReaderAt rather than the stream loop.
		snapshot.readBytes = max(snapshot.readBytes, snapshot.bodySentBytes-snapshot.baselineBytes)
	}
	if snapshot.phase != transferPhaseTransferring {
		ui.bottleneckState = bottleneckHysteresis{}
		return snapshot
	}
	snapshot.activity = ui.activity(now)
	if snapshot.waitingForRetry() || snapshot.total >= 0 && snapshot.transferred >= snapshot.total {
		ui.bottleneckState = bottleneckHysteresis{}
		return snapshot
	}
	var resources transferResourceSample
	if snapshot.blockingStage() == "" {
		resources = ui.resources.sample(now)
	} else {
		// The next CPU sample must not average in time blocked on I/O.
		ui.resources.lastAt = time.Time{}
	}
	next := diagnoseTransferBottleneck(snapshot, resources)
	if current := ui.bottleneckState.current.name; current != "" && !snapshot.stageActive(current) {
		ui.bottleneckState = bottleneckHysteresis{}
	}
	stable := ui.bottleneckState.update(now, next)
	snapshot.bottleneck = stable.name
	snapshot.bottleneckConfidence = stable.confidence
	snapshot.bottleneckEvidence = stable.evidence
	return snapshot
}

func plainQuote(value string) string {
	return strconv.Quote(strings.TrimSpace(value))
}

func (ui *transferUI) writePlainLine(now time.Time, event string, fields ...string) {
	if ui == nil || !ui.enabled || !ui.plain {
		return
	}
	var line strings.Builder
	fmt.Fprintf(&line, "%s idoud transfer=%s event=%s", now.Format(time.RFC3339Nano), ui.kind, event)
	for _, field := range fields {
		if strings.TrimSpace(field) != "" {
			line.WriteByte(' ')
			line.WriteString(field)
		}
	}
	ui.outputMu.Lock()
	defer ui.outputMu.Unlock()
	fmt.Fprintln(ui.writer, line.String())
}

func (ui *transferUI) progressSemantics() string {
	if ui.kind != "download" {
		return "provider_confirmed"
	}
	if ui.source == "stdout" {
		return "stdout_written"
	}
	return "disk_written"
}

func (ui *transferUI) writePlainStart(now time.Time) {
	source := strings.TrimSpace(ui.source)
	if source == "" {
		source = "file"
	}
	semantics := ui.progressSemantics()
	ui.writePlainLine(now, "start",
		"source="+plainQuote(source),
		"name="+plainQuote(ui.currentName()),
		"progress_semantics="+semantics,
		fmt.Sprintf("total_bytes=%d", ui.total.Load()),
	)
}

func transferPhaseName(phase transferPhase) string {
	switch phase {
	case transferPhasePlanning:
		return "planning"
	case transferPhaseConnecting:
		return "connecting"
	case transferPhaseVerifying:
		return "verifying"
	case transferPhaseTransferring:
		return "transferring"
	case transferPhaseFinalizing:
		return "finalizing"
	case transferPhaseSaving:
		return "saving"
	default:
		return "unknown"
	}
}

func finiteRateInt(rate float64) int64 {
	if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) || rate >= float64(math.MaxInt64) {
		return 0
	}
	return int64(math.Round(rate))
}

func confirmedAverageRate(snapshot transferProgressSnapshot) float64 {
	moved := snapshot.priorWrites + snapshot.transferred - snapshot.baselineBytes
	if moved <= 0 || snapshot.elapsed <= 0 {
		return 0
	}
	return float64(moved) / snapshot.elapsed.Seconds()
}

func bodyAverageRate(snapshot transferProgressSnapshot) float64 {
	if snapshot.bodyReadBytes <= 0 || snapshot.elapsed <= 0 {
		return 0
	}
	return float64(snapshot.bodyReadBytes) / snapshot.elapsed.Seconds()
}

func plainProgressState(snapshot transferProgressSnapshot) string {
	if snapshot.waitingForRetry() {
		return "retrying"
	}
	switch snapshot.phase {
	case transferPhasePlanning:
		return "preparing_plan"
	case transferPhaseConnecting:
		return "connecting_routes"
	case transferPhaseVerifying:
		return "verifying_download"
	case transferPhaseFinalizing:
		return "committing_provider_data"
	case transferPhaseSaving:
		return "saving_file"
	}
	if snapshot.kind == "download" {
		if snapshot.source == "stdout" && snapshot.activity.writing > 0 {
			return "writing_stdout"
		}
		if snapshot.activity.writing > 0 && (snapshot.stalled || snapshot.rate <= 0) {
			return "writing_file"
		}
		if snapshot.activity.reading > 0 && (snapshot.stalled || snapshot.rate <= 0) {
			return "awaiting_download_data"
		}
		if snapshot.rate > 0 || snapshot.inFlight > 0 {
			return "downloading"
		}
		return "waiting"
	}
	if snapshot.activity.sending > 0 {
		return "writing_request_bodies"
	}
	if snapshot.activity.confirming > 0 {
		return "awaiting_provider_storage"
	}
	if snapshot.activity.requests > 0 {
		return "connecting_routes"
	}
	if snapshot.activity.reading > 0 && !snapshot.inputClosed {
		if snapshot.source == "archive" {
			switch snapshot.activity.archiveStage {
			case archiveScanning:
				return "scanning_archive"
			case archiveReading:
				return "reading_archive_files"
			default:
				return "packing_archive"
			}
		}
		return "reading_input"
	}
	if snapshot.inputClosed && snapshot.inFlight > 0 {
		return "awaiting_confirmation"
	}
	if snapshot.rate > 0 {
		return "confirming"
	}
	if snapshot.inFlight > 0 {
		return "warming_up"
	}
	return "waiting"
}

func (ui *transferUI) writePlainSnapshot(now time.Time, snapshot transferProgressSnapshot, state string) {
	semantics := ui.progressSemantics()
	fields := []string{
		"phase=" + transferPhaseName(snapshot.phase),
		"state=" + state,
		"progress_semantics=" + semantics,
		fmt.Sprintf("phase_elapsed_ms=%d", snapshot.phaseElapsed.Milliseconds()),
		fmt.Sprintf("elapsed_ms=%d", snapshot.elapsed.Milliseconds()),
		fmt.Sprintf("completed_bytes=%d", snapshot.transferred),
		fmt.Sprintf("baseline_bytes=%d", snapshot.baselineBytes),
		fmt.Sprintf("completed_rate_bps=%d", finiteRateInt(snapshot.rate)),
		fmt.Sprintf("completed_average_bps=%d", finiteRateInt(confirmedAverageRate(snapshot))),
		fmt.Sprintf("active_requests=%d", snapshot.activity.requests),
		fmt.Sprintf("retries=%d", snapshot.retries),
	}
	if state != "stopped" && snapshot.bottleneck != "" {
		fields = append(fields, "bottleneck="+plainQuote(snapshot.bottleneck))
		if snapshot.bottleneckConfidence != "" {
			fields = append(fields, "bottleneck_confidence="+plainQuote(snapshot.bottleneckConfidence))
		}
		if snapshot.bottleneckEvidence != "" {
			fields = append(fields, "bottleneck_evidence="+plainQuote(snapshot.bottleneckEvidence))
		}
	}
	if snapshot.total >= 0 {
		percent := float64(100)
		if snapshot.total > 0 {
			percent = float64(snapshot.transferred) / float64(snapshot.total) * 100
		}
		if percent < 0 {
			percent = 0
		}
		if snapshot.transferred < snapshot.total {
			percent = min(percent, 99.99)
		} else {
			percent = 100
		}
		fields = append(fields,
			fmt.Sprintf("total_bytes=%d", snapshot.total),
			fmt.Sprintf("percent=%.2f", percent),
		)
	}
	if snapshot.totalChunks >= 0 {
		fields = append(fields,
			fmt.Sprintf("completed_parts=%d", snapshot.completedChunks),
			fmt.Sprintf("total_parts=%d", snapshot.totalChunks),
		)
	}
	if snapshot.readBytes > 0 || snapshot.source == "stdin" || snapshot.source == "archive" {
		field := "input_bytes"
		if snapshot.source == "archive" {
			field = "packed_bytes"
			fields = append(fields, fmt.Sprintf("archive_read_bytes=%d", snapshot.archiveReadBytes),
				fmt.Sprintf("archive_entries=%d", snapshot.archiveEntries))
		}
		fields = append(fields, fmt.Sprintf("%s=%d", field, snapshot.readBytes))
	}
	if ui.kind == "upload" {
		fields = append(fields,
			fmt.Sprintf("body_read_bytes=%d", snapshot.bodyReadBytes),
			fmt.Sprintf("body_sent_bytes=%d", snapshot.bodySentBytes),
			fmt.Sprintf("body_send_rate_bps=%d", finiteRateInt(snapshot.sendRate)),
			fmt.Sprintf("body_written_bytes=%d", snapshot.bodyWritten),
			fmt.Sprintf("body_requests_written=%d", snapshot.bodyRequests),
			fmt.Sprintf("body_average_bps=%d", finiteRateInt(bodyAverageRate(snapshot))),
			fmt.Sprintf("confirmation_average_ms=%d", snapshot.confirmationLatency.Milliseconds()),
		)
	}
	etaMillis := int64(-1)
	if state != "stopped" {
		if eta := progressETA(snapshot); eta > 0 {
			etaMillis = eta.Milliseconds()
		}
	}
	fields = append(fields, fmt.Sprintf("eta_ms=%d", etaMillis))
	ui.writePlainLine(now, "progress", fields...)
}

func (ui *transferUI) formatProgress(s transferProgressSnapshot) string {
	width := ui.currentWidth()
	if s.phase == transferPhaseTransferring {
		return ui.formatTransfer(s, width)
	}
	if width <= 5 {
		return ui.spinner(s.tick)
	}
	var label, short string
	switch s.phase {
	case transferPhasePlanning:
		label, short = "preparing plan", "plan"
	case transferPhaseConnecting:
		label, short = "connecting routes", "connect"
	case transferPhaseVerifying:
		label, short = "verifying download", "verify"
	case transferPhaseFinalizing:
		label, short = "committing provider data", "finalizing"
	case transferPhaseSaving:
		label, short = "syncing completed file", "saving"
	}
	if s.waitingForRetry() {
		label, short = "waiting to retry", "retry"
	}
	if width < 40 {
		label = short
	}
	if width < len(label)+2 {
		return ui.spinner(s.tick)
	}
	status := ui.spinner(s.tick) + " " + ui.accentLight(label)
	if width < 24 {
		return status
	}
	elapsed := ui.dim(formatProgressElapsed(s.phaseElapsed))
	if s.phase == transferPhaseVerifying || s.phase == transferPhaseFinalizing || s.phase == transferPhaseSaving {
		return ui.fitProgressFields(width, "  "+status, ui.dim(formatByteSize(s.transferred)), elapsed)
	}
	retry := ""
	if s.retries > 0 {
		retry = ui.link(fmt.Sprintf("retry %d", s.retries))
	}
	return ui.formatTransferSummaryStatus(ui.fitProgressFields(width-2, status, retry, elapsed), width)
}

var asciiPlan = strings.NewReplacer(" · ", " | ", " × ", " x ")

func (ui *transferUI) separator() string {
	if ui.unicode || ui.plain {
		return " · "
	}
	return " | "
}

func (ui *transferUI) fitProgressFields(width int, line string, fields ...string) string {
	left := width - visibleTerminalWidth(line)
	for _, field := range fields {
		if field == "" {
			continue
		}
		n := visibleTerminalWidth(field) + 3
		if n > left {
			continue
		}
		line += ui.separator() + field
		left -= n
	}
	return line
}

func transferRateText(s transferProgressSnapshot, sent int64) string {
	if s.waitingForRetry() {
		return "waiting to retry"
	}
	if s.kind == "download" {
		if s.source == "stdout" && s.activity.writing > 0 {
			return "writing stdout"
		}
		if s.stalled || s.rate <= 0 {
			if s.activity.writing > 0 {
				return "writing file"
			}
			if s.stalled || s.activity.reading > 0 {
				return "waiting for data"
			}
		}
	} else {
		if s.activity.sending > 0 {
			if s.sendRate > 0 && (s.total < 0 || sent < s.total) {
				return "sending " + formatRateFromPerSecond(s.sendRate)
			}
			return "sending request bodies"
		}
		if s.activity.confirming > 0 {
			return "awaiting storage"
		}
		if s.activity.requests > 0 {
			return "connecting"
		}
		if s.inputClosed && s.inFlight > 0 {
			return "awaiting confirmation"
		}
		if sent > s.transferred && s.sendRate > 0 {
			return "sending " + formatRateFromPerSecond(s.sendRate)
		}
		if s.activity.reading > 0 && s.source != "file" && !s.inputClosed {
			if s.source == "archive" {
				switch s.activity.archiveStage {
				case archiveScanning:
					return "scanning archive"
				case archiveReading:
					return "reading files"
				}
				if s.readRate > 0 {
					return "packing " + formatRateFromPerSecond(s.readRate)
				}
				return "packing archive"
			}
			if s.readRate > 0 {
				return "input " + formatRateFromPerSecond(s.readRate)
			}
			return "waiting for input"
		}
	}
	if s.total >= 0 && s.transferred >= s.total && s.rate <= 0 {
		return ""
	}
	if s.rate > 0 && !s.stalled {
		return formatRateFromPerSecond(s.rate)
	}
	if s.stalled {
		return "waiting"
	}
	if s.inputClosed {
		return "input complete"
	}
	return "warming up"
}

// Budget whole fields before drawing a bar. A large byte count, a new retry
// or a long wait label must not push the diagnosis off the right edge.
func (ui *transferUI) formatTransfer(s transferProgressSnapshot, width int) string {
	known := s.total >= 0
	stored := max(0, s.transferred)
	sent := stored
	if s.kind == "upload" {
		sent = max(sent, s.bodySentBytes)
	}
	if known {
		sent = min(sent, s.total)
		stored = min(stored, s.total)
	}
	showSent := sent > stored
	ratio := 1.0
	if s.total > 0 {
		ratio = float64(sent) / float64(s.total)
	}
	var primary, amount, confirmed, input string
	if known {
		percent := ratio * 100
		if sent < s.total {
			percent = min(99.9, percent)
		}
		primary = fmt.Sprintf("%.1f%%", percent)
		if showSent {
			primary = "sent " + primary
		}
		if len(primary) > width {
			// Never show unlabelled sent progress as confirmed on tiny screens.
			short := fmt.Sprintf("%d%%", min(99, int(100*float64(stored)/float64(max(1, s.total)))))
			if stored == s.total {
				short = "100%"
			}
			if len(short) > width {
				return ui.spinner(s.tick)
			}
			return ui.accentLight(short)
		}
		amount = "  " + formatByteSize(sent) + "/" + formatByteSize(s.total)
	} else {
		primary = "stored " + formatByteSize(stored)
		if showSent {
			primary = "sent " + formatByteSize(sent)
		}
		label := "read"
		if s.source == "archive" {
			label = "packed"
		}
		input = label + " " + formatByteSize(s.readBytes)
		if sent == 0 && !s.inputClosed && (width < 44 || s.source == "archive") {
			primary, input = input, ""
		}
		if len(primary) > width {
			if s.bottleneck != "" && len(s.bottleneck) <= width {
				return ui.accent(s.bottleneck)
			}
			label, _, _ := strings.Cut(primary, " ")
			if len(label)+2 <= width {
				return ui.spinner(s.tick) + " " + label
			}
			return ui.spinner(s.tick)
		}
	}
	if showSent {
		confirmed = "stored " + formatByteSize(stored)
	}
	left := width - len(primary)
	take := func(field string) string {
		if field == "" {
			return ""
		}
		n := visibleTerminalWidth(field)
		if n > left {
			return ""
		}
		left -= n
		return field
	}
	separator := ui.separator()
	sep := ui.dim(separator)
	var focus, evidence, rate, eta, retries, parts, active, stream string
	if s.bottleneck != "" {
		focus = take(ui.dim(separator+"focus ") + ui.accent(s.bottleneck))
		if focus == "" {
			focus = take(" " + ui.accent(s.bottleneck))
		}
	}
	if confirmed != "" {
		confirmed = take(sep + confirmed)
	}
	text := transferRateText(s, sent)
	if text != "" {
		rate = take(sep + ui.accent(text))
	}
	if rate == "" && strings.HasPrefix(text, "sending ") && s.sendRate > 0 {
		rate = take(sep + ui.accent(formatRateFromPerSecond(s.sendRate)))
	}
	if known {
		amount = take(amount)
		if remaining := progressETA(s); remaining > 0 {
			eta = take(sep + ui.link("eta ~"+formatProgressETA(remaining)))
		}
	} else if input != "" {
		input = take(sep + input)
	}
	if s.archiveReadBytes > 0 {
		input += take(sep + "read " + formatByteSize(s.archiveReadBytes))
	}
	if s.retries > 0 {
		retries = take(ui.link(fmt.Sprintf("%s%d %s", separator, s.retries, pluralizeProgress(int(s.retries), "retry", "retries"))))
	}
	if focus != "" && s.bottleneckEvidence != "" {
		evidence = take(" " + ui.accent(s.bottleneckEvidence))
	}
	if !known {
		if s.archiveEntries > 0 {
			parts = take(ui.dim(fmt.Sprintf("%s%d %s", separator, s.archiveEntries, pluralizeProgress(int(s.archiveEntries), "entry", "entries"))))
		}
		stream = take(ui.accentLight("streaming") + "  ")
	}
	if known && s.totalChunks > 0 {
		parts = take(ui.dim(fmt.Sprintf("%s%d/%d %s", separator, s.completedChunks, s.totalChunks, pluralizeProgress(int(s.totalChunks), "part", "parts"))))
		if s.inFlight > 0 && !s.waitingForRetry() {
			active = take(ui.dim(fmt.Sprintf("%s%d active", separator, s.inFlight)))
		}
	}
	prefix := take("  " + ui.progressMark() + " ")
	if left >= 11 {
		cells := min((left-3)/4*4, 24)
		if known {
			prefix += ui.accent(ui.progressBar(ratio, cells)) + " "
		} else {
			prefix += ui.accent(ui.activityBar(s.tick, min(cells, 16))) + " "
		}
	}
	return prefix + stream + ui.accentLight(primary) + amount + confirmed + input + rate + eta + focus + evidence + retries + parts + active
}

func progressETA(snapshot transferProgressSnapshot) time.Duration {
	if snapshot.phase != transferPhaseTransferring || snapshot.waitingForRetry() || snapshot.total <= 0 || snapshot.transferred >= snapshot.total {
		return 0
	}
	// TCP ramp-up and the first provider confirmation are not representative
	// enough for a useful ETA. Learn for three seconds, unless a very fast
	// transfer has already moved a substantial sample.
	if snapshot.phaseElapsed < 3*time.Second && snapshot.transferred-snapshot.baselineBytes < 64*1024*1024 {
		return 0
	}
	remaining := float64(snapshot.total - snapshot.transferred)
	eta := time.Duration(0)
	confirmedRateReady := snapshot.totalChunks <= 2 || snapshot.completedChunks >= 2
	if confirmedRateReady && snapshot.rate > 0 && !snapshot.stalled {
		eta = time.Duration(remaining / snapshot.rate * float64(time.Second))
	}
	if snapshot.kind == "upload" && snapshot.sendRate > 0 {
		sent := snapshot.bodySentBytes
		if sent < snapshot.transferred {
			sent = snapshot.transferred
		}
		if sent < snapshot.total {
			sendRemaining := float64(snapshot.total - sent)
			sendETA := time.Duration(sendRemaining / snapshot.sendRate * float64(time.Second))
			if sendETA > eta {
				eta = sendETA
			}
		}
	}
	if !snapshot.inputClosed && snapshot.source != "file" && snapshot.readRate > 0 && snapshot.readBytes < snapshot.total {
		inputRemaining := float64(snapshot.total - snapshot.readBytes)
		inputETA := time.Duration(inputRemaining / snapshot.readRate * float64(time.Second))
		if inputETA > eta {
			eta = inputETA
		}
	}
	if eta > 0 && snapshot.confirmationLatency > 0 && snapshot.inFlight > 0 {
		latencyFloor := snapshot.confirmationLatency / 2
		if latencyFloor > eta {
			eta = latencyFloor
		}
	}
	if eta < time.Second && eta > 0 {
		return time.Second
	}
	return eta
}

func (ui *transferUI) finishLine(success bool, snapshot transferProgressSnapshot, now time.Time) {
	ui.finalizeSummary(now)
	averageRate := confirmedAverageRate(snapshot)
	if ui.plain {
		result := "failure"
		if success {
			result = "success"
		}
		semantics := ui.progressSemantics()
		fields := []string{
			"result=" + result,
			"progress_semantics=" + semantics,
			fmt.Sprintf("completed_bytes=%d", snapshot.transferred),
			fmt.Sprintf("elapsed_ms=%d", snapshot.elapsed.Milliseconds()),
			fmt.Sprintf("average_bps=%d", finiteRateInt(averageRate)),
			fmt.Sprintf("retries=%d", snapshot.retries),
		}
		if ui.kind == "upload" {
			fields = append(fields,
				fmt.Sprintf("body_read_bytes=%d", snapshot.bodyReadBytes),
				fmt.Sprintf("body_sent_bytes=%d", snapshot.bodySentBytes),
				fmt.Sprintf("body_written_bytes=%d", snapshot.bodyWritten),
			)
		}
		ui.writePlainLine(now, "complete", fields...)
		return
	}
	ui.outputMu.Lock()
	defer ui.outputMu.Unlock()
	ui.finishTabProgressLocked(snapshot, success)
	if !ui.lines {
		ui.clearDynamicLocked()
	}
	transferred := snapshot.transferred
	elapsed := snapshot.elapsed
	if success {
		verb := "stored"
		if ui.kind == "download" {
			verb = "saved"
			if ui.source == "stdout" {
				verb = "written"
			}
		}
		width := ui.currentWidth()
		line := ui.success(ui.successMark())
		if width == 1 && !ui.unicode {
			line = ui.success("+")
		} else if width >= 12 {
			line = ui.success(ui.successMark() + " complete")
		}
		if width >= 14 {
			line = "  " + line
		}
		avg := ""
		if averageRate > 0 {
			avg = ui.accent(formatRateFromPerSecond(averageRate) + " avg")
		}
		ui.writeStyledLineLocked(now, ui.fitProgressFields(width, line, formatByteSize(transferred)+" "+verb, ui.dim(formatProgressElapsed(elapsed)), avg))
	} else {
		width := ui.currentWidth()
		label := " confirmed"
		if ui.kind == "download" {
			label = " written"
		}
		line := ui.failure(ui.failureMark())
		if width >= 20 {
			line = "  " + ui.failure(ui.failureMark()+" transfer stopped")
		} else if width >= 9 {
			line = ui.failure(ui.failureMark() + " stopped")
		}
		ui.writeStyledLineLocked(now, ui.fitProgressFields(width, line, ui.dim(formatByteSize(transferred)+label)))
	}
	ui.clearTabProgressLocked()
}

func (ui *transferUI) renderDynamic(now time.Time, line string) {
	ui.outputMu.Lock()
	defer ui.outputMu.Unlock()
	if ui.lines {
		if line == ui.lastRenderedLine && !ui.lastRenderedAt.IsZero() && now.Sub(ui.lastRenderedAt) < time.Second {
			return
		}
		ui.writeStyledLineLocked(now, line)
		ui.lastRenderedLine = line
		ui.lastRenderedAt = now
		return
	}
	width := ui.currentWidth()
	line = ui.trimVisible(line, width)
	visible := visibleTerminalWidth(line)
	padding := max(0, min(width, ui.lastLineWidth)-visible)
	fmt.Fprintf(ui.writer, "\r%s%s", line, strings.Repeat(" ", padding))
	ui.lastLineWidth = visible
}

const progressTimestamp = "2006-01-02T15:04:05.000Z07:00"

func (ui *transferUI) writeStyledLineLocked(now time.Time, line string) {
	width, layout := ui.lineLayout(now)
	line = ui.trimVisible(line, width)
	if layout != "" {
		fmt.Fprintf(ui.writer, "%s %s\n", now.Format(layout), line)
		return
	}
	fmt.Fprintln(ui.writer, line)
}

func (ui *transferUI) clearDynamicLocked() {
	if ui.lastLineWidth <= 0 {
		return
	}
	fmt.Fprintf(ui.writer, "\r%s\r", strings.Repeat(" ", min(ui.lastLineWidth, ui.currentWidth())))
	ui.lastLineWidth = 0
}

func (ui *transferUI) currentName() string {
	ui.detailsMu.RLock()
	defer ui.detailsMu.RUnlock()
	if ui.name == "" {
		return "unnamed"
	}
	return ui.name
}

func (ui *transferUI) currentWidth() int {
	width, _ := ui.lineLayout(time.Now())
	return width
}

// Keep full timestamps in redirected logs. On a TTY, reserve space for the
// status itself rather than wrapping a timestamp onto a second line.
func (ui *transferUI) lineLayout(now time.Time) (int, string) {
	width := max(1, ui.width())
	if !ui.lines {
		return width, ""
	}
	if !ui.terminal {
		return width, progressTimestamp
	}
	n := len(progressTimestamp)
	if _, offset := now.Zone(); offset == 0 {
		n -= len("07:00") // UTC uses Z instead of a numeric offset.
	}
	if width >= n+1+24 {
		return width - n - 1, progressTimestamp
	}
	if width >= len(time.TimeOnly)+1+12 {
		return width - len(time.TimeOnly) - 1, time.TimeOnly
	}
	return width, ""
}

var terminalCells = displaywidth.Options{ControlSequences: true}

func visibleTerminalWidth(value string) int {
	return terminalCells.String(value)
}

// Paths and server-supplied names are data, not terminal instructions.
func terminalText(value string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) || r == '\u2028' || r == '\u2029' {
			return '?'
		}
		return r
	}, value)
}

func (ui *transferUI) trimVisible(value string, width int) string {
	if width <= 0 {
		return ""
	}
	if len(value) <= width {
		return value
	}
	tail := "..."
	if width <= len(tail) {
		tail = ""
	}
	return terminalCells.TruncateString(value, width, tail)
}

func (ui *transferUI) progressBar(ratio float64, width int) string {
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}
	filledFloat := ratio * float64(width)
	filled := int(math.Floor(filledFloat))
	partial := filled < width && filledFloat-float64(filled) >= 0.15
	fullChar, partialChar, emptyChar := "=", ">", "-"
	if ui.unicode {
		fullChar, partialChar, emptyChar = "━", "╺", "─"
	}
	var out strings.Builder
	out.WriteByte('[')
	out.WriteString(strings.Repeat(fullChar, filled))
	if partial {
		out.WriteString(partialChar)
		filled++
	}
	if filled < width {
		out.WriteString(strings.Repeat(emptyChar, width-filled))
	}
	out.WriteByte(']')
	return out.String()
}

func (ui *transferUI) activityBar(tick, width int) string {
	fullChar, headChar, emptyChar := "=", ">", "-"
	if ui.unicode {
		fullChar, headChar, emptyChar = "━", "╺", "─"
	}
	pulse := 4
	if pulse+1 > width {
		pulse = width - 1
	}
	position := 0
	travel := width - pulse - 1
	if travel > 0 {
		position = tick % (travel + 1)
	}
	return "[" + strings.Repeat(emptyChar, position) + strings.Repeat(fullChar, pulse) + headChar + strings.Repeat(emptyChar, width-position-pulse-1) + "]"
}

func (ui *transferUI) spinner(tick int) string {
	frames := []string{"o", "O", "o", "."}
	if ui.unicode {
		frames = []string{"◐", "◓", "◑", "◒"}
	}
	return ui.accent(frames[tick%len(frames)])
}

func (ui *transferUI) progressMark() string {
	if ui.unicode {
		return ui.accent("◆")
	}
	return ui.accent(">")
}

func (ui *transferUI) successMark() string {
	if ui.unicode {
		return "✓"
	}
	return "ok"
}

func (ui *transferUI) failureMark() string {
	if ui.unicode {
		return "×"
	}
	return "x"
}

func (ui *transferUI) accent(value string) string {
	if !ui.color {
		return value
	}
	return "\x1b[38;2;120;182;173m" + value + ansiReset
}

func (ui *transferUI) accentLight(value string) string {
	if !ui.color {
		return value
	}
	return "\x1b[38;2;135;201;229m" + value + ansiReset
}

func (ui *transferUI) link(value string) string {
	if !ui.color {
		return value
	}
	return "\x1b[38;2;226;174;162m" + value + ansiReset
}

func (ui *transferUI) dim(value string) string {
	if !ui.color {
		return value
	}
	return ansiDimWhite + value + ansiReset
}

func (ui *transferUI) success(value string) string {
	if !ui.color {
		return value
	}
	return ansiBoldGreen + value + ansiReset
}

func (ui *transferUI) failure(value string) string {
	if !ui.color {
		return value
	}
	return ansiBoldRed + value + ansiReset
}

const progressStallDelay = 3 * time.Second

func (r *progressRateEstimator) reset(now time.Time, bytes int64) {
	r.base = progressRateSample{at: now, bytes: bytes}
	r.advances = r.advances[:0]
	r.smoothed = 0
	r.lastBytes = bytes
	r.lastAdvance = now
}

func (r *progressRateEstimator) observe(now time.Time, bytes int64) (float64, bool) {
	if r.base.at.IsZero() {
		r.reset(now, bytes)
		return 0, false
	}
	if bytes < r.lastBytes {
		r.reset(now, bytes)
		return 0, false
	}
	if bytes > r.lastBytes {
		if now.Sub(r.lastAdvance) >= progressStallDelay {
			// Use the gap as part of the next measurement. Dropping this
			// advance would hide rates forever on slow, bursty transfers.
			r.reset(r.lastAdvance, r.lastBytes)
		}
		r.lastAdvance = now
		r.lastBytes = bytes
		r.advances = append(r.advances, progressRateSample{at: now, bytes: bytes})
		cutoff := now.Add(-8 * time.Second)
		for len(r.advances) > 2 && r.advances[1].at.Before(cutoff) {
			r.advances = r.advances[1:]
		}
		first := r.base
		if len(r.advances) >= 2 {
			first = r.advances[0]
		}
		elapsed := now.Sub(first.at)
		raw := float64(0)
		if elapsed >= 100*time.Millisecond && bytes >= first.bytes {
			raw = float64(bytes-first.bytes) / elapsed.Seconds()
		}
		if raw > 0 && !math.IsNaN(raw) && !math.IsInf(raw, 0) {
			if r.smoothed <= 0 || len(r.advances) <= 2 {
				r.smoothed = raw
			} else {
				r.smoothed = r.smoothed*0.55 + raw*0.45
			}
		}
	}
	stalled := now.Sub(r.lastAdvance) >= progressStallDelay
	if stalled {
		return 0, true
	}
	return r.smoothed, false
}

func formatProgressETA(eta time.Duration) string {
	if eta <= 0 {
		return "—"
	}
	eta = eta.Round(time.Second)
	if eta < time.Second {
		eta = time.Second
	}
	if eta < time.Minute {
		return eta.String()
	}
	if eta < time.Hour {
		minutes := int(eta / time.Minute)
		seconds := int((eta % time.Minute) / time.Second)
		return fmt.Sprintf("%dm%02ds", minutes, seconds)
	}
	if eta < 100*time.Hour {
		hours := int(eta / time.Hour)
		minutes := int((eta % time.Hour) / time.Minute)
		return fmt.Sprintf("%dh%02dm", hours, minutes)
	}
	return ">99h"
}

func formatProgressElapsed(elapsed time.Duration) string {
	if elapsed < 0 {
		elapsed = 0
	}
	if elapsed < time.Minute {
		return elapsed.Round(100 * time.Millisecond).String()
	}
	return formatProgressETA(elapsed)
}

func uploadProgressSource(src *sourceFile) string {
	switch {
	case src == nil:
		return "file"
	case src.archive != nil:
		return "archive"
	case src.fromStdin:
		return "stdin"
	default:
		return "file"
	}
}

func (u *uploader) startUploadProgress(src *sourceFile) *transferUI {
	if u == nil || src == nil {
		return nil
	}
	total := int64(-1)
	totalChunks := int64(-1)
	if src.knownSize {
		total = src.size
		if u.opts.chunkSize > 0 && src.size > 0 {
			totalChunks = (src.size + u.opts.chunkSize - 1) / u.opts.chunkSize
		} else if src.size == 0 {
			totalChunks = 0
		}
	}
	ui := newTransferUI(terminalTransferUIConfig(
		u.opts,
		"upload",
		uploadProgressSource(src),
		src.uploadName,
		total,
		totalChunks,
	))
	if !ui.enabled {
		return nil
	}
	ui.archiveDiagnostics = src.archiveDiagnostics
	ui.directInput = src.readerAt != nil
	u.ui = ui
	ui.start()
	return ui
}

func (u *uploader) configureUploadProgress(src *sourceFile) {
	if u == nil || u.ui == nil || src == nil {
		return
	}
	total := int64(-1)
	totalChunks := int64(-1)
	if src.knownSize {
		total = src.size
		if src.size > 0 && u.opts.chunkSize > 0 {
			totalChunks = (src.size + u.opts.chunkSize - 1) / u.opts.chunkSize
		} else if src.size == 0 {
			totalChunks = 0
		}
	}
	u.ui.configure(src.uploadName, total, totalChunks)

	activeRoutes := len(src.uploadRouteTargets)
	if activeRoutes == 0 {
		activeRoutes = len(src.uploadURLs)
	}
	if activeRoutes < 1 {
		activeRoutes = 1
	}
	parallel := uploadProgressParallel(u, src, totalChunks)
	var parts string
	switch {
	case totalChunks < 0:
		parts = "parts up to " + formatByteSize(u.opts.chunkSize)
	case totalChunks == 0:
		parts = "0 parts"
	case totalChunks == 1:
		parts = "1 part"
	case total%u.opts.chunkSize == 0:
		parts = fmt.Sprintf("%d × %s", totalChunks, formatByteSize(u.opts.chunkSize))
	default:
		parts = fmt.Sprintf("%d parts · %s max", totalChunks, formatByteSize(u.opts.chunkSize))
	}
	plan := fmt.Sprintf("%d %s · up to %d parallel · %s",
		activeRoutes,
		pluralizeProgress(activeRoutes, "route", "routes"),
		parallel,
		parts,
	)
	if standby := len(src.uploadFallbackTargets); standby > 0 {
		plan += fmt.Sprintf(" · %d standby %s ready", standby, pluralizeProgress(standby, "route", "routes"))
	}
	u.ui.setPlan(plan)

	if src.knownSize && src.readerAt != nil {
		bytes, chunks := src.committedUploadProgress(u.opts.chunkSize)
		u.ui.setBaseline(bytes, chunks)
	}
}

func uploadProgressParallel(u *uploader, src *sourceFile, totalChunks int64) int {
	parallel := u.effectiveUploadParallel()
	if parallel < 1 {
		parallel = 1
	}
	if !src.knownSize {
		bufferWindow := u.streamParallelLimit(parallel)
		if bufferWindow < 1 {
			bufferWindow = 1
		}
		if parallel > bufferWindow {
			parallel = bufferWindow
		}
		return parallel
	}
	concurrentChunks := totalChunks
	if concurrentChunks < 1 {
		concurrentChunks = 1
	}
	if int64(parallel) > concurrentChunks {
		parallel = int(concurrentChunks)
	}
	if src.stream != nil && src.readerAt == nil {
		bufferWindow := u.streamBufferCountLimit(parallel, 0)
		if parallel > bufferWindow {
			parallel = bufferWindow
		}
	}
	return parallel
}

func (src *sourceFile) committedUploadProgress(chunkSize int64) (int64, int64) {
	if src == nil || !src.knownSize || src.size <= 0 || chunkSize <= 0 {
		return 0, 0
	}
	src.committedMu.Lock()
	defer src.committedMu.Unlock()
	var bytes int64
	var chunks int64
	for index := range src.committedChunks {
		start := index * chunkSize
		if index < 0 || start < 0 || start >= src.size {
			continue
		}
		end := start + chunkSize
		if end > src.size {
			end = src.size
		}
		bytes += end - start
		chunks++
	}
	if bytes > src.size {
		bytes = src.size
	}
	return bytes, chunks
}

func pluralizeProgress(value int, singular, plural string) string {
	if value == 1 {
		return singular
	}
	return plural
}
