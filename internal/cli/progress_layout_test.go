package cli

import (
	"bytes"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestProgressLayoutKeepsWholeFocusAndFitsEveryWidth(t *testing.T) {
	for _, known := range []bool{false, true} {
		s := transferProgressSnapshot{
			kind: "upload", source: "archive", phase: transferPhaseTransferring, total: -1,
			transferred: 12 << 30, bodySentBytes: 15 << 30, readBytes: 18 << 30,
			phaseElapsed: 30 * time.Second, rate: 32 << 20, sendRate: 120 << 20,
			inFlight: 32, totalChunks: 10000, completedChunks: 800, retries: 2,
			bottleneck: "network", bottleneckEvidence: "32 sending", activity: transferActivity{sending: 32},
		}
		if known {
			s.total = 28 << 30
		}
		for width := 1; width <= 256; width++ {
			ui := newProgressFormatter(width)
			ui.color = true
			line := ui.formatProgress(s)
			if got := visibleTerminalWidth(line); got > width || got < 1 || !utf8.ValidString(line) {
				t.Fatalf("known=%t width=%d, got %d: %q", known, width, got, line)
			}
			if width >= 40 && (!strings.Contains(line, "focus ") || !strings.Contains(line, "network")) {
				t.Fatalf("lost focus at %d: %q", width, line)
			}
			if !known && (strings.Contains(line, "%") || strings.Contains(line, "eta ~")) {
				t.Fatalf("unknown input acquired percent or ETA: %q", line)
			}
		}
	}
}

func TestProgressResizeDoesNotPadToPreviousWidth(t *testing.T) {
	var buf bytes.Buffer
	width := 100
	ui := newTransferUI(transferUIConfig{enabled: true, writer: &buf, width: func() int { return width }, unicode: true})
	now := time.Unix(200, 0)
	ui.renderDynamic(now, strings.Repeat("a", width))
	buf.Reset()
	width = 4
	ui.renderDynamic(now, "42%")
	ui.emitInfo("resume", "1.00MiB already verified")
	ui.finishLine(false, transferProgressSnapshot{}, now)
	for _, line := range strings.FieldsFunc(buf.String(), func(r rune) bool { return r == '\n' || r == '\r' }) {
		if visibleTerminalWidth(line) > width {
			t.Fatalf("line overflow after resize: %q", line)
		}
	}
}

func TestDownloadHeadingNamesDestinationOnce(t *testing.T) {
	for _, tc := range []struct {
		name, dest, want string
		ascii, stdout    bool
	}{
		{name: "a", dest: "a", want: "idoud · download · a · 10.00GiB"},
		{name: "a", dest: "downloads/a", want: "idoud · download · downloads/a · 10.00GiB"},
		{name: "a", dest: "local file", want: "idoud · download · a → local file · 10.00GiB"},
		{name: "a", dest: "other", want: "idoud | download | a -> other | 10.00GiB", ascii: true},
		{name: "price · 20 × 2.txt", dest: "price · 20 × 2.txt", want: "idoud | download | price · 20 × 2.txt | 10.00GiB", ascii: true},
		{name: "a", dest: "stdout", want: "idoud · download · a → stdout · 10.00GiB", stdout: true},
		{name: "a\x1b\n\u202e", dest: "a\x1b\n\u202e", want: "idoud · download · a??? · 10.00GiB"},
	} {
		var buf bytes.Buffer
		ui := newTransferUI(transferUIConfig{enabled: true, terminal: true, writer: &buf, unicode: !tc.ascii, kind: "download", name: "old-url-name"})
		if tc.stdout {
			ui.source = "stdout"
		}
		ui.setDestination(tc.dest)
		ui.configure(tc.name, 10<<30, 1025)
		ui.setPhase(transferPhaseTransferring)
		ui.setPhase(transferPhaseSaving)
		ui.finishLine(true, transferProgressSnapshot{transferred: 10 << 30}, time.Now())
		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 2 || lines[0] != tc.want || !strings.Contains(lines[1], "complete") {
			t.Errorf("download %q to %q: %q, want heading %q and completion", tc.name, tc.dest, lines, tc.want)
		}
	}
}

func TestProgressASCIIPreservesUploadName(t *testing.T) {
	ui := newProgressFormatter(120)
	ui.unicode = false
	ui.configure("C · D × E", 2048, 2)
	ui.setPlan("1 route · 2 × 1.00KiB")
	ui.setPhase(transferPhaseTransferring)
	if got := ui.writer.(*bytes.Buffer).String(); !strings.HasSuffix(got, "idoud | upload | C · D × E | 2.00KiB | 1 route | 2 x 1.00KiB\n") {
		t.Fatalf("filename or plan was rewritten incorrectly: %q", got)
	}
}

func TestDownloadHeadingPrioritizesPathAtOriginalWidth(t *testing.T) {
	const path = "out/отчёт-界.bin"
	for width := 1; width <= 85; width++ {
		var buf bytes.Buffer
		cols := width
		ui := newTransferUI(transferUIConfig{enabled: true, terminal: true, writer: &buf, unicode: true, color: true,
			width: func() int { return cols }, kind: "download", name: "remote.bin"})
		ui.setDestination(path)
		ui.setPhase(transferPhaseTransferring)
		cols = 86 - width
		ui.finishLine(true, transferProgressSnapshot{}, time.Now())
		heading, _, _ := strings.Cut(buf.String(), "\n")
		fits := visibleTerminalWidth(path) <= width
		if strings.Contains(heading, path) != fits || ui.destinationShown != fits {
			t.Fatalf("width %d → %d, heading %q, expected complete path: %t", width, cols, heading, fits)
		}
		if width >= 5 && visibleTerminalWidth(heading) > width {
			t.Fatalf("width %d: heading overflow: %q", width, heading)
		}
	}
}

func TestProgressNamesAndGraphemeBoundaries(t *testing.T) {
	ui := newProgressFormatter(120)
	ui.color = true
	for _, cluster := range []string{"\U0001f469\u200d\U0001f4bb", "\U0001f1ef\U0001f1f5", "\U0001f44d\U0001f3fd", "\U00020000"} {
		if got := visibleTerminalWidth(cluster); got != 2 {
			t.Fatalf("%q is %d cells", cluster, got)
		}
		got := ui.trimVisible(ui.accent("a"+cluster+"abcdefgh"), 6)
		if !strings.Contains(got, cluster+"...") || !strings.HasSuffix(got, ansiReset) {
			t.Fatalf("cluster or ANSI reset lost: %q", got)
		}
	}
	ui.color = false
	ui.configure("name\r\n\x1b]0;title\a\u202e.bin", 1024, 1)
	line := ui.formatTransferSummary(120)
	if strings.ContainsAny(line, "\r\n\x1b\a\u202e") || !strings.Contains(line, ".bin") {
		t.Fatalf("unsafe summary %q", line)
	}
}

func TestLineProgressResizesTimestampBeforeStatus(t *testing.T) {
	for _, zone := range []*time.Location{time.UTC, time.FixedZone("local", -7*3600)} {
		now := time.Date(2026, 8, 3, 10, 11, 12, 0, zone)
		for width := 1; width <= 96; width++ {
			ui := newProgressFormatter(width)
			ui.lines, ui.terminal, ui.color = true, true, true
			ui.writeStyledLineLocked(now, ui.accent("waiting for input from stdin"))
			line := strings.TrimSuffix(ui.writer.(*bytes.Buffer).String(), "\n")
			if cells := visibleTerminalWidth(line); cells == 0 || cells > width || !strings.Contains(line, "w") {
				t.Fatalf("width=%d cells=%d: %q", width, cells, line)
			}
			if width >= 56 && !strings.HasPrefix(line, now.Format(progressTimestamp)+" ") {
				t.Fatalf("missing full timestamp at width %d: %q", width, line)
			}
			if width == 40 && !strings.HasPrefix(line, "10:11:12 ") {
				t.Fatalf("missing compact timestamp: %q", line)
			}
		}
	}
}

func TestProgressCompletionKeepsWholeFields(t *testing.T) {
	for width := 1; width <= 80; width++ {
		for _, success := range []bool{false, true} {
			ui := newProgressFormatter(width)
			ui.color = true
			ui.finishLine(success, transferProgressSnapshot{transferred: 2 << 20, elapsed: 125 * time.Millisecond}, time.Now())
			output := strings.TrimSpace(ui.writer.(*bytes.Buffer).String())
			_, last, _ := strings.Cut(output, "\n")
			if last == "" {
				last = output
			}
			if strings.Contains(last, "...") || visibleTerminalWidth(last) > width {
				t.Fatalf("width=%d success=%t completion %q", width, success, last)
			}
		}
	}
}

func TestProgressDropsNetworkWhenOnlyDestinationRemains(t *testing.T) {
	for _, kind := range []string{"upload", "download"} {
		ui := newProgressFormatter(100)
		ui.kind = kind
		ui.setPhase(transferPhaseTransferring)
		now := time.Now()
		ui.bottleneckState = bottleneckHysteresis{current: transferBottleneck{name: "network"}, lastSeen: now}
		if kind == "upload" {
			var request uploadRequestTiming
			request.written.Store(now.Add(-time.Second).UnixNano())
			ui.uploadRequests.Store(&request, struct{}{})
		} else {
			ui.source = "stdout"
			ui.writing.Add(1)
		}
		snapshot := ui.snapshot(now, 0)
		if snapshot.bottleneck == "network" {
			t.Fatalf("network hint outlived %s: %q", kind, ui.formatProgress(snapshot))
		}
	}
}

func TestProgressNearCompletionAndStaleRates(t *testing.T) {
	ui := newProgressFormatter(80)
	s := transferProgressSnapshot{kind: "download", phase: transferPhaseTransferring, total: 100000, transferred: 99999, stalled: true, inFlight: 1}
	line := ui.formatProgress(s)
	if strings.Contains(line, "100.0%") || !strings.Contains(line, "waiting for data") || strings.Contains(line, "confirmation") {
		t.Fatalf("stalled download: %q", line)
	}
	var rate progressRateEstimator
	now := time.Unix(100, 0)
	rate.reset(now, 0)
	rate.observe(now.Add(time.Second), 1000)
	if got, stalled := rate.observe(now.Add(5*time.Second), 1000); !stalled || got != 0 {
		t.Fatalf("stale rate %f stalled=%t", got, stalled)
	}
}
