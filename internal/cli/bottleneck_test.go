package cli

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"time"
)

func TestBottleneckHysteresisWaitsForStableCandidate(t *testing.T) {
	var state bottleneckHysteresis
	start := time.Unix(100, 0)
	candidate := transferBottleneck{name: "cpu", confidence: "high", evidence: "cpu 90%"}
	if got := state.update(start, candidate); got.name != "" {
		t.Fatalf("initial bottleneck=%q, want empty during debounce", got.name)
	}
	if got := state.update(start.Add(400*time.Millisecond), candidate); got.name != "" {
		t.Fatalf("early bottleneck=%q, want empty during debounce", got.name)
	}
	if got := state.update(start.Add(1100*time.Millisecond), candidate); got.name != "cpu" {
		t.Fatalf("stable bottleneck=%q, want cpu", got.name)
	}
	if got := state.update(start.Add(1200*time.Millisecond), transferBottleneck{name: "network", confidence: "medium"}); got.name != "cpu" {
		t.Fatalf("changed bottleneck=%q, want cpu during hysteresis", got.name)
	}
}

func TestBottleneckExpiresDuringAlternatingSignals(t *testing.T) {
	var state bottleneckHysteresis
	start := time.Unix(100, 0)
	for _, ms := range []int{0, 600} {
		state.update(start.Add(time.Duration(ms)*time.Millisecond), transferBottleneck{name: "disk"})
	}
	for i, name := range []string{"cpu", "", "network", "", "cpu"} {
		got := state.update(start.Add(time.Duration(800+i*200)*time.Millisecond), transferBottleneck{name: name})
		if i == 4 && got.name != "" {
			t.Fatalf("obsolete diagnosis remained visible: %+v", got)
		}
	}
}

func TestDiagnoseCurrentIO(t *testing.T) {
	for _, tc := range []struct {
		kind, source string
		activity     transferActivity
		want         string
	}{
		{"download", "destination", transferActivity{writing: 3, reading: 1}, "disk"},
		{"download", "destination", transferActivity{writing: 1, reading: 3}, "network"},
		{"download", "destination", transferActivity{reading: 1, writing: 1}, ""},
		{"download", "destination", transferActivity{}, ""},
		{"download", "stdout", transferActivity{writing: 1, reading: 4}, "output"},
		{"upload", "file", transferActivity{reading: 2, sending: 2}, "disk"},
		{"upload", "file", transferActivity{sending: 2}, "network"},
		{"upload", "stdin", transferActivity{reading: 1}, "input"},
		{"upload", "archive", transferActivity{reading: 1}, ""},
		{"upload", "archive", transferActivity{reading: 1, archiveStage: archiveReading}, "disk"},
		{"upload", "archive", transferActivity{reading: 1, archiveStage: archiveScanning}, ""},
		{"upload", "archive", transferActivity{archiveStage: archiveReading, sending: 1}, "network"},
		{"upload", "file", transferActivity{confirming: 1, confirmationWait: time.Second}, "provider"},
		{"upload", "file", transferActivity{confirming: 1, sending: 1, confirmationWait: time.Second}, ""},
	} {
		s := transferProgressSnapshot{kind: tc.kind, source: tc.source, phase: transferPhaseTransferring,
			total: -1, rate: 100, readRate: 100, sendRate: 100, activity: tc.activity}
		got := diagnoseTransferBottleneck(s, transferResourceSample{})
		if got.name != tc.want || got.name != "" && (got.confidence == "" || got.evidence == "") {
			t.Errorf("%s %s %+v: got %+v, want %q", tc.kind, tc.source, tc.activity, got, tc.want)
		}
	}
}

func TestBottleneckBlockingStageOverridesResidentBuffers(t *testing.T) {
	resources := transferResourceSample{goUsed: 950, goLimit: 1000, cpuPercent: 90}
	for _, tc := range []struct {
		s    transferProgressSnapshot
		want string
	}{
		{transferProgressSnapshot{kind: "upload", source: "stdin", activity: transferActivity{reading: 1}}, "input"},
		{transferProgressSnapshot{kind: "download", source: "stdout", activity: transferActivity{writing: 1, reading: 4}}, "output"},
		{transferProgressSnapshot{kind: "download", source: "stdout", activity: transferActivity{requests: 2, reading: 2}}, "network"},
		{transferProgressSnapshot{kind: "download", source: "destination", activity: transferActivity{requests: 1, writing: 1}}, "disk"},
		{transferProgressSnapshot{kind: "upload", source: "archive", activity: transferActivity{requests: 2, confirming: 2, confirmationWait: time.Second}}, "provider"},
	} {
		got := diagnoseTransferBottleneck(tc.s, resources)
		if got.name != tc.want || tc.s.stageActive("memory") || tc.s.stageActive("cpu") {
			t.Errorf("%s: %v, want %s without stale CPU or memory", tc.s.source, got, tc.want)
		}
	}
}

func TestBottleneckMixedIOStillUsesResourceEvidence(t *testing.T) {
	s := transferProgressSnapshot{kind: "download", source: "destination", activity: transferActivity{requests: 3, reading: 2, writing: 1}}
	if got := diagnoseTransferBottleneck(s, transferResourceSample{cpuPercent: 99}); got.name != "cpu" {
		t.Fatalf("concurrent reads and writes hid CPU saturation: %+v", got)
	}
}

func TestDiagnoseResourceScopes(t *testing.T) {
	s := transferProgressSnapshot{phase: transferPhaseTransferring, kind: "upload", source: "archive", total: -1}
	for _, tc := range []struct {
		resources transferResourceSample
		want      string
	}{
		{transferResourceSample{goUsed: 900, goLimit: 1000, cpuPercent: 99}, "memory"},
		{transferResourceSample{goUsed: 1, goLimit: 0}, "memory"},
		{transferResourceSample{goUsed: 100, goLimit: 1000, memory: processMemory{current: 9000, limit: 20000, rss: 1200}}, ""},
		{transferResourceSample{memory: processMemory{current: 950, limit: 1000, rss: 50}}, ""},
		{transferResourceSample{memory: processMemory{current: 950, limit: 1000, rss: 900}}, "memory"},
		{transferResourceSample{cpuPercent: 93, gcPercent: 25}, "cpu"},
	} {
		if got := diagnoseTransferBottleneck(s, tc.resources); got.name != tc.want {
			t.Errorf("%+v: got %+v, want %q", tc.resources, got, tc.want)
		}
	}
}

func TestBottleneckWaitSurvivesConsecutiveFrames(t *testing.T) {
	for _, source := range []string{"stdin", "stdout", "file"} {
		ui := newProgressFormatter(120)
		ui.source = source
		if source == "stdout" {
			ui.kind = "download"
		}
		ui.setPhase(transferPhaseTransferring)
		now := ui.transferStart
		ui.bottleneckState = bottleneckHysteresis{current: transferBottleneck{name: "memory"}, lastSeen: now}
		var request uploadRequestTiming
		var want string
		switch source {
		case "stdin":
			ui.reading.Add(1)
			want = "input"
		case "stdout":
			ui.writing.Add(1)
			want = "output"
		case "file":
			request.written.Store(now.Add(-time.Millisecond).UnixNano())
			ui.uploadRequests.Store(&request, struct{}{})
			want = "provider"
		}
		for tick := 0; tick <= 4; tick++ {
			s := ui.snapshot(now.Add(time.Duration(tick)*200*time.Millisecond), tick)
			if tick < 3 && s.bottleneck != "" || tick >= 3 && s.bottleneck != want {
				t.Fatalf("%s frame %d: %s", source, tick, ui.formatProgress(s))
			}
		}
	}
}

func TestBottleneckProviderUsesCurrentAttempt(t *testing.T) {
	ui := newProgressFormatter(100)
	now := time.Unix(100, 0)
	var attempt uploadRequestTiming
	attempt.headers.Store(now.UnixNano())
	ui.uploadRequests.Store(&attempt, struct{}{})
	s := transferProgressSnapshot{phase: transferPhaseTransferring, kind: "upload", source: "file", total: 1024, inFlight: 1, retries: 1, bodyWritten: 2048}
	s.activity = ui.activity(now)
	if got := plainProgressState(s); got != "writing_request_bodies" {
		t.Fatalf("retry mislabeled as confirmation: %s", got)
	}
	attempt.written.Store(now.Add(time.Second).UnixNano())
	s.activity = ui.activity(now.Add(2 * time.Second))
	if got := diagnoseTransferBottleneck(s, transferResourceSample{}); got.name != "provider" || !strings.Contains(got.evidence, "1s") {
		t.Fatalf("first response wait: %+v", got)
	}
	ui.uploadRequests.Delete(&attempt)
	s.activity = ui.activity(now.Add(3 * time.Second))
	if got := diagnoseTransferBottleneck(s, transferResourceSample{}); got.name != "" {
		t.Fatalf("finished request still affects diagnosis: %+v", got)
	}
}

func TestBottleneckStreamCountsBytesBeforeChunkIsReady(t *testing.T) {
	ui := newProgressFormatter(80)
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	first := make(chan int64, 1)
	done := make(chan error, 1)
	var dst [4]byte
	go func() {
		_, err := ui.readStreamPart(t.Context(), r, dst[:], func() { first <- ui.readBytes.Load() })
		done <- err
	}()
	if _, err := w.Write([]byte("ab")); err != nil {
		t.Fatal(err)
	}
	if got := <-first; got != 2 {
		t.Fatalf("partial input=%d, want 2", got)
	}
	if _, err := w.Write([]byte("cd")); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || string(dst[:]) != "abcd" || ui.readBytes.Load() != 4 || ui.reading.Load() != 0 {
		t.Fatalf("read %q, bytes=%d err=%v", dst, ui.readBytes.Load(), err)
	}
}

func TestPlainProgressIncludesBottleneckEvidence(t *testing.T) {
	var output bytes.Buffer
	ui := newTransferUI(transferUIConfig{enabled: true, plain: true, writer: &output, kind: "upload", source: "stdin"})
	ui.plainDrawer()(time.Unix(100, 0), transferProgressSnapshot{
		phase:                transferPhaseTransferring,
		bottleneck:           "input",
		bottleneckConfidence: "high",
		bottleneckEvidence:   "18MiB/s",
	}, true)
	got := output.String()
	for _, want := range []string{"bottleneck=\"input\"", "bottleneck_confidence=\"high\"", "bottleneck_evidence=\"18MiB/s\""} {
		if !strings.Contains(got, want) {
			t.Fatalf("plain output %q missing %q", got, want)
		}
	}
}

func TestTerminalRuneWidthHandlesWideAndCombiningRunes(t *testing.T) {
	if got := visibleTerminalWidth("你"); got != 2 {
		t.Fatalf("wide rune width=%d, want 2", got)
	}
	if got := visibleTerminalWidth("e\u0301"); got != 1 {
		t.Fatalf("combining rune width=%d, want 1", got)
	}
}
