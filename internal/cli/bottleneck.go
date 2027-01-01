package cli

import (
	"fmt"
	"math"
	"runtime"
	"runtime/metrics"
	"sync/atomic"
	"time"
)

// Read only by the progress loop. OS process time advances even when no GC
// cycle has completed. Go CPU class counters are estimates, used only for GC.
type transferResourceSampler struct {
	values            []metrics.Sample
	lastAt            time.Time
	lastCPU           time.Duration
	lastTotal, lastGC float64
	limitsAt          time.Time
	memory            processMemory
	cpuLimit          float64
}

type processMemory struct {
	rss, current, limit int64
}

type transferResourceSample struct {
	cpuPercent, gcPercent float64
	goUsed, goLimit       int64
	memory                processMemory
}

func (s *transferResourceSampler) sample(now time.Time) transferResourceSample {
	if s.values == nil {
		s.values = []metrics.Sample{
			{Name: "/memory/classes/total:bytes"},
			{Name: "/memory/classes/heap/released:bytes"},
			{Name: "/gc/gomemlimit:bytes"},
			{Name: "/cpu/classes/total:cpu-seconds"},
			{Name: "/cpu/classes/gc/total:cpu-seconds"},
			{Name: "/cpu/classes/gc/mark/idle:cpu-seconds"},
		}
	}
	metrics.Read(s.values)
	v := s.values
	result := transferResourceSample{
		goUsed:  int64(v[0].Value.Uint64()) - int64(v[1].Value.Uint64()),
		goLimit: int64(v[2].Value.Uint64()),
	}
	total := v[3].Value.Float64()
	gc := v[4].Value.Float64() - v[5].Value.Float64()
	if s.limitsAt.IsZero() || now.Sub(s.limitsAt) >= time.Second {
		s.memory, s.cpuLimit = processResourceLimits()
		s.limitsAt = now
	}
	cpu := processCPUTime()
	if elapsed := now.Sub(s.lastAt); !s.lastAt.IsZero() && elapsed > 0 {
		if cpu >= s.lastCPU && s.lastCPU >= 0 {
			capacity := float64(min(runtime.NumCPU(), runtime.GOMAXPROCS(0)))
			if s.cpuLimit > 0 {
				capacity = min(capacity, s.cpuLimit)
			}
			result.cpuPercent = min(100, 100*float64(cpu-s.lastCPU)/float64(elapsed)/capacity)
		}
		if total > s.lastTotal && gc > s.lastGC {
			result.gcPercent = min(100, 100*(gc-s.lastGC)/(total-s.lastTotal))
		}
	}
	s.lastAt, s.lastCPU, s.lastTotal, s.lastGC = now, cpu, total, gc
	result.memory = s.memory
	return result
}

type transferBottleneck struct {
	name, confidence, evidence string
}

// Sample occupancy, not lifetime averages. A stalled read must be visible
// before it returns, and a single slow part must not label the rest of a file.
// Headers and body completion are separate httptrace events; callbacks may
// outlive Do, so each attempt owns its timestamps, including on retries.
type uploadRequestTiming struct {
	headers, written atomic.Int64
}

type transferActivity struct {
	requests            int64
	reading, writing    int64
	sending, confirming int64
	confirmationWait    time.Duration
	archiveStage        uint32
}

func (ui *transferUI) activity(now time.Time) transferActivity {
	a := transferActivity{reading: ui.reading.Load(), writing: ui.writing.Load()}
	if ui.kind == "download" {
		a.requests = ui.downloadRequests.Load()
		return a
	}
	if ui.archiveDiagnostics != nil {
		a.archiveStage = ui.archiveDiagnostics.stage.Load()
	}
	ui.uploadRequests.Range(func(key, _ any) bool {
		a.requests++
		request := key.(*uploadRequestTiming)
		if written := request.written.Load(); written > 0 {
			a.confirming++
			a.confirmationWait = max(a.confirmationWait, now.Sub(time.Unix(0, written)))
		} else if request.headers.Load() > 0 {
			a.sending++
		}
		return true
	})
	return a
}

// Resident buffers are not evidence of the cause when the only consumer,
// the producer or every active request is waiting on the same I/O stage.
func (s transferProgressSnapshot) blockingStage() string {
	a := s.activity
	switch {
	case s.source == "stdout" && a.writing > 0:
		return "output"
	case s.kind == "download" && a.requests > 0 && a.reading == a.requests && a.writing == 0:
		return "network"
	case s.kind == "download" && a.requests > 0 && a.writing == a.requests && a.reading == 0:
		return "disk"
	case s.source == "stdin" && !s.directInput && !s.inputClosed && a.reading > 0 && a.requests+a.sending+a.confirming == 0:
		return "input"
	case a.confirming > 0 && a.confirming == a.requests && a.reading == 0 && a.confirmationWait > 0:
		return "provider"
	}
	return ""
}

func (resources transferResourceSample) bottleneck() transferBottleneck {
	// Never compare cgroup usage (siblings and file cache included) with
	// GOMEMLIMIT. The two limits cover different sets of pages.
	memory := resources.memory
	if resources.goUsed > 0 && resources.goLimit < math.MaxInt64 && float64(resources.goUsed) >= 0.85*float64(resources.goLimit) {
		return transferBottleneck{"memory", "medium", "Go " + formatByteSize(resources.goUsed) + "/" + formatByteSize(resources.goLimit)}
	}
	if memory.limit > 0 && float64(memory.current) >= 0.9*float64(memory.limit) && (float64(memory.rss) >= 0.5*float64(memory.limit) || resources.gcPercent >= 20) {
		return transferBottleneck{"memory", "medium", "cgroup " + formatByteSize(memory.current) + "/" + formatByteSize(memory.limit)}
	}
	if resources.cpuPercent >= 85 {
		evidence := fmt.Sprintf("%.0f%%", resources.cpuPercent)
		if resources.gcPercent >= 20 {
			evidence += fmt.Sprintf(" gc %.0f%%", resources.gcPercent)
		}
		return transferBottleneck{"cpu", "high", evidence}
	}
	return transferBottleneck{}
}

func diagnoseTransferBottleneck(s transferProgressSnapshot, resources transferResourceSample) transferBottleneck {
	a := s.activity
	switch s.blockingStage() {
	case "output":
		return transferBottleneck{"output", "high", "stdout write"}
	case "input":
		return transferBottleneck{"input", "high", "stdin read"}
	case "":
		if hint := resources.bottleneck(); hint.name != "" {
			return hint
		}
	}
	if s.kind == "download" {
		if a.writing > a.reading*2 {
			return transferBottleneck{"disk", "high", fmt.Sprintf("%d writing", a.writing)}
		}
		if a.reading > a.writing*2 {
			return transferBottleneck{"network", "medium", fmt.Sprintf("%d receiving", a.reading)}
		}
		return transferBottleneck{}
	}
	if a.confirming > 2*a.sending && a.confirmationWait > 0 {
		return transferBottleneck{"provider", "medium", "confirm " + formatProgressElapsed(a.confirmationWait)}
	}
	if s.directInput || s.source == "file" {
		// Random-access file reads happen inside the HTTP body. Buffered
		// stdin and archive reads, by contrast, run ahead of the request.
		if a.reading > 0 && a.reading*3 >= 2*a.sending && a.reading > a.confirming {
			if s.source == "stdin" {
				return transferBottleneck{"input", "high", "stdin read"}
			}
			return transferBottleneck{"disk", "high", fmt.Sprintf("%d reading", a.reading)}
		}
		a.sending -= a.reading
		if a.sending <= 2*a.reading {
			return transferBottleneck{}
		}
	} else if s.source == "archive" && !s.inputClosed && a.reading > 0 && a.sending+a.confirming == 0 && a.archiveStage == archiveReading {
		return transferBottleneck{"disk", "high", "archive read"}
	}
	if a.sending > 2*a.confirming {
		return transferBottleneck{"network", "medium", fmt.Sprintf("%d sending", a.sending)}
	}
	return transferBottleneck{}
}

// Debounce ambiguous samples, not transitions which make the old hint
// impossible (e.g. all GETs have returned and only stdout is blocked).
func (s transferProgressSnapshot) stageActive(name string) bool {
	if blocking := s.blockingStage(); blocking != "" && blocking != name {
		return false
	}
	a := s.activity
	switch name {
	case "network":
		if s.kind == "download" {
			return a.reading > 0 && !(s.source == "stdout" && a.writing > 0)
		}
		return a.sending > 0
	case "provider":
		return a.confirming > 0
	case "output":
		return a.writing > 0
	case "input":
		return !s.inputClosed && a.reading > 0
	case "disk":
		if s.kind == "download" {
			return a.writing > 0
		}
		return !s.inputClosed && a.reading > 0 && (s.source != "archive" || a.archiveStage == archiveReading)
	}
	return true
}

type bottleneckHysteresis struct {
	current        transferBottleneck
	lastSeen       time.Time
	candidate      string
	candidateSince time.Time
}

func (h *bottleneckHysteresis) update(now time.Time, next transferBottleneck) transferBottleneck {
	if next.name == h.current.name {
		h.current, h.lastSeen = next, now
		h.candidateSince = time.Time{}
		return next
	}
	if h.candidateSince.IsZero() || h.candidate != next.name {
		h.candidate, h.candidateSince = next.name, now
	}
	delay := 500 * time.Millisecond
	if h.current.name != "" && next.name != "" {
		delay = time.Second
	}
	if now.Sub(h.candidateSince) >= delay {
		h.current, h.lastSeen = next, now
		h.candidateSince = time.Time{}
	} else if now.Sub(h.lastSeen) >= time.Second {
		h.current = transferBottleneck{}
	}
	return h.current
}
