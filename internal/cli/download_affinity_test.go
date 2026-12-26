package cli

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

func TestFetchDownloadPlanUploadAffinityHeader(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts options
		want bool
	}{
		{"auto disk", options{}, true},
		{"password", options{password: "pw"}, false},
		{"stdout", options{downloadStdout: true}, false},
		{"explicit parallel", options{parallelExplicit: true, parallel: 4}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts
			opts.requestTimeout = 5 * time.Second
			d := &downloader{opts: opts, client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.Header.Get("X-Idoud-Implicit-Mirrors") != "1" {
					t.Error("missing implicit mirrors header")
				}
				got := req.Header.Get("X-Idoud-Upload-Affinity")
				if tc.want && got != "1" || !tc.want && got != "" {
					t.Errorf("X-Idoud-Upload-Affinity=%q, want present=%v", got, tc.want)
				}
				body := `{"size":0,"uploadNodeCycle":["n0","n1"],"mirrors":[{"url":"https://a.test/f","supportsRange":true}],"ranges":[]}`
				return &http.Response{
					StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
					Body: io.NopCloser(strings.NewReader(body)), ContentLength: int64(len(body)),
				}, nil
			})}}
			plan, err := d.fetchDownloadPlan(t.Context(), downloadRef{planURL: "https://plan.test/v1/download/plan"})
			requireNoError(t, err, "fetch plan: %v")
			if !slices.Equal(plan.UploadNodeCycle, []string{"n0", "n1"}) {
				t.Fatalf("UploadNodeCycle=%v", plan.UploadNodeCycle)
			}
		})
	}
}

func affinityTestPlan(size, chunkSize int64) (protocol.DownloadPlan, []byte) {
	content := make([]byte, size)
	for i := range content {
		content[i] = byte((i*29 + i/5) % 251)
	}
	mirrors := []protocol.DownloadMirror{
		{Index: 0, NodeID: "node-a", URL: "https://a.test/file", SupportsRange: true, MaxParallel: 1, FailoverPriority: 1},
		{Index: 1, NodeID: "node-b", URL: "https://b.test/file", SupportsRange: true, MaxParallel: 1, FailoverPriority: 1},
		{Index: 2, NodeID: "standby-other", URL: "https://s.test/file", SupportsRange: true, MaxParallel: 1, FailoverPriority: 9},
		{Index: 3, NodeID: "node-a", URL: "https://m.test/file?fallback=master", SupportsRange: true, MaxParallel: 1},
	}
	var ranges []protocol.DownloadRange
	for i, off := 0, int64(0); off < size; i, off = i+1, off+chunkSize {
		n := min(chunkSize, size-off)
		ranges = append(ranges, protocol.DownloadRange{Index: i, Offset: off, End: off + n - 1, Size: n, PrimaryMirror: i % 2})
	}
	plan := protocol.DownloadPlan{
		FileID: "affinity-file", FileName: "affinity.bin", Size: size, ChunkSize: chunkSize,
		ChunkCount: int64(len(ranges)), ETag: `"aff1"`, Mirrors: mirrors, Ranges: ranges,
		UploadNodeCycle: []string{"node-a", "node-b"},
	}
	return plan, content
}

func TestNewDownloadRangePickerGuardsAndClaims(t *testing.T) {
	basePlan, _ := affinityTestPlan(47, 10) // 5 ranges: last is 7-byte short tail.
	baseOpts := options{parallel: 2}
	clone := func() (protocol.DownloadPlan, []protocol.DownloadRange) {
		p := basePlan
		p.Ranges = append([]protocol.DownloadRange(nil), basePlan.Ranges...)
		p.UploadNodeCycle = append([]string(nil), basePlan.UploadNodeCycle...)
		return p, append([]protocol.DownloadRange(nil), p.Ranges...)
	}
	for _, tc := range []struct {
		name  string
		patch func(p *protocol.DownloadPlan, pending *[]protocol.DownloadRange, opts *options, workers *int, stalled *bool)
	}{
		{"explicit parallel", func(_ *protocol.DownloadPlan, _ *[]protocol.DownloadRange, o *options, _ *int, _ *bool) {
			o.parallelExplicit = true
		}},
		{"stdout", func(_ *protocol.DownloadPlan, _ *[]protocol.DownloadRange, o *options, _ *int, _ *bool) {
			o.downloadStdout = true
		}},
		{"password", func(_ *protocol.DownloadPlan, _ *[]protocol.DownloadRange, o *options, _ *int, _ *bool) {
			o.password = "x"
		}},
		{"stalled", func(_ *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, _ *int, s *bool) { *s = true }},
		{"one worker", func(_ *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, w *int, _ *bool) { *w = 1 }},
		{"as many workers as ranges", func(_ *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, w *int, _ *bool) { *w = 5 }},
		{"pending subset", func(_ *protocol.DownloadPlan, pending *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			*pending = (*pending)[1:]
		}},
		{"mirror indexes on plan", func(p *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			p.Ranges[1].MirrorIndexes = []int{0, 1}
		}},
		{"mirror indexes on pending", func(_ *protocol.DownloadPlan, pending *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			(*pending)[0].MirrorIndexes = []int{1}
		}},
		{"nonzero range index", func(p *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			p.Ranges[2].Index = 9
		}},
		{"bad tail size", func(p *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			p.Ranges[4].Size = 10
		}},
		{"gap offset", func(p *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			p.Ranges[1].Offset = 11
		}},
		{"zero chunk size", func(p *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			p.ChunkSize = 0
		}},
		{"hint count", func(p *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			p.UploadNodeCycle = []string{"node-a"}
		}},
		{"empty hint", func(p *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			p.UploadNodeCycle = []string{"node-a", " "}
		}},
		{"duplicate hint", func(p *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			p.UploadNodeCycle = []string{"node-a", "node-a"}
		}},
		{"hint outside best tier", func(p *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			p.UploadNodeCycle = []string{"node-a", "standby-other"}
		}},
		{"third best-tier node", func(p *protocol.DownloadPlan, _ *[]protocol.DownloadRange, _ *options, _ *int, _ *bool) {
			p.Mirrors = append(p.Mirrors, protocol.DownloadMirror{Index: 4, NodeID: "node-c", URL: "https://c.test/file", SupportsRange: true, FailoverPriority: 1})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, pending := clone()
			opts := baseOpts
			workers := 2
			stalled := false
			tc.patch(&p, &pending, &opts, &workers, &stalled)
			if got := newDownloadRangePicker(opts, p, pending, workers, stalled); got != nil {
				t.Fatal("picker enabled despite guard mismatch")
			}
		})
	}

	p, pending := clone()
	picker := newDownloadRangePicker(baseOpts, p, pending, 2, false)
	if picker == nil {
		t.Fatal("expected picker for canonical two-node plan with fallback tiers")
	}
	// Even cursor 0,2; odd cursor 1,3; master fallback carries node-a's stale
	// NodeID but must take lowest remaining (3), not jump to parity 0's cursor.
	for _, step := range []struct{ mirror, want int }{{0, 0}, {0, 2}, {1, 1}, {3, 3}} {
		if got, ok := picker.claim(p, step.mirror); !ok || got != step.want {
			t.Fatalf("claim(mirror=%d)=(%d,%v), want (%d,true)", step.mirror, got, ok, step.want)
		}
	}
	// Odd parity (cursor 5) is exhausted; node-b falls back to lowest remaining (4).
	if got, ok := picker.claim(p, 1); !ok || got != 4 {
		t.Fatalf("exhausted parity claim=(%d,%v), want (4,true)", got, ok)
	}
	if _, ok := picker.claim(p, 0); ok {
		t.Fatal("exhausted picker claimed another range")
	}
}

func affinityTransport(content []byte, fail func(host, key string) bool, record func(host, key string, status int)) http.RoundTripper {
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/v1/health" {
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("{}")), ContentLength: 2}, nil
		}
		start, end, ok := parseTestRange(req.Header.Get("Range"))
		if !ok || start < 0 || end < start || end >= len(content) {
			return &http.Response{StatusCode: http.StatusRequestedRangeNotSatisfiable, Header: make(http.Header), Body: http.NoBody}, nil
		}
		key := fmt.Sprintf("%d-%d", start, end)
		if fail != nil && fail(req.URL.Host, key) {
			record(req.URL.Host, key, http.StatusServiceUnavailable)
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("down")), ContentLength: 4}, nil
		}
		body := content[start : end+1]
		hdr := make(http.Header)
		hdr.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(content)))
		hdr.Set("Content-Length", strconv.Itoa(len(body)))
		record(req.URL.Host, key, http.StatusPartialContent)
		return &http.Response{StatusCode: http.StatusPartialContent, Header: hdr, Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body))}, nil
	})
}

func TestDownloadUploadNodeCycleFileAndFailover(t *testing.T) {
	plan, content := affinityTestPlan(5*64-13, 64) // 5 ranges, 51-byte odd tail.
	wantKeys := make([]string, len(plan.Ranges))
	for i, r := range plan.Ranges {
		wantKeys[i] = fmt.Sprintf("%d-%d", r.Offset, r.End)
	}
	var mu sync.Mutex
	failNext := true
	failHost := ""
	var failedKeys []string
	servedBy := make(map[string][]string)
	transport := affinityTransport(content, func(host, key string) bool {
		mu.Lock()
		defer mu.Unlock()
		if failNext {
			failNext = false
			failHost = host
			return true
		}
		return false
	}, func(host, key string, status int) {
		mu.Lock()
		defer mu.Unlock()
		if status == http.StatusPartialContent {
			servedBy[key] = append(servedBy[key], host)
		} else {
			failedKeys = append(failedKeys, key)
		}
	})
	d := &downloader{
		opts:   options{download: true, parallel: 2, retries: 0, requestTimeout: 5 * time.Second},
		client: &http.Client{Transport: transport},
	}
	outPath := filepath.Join(t.TempDir(), "out.bin")
	requireNoError(t, d.downloadPlanToFile(t.Context(), plan, &downloadDestination{path: outPath}), "affinity download: %v")

	got, err := os.ReadFile(outPath)
	requireNoError(t, err, "read output: %v")
	if !bytes.Equal(got, content) {
		t.Fatalf("downloaded file bytes mismatch (len=%d, want %d)", len(got), len(content))
	}
	for _, suffix := range []string{".idoud.part", ".idoud.part.json"} {
		if _, err := os.Stat(outPath + suffix); !os.IsNotExist(err) {
			t.Fatalf("%s still present: %v", suffix, err)
		}
	}
	// retries=0 still permits failover inside the single attempt's inner loop.
	if len(failedKeys) != 1 || len(servedBy) != len(wantKeys) {
		t.Fatalf("failed=%v served=%v, want one failed GET and %d distinct ranges", failedKeys, servedBy, len(wantKeys))
	}
	for _, key := range wantKeys {
		if hosts := servedBy[key]; len(hosts) != 1 {
			t.Fatalf("range %s served %d times (%v), want exactly once", key, len(hosts), hosts)
		}
	}
	failedKey := failedKeys[0]
	if hosts := servedBy[failedKey]; len(hosts) != 1 || hosts[0] == failHost {
		t.Fatalf("failed claimed range %s served on %v, want failover off %s", failedKey, hosts, failHost)
	}
}

func TestDownloadUploadNodeCycleExplicitSubsetAndResume(t *testing.T) {
	plan, content := affinityTestPlan(5*64-13, 64)
	canonical := make(map[string]bool, len(plan.Ranges))
	for _, r := range plan.Ranges {
		canonical[fmt.Sprintf("%d-%d", r.Offset, r.End)] = true
	}

	t.Run("explicit mirror subset not remapped", func(t *testing.T) {
		subPlan := plan
		subPlan.Ranges = append([]protocol.DownloadRange(nil), plan.Ranges...)
		allowed := make(map[int]map[string]bool)
		for i, r := range subPlan.Ranges {
			only := i % 2 // Restrict each range to node-a or node-b exclusively.
			subPlan.Ranges[i].MirrorIndexes = []int{only}
			if allowed[only] == nil {
				allowed[only] = make(map[string]bool)
			}
			allowed[only][fmt.Sprintf("%d-%d", r.Offset, r.End)] = true
		}
		var mu sync.Mutex
		served := make(map[string]int)
		transport := affinityTransport(content, nil, func(host, key string, status int) {
			mu.Lock()
			defer mu.Unlock()
			if status != http.StatusPartialContent {
				t.Errorf("unexpected status %d on %s", status, key)
				return
			}
			mirrorIdx := 0
			if host == "b.test" {
				mirrorIdx = 1
			} else if host != "a.test" {
				t.Errorf("unauthorized mirror %s used for %s", host, key)
			}
			if !allowed[mirrorIdx][key] {
				t.Errorf("range %s fetched from mirror %d outside explicit subset", key, mirrorIdx)
			}
			served[key]++
		})
		d := &downloader{opts: options{download: true, parallel: 2, requestTimeout: 5 * time.Second}, client: &http.Client{Transport: transport}}
		outPath := filepath.Join(t.TempDir(), "subset.bin")
		requireNoError(t, d.downloadPlanToFile(t.Context(), subPlan, &downloadDestination{path: outPath}), "subset download: %v")
		got, err := os.ReadFile(outPath)
		requireNoError(t, err, "read subset output: %v")
		if !bytes.Equal(got, content) {
			t.Fatal("subset download bytes mismatch")
		}
		for key := range canonical {
			if served[key] != 1 {
				t.Fatalf("range %s fetched %d times, want 1", key, served[key])
			}
		}
	})

	t.Run("checkpoint resume not remapped", func(t *testing.T) {
		// Even non-stalled resume must clear UploadNodeCycle and leave completed
		// ranges alone rather than remapping dequeued seeds onto other offsets.
		completedIdx := []int{0, 1}
		state := downloadResumeState{
			Version: 1, FileID: plan.FileID, Size: plan.Size, ETag: plan.ETag,
			Completed: make(map[string]bool), Digests: make(map[string]string),
			PendingAtStart: 0,
		}
		partBytes := make([]byte, plan.Size)
		completedKeys := make(map[string]bool)
		for _, i := range completedIdx {
			r := plan.Ranges[i]
			copy(partBytes[r.Offset:r.End+1], content[r.Offset:r.End+1])
			key := downloadRangeKey(r)
			state.Completed[key] = true
			state.Digests[key] = fmt.Sprintf("%x", sha256.Sum256(content[r.Offset:r.End+1]))
			completedKeys[fmt.Sprintf("%d-%d", r.Offset, r.End)] = true
		}
		outPath := filepath.Join(t.TempDir(), "resume.bin")
		partPath := outPath + ".idoud.part"
		requireNoError(t, os.WriteFile(partPath, partBytes, 0o600), "write part file: %v")
		rawState, err := json.Marshal(state)
		requireNoError(t, err, "marshal checkpoint: %v")
		requireNoError(t, os.WriteFile(partPath+".json", rawState, 0o600), "write checkpoint: %v")

		var mu sync.Mutex
		fetched := make(map[string]int)
		transport := affinityTransport(content, nil, func(host, key string, status int) {
			mu.Lock()
			defer mu.Unlock()
			if status == http.StatusPartialContent {
				fetched[key]++
			}
		})
		d := &downloader{opts: options{download: true, parallel: 2, requestTimeout: 5 * time.Second}, client: &http.Client{Transport: transport}}
		requireNoError(t, d.downloadPlanToFile(t.Context(), plan, &downloadDestination{path: outPath}), "resume download: %v")
		got, err := os.ReadFile(outPath)
		requireNoError(t, err, "read resumed output: %v")
		if !bytes.Equal(got, content) {
			t.Fatal("resumed download bytes mismatch")
		}
		wantFetches := len(plan.Ranges) - len(completedIdx)
		if len(fetched) != wantFetches {
			t.Fatalf("fetched intervals=%v, want %d missing ranges only", fetched, wantFetches)
		}
		for key, n := range fetched {
			if completedKeys[key] || !canonical[key] || n != 1 {
				t.Fatalf("unexpected range fetch %s x%d (completed=%v)", key, n, completedKeys[key])
			}
		}
	})
}
