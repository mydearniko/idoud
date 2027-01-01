package cli

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

func downloadTestRangeDigest(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// newDownloadPlanFixture starts a loopback server that serves a two-range
// download plan plus the matching ranged payload. rangeRequests counts payload
// GETs so callers can prove range scheduling.
func newDownloadPlanFixture(t *testing.T, payload []byte, fileID, fileName string, rangeRequests *atomic.Int64) *httptest.Server {
	t.Helper()
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/files/"+fileID+"/download-plan":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version":        "multi-node-download-v1",
				"fileId":         fileID,
				"fileName":       fileName,
				"size":           len(payload),
				"chunkSize":      5,
				"chunkCount":     2,
				"publicUrl":      server.URL + "/" + fileID + "/" + fileName,
				"downloadUrl":    server.URL + "/" + fileID + "/" + fileName + "?download=1",
				"etag":           `"test"`,
				"acceptRanges":   "bytes",
				"assignmentMode": "single_mirror",
				"mirrors": []map[string]any{
					{
						"index":         0,
						"url":           server.URL + "/" + fileID + "/" + fileName + "?download=1",
						"weight":        1,
						"maxParallel":   2,
						"supportsRange": true,
					},
				},
				"ranges": []map[string]any{
					{"index": 0, "offset": 0, "end": 4, "size": 5, "primaryMirror": 0, "mirrorIndexes": []int{0}},
					{"index": 1, "offset": 5, "end": len(payload) - 1, "size": len(payload) - 5, "primaryMirror": 0, "mirrorIndexes": []int{0}},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/"+fileID+"/"+fileName:
			start, end, ok := parseTestRange(r.Header.Get("Range"))
			if !ok || start < 0 || end >= len(payload) || end < start {
				http.Error(w, "range required", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			rangeRequests.Add(1)
			body := payload[start : end+1]
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(body)
		default:
			http.NotFound(w, r)
		}
	}))
	return server
}

func saveDownloadResumeState(path string, state downloadResumeState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

func TestDownloadCheckpointQueuePersistsConcurrentCompletions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "resume.json")
	checkpoint, err := newDownloadCheckpoint(downloadResumeState{Version: 1, Size: 3}, nil)
	requireNoError(t, err, "build checkpoint")
	queue := downloadCheckpointQueue{checkpoint: &checkpoint, path: path}
	first := protocol.DownloadRange{Offset: 0, End: 0, Size: 1}
	last := protocol.DownloadRange{Offset: 2, End: 2, Size: 1}
	queue.enqueue(last, downloadTestRangeDigest([]byte("c")))
	queue.enqueue(first, downloadTestRangeDigest([]byte("a")))
	requireNoError(t, queue.flush(), "save two queued ranges")
	state := loadDownloadResumeState(path)
	if len(state.Completed) != 2 || !state.Completed["0-0"] || !state.Completed["2-2"] ||
		state.Digests["0-0"] != downloadTestRangeDigest([]byte("a")) || state.Digests["2-2"] != downloadTestRangeDigest([]byte("c")) {
		t.Fatalf("wrong ranges after shared save: %+v", state)
	}
	queue.path = filepath.Join(path, "unwritable") // parent is a regular file
	requireNoError(t, queue.flush(), "already saved range must not need a rewrite")
	queue.enqueue(protocol.DownloadRange{Offset: 1, End: 1, Size: 1}, downloadTestRangeDigest([]byte("b")))
	if err := queue.flush(); err == nil || queue.flush() != err {
		t.Fatal("all workers must observe the failed save")
	}
	if got := loadDownloadResumeState(path); len(got.Completed) != 2 || got.Completed["1-1"] {
		t.Fatalf("failed save changed the previous checkpoint: %+v", got)
	}
}

func TestDownloadCheckpointEscapesResumedDigest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "resume.json")
	digest := "quoted\"digest\\line\n"
	r := protocol.DownloadRange{Offset: 0, End: 0, Size: 1}
	checkpoint, err := newDownloadCheckpoint(downloadResumeState{
		Version: 1, Size: 1,
		Completed: map[string]bool{downloadRangeKey(r): true},
		Digests:   map[string]string{downloadRangeKey(r): digest},
	}, []protocol.DownloadRange{r})
	requireNoError(t, err, "build checkpoint")
	requireNoError(t, writeResumeCheckpoint(path, checkpoint.bytes), "save checkpoint")
	state := loadDownloadResumeState(path)
	if !state.Completed[downloadRangeKey(r)] || state.Digests[downloadRangeKey(r)] != digest {
		t.Fatalf("resumed state=%+v, want digest %q", state, digest)
	}
}

func TestDownloadCheckpointVisibleWhenWorkerReturns(t *testing.T) {
	const workers = 16
	path := filepath.Join(t.TempDir(), "resume.json")
	checkpoint, err := newDownloadCheckpoint(downloadResumeState{Version: 1, Size: workers}, nil)
	requireNoError(t, err, "build checkpoint")
	q := downloadCheckpointQueue{checkpoint: &checkpoint, path: path}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := int64(0); i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := protocol.DownloadRange{Offset: i, End: i, Size: 1}
			digest := downloadTestRangeDigest([]byte{byte(i)})
			<-start
			q.enqueue(r, digest)
			if err := q.flush(); err != nil {
				t.Error(err)
				return
			}
			// Simulate an interruption before this worker takes another job.
			q.writeMu.Lock()
			state := loadDownloadResumeState(path)
			q.writeMu.Unlock()
			key := downloadRangeKey(r)
			if !state.Completed[key] || state.Digests[key] != digest {
				t.Errorf("missing checkpoint for %s", key)
			}
		}()
	}
	close(start)
	wg.Wait()
}

type cancelAfterReadAt struct {
	io.ReaderAt
	cancel context.CancelFunc
	read   int
}

func (r *cancelAfterReadAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.ReaderAt.ReadAt(p, off)
	r.read += n
	r.cancel()
	return n, err
}

func TestDownloadCheckpointStopsReadingCanceledRange(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	data := []byte("abcdefgh")
	file := &cancelAfterReadAt{ReaderAt: bytes.NewReader(data), cancel: cancel}
	r := protocol.DownloadRange{Size: int64(len(data)), End: int64(len(data)) - 1}
	buf := make([]byte, 2)
	if downloadRangeDigestMatches(ctx, file, r, downloadTestRangeDigest(data), buf, sha256.New()) || file.read != len(buf) {
		t.Fatalf("canceled verification read %d bytes, want only the first buffer", file.read)
	}
}

type downloadGatedReaderAt struct {
	io.ReaderAt
	started chan struct{}
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	offsets []int64
}

func (r *downloadGatedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.once.Do(func() { close(r.started) })
	r.mu.Lock()
	r.offsets = append(r.offsets, off)
	r.mu.Unlock()
	<-r.release
	return r.ReaderAt.ReadAt(p, off)
}

func TestDownloadCheckpointVerificationOverlapsDisjointWrites(t *testing.T) {
	payload := []byte("abcdefgh")
	completed := protocol.DownloadRange{Index: 0, Offset: 0, End: 3, Size: 4}
	missing := protocol.DownloadRange{Index: 1, Offset: 4, End: 7, Size: 4}
	key := downloadRangeKey(completed)
	oldDigest := downloadTestRangeDigest([]byte("old!"))
	state := downloadResumeState{
		Completed: map[string]bool{key: true},
		Digests:   map[string]string{key: oldDigest},
	}
	reader := &downloadGatedReaderAt{
		ReaderAt: bytes.NewReader(payload),
		started:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	verifier := startDownloadCheckpointVerification(t.Context(), reader, []protocol.DownloadRange{completed}, state.Completed, state.Digests, nil)
	select {
	case <-reader.started:
	case <-time.After(time.Second):
		t.Fatal("verification did not start")
	}
	// A missing-range write is disjoint from the completed range being hashed.
	copy(payload[missing.Offset:], "WXYZ")
	if len(state.Completed) != 1 || !state.Completed[key] || state.Digests[key] != oldDigest {
		t.Fatalf("verification mutated state while running: %+v", state)
	}
	type verifyResult struct {
		invalid []string
		err     error
	}
	done := make(chan verifyResult, 1)
	go func() {
		invalid, err := verifier.wait()
		done <- verifyResult{invalid: invalid, err: err}
	}()
	select {
	case result := <-done:
		t.Fatalf("verification joined before release: invalid=%v err=%v", result.invalid, result.err)
	case <-time.After(20 * time.Millisecond):
	}
	close(reader.release)
	var result verifyResult
	select {
	case result = <-done:
	case <-time.After(time.Second):
		t.Fatal("verification did not join")
	}
	requireNoError(t, result.err, "verification")
	if len(result.invalid) != 1 || result.invalid[0] != key {
		t.Fatalf("invalid=%v, want [%s]", result.invalid, key)
	}
	if len(state.Completed) != 1 || !state.Completed[key] || state.Digests[key] != oldDigest {
		t.Fatalf("verification mutated state: %+v", state)
	}
	reader.mu.Lock()
	defer reader.mu.Unlock()
	for _, off := range reader.offsets {
		if off < completed.Offset || off >= completed.End+1 {
			t.Fatalf("verifier read offset %d outside completed range", off)
		}
	}
}

func TestDownloadCheckpointVerificationCancellationLeavesStateReadOnly(t *testing.T) {
	payload := []byte("abcdefgh")
	completed := protocol.DownloadRange{Index: 0, Offset: 0, End: 3, Size: 4}
	key := downloadRangeKey(completed)
	digest := downloadTestRangeDigest(payload[:4])
	state := downloadResumeState{
		Completed: map[string]bool{key: true},
		Digests:   map[string]string{key: digest},
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader := &downloadGatedReaderAt{
		ReaderAt: bytes.NewReader(payload),
		started:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	verifier := startDownloadCheckpointVerification(ctx, reader, []protocol.DownloadRange{completed}, state.Completed, state.Digests, nil)
	select {
	case <-reader.started:
	case <-time.After(time.Second):
		t.Fatal("verification did not start")
	}
	cancel()
	close(reader.release)
	invalid, err := verifier.wait()
	if !errors.Is(err, context.Canceled) || invalid != nil {
		t.Fatalf("canceled verification invalid=%v err=%v", invalid, err)
	}
	if len(state.Completed) != 1 || !state.Completed[key] || state.Digests[key] != digest {
		t.Fatalf("canceled verification mutated state: %+v", state)
	}
}

func BenchmarkVerifyDownloadCheckpoint(b *testing.B) {
	file, err := os.CreateTemp(b.TempDir(), "resume")
	if err != nil {
		b.Fatal(err)
	}
	defer file.Close()
	state := downloadResumeState{Completed: make(map[string]bool), Digests: make(map[string]string)}
	var plan protocol.DownloadPlan
	data := make([]byte, 10<<20)
	for i := 0; i < 12; i++ {
		rand.Read(data)
		if _, err := file.Write(data); err != nil {
			b.Fatal(err)
		}
		r := protocol.DownloadRange{Offset: plan.Size, Size: int64(len(data))}
		plan.Size += r.Size
		r.End = plan.Size - 1
		plan.Ranges = append(plan.Ranges, r)
		key := downloadRangeKey(r)
		state.Completed[key] = true
		state.Digests[key] = downloadTestRangeDigest(data)
	}
	b.SetBytes(plan.Size)
	for b.Loop() {
		if err := verifyDownloadCheckpoint(b.Context(), file, plan, &state, nil); err != nil {
			b.Fatal(err)
		}
		if len(state.Completed) != len(plan.Ranges) {
			b.Fatal("valid ranges rejected")
		}
	}
}

func TestDownloadCheckpointPreservesVerifiedRangesAcrossInterruptions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "resume.part")
	data := []byte("abcdefghijkl")
	requireNoError(t, os.WriteFile(path, data, 0o600), "seed part")
	file, err := os.Open(path)
	requireNoError(t, err, "open part")
	defer file.Close()
	plan := protocol.DownloadPlan{FileID: "test", ETag: `"quoted,\\\"<tag>"`, Size: int64(len(data))}
	for i := int64(0); i < plan.Size; i++ {
		plan.Ranges = append(plan.Ranges, protocol.DownloadRange{Offset: i, End: i, Size: 1})
	}
	state := downloadResumeState{Version: 1, FileID: plan.FileID, Size: plan.Size, ETag: plan.ETag}
	order := []int{9, 0, 10, 1, 8, 3, 11, 7, 2, 4, 5, 6}
	for _, batch := range [][]int{order[:3], order[3:]} {
		checkpoint, err := newDownloadCheckpoint(state, plan.Ranges)
		requireNoError(t, err, "build checkpoint")
		queue := downloadCheckpointQueue{checkpoint: &checkpoint, path: path + ".json"}
		for _, i := range batch {
			queue.enqueue(plan.Ranges[i], downloadTestRangeDigest(data[i:i+1]))
			requireNoError(t, queue.flush(), "persist range")
			got := loadDownloadResumeState(path + ".json")
			requireNoError(t, verifyDownloadCheckpoint(t.Context(), file, plan, &got, nil), "verify checkpoint")
			if got.Version != 1 || got.FileID != plan.FileID || got.Size != plan.Size || got.ETag != plan.ETag ||
				len(got.Completed) != len(state.Completed)+1 || !got.Completed[downloadRangeKey(plan.Ranges[i])] {
				t.Fatalf("bad checkpoint after range %d: %+v", i, got)
			}
			state = got
		}
	}
	data[3] ^= 1
	requireNoError(t, os.WriteFile(path, data, 0o600), "damage one byte")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := verifyDownloadCheckpoint(ctx, file, plan, &state, nil); !errors.Is(err, context.Canceled) || len(state.Completed) != len(data) {
		t.Fatalf("canceled verification changed progress or returned wrong error: %v", err)
	}
	requireNoError(t, verifyDownloadCheckpoint(t.Context(), file, plan, &state, nil), "verify damaged checkpoint")
	if len(state.Completed) != len(data)-1 || state.Completed[downloadRangeKey(plan.Ranges[3])] {
		t.Fatal("expected only the damaged byte to require refetch")
	}
}

func TestDownloadResumeAfterNoProgress(t *testing.T) {
	for _, tc := range []struct {
		name     string
		explicit bool
		cancel   bool
	}{
		{name: "recover"},
		{name: "cancel", cancel: true},
		{name: "explicit", explicit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const payload = "abcd"
			started := make(chan string, len(payload))
			release := make(chan struct{}, len(payload))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					return
				}
				key := r.Header.Get("Range")
				started <- key
				select {
				case <-r.Context().Done():
					return
				case <-release:
				}
				for i := range payload {
					if key == fmt.Sprintf("bytes=%d-%d", i, i) {
						w.WriteHeader(http.StatusPartialContent)
						_, _ = io.WriteString(w, payload[i:i+1])
						return
					}
				}
				http.Error(w, "unexpected range", http.StatusRequestedRangeNotSatisfiable)
			}))
			defer server.Close()
			plan := protocol.DownloadPlan{FileID: "Recover", Size: int64(len(payload)), Mirrors: []protocol.DownloadMirror{{URL: server.URL, SupportsRange: true, MaxParallel: 4}}}
			for i := range payload {
				plan.Ranges = append(plan.Ranges, protocol.DownloadRange{Index: i, Offset: int64(i), End: int64(i), Size: 1})
			}
			path := filepath.Join(t.TempDir(), "recover.bin")
			part := path + ".idoud.part"
			requireNoError(t, os.WriteFile(part, make([]byte, len(payload)), 0o600), "seed part")
			state := downloadResumeState{Version: 1, FileID: plan.FileID, Size: plan.Size, PendingAtStart: len(plan.Ranges)}
			requireNoError(t, saveDownloadResumeState(part+".json", state), "seed checkpoint")
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			d := &downloader{opts: options{parallel: 4, parallelExplicit: tc.explicit, requestTimeout: 4 * time.Second}, client: server.Client()}
			done := make(chan error, 1)
			go func() { done <- d.downloadPlanToFile(ctx, plan, &downloadDestination{path: path}) }()
			for i := range payload {
				if i == 2 && !tc.explicit {
					select {
					case key := <-started:
						t.Fatalf("started %s before the first range completed", key)
					case <-time.After(50 * time.Millisecond):
					}
					if tc.cancel {
						cancel()
						select {
						case err := <-done:
							if !errors.Is(err, context.Canceled) {
								t.Fatalf("cancel: %v", err)
							}
						case <-time.After(time.Second):
							t.Fatal("cancel waited for recovery timer")
						}
						return
					}
					release <- struct{}{}
				}
				select {
				case <-started:
				case err := <-done:
					t.Fatalf("early exit: %v", err)
				case <-time.After(time.Second):
					t.Fatalf("request %d blocked", i+1)
				}
			}
			close(release)
			requireNoError(t, <-done, "resume")
			got, err := os.ReadFile(path)
			requireNoError(t, err, "read output")
			if string(got) != payload {
				t.Fatalf("output=%q", got)
			}
		})
	}
}

func TestDownloadPlanToFileResumesOnlyMissingRanges(t *testing.T) {
	payload := []byte("abcdefgh")
	phaseOne := true
	requests := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rangeHeader := r.Header.Get("Range")
		requests[rangeHeader]++
		switch rangeHeader {
		case "bytes=0-3":
			w.Header().Set("Content-Range", "bytes 0-3/8")
			w.Header().Set("Content-Length", "4")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[:4])
		case "bytes=4-7":
			if phaseOne {
				http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Range", "bytes 4-7/8")
			w.Header().Set("Content-Length", "4")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[4:])
		default:
			http.Error(w, "unexpected range", http.StatusRequestedRangeNotSatisfiable)
		}
	}))
	defer server.Close()

	plan := protocol.DownloadPlan{
		FileID:   "Resume1",
		FileName: "resume.bin",
		Size:     int64(len(payload)),
		ETag:     `"resume-v1"`,
		Mirrors:  []protocol.DownloadMirror{{Index: 0, URL: server.URL, SupportsRange: true}},
		Ranges: []protocol.DownloadRange{
			{Index: 0, Offset: 0, End: 3, Size: 4, PrimaryMirror: 0},
			{Index: 1, Offset: 4, End: 7, Size: 4, PrimaryMirror: 0},
		},
	}
	outputPath := filepath.Join(t.TempDir(), "resume.bin")
	d := &downloader{opts: options{parallel: 1, retries: 0, requestTimeout: time.Second}, client: server.Client()}
	if err := d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: outputPath}); err == nil {
		t.Fatal("first interrupted download succeeded")
	}
	if _, err := os.Stat(outputPath + ".idoud.part"); err != nil {
		t.Fatalf("partial file missing: %v", err)
	}

	phaseOne = false
	requireNoError(t, d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: outputPath}), "resume download: %v")

	got, err := os.ReadFile(outputPath)
	requireNoError(t, err, "read output: %v")

	failIf(t, string(got) != string(payload), "output=%q", got)
	if requests["bytes=0-3"] != 1 {
		t.Fatalf("completed range was downloaded %d times", requests["bytes=0-3"])
	}
	if _, err := os.Stat(outputPath + ".idoud.part.json"); !os.IsNotExist(err) {
		t.Fatalf("checkpoint still exists: %v", err)
	}
}

func TestDownloadResumeOverlapReconcilesBeforeRefetch(t *testing.T) {
	payload := []byte("abcdefghijkl")
	ranges := []protocol.DownloadRange{
		{Index: 0, Offset: 0, End: 3, Size: 4, PrimaryMirror: 0},
		{Index: 1, Offset: 4, End: 7, Size: 4, PrimaryMirror: 0},
		{Index: 2, Offset: 8, End: 11, Size: 4, PrimaryMirror: 0},
	}
	outputPath := filepath.Join(t.TempDir(), "overlap.bin")
	partPath := outputPath + ".idoud.part"
	statePath := partPath + ".json"
	var mu sync.Mutex
	requests := make(map[int]int)
	var checkpointErr error
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start, end, ok := parseTestRange(r.Header.Get("Range"))
		if !ok || start < 0 || end < start || end >= len(payload) {
			http.Error(w, "range required", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		mu.Lock()
		requests[start]++
		mu.Unlock()
		if start == 4 {
			data, err := os.ReadFile(statePath)
			bad := ""
			if err != nil {
				bad = fmt.Sprintf("read checkpoint before refetch: %v", err)
			} else {
				var state downloadResumeState
				if err := json.Unmarshal(data, &state); err != nil {
					bad = fmt.Sprintf("decode checkpoint before refetch: %v", err)
				} else if !state.Completed["0-3"] || state.Completed["4-7"] || !state.Completed["8-11"] ||
					state.Digests["0-3"] == "" || state.Digests["4-7"] != "" || state.Digests["8-11"] == "" {
					bad = fmt.Sprintf("checkpoint before refetch=%+v", state)
				} else if n := bytes.Count(data, []byte(`"0-3"`)); n != 2 {
					bad = fmt.Sprintf("checkpoint key 0-3 occurrences=%d, want 2", n)
				} else if n := bytes.Count(data, []byte(`"4-7"`)); n != 0 {
					bad = fmt.Sprintf("checkpoint invalid key occurrences=%d, want 0", n)
				} else if n := bytes.Count(data, []byte(`"8-11"`)); n != 2 {
					bad = fmt.Sprintf("checkpoint key 8-11 occurrences=%d, want 2", n)
				}
			}
			if bad != "" {
				mu.Lock()
				checkpointErr = errors.New(bad)
				mu.Unlock()
			}
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}))
	defer server.Close()

	plan := protocol.DownloadPlan{
		FileID: "Overlap1", FileName: "overlap.bin", Size: int64(len(payload)), ETag: `"overlap-v1"`,
		Mirrors: []protocol.DownloadMirror{{Index: 0, URL: server.URL, MaxParallel: 2, SupportsRange: true}},
		Ranges:  ranges,
	}
	// Range 0 is valid, range 1 is stale despite its digest, range 2 is missing.
	requireNoError(t, os.WriteFile(partPath, []byte("abcdXXXX\x00\x00\x00\x00"), 0o600), "seed part")
	requireNoError(t, saveDownloadResumeState(statePath, downloadResumeState{
		Version: 1, FileID: plan.FileID, Size: plan.Size, ETag: plan.ETag,
		Completed: map[string]bool{"0-3": true, "4-7": true},
		Digests: map[string]string{
			"0-3": downloadTestRangeDigest(payload[0:4]),
			"4-7": downloadTestRangeDigest(payload[4:8]),
		},
	}), "seed checkpoint")

	var log bytes.Buffer
	ui := newTransferUI(transferUIConfig{enabled: true, plain: true, kind: "download", writer: &log})
	d := &downloader{opts: options{parallel: 2, retries: 0, requestTimeout: time.Second}, client: server.Client(), ui: ui}
	requireNoError(t, d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: outputPath}), "resume download")
	snapshot := ui.snapshot(time.Now(), 0)
	snapshot.elapsed = time.Second
	ui.plainDrawer()(time.Now(), snapshot, true)
	if !strings.Contains(log.String(), "4B already verified") || strings.Contains(log.String(), "8B already verified") ||
		!strings.Contains(log.String(), "completed_bytes=12 baseline_bytes=4") || !strings.Contains(log.String(), "completed_average_bps=8 ") ||
		!strings.Contains(log.String(), "completed_parts=3 total_parts=3") {
		t.Fatalf("resume counted stale or newly downloaded ranges as verified: %s", log.String())
	}
	got, err := os.ReadFile(outputPath)
	requireNoError(t, err, "read output")
	if !bytes.Equal(got, payload) {
		t.Fatalf("output=%q, want %q", got, payload)
	}
	mu.Lock()
	defer mu.Unlock()
	if checkpointErr != nil {
		t.Fatalf("checkpoint before refetch: %v", checkpointErr)
	}
	if requests[0] != 0 || requests[4] != 1 || requests[8] != 1 {
		t.Fatalf("range requests=%v, want valid range untouched and stale+missing fetched once", requests)
	}
	if _, err := os.Stat(statePath); !os.IsNotExist(err) {
		t.Fatalf("checkpoint still exists after publication: %v", err)
	}
}

func TestDownloadResumeOverlapCancelsOnWorkerError(t *testing.T) {
	payload := []byte("abcdefgh")
	completed := protocol.DownloadRange{Index: 0, Offset: 0, End: 3, Size: 4, PrimaryMirror: 0}
	missing := protocol.DownloadRange{Index: 1, Offset: 4, End: 7, Size: 4, PrimaryMirror: 0}
	started := make(chan struct{})
	var startOnce sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Header.Get("Range") != "bytes=4-7" {
			http.Error(w, "unexpected range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		startOnce.Do(func() { close(started) })
		<-r.Context().Done()
	}))
	defer server.Close()

	plan := protocol.DownloadPlan{
		FileID: "OverlapCancel", FileName: "cancel.bin", Size: int64(len(payload)), ETag: `"cancel-v1"`,
		Mirrors: []protocol.DownloadMirror{{Index: 0, URL: server.URL, SupportsRange: true}},
		Ranges:  []protocol.DownloadRange{completed, missing},
	}
	outputPath := filepath.Join(t.TempDir(), "cancel.bin")
	partPath := outputPath + ".idoud.part"
	requireNoError(t, os.WriteFile(partPath, []byte("abcd\x00\x00\x00\x00"), 0o600), "seed part")
	requireNoError(t, saveDownloadResumeState(partPath+".json", downloadResumeState{
		Version: 1, FileID: plan.FileID, Size: plan.Size, ETag: plan.ETag,
		Completed: map[string]bool{downloadRangeKey(completed): true},
		Digests:   map[string]string{downloadRangeKey(completed): downloadTestRangeDigest(payload[:4])},
	}), "seed checkpoint")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d := &downloader{opts: options{parallel: 1, retries: 0, requestTimeout: time.Second}, client: server.Client()}
	done := make(chan error, 1)
	go func() { done <- d.downloadPlanToFile(ctx, plan, &downloadDestination{path: outputPath}) }()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("early exit: %v", err)
	case <-time.After(time.Second):
		t.Fatal("missing range GET did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel error=%v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancel did not join transfer")
	}
	if _, err := os.Stat(outputPath); !os.IsNotExist(err) {
		t.Fatalf("published canceled download: %v", err)
	}
}

func TestRunDownloadUsesPlanRanges(t *testing.T) {
	payload := []byte("hello planned download")
	const fileID = "AbC123"
	const fileName = "file.bin"
	var rangeRequests atomic.Int64
	server := newDownloadPlanFixture(t, payload, fileID, fileName, &rangeRequests)
	defer server.Close()

	outputPath := filepath.Join(t.TempDir(), "out.bin")
	exitCode, stdout, stderr := captureRunOutput(t, []string{
		"--download",
		"--server", server.URL,
		"--parallel", "2",
		"--download-output", outputPath,
		server.URL + "/" + fileID + "/" + fileName,
	})
	failIf(t, exitCode != 0, "Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	failIf(t, stdout != outputPath+"\n", "stdout=%q, want output path", stdout)
	failIf(t, hasRangeReceipt(stderr), "stderr=%q, want no range receipts", stderr)
	got, err := os.ReadFile(outputPath)
	requireNoError(t, err, "ReadFile: %v")

	failIf(t, string(got) != string(payload), "downloaded body=%q", got)
	failIf(t, rangeRequests.Load() != 2, "rangeRequests=%d, want 2", rangeRequests.Load())

	plainOutputPath := filepath.Join(t.TempDir(), "plain-out.bin")
	exitCode, stdout, stderr = captureRunOutput(t, []string{
		"--download",
		"--non-interactive",
		"--server", server.URL,
		"--parallel", "2",
		"--download-output", plainOutputPath,
		server.URL + "/" + fileID + "/" + fileName,
	})
	failIf(t, exitCode != 0, "plain Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	failIf(t, stdout != plainOutputPath+"\n", "plain stdout=%q, want output path", stdout)
	for _, want := range []string{
		"idoud transfer=download event=start",
		"progress_semantics=disk_written",
		"event=info label=\"save\"",
		"event=complete result=success",
	} {
		failIf(t, !strings.Contains(stderr, want), "plain download stderr=%q, want %q", stderr, want)
	}
	failIf(t, strings.Contains(stderr, "\r") || strings.Contains(stderr, "\x1b["), "plain download stderr contains terminal controls: %q", stderr)
	failIf(t, rangeRequests.Load() != 4, "rangeRequests=%d after plain download, want 4", rangeRequests.Load())
}

func TestRunDownloadRedirectedResultModes(t *testing.T) {
	var hits atomic.Int64
	server := newDownloadPlanFixture(t, []byte("planned download"), "AbC123", "remote.bin", &hits)
	defer server.Close()
	for _, tc := range []struct {
		args []string
		mode string
	}{
		{[]string{"--no-progress"}, "path"},
		{[]string{"--progress=lines"}, "path"},
		{[]string{"-o", "url"}, "path"},
		{[]string{"-o=none"}, "none"},
		{[]string{"-o", "json"}, "json"},
	} {
		dest := filepath.Join(t.TempDir(), "local file.bin")
		args := append([]string{"-D", server.URL + "/AbC123/alias", "-O", dest}, tc.args...)
		code, stdout, stderr := captureRunOutput(t, args)
		if code != 0 {
			t.Fatalf("%v: exit %d: %s", tc.args, code, stderr)
		}
		switch tc.mode {
		case "path":
			if stdout != dest+"\n" {
				t.Errorf("%v: stdout=%q, want one local path", tc.args, stdout)
			}
		case "none":
			if stdout != "" {
				t.Errorf("suppressed output: %q", stdout)
			}
		case "json":
			result := decodeJSONEnvelope(t, stdout)
			if !result.OK || result.Result == nil || result.Result.Path != dest {
				t.Errorf("JSON download result: %s", stdout)
			}
		}
	}
}

func TestRunDownloadFallsBackThroughMirrorsInPlanOrder(t *testing.T) {
	payload := []byte("fallback mirror payload")
	const fileID = "Fail01"
	const fileName = "file.bin"
	var hits []string

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/files/"+fileID+"/download-plan":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version":        "multi-node-download-v1",
				"fileId":         fileID,
				"fileName":       fileName,
				"size":           len(payload),
				"chunkSize":      len(payload),
				"chunkCount":     1,
				"publicUrl":      server.URL + "/" + fileID + "/" + fileName,
				"downloadUrl":    server.URL + "/" + fileID + "/" + fileName + "?download=1",
				"etag":           `"failover"`,
				"acceptRanges":   "bytes",
				"assignmentMode": "weighted_round_robin_ranges",
				"mirrors": []map[string]any{
					{
						"index":         0,
						"nodeId":        "node-a",
						"url":           server.URL + "/mirror-a/" + fileID + "/" + fileName + "?download=1",
						"weight":        1,
						"maxParallel":   1,
						"supportsRange": true,
					},
					{
						"index":         1,
						"nodeId":        "node-b",
						"url":           server.URL + "/mirror-b/" + fileID + "/" + fileName + "?download=1",
						"weight":        1,
						"maxParallel":   1,
						"supportsRange": true,
					},
				},
				"ranges": []map[string]any{
					{"index": 0, "offset": 0, "end": len(payload) - 1, "size": len(payload), "primaryMirror": 1, "mirrorIndexes": []int{1, 0}},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/mirror-b/"+fileID+"/"+fileName:
			hits = append(hits, "mirror-b")
			http.Error(w, "temporary mirror failure", http.StatusServiceUnavailable)
		case r.Method == http.MethodGet && r.URL.Path == "/mirror-a/"+fileID+"/"+fileName:
			hits = append(hits, "mirror-a")
			start, end, ok := parseTestRange(r.Header.Get("Range"))
			if !ok || start != 0 || end != len(payload)-1 {
				http.Error(w, "range required", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	outputPath := filepath.Join(t.TempDir(), "out.bin")
	exitCode, stdout, stderr := captureRunOutput(t, []string{
		"--download",
		"--server", server.URL,
		"--parallel", "1",
		"--retries", "0",
		"--download-output", outputPath,
		server.URL + "/" + fileID + "/" + fileName,
	})
	failIf(t, exitCode != 0, "Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	got, err := os.ReadFile(outputPath)
	requireNoError(t, err, "ReadFile: %v")

	failIf(t, string(got) != string(payload), "downloaded body=%q", got)
	failIf(t, len(hits) != 2 || hits[0] != "mirror-b" || hits[1] != "mirror-a", "mirror hits=%v, want [mirror-b mirror-a]", hits)
}

func TestRunDownloadRejectsHTTP200ForRangedMirror(t *testing.T) {
	payload := []byte("range response must be partial")
	const fileID = "Part01"
	const fileName = "file.bin"
	var mirrorRequests int
	var gotRange string

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/files/"+fileID+"/download-plan":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version":        "multi-node-download-v1",
				"fileId":         fileID,
				"fileName":       fileName,
				"size":           len(payload),
				"chunkSize":      len(payload),
				"chunkCount":     1,
				"publicUrl":      server.URL + "/" + fileID + "/" + fileName,
				"downloadUrl":    server.URL + "/" + fileID + "/" + fileName + "?download=1",
				"etag":           `"partial-only"`,
				"acceptRanges":   "bytes",
				"assignmentMode": "single_mirror",
				"mirrors": []map[string]any{
					{
						"index":         0,
						"url":           server.URL + "/mirror/" + fileID + "/" + fileName + "?download=1",
						"weight":        1,
						"maxParallel":   1,
						"supportsRange": true,
					},
				},
				"ranges": []map[string]any{
					{"index": 0, "offset": 0, "end": len(payload) - 1, "size": len(payload), "primaryMirror": 0, "mirrorIndexes": []int{0}},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/mirror/"+fileID+"/"+fileName:
			mirrorRequests++
			gotRange = r.Header.Get("Range")
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	outputPath := filepath.Join(t.TempDir(), "out.bin")
	exitCode, stdout, stderr := captureRunOutput(t, []string{
		"--download",
		"--server", server.URL,
		"--parallel", "1",
		"--retries", "0",
		"--download-output", outputPath,
		server.URL + "/" + fileID + "/" + fileName,
	})
	failIf(t, exitCode == 0, "Run succeeded stdout=%q stderr=%q, want HTTP 200 ranged mirror rejection", stdout, stderr)
	failIf(t, !strings.Contains(stderr, "mirror returned http status 200"), "stderr=%q, want HTTP 200 rejection", stderr)
	failIf(t, mirrorRequests != 1, "mirrorRequests=%d, want 1", mirrorRequests)
	failIf(t, gotRange != "bytes=0-"+strconv.Itoa(len(payload)-1), "Range=%q", gotRange)
	if _, err := os.Stat(outputPath); !os.IsNotExist(err) {
		t.Fatalf("output file err=%v, want removed missing file", err)
	}
}

func TestRunDownloadCreatesEmptyFileWithoutMirrorRequest(t *testing.T) {
	const fileID = "Zero01"
	const fileName = "empty.bin"
	var mirrorRequests int

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/files/"+fileID+"/download-plan":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version":        "multi-node-download-v1",
				"fileId":         fileID,
				"fileName":       fileName,
				"size":           0,
				"chunkSize":      10485689,
				"chunkCount":     0,
				"publicUrl":      server.URL + "/" + fileID + "/" + fileName,
				"downloadUrl":    server.URL + "/" + fileID + "/" + fileName + "?download=1",
				"etag":           `"empty"`,
				"acceptRanges":   "bytes",
				"assignmentMode": "single_mirror",
				"mirrors": []map[string]any{
					{
						"index":         0,
						"url":           server.URL + "/mirror/" + fileID + "/" + fileName + "?download=1",
						"weight":        1,
						"maxParallel":   1,
						"supportsRange": true,
					},
				},
				"ranges": []map[string]any{},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/mirror/"+fileID+"/"+fileName:
			mirrorRequests++
			http.Error(w, "empty downloads must not request ranges", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	outputPath := filepath.Join(t.TempDir(), "empty.bin")
	exitCode, stdout, stderr := captureRunOutput(t, []string{
		"--download",
		"--server", server.URL,
		"--parallel", "4",
		"--download-output", outputPath,
		server.URL + "/" + fileID + "/" + fileName,
	})
	failIf(t, exitCode != 0, "Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	failIf(t, stdout != outputPath+"\n", "stdout=%q, want output path", stdout)
	failIf(t, mirrorRequests != 0, "mirrorRequests=%d, want 0", mirrorRequests)
	info, err := os.Stat(outputPath)
	requireNoError(t, err, "Stat output: %v")

	if info.Size() != 0 {
		t.Fatalf("output size=%d, want 0", info.Size())
	}
}

func TestRunDownloadHTTPErrorDoesNotExposePrivateProviderDetails(t *testing.T) {
	const fileID = "Private01"
	const fileName = "file.bin"
	privateBody := "vendor URL https://cdn.vendor.invalid/private/webhook bot token idou-master backend internal scheduler"

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/files/"+fileID+"/download-plan":
			http.Error(w, privateBody, http.StatusBadGateway)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	outputPath := filepath.Join(t.TempDir(), "out.bin")
	exitCode, stdout, stderr := captureRunOutput(t, []string{
		"--download",
		"--server", server.URL,
		"--resume-timeout", "1ms",
		"--download-output", outputPath,
		server.URL + "/" + fileID + "/" + fileName,
	})
	failIf(t, exitCode == 0, "Run succeeded stdout=%q stderr=%q, want download failure", stdout, stderr)
	failIf(t, stdout != "", "stdout=%q, want empty", stdout)
	failIf(t, !strings.Contains(stderr, "download failed") || !strings.Contains(stderr, "http status 502"), "stderr=%q, want generic download failure with status", stderr)
	assertNoPublicPrivateBoundaryTerms(t, "download error", stderr)
	if _, err := os.Stat(outputPath); !os.IsNotExist(err) {
		t.Fatalf("output file err=%v, want missing file", err)
	}
}

func TestDownloadPlanProbesDeadPrimariesAndUsesDirectStandby(t *testing.T) {
	payload := []byte("direct standby payload")
	var mu sync.Mutex
	healthHits := make(map[string]int)
	rangeHits := make(map[string]int)
	newMirror := func(name string, healthy bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch r.URL.Path {
			case "/v1/health":
				healthHits[name]++
				if !healthy {
					http.Error(w, "unavailable", http.StatusServiceUnavailable)
					return
				}
				w.WriteHeader(http.StatusOK)
			case "/file":
				rangeHits[name]++
				if !healthy {
					http.Error(w, "range must not reach failed route", http.StatusServiceUnavailable)
					return
				}
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload)))
				w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload)
			default:
				http.NotFound(w, r)
			}
		}))
	}
	primaryA := newMirror("primary-a", false)
	defer primaryA.Close()
	primaryB := newMirror("primary-b", false)
	defer primaryB.Close()
	standby := newMirror("standby", true)
	defer standby.Close()
	master := newMirror("master", true)
	defer master.Close()

	plan := protocol.DownloadPlan{
		FileID: "Standby1", FileName: "file.bin", Size: int64(len(payload)),
		Mirrors: []protocol.DownloadMirror{
			{Index: 0, URL: primaryA.URL + "/file", MaxParallel: 8, SupportsRange: true},
			{Index: 1, URL: primaryB.URL + "/file", MaxParallel: 8, SupportsRange: true},
			{Index: 2, URL: standby.URL + "/file", MaxParallel: 8, SupportsRange: true, FailoverPriority: 100},
			{Index: 3, URL: master.URL + "/file", MaxParallel: 2, SupportsRange: true, FailoverPriority: 10000},
		},
		Ranges: []protocol.DownloadRange{{Index: 0, Offset: 0, End: int64(len(payload) - 1), Size: int64(len(payload)), PrimaryMirror: 0, MirrorIndexes: []int{0, 1, 2, 3}}},
	}
	out := filepath.Join(t.TempDir(), "file.bin")
	d := &downloader{opts: options{parallel: 4, retries: 0, requestTimeout: time.Second}, client: http.DefaultClient}
	requireNoError(t, d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: out}), "downloadPlanToFile: %v")

	got, err := os.ReadFile(out)
	failIf(t, err != nil || string(got) != string(payload), "downloaded=%q err=%v", got, err)
	mu.Lock()
	defer mu.Unlock()
	for _, name := range []string{"primary-a", "primary-b", "standby", "master"} {
		if healthHits[name] != 1 {
			t.Fatalf("health hits %s=%d, want 1", name, healthHits[name])
		}
	}
	failIf(t, rangeHits["primary-a"] != 0 || rangeHits["primary-b"] != 0, "dead primaries received range requests: %v", rangeHits)
	failIf(t, rangeHits["standby"] != 1 || rangeHits["master"] != 0, "range hits=%v, want standby only", rangeHits)
}

func TestDownloadProgressRollsBackPartialRange(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Range", "bytes 0-7/8")
		w.Header().Set("Content-Length", "8")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("half"))
	}))
	defer server.Close()

	output, err := os.Create(filepath.Join(t.TempDir(), "partial.bin"))
	requireNoError(t, err, "")

	defer output.Close()
	ui := newTransferUI(transferUIConfig{})
	d := &downloader{
		opts:   options{requestTimeout: time.Second},
		client: server.Client(),
		ui:     ui,
	}
	_, err = d.downloadRangeOnce(context.Background(), output, protocol.DownloadMirror{URL: server.URL}, protocol.DownloadRange{Offset: 0, End: 7, Size: 8}, 8, "", 0, nil)
	fatalIf(t, err == nil, "partial range unexpectedly succeeded")
	if got := ui.transferred.Load(); got != 0 {
		t.Fatalf("partial failed range left progress at %d bytes, want 0", got)
	}
}

func parseTestRange(value string) (int, int, bool) {
	value = strings.TrimSpace(value)
	if !strings.HasPrefix(value, "bytes=") {
		return 0, 0, false
	}
	parts := strings.Split(strings.TrimPrefix(value, "bytes="), "-")
	if len(parts) != 2 {
		return 0, 0, false
	}
	start, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, 0, false
	}
	end, err := strconv.Atoi(parts[1])
	if err != nil {
		return 0, 0, false
	}
	return start, end, true
}

// TestRunDownloadPhaseSummaryIsBoundedAndVerboseOnly proves the phase totals
// are one bounded line per download and are gated on --verbose. It uses one
// healthy mirror so the only variable is wall-clock; assertions are on line
// count and field presence, not specific durations.
func TestRunDownloadPhaseSummaryIsBoundedAndVerboseOnly(t *testing.T) {
	payload := []byte("phase summary payload")
	const fileID = "Phase01"
	const fileName = "phase.bin"
	var rangeRequests atomic.Int64
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/files/"+fileID+"/download-plan":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"fileId": fileID, "fileName": fileName, "size": len(payload),
				"mirrors": []map[string]any{{
					"url":         server.URL + "/" + fileID + "/" + fileName + "?download=1",
					"maxParallel": 2, "supportsRange": true,
				}},
				"ranges": []map[string]any{
					{"index": 0, "offset": 0, "end": 9, "size": 10, "primaryMirror": 0},
					{"index": 1, "offset": 10, "end": len(payload) - 1, "size": len(payload) - 10, "primaryMirror": 0},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/"+fileID+"/"+fileName:
			start, end, ok := parseTestRange(r.Header.Get("Range"))
			if !ok || start < 0 || end < start || end >= len(payload) {
				http.Error(w, "range required", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			rangeRequests.Add(1)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[start : end+1])
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	quietOutput := filepath.Join(t.TempDir(), "quiet.bin")
	exitCode, stdout, stderr := captureRunOutput(t, []string{
		"--download", "--server", server.URL, "--parallel", "2",
		"--download-output", quietOutput, server.URL + "/" + fileID + "/" + fileName,
	})
	failIf(t, exitCode != 0, "quiet Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	failIf(t, strings.Contains(stderr, "download phase=summary"), "non-verbose download logged phase summary: %q", stderr)

	verboseOutput := filepath.Join(t.TempDir(), "verbose.bin")
	exitCode, stdout, stderr = captureRunOutput(t, []string{
		"--download", "--verbose", "--server", server.URL, "--parallel", "2",
		"--download-output", verboseOutput, server.URL + "/" + fileID + "/" + fileName,
	})
	failIf(t, exitCode != 0, "verbose Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	summaries := make([]string, 0, 1)
	for _, line := range strings.Split(strings.TrimSpace(stderr), "\n") {
		if strings.Contains(line, "download phase=summary") {
			summaries = append(summaries, line)
		}
	}
	failIf(t, len(summaries) != 1, "verbose phase summaries=%d, want 1: %q", len(summaries), stderr)
	for _, field := range []string{"plan=", "probe=", "transfer=", "queue=", "checkpoint=", "sync=", "publish="} {
		failIf(t, !strings.Contains(summaries[0], field), "phase summary %q missing %q", summaries[0], field)
	}
	got, err := os.ReadFile(verboseOutput)
	requireNoError(t, err, "read verbose output: %v")
	failIf(t, string(got) != string(payload), "verbose output=%q", got)
	failIf(t, rangeRequests.Load() != 4, "rangeRequests=%d, want 4", rangeRequests.Load())
}

// TestRunDownloadFullyResumedSkipsProbeAndCheckpoint is deterministic: two
// origins with health counters, a pre-seeded valid part/checkpoint covering
// every range, and mirrors that would fail any range request. A fully resumed
// download must publish the validated bytes, issue zero health probes and
// zero range requests, and remove the checkpoint only by atomic publication.
func TestRunDownloadFullyResumedSkipsProbeAndCheckpoint(t *testing.T) {
	payload := []byte("fully resumed payload bytes")
	const fileID = "ResumeAll"
	const fileName = "resume-all.bin"
	var healthRequests atomic.Int64
	var rangeRequests atomic.Int64

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/health":
			healthRequests.Add(1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/files/"+fileID+"/download-plan":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"fileId": fileID, "fileName": fileName, "size": len(payload), "etag": `"resume-all"`,
				"mirrors": []map[string]any{
					{"url": server.URL + "/mirror-a/" + fileID + "/" + fileName, "maxParallel": 2, "supportsRange": true},
					{"url": server.URL + "/mirror-b/" + fileID + "/" + fileName, "maxParallel": 2, "supportsRange": true},
				},
				"ranges": []map[string]any{
					{"index": 0, "offset": 0, "end": 9, "size": 10, "primaryMirror": 0},
					{"index": 1, "offset": 10, "end": len(payload) - 1, "size": len(payload) - 10, "primaryMirror": 1},
				},
			})
		case strings.HasPrefix(r.URL.Path, "/mirror-"):
			rangeRequests.Add(1)
			http.Error(w, "fully resumed download must not request ranges", http.StatusServiceUnavailable)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	outputPath := filepath.Join(t.TempDir(), fileName)
	partPath := outputPath + ".idoud.part"
	statePath := partPath + ".json"
	failIf(t, os.WriteFile(partPath, payload, 0o644) != nil, "seed part file")
	state := downloadResumeState{
		Version: 1, FileID: fileID, Size: int64(len(payload)), ETag: `"resume-all"`,
		Completed: map[string]bool{"0-9": true, "10-" + strconv.Itoa(len(payload)-1): true},
		Digests: map[string]string{
			"0-9":                                downloadTestRangeDigest(payload[:10]),
			"10-" + strconv.Itoa(len(payload)-1): downloadTestRangeDigest(payload[10:]),
		},
	}
	stateBytes, err := json.Marshal(state)
	requireNoError(t, err, "marshal checkpoint: %v")
	failIf(t, os.WriteFile(statePath, stateBytes, 0o644) != nil, "seed checkpoint")

	exitCode, stdout, stderr := captureRunOutput(t, []string{
		"--download", "--verbose", "--server", server.URL, "--parallel", "2",
		"--download-output", outputPath, server.URL + "/" + fileID + "/" + fileName,
	})
	failIf(t, exitCode != 0, "Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	failIf(t, stdout != outputPath+"\n", "stdout=%q, want output path", stdout)

	got, err := os.ReadFile(outputPath)
	requireNoError(t, err, "read output: %v")
	failIf(t, string(got) != string(payload), "output=%q, want %q", got, payload)
	failIf(t, healthRequests.Load() != 0, "health requests=%d, want 0", healthRequests.Load())
	failIf(t, rangeRequests.Load() != 0, "range requests=%d, want 0", rangeRequests.Load())
	if info, err := os.Stat(statePath); !os.IsNotExist(err) {
		t.Fatalf("checkpoint still exists after publication: %v (info=%v)", err, info)
	}
	if info, err := os.Stat(partPath); !os.IsNotExist(err) {
		t.Fatalf("part file still exists after publication: %v (info=%v)", err, info)
	}
	failIf(t, !strings.Contains(stderr, "download phase=summary"), "stderr=%q, want phase summary", stderr)
	// Route work is the deterministic gate: a rewrite of the checkpoint or a
	// probe would either reconfigure routes or rewrite bytes, and both are
	// proven absent by the zero health/range request counters and clean
	// publication above.
}

// TestRunDownloadFullyResumedOversizedPartTruncates covers a fully resumed
// checkpoint whose part file is longer than the planned size. Publication
// must truncate to the exact planned size without any probe or range work.
func TestRunDownloadFullyResumedOversizedPartTruncates(t *testing.T) {
	payload := []byte("oversized resume payload")
	const fileID = "ResumeOver"
	const fileName = "resume-over.bin"
	var healthRequests atomic.Int64
	var rangeRequests atomic.Int64

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/health":
			healthRequests.Add(1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/files/"+fileID+"/download-plan":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"fileId": fileID, "fileName": fileName, "size": len(payload),
				"mirrors": []map[string]any{
					{"url": server.URL + "/mirror-a/" + fileID + "/" + fileName, "maxParallel": 2, "supportsRange": true},
					{"url": server.URL + "/mirror-b/" + fileID + "/" + fileName, "maxParallel": 2, "supportsRange": true},
				},
				"ranges": []map[string]any{
					{"index": 0, "offset": 0, "end": 9, "size": 10, "primaryMirror": 0},
					{"index": 1, "offset": 10, "end": len(payload) - 1, "size": len(payload) - 10, "primaryMirror": 1},
				},
			})
		case strings.HasPrefix(r.URL.Path, "/mirror-"):
			rangeRequests.Add(1)
			http.Error(w, "fully resumed download must not request ranges", http.StatusServiceUnavailable)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	outputPath := filepath.Join(t.TempDir(), fileName)
	partPath := outputPath + ".idoud.part"
	statePath := partPath + ".json"
	oversized := append(append([]byte(nil), payload...), []byte("STALE-EXTRA-BYTES")...)
	failIf(t, os.WriteFile(partPath, oversized, 0o644) != nil, "seed oversized part file")
	state := downloadResumeState{
		Version: 1, FileID: fileID, Size: int64(len(payload)),
		Completed: map[string]bool{"0-9": true, "10-" + strconv.Itoa(len(payload)-1): true},
		Digests: map[string]string{
			"0-9":                                downloadTestRangeDigest(payload[:10]),
			"10-" + strconv.Itoa(len(payload)-1): downloadTestRangeDigest(payload[10:]),
		},
	}
	stateBytes, err := json.Marshal(state)
	requireNoError(t, err, "marshal checkpoint: %v")
	failIf(t, os.WriteFile(statePath, stateBytes, 0o644) != nil, "seed checkpoint")

	exitCode, stdout, stderr := captureRunOutput(t, []string{
		"--download", "--server", server.URL, "--parallel", "2",
		"--download-output", outputPath, server.URL + "/" + fileID + "/" + fileName,
	})
	failIf(t, exitCode != 0, "Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	failIf(t, stdout != outputPath+"\n", "stdout=%q, want output path", stdout)

	got, err := os.ReadFile(outputPath)
	requireNoError(t, err, "read output: %v")
	failIf(t, string(got) != string(payload), "output=%q, want exact %d-byte payload", got, len(payload))
	failIf(t, healthRequests.Load() != 0, "health requests=%d, want 0", healthRequests.Load())
	failIf(t, rangeRequests.Load() != 0, "range requests=%d, want 0", rangeRequests.Load())
}

// TestDownloadResumeRejectsFullSizeStalePart pins checkpoint integrity. A
// checkpoint that marks every range complete is not enough to publish a
// same-length part file: each resumed range must match the digest recorded
// when its bytes were written. A stale part, a legacy checkpoint without
// digests, and a partially stale part are refetched; a matching checkpoint is
// the control that still publishes without any range GET.
func TestDownloadResumeRejectsFullSizeStalePart(t *testing.T) {
	payload := make([]byte, 96)
	for i := range payload {
		payload[i] = byte(i*7 + 3)
	}
	ranges := []protocol.DownloadRange{
		{Index: 0, Offset: 0, End: 31, Size: 32, PrimaryMirror: 0},
		{Index: 1, Offset: 32, End: 63, Size: 32, PrimaryMirror: 0},
		{Index: 2, Offset: 64, End: 95, Size: 32, PrimaryMirror: 0},
	}
	rangeDigest := func(r protocol.DownloadRange) string {
		return downloadTestRangeDigest(payload[r.Offset : r.End+1])
	}
	allDigests := make(map[string]string, len(ranges))
	for _, r := range ranges {
		allDigests[downloadRangeKey(r)] = rangeDigest(r)
	}
	stale := bytes.Repeat([]byte{0xa5}, len(payload))
	partial := bytes.Repeat([]byte{0xa5}, len(payload))
	copy(partial, payload[:32])

	for _, tc := range []struct {
		name       string
		part       []byte
		digests    map[string]string
		wantRanges map[int]bool
	}{
		{
			name:       "mismatched digests refetch every range",
			part:       stale,
			digests:    allDigests,
			wantRanges: map[int]bool{0: true, 1: true, 2: true},
		},
		{
			name:       "legacy checkpoint without digests refetches every range",
			part:       stale,
			digests:    nil,
			wantRanges: map[int]bool{0: true, 1: true, 2: true},
		},
		{
			name:       "verified range is kept while stale ranges are refetched",
			part:       partial,
			digests:    map[string]string{downloadRangeKey(ranges[0]): rangeDigest(ranges[0])},
			wantRanges: map[int]bool{1: true, 2: true},
		},
		{
			name:       "matching checkpoint publishes without range GETs",
			part:       payload,
			digests:    allDigests,
			wantRanges: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			requests := make(map[int]int)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				start, end, ok := parseTestRange(r.Header.Get("Range"))
				if !ok || start < 0 || end < start || end >= len(payload) {
					http.Error(w, "range required", http.StatusRequestedRangeNotSatisfiable)
					return
				}
				mu.Lock()
				requests[start]++
				mu.Unlock()
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
				w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload[start : end+1])
			}))
			defer server.Close()

			plan := protocol.DownloadPlan{
				FileID: "StalePart1", FileName: "stale.bin", Size: int64(len(payload)), ETag: `"stale-v1"`,
				Mirrors: []protocol.DownloadMirror{{Index: 0, URL: server.URL, MaxParallel: 3, SupportsRange: true}},
				Ranges:  ranges,
			}
			outputPath := filepath.Join(t.TempDir(), "stale.bin")
			partPath := outputPath + ".idoud.part"
			statePath := partPath + ".json"
			failIf(t, os.WriteFile(partPath, tc.part, 0o644) != nil, "seed part file")
			completed := make(map[string]bool, len(ranges))
			for _, r := range ranges {
				completed[downloadRangeKey(r)] = true
			}
			requireNoError(t, saveDownloadResumeState(statePath, downloadResumeState{
				Version: 1, FileID: plan.FileID, Size: plan.Size, ETag: plan.ETag,
				Completed: completed, Digests: tc.digests,
			}), "seed checkpoint: %v")

			d := &downloader{opts: options{parallel: 3, retries: 0, requestTimeout: 2 * time.Second}, client: server.Client()}
			requireNoError(t, d.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: outputPath}), "downloadPlanToFile: %v")
			got, err := os.ReadFile(outputPath)
			requireNoError(t, err, "read output: %v")
			if !bytes.Equal(got, payload) {
				t.Fatalf("output=%x, want %x", got, payload)
			}
			mu.Lock()
			defer mu.Unlock()
			if tc.wantRanges == nil {
				if len(requests) != 0 {
					t.Fatalf("range requests=%v, want none", requests)
				}
			} else {
				for index, r := range ranges {
					want := 0
					if tc.wantRanges[index] {
						want = 1
					}
					if got := requests[int(r.Offset)]; got != want {
						t.Fatalf("range %d requests=%d, want %d (all=%v)", index, got, want, requests)
					}
				}
			}
			if _, err := os.Stat(statePath); !os.IsNotExist(err) {
				t.Fatalf("checkpoint still exists after publication: %v", err)
			}
		})
	}
}

// finalByteErrorReader returns every payload byte and reports err on the same
// Read that completes the payload. A net/http body can surface a transport or
// checksum failure that way; io.CopyN used to discard it whenever the byte
// count was exact.
type finalByteErrorReader struct {
	data []byte
	err  error
}

func (r *finalByteErrorReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, r.err
	}
	return n, nil
}

func (r *finalByteErrorReader) Close() error { return nil }

func TestDownloadFinalByteReadErrorIsNotCheckpointed(t *testing.T) {
	payload := []byte("final-byte")
	finalErr := errors.New("transport failed on final byte")
	rangeSpec := protocol.DownloadRange{Index: 0, Offset: 0, End: int64(len(payload) - 1), Size: int64(len(payload)), PrimaryMirror: 0}
	plan := protocol.DownloadPlan{
		FileID: "FinalByte1", FileName: "final.bin", Size: int64(len(payload)), ETag: `"v1"`,
		Mirrors: []protocol.DownloadMirror{{Index: 0, URL: "https://mirror.example/final.bin", MaxParallel: 1, SupportsRange: true}},
		Ranges:  []protocol.DownloadRange{rangeSpec},
	}
	rangeResponse := func(body io.ReadCloser) *http.Response {
		return &http.Response{
			StatusCode:    http.StatusPartialContent,
			ContentLength: int64(len(payload)),
			Header: http.Header{
				"Content-Range": []string{fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload))},
			},
			Body: body,
		}
	}
	failing := &downloader{
		opts: options{parallel: 1, retries: 0, requestTimeout: time.Second},
		client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return rangeResponse(&finalByteErrorReader{data: append([]byte(nil), payload...), err: finalErr}), nil
		})},
	}
	outputPath := filepath.Join(t.TempDir(), "final.bin")
	statePath := outputPath + ".idoud.part.json"
	err := failing.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: outputPath})
	if !errors.Is(err, finalErr) {
		t.Fatalf("downloadPlanToFile error=%v, want final-byte read error", err)
	}
	state := loadDownloadResumeState(statePath)
	key := downloadRangeKey(rangeSpec)
	failIf(t, state.Completed[key], "failed range was checkpointed as completed")
	failIf(t, state.Digests[key] != "", "failed range checkpointed digest %q", state.Digests[key])

	// The part file already holds every byte, but without a checkpoint digest
	// the next attempt must refetch the range instead of trusting those bytes.
	var refetches atomic.Int64
	healthy := &downloader{
		opts: options{parallel: 1, retries: 0, requestTimeout: time.Second},
		client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			refetches.Add(1)
			return rangeResponse(io.NopCloser(bytes.NewReader(payload))), nil
		})},
	}
	requireNoError(t, healthy.downloadPlanToFile(context.Background(), plan, &downloadDestination{path: outputPath}), "resume download: %v")
	failIf(t, refetches.Load() != 1, "range requests=%d, want 1", refetches.Load())
	got, err := os.ReadFile(outputPath)
	requireNoError(t, err, "read output: %v")
	failIf(t, !bytes.Equal(got, payload), "output=%q, want %q", got, payload)
}

// TestDownloadAdaptiveWorkersUseRealTransport runs the production client
// construction path against a loopback server. A plan that advertises more
// than the legacy 32 slots on one node origin must actually open those range
// GETs: the per-origin route gate still enforces maxParallel, but the shared
// transport's connection bound must not be lower than the adaptive ceiling.
func TestDownloadAdaptiveWorkersUseRealTransport(t *testing.T) {
	const (
		fileID   = "AdaptiveTransport1"
		fileName = "adaptive-transport.bin"
		workers  = 48
	)
	payload := make([]byte, workers)
	for i := range payload {
		payload[i] = byte(i)
	}
	ranges := make([]map[string]any, workers)
	for i := range ranges {
		ranges[i] = map[string]any{"index": i, "offset": i, "end": i, "size": 1, "primaryMirror": 0}
	}

	var active, peak, requests atomic.Int64
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	fallback := time.AfterFunc(5*time.Second, releaseAll)
	defer fallback.Stop()

	var nodeServer, masterServer *httptest.Server
	nodeServer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/health":
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/files/"+fileID+"/download-plan":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"fileId": fileID, "fileName": fileName, "size": workers,
				"mirrors": []map[string]any{
					{"index": 0, "nodeId": "node", "url": nodeServer.URL + "/file", "maxParallel": workers, "supportsRange": true, "failoverPriority": 1},
					{"index": 1, "url": masterServer.URL + "/file?fallback=master", "maxParallel": 4, "supportsRange": true},
				},
				"ranges": ranges,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/file":
			start, end, ok := parseTestRange(r.Header.Get("Range"))
			if !ok || start != end || start < 0 || end >= workers {
				http.Error(w, "range required", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			requests.Add(1)
			n := active.Add(1)
			for {
				old := peak.Load()
				if n <= old || peak.CompareAndSwap(old, n) {
					break
				}
			}
			if n == workers {
				releaseAll()
			}
			<-release
			active.Add(-1)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, workers))
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[start : end+1])
		default:
			http.NotFound(w, r)
		}
	}))
	defer nodeServer.Close()
	masterServer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Error(w, "node mirror must serve every range", http.StatusServiceUnavailable)
	}))
	defer masterServer.Close()

	outputPath := filepath.Join(t.TempDir(), fileName)
	exitCode, stdout, stderr := captureRunOutput(t, []string{
		"--download", "--server", nodeServer.URL, "--download-output", outputPath,
		nodeServer.URL + "/" + fileID + "/" + fileName,
	})
	if exitCode != 0 {
		t.Fatalf("Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	}
	if stdout != outputPath+"\n" {
		t.Fatalf("stdout=%q, want output path", stdout)
	}
	if got := peak.Load(); got != workers {
		t.Fatalf("peak range concurrency=%d, want %d (transport capped the adaptive workers)", got, workers)
	}
	got, err := os.ReadFile(outputPath)
	requireNoError(t, err, "read output: %v")
	failIf(t, !bytes.Equal(got, payload), "output=%q, want %q", got, payload)
	failIf(t, requests.Load() != workers, "range requests=%d, want %d", requests.Load(), workers)
}
