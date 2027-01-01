package cli

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

type stdoutTestServer struct {
	payload []byte
	order   []protocol.DownloadRange
	body    func(r protocol.DownloadRange, w http.ResponseWriter)
	server  *httptest.Server
}

func (s *stdoutTestServer) start(t *testing.T, id string, name string) {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/files/"+id+"/download-plan":
			w.Header().Set("Content-Type", "application/json")
			ranges := make([]map[string]any, 0, len(s.order))
			for _, spec := range s.order {
				ranges = append(ranges, map[string]any{
					"index": spec.Index, "offset": spec.Offset, "end": spec.End,
					"size": spec.Size, "primaryMirror": 0, "mirrorIndexes": []int{0},
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version": "multi-node-download-v1", "fileId": id, "fileName": name,
				"size": len(s.payload), "etag": `"stdout-test"`, "acceptRanges": "bytes",
				"assignmentMode": "single_mirror",
				"mirrors": []map[string]any{{
					"index": 0, "url": srv.URL + "/" + id + "/" + name + "?download=1",
					"weight": 1, "maxParallel": 8, "supportsRange": true,
				}},
				"ranges": ranges,
			})
		case strings.HasPrefix(r.URL.Path, "/"+id+"/"):
			header := r.Header.Get("Range")
			var spec protocol.DownloadRange
			found := false
			for _, candidate := range s.order {
				if header == fmt.Sprintf("bytes=%d-%d", candidate.Offset, candidate.End) {
					spec, found = candidate, true
					break
				}
			}
			if !found {
				http.Error(w, "unexpected range", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			if s.body != nil {
				s.body(spec, w)
				return
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", spec.Offset, spec.End, len(s.payload)))
			w.Header().Set("Content-Length", strconv.FormatInt(spec.Size, 10))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(s.payload[spec.Offset : spec.End+1])
		default:
			http.NotFound(w, r)
		}
	}))
	s.server = srv
	t.Cleanup(srv.Close)
}

func stdoutTestRanges(payload []byte, chunk int) []protocol.DownloadRange {
	var ranges []protocol.DownloadRange
	for start := 0; start < len(payload); start += chunk {
		end := start + chunk - 1
		if end >= len(payload) {
			end = len(payload) - 1
		}
		ranges = append(ranges, protocol.DownloadRange{
			Index: len(ranges), Offset: int64(start), End: int64(end),
			Size: int64(end - start + 1), PrimaryMirror: 0, MirrorIndexes: []int{0},
		})
	}
	return ranges
}

func TestDownloadStdoutConcurrentSlots(t *testing.T) {
	const size = 65539
	payload := make([]byte, 17*size+23)
	for i := range payload {
		payload[i] = byte(i/size + i%251)
	}
	srv := &stdoutTestServer{payload: payload, order: stdoutTestRanges(payload, size)}
	srv.start(t, "Slots01", "slots.bin")
	d := &downloader{opts: options{parallel: 4, requestTimeout: 3 * time.Second, downloadStdout: true}, client: srv.server.Client()}
	var out bytes.Buffer
	err := d.downloadPlanToStdout(t.Context(), protocol.DownloadPlan{
		FileID: "Slots01", FileName: "slots.bin", Size: int64(len(payload)), Ranges: srv.order,
		Mirrors: []protocol.DownloadMirror{{URL: srv.server.URL + "/Slots01/slots.bin", SupportsRange: true, MaxParallel: 4}},
	}, &out)
	if err != nil || !bytes.Equal(out.Bytes(), payload) {
		t.Fatalf("stdout: %d bytes, err=%v", out.Len(), err)
	}
}

func TestDownloadStdoutOrderedMultiRange(t *testing.T) {
	payload := []byte("stdout-download-exact-ordered-payload-0123456789")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	later := make(chan struct{})
	ranges := stdoutTestRanges(payload, 7)
	// Unordered plan and a blocked front range: the second response must
	// arrive before the first can finish, but stdout must still start at 0.
	ranges[0], ranges[1] = ranges[1], ranges[0]
	srv := &stdoutTestServer{payload: payload, order: ranges, body: func(r protocol.DownloadRange, w http.ResponseWriter) {
		if r.Index == 0 {
			select {
			case <-later:
			case <-ctx.Done():
				return
			}
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", r.Offset, r.End, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[r.Offset : r.End+1])
		if r.Index == 1 {
			w.(http.Flusher).Flush()
			close(later)
		}
	}}
	srv.start(t, "Stdout1", "stdout.bin")
	var buf bytes.Buffer
	d := &downloader{opts: options{parallel: 4, retries: 0, requestTimeout: 3 * time.Second, downloadStdout: true}, client: srv.server.Client()}
	requireNoError(t, d.downloadPlanToStdout(ctx, protocol.DownloadPlan{
		FileID: "Stdout1", FileName: "stdout.bin", Size: int64(len(payload)),
		Mirrors: []protocol.DownloadMirror{{Index: 0, URL: srv.server.URL + "/Stdout1/stdout.bin", SupportsRange: true, MaxParallel: 8}},
		Ranges:  srv.order,
	}, &buf), "stdout download")
	failIf(t, !bytes.Equal(buf.Bytes(), payload), "stdout=%q want %q", buf.Bytes(), payload)
}

func TestDownloadRetriesOnlyTruncatedTail(t *testing.T) {
	for _, stdout := range []bool{false, true} {
		t.Run(fmt.Sprintf("stdout=%t", stdout), func(t *testing.T) {
			payload := []byte("0123456789abcdeflast")
			srv := &stdoutTestServer{payload: payload, order: stdoutTestRanges(payload, 8)}
			var hits [3]atomic.Int32
			srv.body = func(r protocol.DownloadRange, w http.ResponseWriter) {
				attempt := hits[r.Index].Add(1)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", r.Offset, r.End, len(payload)))
				w.Header().Set("Content-Length", strconv.FormatInt(r.Size, 10))
				w.WriteHeader(http.StatusPartialContent)
				if r.Index == 2 && attempt == 1 {
					_, _ = io.WriteString(w, "bad")
					return
				}
				_, _ = w.Write(payload[r.Offset : r.End+1])
			}
			srv.start(t, "Tail01", "tail.bin")
			plan := protocol.DownloadPlan{
				FileID: "Tail01", FileName: "tail.bin", Size: int64(len(payload)), Ranges: srv.order,
				Mirrors: []protocol.DownloadMirror{{URL: srv.server.URL + "/Tail01/tail.bin", SupportsRange: true, MaxParallel: 3}},
			}
			ui := newTransferUI(transferUIConfig{enabled: true, kind: "download"})
			d := &downloader{opts: options{parallel: 3, retries: 1, requestTimeout: time.Second, downloadStdout: stdout}, client: srv.server.Client(), ui: ui}
			var got bytes.Buffer
			if stdout {
				requireNoError(t, d.downloadPlanToStdout(t.Context(), plan, &got), "stdout: %v")
			} else {
				dst := &downloadDestination{path: t.TempDir() + "/tail.bin"}
				requireNoError(t, d.downloadPlanToFile(t.Context(), plan, dst), "file: %v")
				data, err := os.ReadFile(dst.path)
				requireNoError(t, err, "read: %v")
				got.Write(data)
			}
			s := ui.snapshot(time.Now(), 0)
			if s.retries != 1 || s.transferred != int64(len(payload)) || s.completedChunks != 3 || s.inFlight != 0 || s.retryWaiters != 0 {
				t.Fatalf("one tail retry must not inflate progress or leave pending work: %+v", s)
			}
			if !bytes.Equal(got.Bytes(), payload) || hits[0].Load() != 1 || hits[1].Load() != 1 || hits[2].Load() != 2 {
				t.Fatalf("output=%q requests=%d/%d/%d", got.Bytes(), hits[0].Load(), hits[1].Load(), hits[2].Load())
			}
		})
	}
}

func TestDownloadStdoutRejectsInvalidRangeResponses(t *testing.T) {
	payload := []byte("abcdefghijklmnopqrstuvwxyz")
	cases := []struct {
		name string
		body func(protocol.DownloadRange, http.ResponseWriter)
	}{
		{"missing", func(r protocol.DownloadRange, w http.ResponseWriter) {
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[r.Offset : r.End+1])
		}},
		{"shifted", func(r protocol.DownloadRange, w http.ResponseWriter) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", r.Offset+1, r.End+1, len(payload)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[r.Offset+1 : r.End+2])
		}},
		{"wildcard", func(r protocol.DownloadRange, w http.ResponseWriter) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/*", r.Offset, r.End))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[r.Offset : r.End+1])
		}},
		{"encoded", func(r protocol.DownloadRange, w http.ResponseWriter) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", r.Offset, r.End, len(payload)))
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[r.Offset : r.End+1])
		}},
		{"full-body", func(r protocol.DownloadRange, w http.ResponseWriter) {
			_, _ = w.Write(payload)
		}},
		{"short", func(r protocol.DownloadRange, w http.ResponseWriter) {
			body := bytes.Repeat([]byte("a"), int(r.Size)-1)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", r.Offset, r.End, len(payload)))
			w.WriteHeader(http.StatusPartialContent)
			w.(http.Flusher).Flush()
			_, _ = w.Write(body)
		}},
		{"trailing", func(r protocol.DownloadRange, w http.ResponseWriter) {
			body := append(bytes.Repeat([]byte("b"), int(r.Size)), 'z')
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", r.Offset, r.End, len(payload)))
			w.WriteHeader(http.StatusPartialContent)
			w.(http.Flusher).Flush()
			_, _ = w.Write(body)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := &stdoutTestServer{payload: payload, order: stdoutTestRanges(payload, 6), body: tc.body}
			srv.start(t, "Bad"+tc.name, "bad.bin")
			var buf bytes.Buffer
			d := &downloader{opts: options{parallel: 1, retries: 0, requestTimeout: 3 * time.Second, downloadStdout: true}, client: srv.server.Client()}
			err := d.downloadPlanToStdout(context.Background(), protocol.DownloadPlan{
				FileID: "Bad" + tc.name, FileName: "bad.bin", Size: int64(len(payload)),
				Mirrors: []protocol.DownloadMirror{{Index: 0, URL: srv.server.URL + "/Bad" + tc.name + "/bad.bin", SupportsRange: true, MaxParallel: 8}},
				Ranges:  srv.order,
			}, &buf)
			if err == nil || buf.Len() != 0 {
				t.Fatalf("%s: err=%v, stdout=%q; want failure without output", tc.name, err, buf.Bytes())
			}
		})
	}
}

func TestDownloadStdoutRangeMetadata(t *testing.T) {
	const tag = `"current"`
	for _, tc := range []struct {
		name    string
		header  string
		trailer []string
		valid   bool
	}{
		{"matching", "", []string{tag}, true},
		{"stale", "", []string{`"old"`}, false},
		{"duplicate", "", []string{tag, tag}, false},
		{"both", tag, []string{tag}, false},
		{"multipart", tag, nil, false},
		{"signed", tag, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Range", "ByTeS 0-3/4")
				if tc.name == "signed" {
					w.Header().Set("Content-Range", "bytes +0-3/4")
				}
				if tc.name == "multipart" {
					w.Header().Set("Content-Type", "multipart/byteranges; boundary=x")
				}
				if tc.header != "" {
					w.Header().Set("ETag", tc.header)
				}
				if len(tc.trailer) > 0 {
					w.Header().Set("Trailer", "ETag")
				}
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, "data")
				for _, v := range tc.trailer {
					w.Header().Add("ETag", v)
				}
			}))
			defer server.Close()
			d := downloader{opts: options{parallel: 1, requestTimeout: time.Second, downloadStdout: true}, client: server.Client()}
			plan := protocol.DownloadPlan{Size: 4, ETag: tag,
				Mirrors: []protocol.DownloadMirror{{URL: server.URL, SupportsRange: true}},
				Ranges:  []protocol.DownloadRange{{End: 3, Size: 4}}}
			var buf bytes.Buffer
			err := d.downloadPlanToStdout(t.Context(), plan, &buf)
			if tc.valid && (err != nil || buf.String() != "data") || !tc.valid && (err == nil || buf.Len() != 0) {
				t.Fatalf("output=%q, err=%v", buf.Bytes(), err)
			}
		})
	}
}

type failingStdoutWriter struct{}

func (failingStdoutWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestDownloadStdoutClosedOutput(t *testing.T) {
	payload := []byte("closed-output-payload")
	srv := &stdoutTestServer{payload: payload, order: stdoutTestRanges(payload, 5)}
	srv.start(t, "Closed1", "closed.bin")
	d := &downloader{opts: options{parallel: 2, retries: 0, requestTimeout: 3 * time.Second, downloadStdout: true}, client: srv.server.Client()}
	err := d.downloadPlanToStdout(context.Background(), protocol.DownloadPlan{
		FileID: "Closed1", FileName: "closed.bin", Size: int64(len(payload)),
		Mirrors: []protocol.DownloadMirror{{Index: 0, URL: srv.server.URL + "/Closed1/closed.bin", SupportsRange: true, MaxParallel: 8}},
		Ranges:  srv.order,
	}, failingStdoutWriter{})
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("err=%v, want stdout write failure", err)
	}
}

func TestDownloadStdoutCreatesNoFilesystemPaths(t *testing.T) {
	payload := []byte("diskless-payload")
	srv := &stdoutTestServer{payload: payload, order: stdoutTestRanges(payload, 4)}
	srv.start(t, "Nofs1", "nofs.bin")
	dir := t.TempDir()
	old, err := os.Getwd()
	requireNoError(t, err, "getwd")
	requireNoError(t, os.Chdir(dir), "chdir")
	t.Cleanup(func() { _ = os.Chdir(old) })
	for _, mode := range []string{"auto", "plain"} {
		exitCode, stdout, stderr := captureRunOutput(t, []string{
			"--download", "--server", srv.server.URL, "--parallel", "2", "--progress", mode,
			"--download-output", "-", srv.server.URL + "/Nofs1/nofs.bin",
		})
		failIf(t, exitCode != 0, "exit=%d stderr=%q", exitCode, stderr)
		failIf(t, stdout != string(payload), "stdout=%q want %q", stdout, payload)
		want := fmt.Sprintf("event=complete result=success progress_semantics=stdout_written completed_bytes=%d", len(payload))
		if mode == "plain" && (!strings.Contains(stderr, want) || strings.Contains(stderr, "disk_written")) {
			t.Fatalf("stdout progress: %s", stderr)
		}
	}
	entries, err := os.ReadDir(dir)
	requireNoError(t, err, "readdir")
	failIf(t, len(entries) != 0, "created files: %v", entries)
}

func TestDownloadStdoutRejectsIncompatibleFlags(t *testing.T) {
	for _, args := range [][]string{
		{"--download", "--download-output", "-", "--output", "json", "AbC123"},
		{"--download", "--download-output", "-", "--json", "AbC123"},
		{"-D", "-O", "-", "-R", "1s", "AbC123"},
		{"-D", "-O=-", "--invalid", "-o=json", "AbC123"},
		{"--invalid", "--json", "--download-output=-", "-D", "AbC123"},
		{"--download-output", "-", "file.bin"},
	} {
		exit, stdout, stderr := captureRunOutput(t, args)
		if exit != 2 || stdout != "" || stderr == "" {
			t.Fatalf("args=%v exit=%d stdout=%q stderr=%q; want usage error without stdout", args, exit, stdout, stderr)
		}
	}
}

func TestDownloadStdoutWindowBounds(t *testing.T) {
	small := int64(2 << 20)
	for _, tc := range []struct {
		name       string
		window     int64
		rangeN     int64
		wantWindow bool
	}{
		{"default_512m", 0, small, false},
		{"override_1536m", 1536 << 20, small, false},
		{"too_small", 1 << 20, small, true},
		{"too_large", (1536 << 20) + 1, small, true},
		{"range_larger_than_window", 4 << 20, 8 << 20, true},
	} {
		d := &downloader{opts: options{downloadStdout: true, downloadStdoutWindow: tc.window}}
		err := d.downloadPlanToStdout(t.Context(), protocol.DownloadPlan{
			Size: tc.rangeN, Ranges: []protocol.DownloadRange{{End: tc.rangeN - 1, Size: tc.rangeN}},
		}, io.Discard)
		windowErr := err != nil && (strings.Contains(err.Error(), "buffer limit") || strings.Contains(err.Error(), "window"))
		if windowErr != tc.wantWindow {
			t.Fatalf("%s: err=%v wantWindowErr=%t", tc.name, err, tc.wantWindow)
		}
	}
}

func TestParseDownloadStdoutWindowMode(t *testing.T) {
	if _, _, err := parseFlags([]string{"-D", "-O", "-", "--download-stdout-window", "1536MiB", "x"}); err != nil {
		t.Fatalf("stdout window override rejected: %v", err)
	}
	if _, _, err := parseFlags([]string{"--download-stdout-window", "1536MiB", "x"}); err == nil {
		t.Fatal("non-stdout mode accepted --download-stdout-window")
	}
	if _, _, err := parseFlags([]string{"-D", "-O", "-", "--download-stdout-window", "2GiB", "x"}); err == nil {
		t.Fatal("over-max stdout window accepted")
	}
}

func TestDownloadStdoutRejectsOversizeRangeBeforeFetch(t *testing.T) {
	size := int64(stdoutDownloadWindowBytes) + 1
	d := &downloader{opts: options{downloadStdout: true}}
	err := d.downloadPlanToStdout(t.Context(), protocol.DownloadPlan{
		Size: size, Ranges: []protocol.DownloadRange{{End: size - 1, Size: size}},
	}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "buffer limit") {
		t.Fatalf("err=%v, want oversized range rejected before fetching", err)
	}
}

type stdoutRangeObservation struct {
	method      string
	rangeHeader string
	proto       string
	alpn        string
}

func TestDownloadStdoutHTTP2RangeFallback(t *testing.T) {
	payload := []byte("h2-range-fallback-exact-ordered-payload-0123456789")
	ranges := stdoutTestRanges(payload, 8)
	for i := range ranges {
		ranges[i].PrimaryMirror = 0
		ranges[i].MirrorIndexes = []int{0, 1}
	}
	const sentinel = "PREFERRED-H2-UNAVAILABLE"

	// Either same-tier probe can win. Make H1 eligible only after a real
	// H2 range GET, so this always exercises failover, not just H1 startup.
	h2Requested := make(chan struct{})
	releaseH1 := sync.OnceFunc(func() { close(h2Requested) })
	var mu sync.Mutex
	preferred := make([]stdoutRangeObservation, 0, len(ranges))
	fallback := make([]stdoutRangeObservation, 0, len(ranges))
	var unexpected atomic.Int64

	record := func(dst *[]stdoutRangeObservation, r *http.Request) {
		alpn := ""
		if r.TLS != nil {
			alpn = r.TLS.NegotiatedProtocol
		}
		mu.Lock()
		*dst = append(*dst, stdoutRangeObservation{
			method: r.Method, rangeHeader: r.Header.Get("Range"), proto: r.Proto, alpn: alpn,
		})
		mu.Unlock()
	}
	serveRange := func(r protocol.DownloadRange, w http.ResponseWriter) {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", r.Offset, r.End, len(payload)))
		w.Header().Set("Content-Length", strconv.Itoa(int(r.Size)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[r.Offset : r.End+1])
	}
	makeHandler := func(preferredRoute bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/health" {
				if !preferredRoute {
					select {
					case <-h2Requested:
					case <-r.Context().Done():
						return
					}
				}
				w.WriteHeader(http.StatusOK)
				return
			}
			if r.URL.Path != "/H2Fallback/file.bin" {
				unexpected.Add(1)
				http.NotFound(w, r)
				return
			}
			var spec protocol.DownloadRange
			found := false
			for _, candidate := range ranges {
				if r.Header.Get("Range") == fmt.Sprintf("bytes=%d-%d", candidate.Offset, candidate.End) {
					spec, found = candidate, true
					break
				}
			}
			if !found {
				unexpected.Add(1)
				http.Error(w, "unexpected range", http.StatusRequestedRangeNotSatisfiable)
				return
			}
			if preferredRoute {
				record(&preferred, r)
				releaseH1()
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(sentinel))
				return
			}
			record(&fallback, r)
			serveRange(spec, w)
		}
	}

	h2srv := httptest.NewUnstartedServer(makeHandler(true))
	h2srv.EnableHTTP2 = true
	h2srv.StartTLS()
	t.Cleanup(h2srv.Close)
	h1srv := httptest.NewUnstartedServer(makeHandler(false))
	h1srv.EnableHTTP2 = false
	h1srv.StartTLS()
	t.Cleanup(h1srv.Close)

	// ForceAttemptHTTP2 with a non-nil TLSNextProto is how the production H2
	// upload transport negotiates h2; the same client here negotiates h2 with
	// the preferred mirror and HTTP/1.1 with the H1-only fallback mirror.
	transport := &http.Transport{
		TLSClientConfig:    &tls.Config{InsecureSkipVerify: true},
		ForceAttemptHTTP2:  true,
		DisableCompression: true,
	}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}

	d := &downloader{
		opts:   options{parallel: 2, retries: 0, requestTimeout: 3 * time.Second, downloadStdout: true},
		client: client,
	}
	plan := protocol.DownloadPlan{
		FileID: "H2Fallback", FileName: "file.bin", Size: int64(len(payload)),
		Mirrors: []protocol.DownloadMirror{
			{Index: 0, NodeID: "node-preferred", FailoverPriority: 1, URL: h2srv.URL + "/H2Fallback/file.bin?download=1", SupportsRange: true, MaxParallel: 4},
			{Index: 1, NodeID: "node-fallback", FailoverPriority: 1, URL: h1srv.URL + "/H2Fallback/file.bin?download=1", SupportsRange: true, MaxParallel: 4},
		},
		Ranges: ranges,
	}
	var buf bytes.Buffer
	requireNoError(t, d.downloadPlanToStdout(context.Background(), plan, &buf), "stdout download over H2 preferred with H1 fallback")
	failIf(t, !bytes.Equal(buf.Bytes(), payload), "stdout=%q want %q", buf.Bytes(), payload)
	failIf(t, unexpected.Load() != 0, "unexpected requests=%d", unexpected.Load())

	mu.Lock()
	defer mu.Unlock()
	failIf(t, len(preferred) == 0, "no range GET reached the preferred H2 mirror")
	h2Range := false
	for _, obs := range preferred {
		failIf(t, obs.method != http.MethodGet, "preferred method=%q", obs.method)
		failIf(t, obs.proto != "HTTP/2.0", "preferred proto=%q, want HTTP/2.0", obs.proto)
		failIf(t, obs.alpn != "h2", "preferred ALPN=%q, want h2", obs.alpn)
		for _, r := range ranges {
			if obs.rangeHeader == fmt.Sprintf("bytes=%d-%d", r.Offset, r.End) {
				h2Range = true
			}
		}
	}
	failIf(t, !h2Range, "preferred mirror saw no exact planned range")

	failIf(t, len(fallback) != len(ranges), "fallback GETs=%d want %d", len(fallback), len(ranges))
	seen := make(map[string]bool, len(ranges))
	for _, obs := range fallback {
		failIf(t, obs.method != http.MethodGet, "fallback method=%q", obs.method)
		failIf(t, obs.proto != "HTTP/1.1", "fallback proto=%q, want HTTP/1.1", obs.proto)
		failIf(t, obs.alpn != "http/1.1", "fallback ALPN=%q, want http/1.1", obs.alpn)
		seen[obs.rangeHeader] = true
	}
	for _, r := range ranges {
		want := fmt.Sprintf("bytes=%d-%d", r.Offset, r.End)
		failIf(t, !seen[want], "fallback mirror did not fetch %q", want)
	}
}

// TestDownloadStdoutUsesPlannedSecondPhysicalLane pins the stdout scheduler:
// one verified lane may start while the other probe is held, and a later range
// whose plan names the second lane must use it once verified instead of
// inheriting the first lane's measured throughput.
func TestDownloadStdoutUsesPlannedSecondPhysicalLane(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	releaseSecondProbe := make(chan struct{})
	payloads := make(chan string, 4)
	d := &downloader{
		opts: options{parallel: 1, retries: 0, requestTimeout: 2 * time.Second, downloadStdout: true},
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/v1/health" {
				if req.URL.Host == "second.example" {
					select {
					case <-releaseSecondProbe:
					case <-req.Context().Done():
						return nil, req.Context().Err()
					}
				}
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
			}
			start, end, ok := parseTestRange(req.Header.Get("Range"))
			if !ok {
				return nil, fmt.Errorf("unexpected range %q", req.Header.Get("Range"))
			}
			payloads <- req.URL.Host
			return &http.Response{
				StatusCode:    http.StatusPartialContent,
				ContentLength: 1,
				Header:        http.Header{"Content-Range": []string{fmt.Sprintf("bytes %d-%d/2", start, end)}},
				Body:          io.NopCloser(bytes.NewReader([]byte("x"))),
			}, nil
		})},
	}
	ranges := []protocol.DownloadRange{
		{Index: 0, Offset: 0, End: 0, Size: 1, PrimaryMirror: 0, MirrorIndexes: []int{0, 1}},
		{Index: 1, Offset: 1, End: 1, Size: 1, PrimaryMirror: 1, MirrorIndexes: []int{0, 1}},
	}
	plan := protocol.DownloadPlan{Size: 2, Mirrors: []protocol.DownloadMirror{
		{Index: 0, NodeID: "node-first", URL: "https://first.example/file", MaxParallel: 1, SupportsRange: true},
		{Index: 1, NodeID: "node-second", URL: "https://second.example/file", MaxParallel: 1, SupportsRange: true},
	}, Ranges: ranges}
	probes := d.launchDownloadRouteProbes(ctx, plan, ranges).join(ctx, plan)
	buf := stdoutRangeBuffer{data: make([]byte, 2)}
	firstDone := make(chan error, 1)
	go func() {
		_, err := d.downloadRangeWithRetry(ctx, buf, plan, ranges[0], probes)
		firstDone <- err
	}()
	select {
	case host := <-payloads:
		if host != "first.example" {
			t.Fatalf("first range used %s while its planned lane was healthy", host)
		}
	case <-ctx.Done():
		t.Fatal("first range never started while the second probe was held")
	}
	close(releaseSecondProbe)
	select {
	case <-probes[routeOriginKey(plan.Mirrors[1].URL)]:
	case <-ctx.Done():
		t.Fatal("second lane probe did not complete")
	}
	if err := <-firstDone; err != nil {
		t.Fatalf("first range: %v", err)
	}
	if _, err := d.downloadRangeWithRetry(ctx, buf, plan, ranges[1], probes); err != nil {
		t.Fatalf("second range: %v", err)
	}
	select {
	case host := <-payloads:
		if host != "second.example" {
			t.Fatalf("later range used %s, want planned second lane", host)
		}
	case <-ctx.Done():
		t.Fatal("later range never used the verified second lane")
	}
}

// TestDownloadStdoutSameNodeAliasesUseIndependentOriginCaps pins the download
// admission contract: a held GET on one alias must not consume the other
// alias's origin slot even when both advertise the same physical nodeId. The
// second range must complete while the first GET is still held.
func TestDownloadStdoutSameNodeAliasesUseIndependentOriginCaps(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	heldStarted := make(chan struct{})
	releaseHeld := make(chan struct{})
	var heldOnce sync.Once
	payloadHosts := make(chan string, 2)
	d := &downloader{
		opts: options{parallel: 2, retries: 0, requestTimeout: 2 * time.Second, downloadStdout: true},
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/v1/health" {
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
			}
			start, end, ok := parseTestRange(req.Header.Get("Range"))
			if !ok {
				return nil, fmt.Errorf("unexpected range %q", req.Header.Get("Range"))
			}
			switch req.URL.Host {
			case "alias-one.example":
				heldOnce.Do(func() { close(heldStarted) })
				select {
				case <-releaseHeld:
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			case "alias-two.example":
				payloadHosts <- req.URL.Host
			default:
				return nil, fmt.Errorf("unexpected host %s", req.URL.Host)
			}
			return &http.Response{
				StatusCode:    http.StatusPartialContent,
				ContentLength: int64(end - start + 1),
				Header:        http.Header{"Content-Range": []string{fmt.Sprintf("bytes %d-%d/2", start, end)}},
				Body:          io.NopCloser(bytes.NewReader([]byte("x"))),
			}, nil
		})},
	}
	ranges := []protocol.DownloadRange{
		{Index: 0, Offset: 0, End: 0, Size: 1, PrimaryMirror: 0, MirrorIndexes: []int{0}},
		{Index: 1, Offset: 1, End: 1, Size: 1, PrimaryMirror: 1, MirrorIndexes: []int{1}},
	}
	plan := protocol.DownloadPlan{Size: 2, Mirrors: []protocol.DownloadMirror{
		{Index: 0, NodeID: "node-a", URL: "https://alias-one.example/file", MaxParallel: 1, SupportsRange: true},
		{Index: 1, NodeID: "node-a", URL: "https://alias-two.example/file", MaxParallel: 1, SupportsRange: true},
	}, Ranges: ranges}
	probes := d.launchDownloadRouteProbes(ctx, plan, ranges).join(ctx, plan)
	buf := stdoutRangeBuffer{data: make([]byte, 2)}
	firstDone := make(chan error, 1)
	go func() {
		_, err := d.downloadRangeWithRetry(ctx, buf, plan, ranges[0], probes)
		firstDone <- err
	}()
	select {
	case <-heldStarted:
	case <-ctx.Done():
		t.Fatal("first alias GET never started")
	}
	secondDone := make(chan error, 1)
	go func() {
		_, err := d.downloadRangeWithRetry(ctx, buf, plan, ranges[1], probes)
		secondDone <- err
	}()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second alias range: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("same-node alias waited on the first alias's held GET")
	}
	select {
	case host := <-payloadHosts:
		if host != "alias-two.example" {
			t.Fatalf("payload reached %s, want alias-two.example", host)
		}
	case <-ctx.Done():
		t.Fatal("second alias issued no payload GET")
	}
	close(releaseHeld)
	if err := <-firstDone; err != nil {
		t.Fatalf("first alias range: %v", err)
	}
}

// TestDownloadStdoutFallsBackFromHeldOriginSlot pins admission fallback: when
// the planned primary's origin slot is already held, the range must start on
// an already healthy free same-tier origin without issuing a GET to the held
// origin and without spending a retry.
func TestDownloadStdoutFallsBackFromHeldOriginSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var mu sync.Mutex
	payloadHosts := []string{}
	d := &downloader{
		opts: options{parallel: 1, retries: 1, requestTimeout: 2 * time.Second, downloadStdout: true},
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/v1/health" {
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
			}
			start, end, ok := parseTestRange(req.Header.Get("Range"))
			if !ok {
				return nil, fmt.Errorf("unexpected range %q", req.Header.Get("Range"))
			}
			mu.Lock()
			payloadHosts = append(payloadHosts, req.URL.Host)
			mu.Unlock()
			if req.URL.Host != "alias-two.example" {
				return nil, fmt.Errorf("payload GET reached held origin %s", req.URL.Host)
			}
			return &http.Response{
				StatusCode:    http.StatusPartialContent,
				ContentLength: int64(end - start + 1),
				Header:        http.Header{"Content-Range": []string{fmt.Sprintf("bytes %d-%d/1", start, end)}},
				Body:          io.NopCloser(bytes.NewReader([]byte("x"))),
			}, nil
		})},
	}
	plan := protocol.DownloadPlan{Size: 1, Mirrors: []protocol.DownloadMirror{
		{Index: 0, NodeID: "node-a", URL: "https://alias-one.example/file", MaxParallel: 1, SupportsRange: true},
		{Index: 1, NodeID: "node-b", URL: "https://alias-two.example/file", MaxParallel: 1, SupportsRange: true},
	}, Ranges: []protocol.DownloadRange{{
		Index: 0, Offset: 0, End: 0, Size: 1, PrimaryMirror: 0, MirrorIndexes: []int{0, 1},
	}}}
	probes := d.launchDownloadRouteProbes(ctx, plan, plan.Ranges).join(ctx, plan)
	heldOrigin := routeOriginKey(plan.Mirrors[0].URL)
	if !d.downloadRoutes.tryBegin(heldOrigin, 1) {
		t.Fatal("failed to hold the primary origin slot")
	}
	defer d.downloadRoutes.end(heldOrigin)
	buf := stdoutRangeBuffer{data: make([]byte, 1)}
	if _, err := d.downloadRangeWithRetry(ctx, buf, plan, plan.Ranges[0], probes); err != nil {
		t.Fatalf("range on free same-tier origin: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(payloadHosts) != 1 || payloadHosts[0] != "alias-two.example" {
		t.Fatalf("payload hosts=%v, want exactly alias-two.example without a held-origin GET or retry", payloadHosts)
	}
}

// stalledRangeBody serves a fixed prefix and then blocks until the real
// request context is canceled, standing in for a mirror that accepted a valid
// 206 but stalled mid-body. The downloader creates that context, so the test
// exercises the production cancellation path instead of a fabricated error.
type stalledRangeBody struct {
	prefix   []byte
	ctx      context.Context
	onPrefix func()
	onDone   func()
}

func (b *stalledRangeBody) Read(p []byte) (int, error) {
	if len(b.prefix) > 0 {
		n := copy(p, b.prefix)
		b.prefix = b.prefix[n:]
		if len(b.prefix) == 0 && b.onPrefix != nil {
			b.onPrefix()
		}
		return n, nil
	}
	<-b.ctx.Done()
	if b.onDone != nil {
		b.onDone()
	}
	return 0, b.ctx.Err()
}

func (b *stalledRangeBody) Close() error { return nil }

// TestDownloadStdoutRequestTimeoutFallsBackWithinAttempt pins the consumer
// contract for a range whose planned healthy primary accepts the GET but
// stalls until the request context expires. With retries=0 the same attempt
// must fail over to the plan-authorized alternate, cancel the stalled request,
// and emit only the alternate's exact bytes: a partially written 206 body from
// the failed attempt must not leak a prefix into stdout.
func TestDownloadStdoutRequestTimeoutFallsBackWithinAttempt(t *testing.T) {
	payload := []byte("stdout-timeout-fallback-exact-payload-0123456789")
	poison := bytes.Repeat([]byte{0xEE}, 8)
	for _, tc := range []struct {
		name    string
		partial bool
	}{
		{name: "header-wait"},
		{name: "partial-body", partial: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			primaryCanceled := make(chan struct{})
			prefixConsumed := make(chan struct{})
			primaryStarted := make(chan struct{})
			var canceledOnce, prefixOnce, primaryStartedOnce sync.Once
			var primaryGets, alternateGets, unexpected atomic.Int64
			var altURL string
			var mu sync.Mutex

			client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path == "/v1/health" {
					if req.URL.Host == "alternate.example" {
						select {
						case <-primaryStarted:
						case <-req.Context().Done():
							return nil, req.Context().Err()
						}
					}
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
				}
				start, end, ok := parseTestRange(req.Header.Get("Range"))
				if !ok {
					unexpected.Add(1)
					return nil, fmt.Errorf("unexpected range %q", req.Header.Get("Range"))
				}
				switch req.URL.Host {
				case "primary.example":
					primaryGets.Add(1)
					primaryStartedOnce.Do(func() { close(primaryStarted) })
					if !tc.partial {
						select {
						case <-req.Context().Done():
						case <-ctx.Done():
						}
						canceledOnce.Do(func() { close(primaryCanceled) })
						return nil, req.Context().Err()
					}
					return &http.Response{
						StatusCode:    http.StatusPartialContent,
						ContentLength: int64(end - start + 1),
						Header: http.Header{"Content-Range": []string{
							fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)),
						}},
						Body: &stalledRangeBody{
							prefix:   poison,
							ctx:      req.Context(),
							onPrefix: func() { prefixOnce.Do(func() { close(prefixConsumed) }) },
							onDone:   func() { canceledOnce.Do(func() { close(primaryCanceled) }) },
						},
					}, nil
				case "alternate.example":
					alternateGets.Add(1)
					mu.Lock()
					altURL = req.URL.String()
					mu.Unlock()
					return &http.Response{
						StatusCode:    http.StatusPartialContent,
						ContentLength: int64(end - start + 1),
						Header: http.Header{"Content-Range": []string{
							fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)),
						}},
						Body: io.NopCloser(bytes.NewReader(payload[start : end+1])),
					}, nil
				}
				unexpected.Add(1)
				return nil, fmt.Errorf("unexpected host %s", req.URL.Host)
			})}

			d := &downloader{
				opts:   options{parallel: 1, retries: 0, requestTimeout: 250 * time.Millisecond, downloadStdout: true},
				client: client,
			}
			r := protocol.DownloadRange{
				Index: 0, Offset: 0, End: int64(len(payload) - 1), Size: int64(len(payload)),
				PrimaryMirror: 0, MirrorIndexes: []int{0, 1},
			}
			plan := protocol.DownloadPlan{
				FileID: "TimeoutFallback", FileName: "timeout.bin", Size: int64(len(payload)),
				Mirrors: []protocol.DownloadMirror{
					{Index: 0, NodeID: "node-primary", FailoverPriority: 1, URL: "https://primary.example/TimeoutFallback/timeout.bin?access_token=plan-primary", SupportsRange: true, MaxParallel: 4},
					{Index: 1, NodeID: "node-alternate", FailoverPriority: 1, URL: "https://alternate.example/TimeoutFallback/timeout.bin?access_token=plan-alternate", SupportsRange: true, MaxParallel: 4},
				},
				Ranges: []protocol.DownloadRange{r},
			}
			var buf bytes.Buffer
			requireNoError(t, d.downloadPlanToStdout(ctx, plan, &buf), "stdout timeout fallback")
			failIf(t, !bytes.Equal(buf.Bytes(), payload), "stdout=%q want exact %q", buf.Bytes(), payload)
			failIf(t, bytes.HasPrefix(buf.Bytes(), poison), "stdout kept a prefix from the failed attempt")
			failIf(t, primaryGets.Load() != 1, "primary range GETs=%d want 1", primaryGets.Load())
			failIf(t, alternateGets.Load() != 1, "alternate range GETs=%d want 1", alternateGets.Load())
			failIf(t, unexpected.Load() != 0, "unexpected requests=%d", unexpected.Load())
			select {
			case <-primaryCanceled:
			case <-ctx.Done():
				t.Fatal("stalled primary request was not canceled")
			}
			if tc.partial {
				select {
				case <-prefixConsumed:
				default:
					t.Fatal("partial 206 body prefix was never consumed before failover")
				}
			}
			mu.Lock()
			gotAlt := altURL
			mu.Unlock()
			failIf(t, gotAlt != plan.Mirrors[1].URL, "alternate GET=%q want planned %q", gotAlt, plan.Mirrors[1].URL)
		})
	}
}

// TestDownloadStdoutPrefetchesPastBlockedFrontWithinWindow pins the stdout
// scheduler window: with four workers, a held first range must not prevent
// ranges 4-7 from starting, no more than four range GETs may be active at
// once, the pending window must stay bounded, and the released stream must
// carry the exact payload in order.
func TestDownloadStdoutPrefetchesPastBlockedFrontWithinWindow(t *testing.T) {
	payload := make([]byte, 24)
	for i := range payload {
		payload[i] = byte('a' + i%26)
	}
	ranges := stdoutTestRanges(payload, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	started := make(chan int64, len(ranges))
	var active, peak atomic.Int64

	d := &downloader{
		opts: options{parallel: 4, retries: 0, requestTimeout: 3 * time.Second, downloadStdout: true},
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/v1/health" {
				return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
			}
			start, end, ok := parseTestRange(req.Header.Get("Range"))
			if !ok {
				return nil, fmt.Errorf("unexpected range %q", req.Header.Get("Range"))
			}
			n := active.Add(1)
			for {
				old := peak.Load()
				if n <= old || peak.CompareAndSwap(old, n) {
					break
				}
			}
			started <- int64(start)
			if start == 0 {
				select {
				case <-release:
				case <-req.Context().Done():
					active.Add(-1)
					return nil, req.Context().Err()
				}
			}
			active.Add(-1)
			return &http.Response{
				StatusCode:    http.StatusPartialContent,
				ContentLength: int64(end - start + 1),
				Header: http.Header{"Content-Range": []string{
					fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)),
				}},
				Body: io.NopCloser(bytes.NewReader(payload[start : end+1])),
			}, nil
		})},
	}
	plan := protocol.DownloadPlan{
		FileID: "Prefetch", FileName: "prefetch.bin", Size: int64(len(payload)),
		Mirrors: []protocol.DownloadMirror{{
			Index: 0, URL: "https://prefetch.example/Prefetch/prefetch.bin",
			SupportsRange: true, MaxParallel: 8,
		}},
		Ranges: ranges,
	}

	var buf bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- d.downloadPlanToStdout(ctx, plan, &buf) }()

	seen := make(map[int64]bool, 8)
	for !(seen[4] && seen[5] && seen[6] && seen[7]) {
		select {
		case start := <-started:
			if start >= 8 {
				t.Fatalf("range %d started while the first range was held and the window was full", start)
			}
			seen[start] = true
		case <-ctx.Done():
			t.Fatal("ranges 4-7 did not start while the first range was held")
		}
	}
	for drained := false; !drained; {
		select {
		case start := <-started:
			if start >= 8 {
				t.Fatalf("range %d started beyond the bounded pending window before release", start)
			}
		default:
			drained = true
		}
	}

	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-done:
		requireNoError(t, err, "stdout prefetch download")
	case <-ctx.Done():
		t.Fatal("stdout prefetch download did not finish")
	}
	failIf(t, !bytes.Equal(buf.Bytes(), payload), "stdout=%q want %q", buf.Bytes(), payload)
	failIf(t, peak.Load() > 4, "active range GETs peaked at %d, want at most 4", peak.Load())
}
