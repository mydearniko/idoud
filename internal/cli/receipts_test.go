package cli

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

// receiptTestHost is a reserved .test name; the client dials the local
// httptest server regardless, so no real route or environment is referenced.
const receiptTestHost = "node.test"

// TestReceiptLinesForChunkPUTAndRangeGET drives one chunk PUT and one range GET
// through the real transfer paths against a local server that is dialed under
// the production hostname shape. It pins the opt-in receipt line contract: one
// line per attempt, request host, exclusive byte range, status, body bytes and
// a CLOCK_MONOTONIC window.
func TestReceiptLinesForChunkPUTAndRangeGET(t *testing.T) {
	receipts := receiptFields(t, runRangeReceiptFixture(t, true))
	if len(receipts) != 2 {
		t.Fatalf("receipt lines=%d, want one PUT and one GET", len(receipts))
	}
	wantBytes := "1024"
	assertReceipt(t, receipts, "PUT", map[string]string{
		"op": "PUT", "host": receiptTestHost, "start": "0", "end": wantBytes,
		"status": "200", "bytes": wantBytes, "cache": "-", "pop": "-", "chunk": "0", "attempt": "0",
	})
	assertReceipt(t, receipts, "GET", map[string]string{
		"op": "GET", "host": receiptTestHost, "start": "0", "end": wantBytes,
		"status": "206", "bytes": wantBytes, "cache": "HIT", "pop": "AMS", "chunk": "0", "attempt": "0",
	})
}

// TestRangeReceiptsDisabledByDefault runs the same loopback fixture without the
// opt-in and requires the transfer to emit no receipt lines or other stderr.
func TestRangeReceiptsDisabledByDefault(t *testing.T) {
	stderr := runRangeReceiptFixture(t, false)
	failIf(t, stderr != "", "stderr=%q, want no receipts without %s", stderr, rangeReceiptsEnv)
}

// runRangeReceiptFixture drives one chunk PUT and one range GET through the
// real transfer paths against a loopback server dialed under the production
// hostname shape and returns what the CLI wrote to stderr.
func runRangeReceiptFixture(t *testing.T, rangeReceipts bool) string {
	t.Helper()
	payload := make([]byte, 1024)
	for i := range payload {
		payload[i] = byte(i % 251)
	}

	var putContentRange, getRange string
	var putBodyBytes int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/upload/receipt":
			putContentRange = r.Header.Get("Content-Range")
			body, _ := io.ReadAll(r.Body)
			putBodyBytes = len(body)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/download/receipt":
			getRange = r.Header.Get("Range")
			w.Header().Set("Content-Range", "bytes 0-1023/1024")
			w.Header().Set("cf-cache-status", "HIT")
			w.Header().Set("cf-ray", "8f1c2d3e4a5b-AMS")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	serverURL, err := url.Parse(server.URL)
	requireNoError(t, err, "parse test server URL: %v")
	dialer := &net.Dialer{}
	client := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, serverURL.Host)
		},
	}}

	putURL := "http://" + receiptTestHost + "/upload/receipt"
	putParsed, err := url.Parse(putURL)
	requireNoError(t, err, "parse upload URL: %v")
	u := &uploader{
		opts:   options{chunkSize: int64(len(payload)), requestTimeout: 5 * time.Second, rangeReceipts: rangeReceipts},
		client: client,
	}
	src := &sourceFile{
		readerAt: bytes.NewReader(payload),
		size:     int64(len(payload)),
		uploadRouteTargets: []uploadRouteTarget{
			{rawURL: putURL, parsedURL: putParsed, maxParallel: 1},
		},
	}
	d := &downloader{opts: options{requestTimeout: 5 * time.Second, rangeReceipts: rangeReceipts}, client: client}
	out, err := os.Create(filepath.Join(t.TempDir(), "out.bin"))
	requireNoError(t, err, "create download output: %v")
	defer out.Close()
	rangeSpec := protocol.DownloadRange{Index: 0, Offset: 0, End: int64(len(payload)) - 1, Size: int64(len(payload))}
	getURL := "http://" + receiptTestHost + "/download/receipt"

	var putStatus int
	var putErr, getErr error
	stderr := captureStderr(t, func() {
		_, putStatus, putErr = u.uploadChunkOnce(context.Background(), src, 0, false, 0)
		_, getErr = d.downloadRangeOnce(context.Background(), out, protocol.DownloadMirror{URL: getURL}, rangeSpec, int64(len(payload)), "", 0, nil)
	})
	requireNoError(t, putErr, "chunk PUT failed: %v")
	requireNoError(t, getErr, "range GET failed: %v")
	if putStatus != http.StatusOK {
		t.Fatalf("chunk PUT status=%d, want 200", putStatus)
	}
	if putBodyBytes != len(payload) {
		t.Fatalf("server read %d PUT body bytes, want %d", putBodyBytes, len(payload))
	}
	if putContentRange != "bytes 0-1023/*" {
		t.Fatalf("server saw Content-Range %q, want %q", putContentRange, "bytes 0-1023/*")
	}
	if getRange != "bytes=0-1023" {
		t.Fatalf("server saw Range %q, want %q", getRange, "bytes=0-1023")
	}
	return stderr
}

// captureStderr redirects os.Stderr for the duration of run and returns what
// the CLI logged.
func captureStderr(t *testing.T, run func()) string {
	t.Helper()
	oldStderr := os.Stderr
	reader, writer, err := os.Pipe()
	requireNoError(t, err, "stderr pipe: %v")
	os.Stderr = writer
	defer func() {
		os.Stderr = oldStderr
		_ = reader.Close()
	}()
	done := make(chan string, 1)
	go func() {
		data, _ := io.ReadAll(reader)
		done <- string(data)
	}()
	run()
	_ = writer.Close()
	os.Stderr = oldStderr
	return <-done
}

// hasRangeReceipt reports whether stderr contains a per-range receipt line.
func hasRangeReceipt(stderr string) bool {
	for _, line := range strings.Split(stderr, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "receipt op=") {
			return true
		}
	}
	return false
}

// receiptLines parses every receipt line, in emission order.
func receiptLines(t *testing.T, stderr string) []map[string]string {
	t.Helper()
	var lines []map[string]string
	for _, line := range strings.Split(stderr, "\n") {
		if !strings.HasPrefix(line, "receipt ") {
			continue
		}
		fields := make(map[string]string)
		for _, token := range strings.Fields(line) {
			if token == "receipt" {
				continue
			}
			key, value, ok := strings.Cut(token, "=")
			if !ok || key == "" {
				t.Fatalf("receipt token %q is not key=value in %q", token, line)
			}
			fields[key] = value
		}
		lines = append(lines, fields)
	}
	return lines
}

// receiptFields parses receipt lines into per-op field maps and rejects any
// duplicate or malformed line.
func receiptFields(t *testing.T, stderr string) map[string]map[string]string {
	t.Helper()
	out := make(map[string]map[string]string)
	for _, fields := range receiptLines(t, stderr) {
		op := fields["op"]
		if op == "" {
			t.Fatalf("receipt line has no op in %q", stderr)
		}
		if _, duplicate := out[op]; duplicate {
			t.Fatalf("duplicate %s receipt in %q", op, stderr)
		}
		out[op] = fields
	}
	return out
}

func assertReceipt(t *testing.T, receipts map[string]map[string]string, op string, want map[string]string) {
	t.Helper()
	fields := receipts[op]
	if fields == nil {
		t.Fatalf("missing %s receipt", op)
	}
	for key, value := range want {
		if fields[key] != value {
			t.Fatalf("%s receipt %s=%q, want %q", op, key, fields[key], value)
		}
	}
	start, err := strconv.ParseInt(fields["t_start_ns"], 10, 64)
	requireNoError(t, err, "%s receipt t_start_ns: %v")
	end, err := strconv.ParseInt(fields["t_end_ns"], 10, 64)
	requireNoError(t, err, "%s receipt t_end_ns: %v")
	if start <= 0 || end <= 0 || end < start {
		t.Fatalf("%s receipt window t_start_ns=%d t_end_ns=%d, want 0 < start <= end", op, start, end)
	}
}

// TestRunRangeReceiptsOptInEmitsPUTReceipts checks the environment opt-in end
// to end for PUT: one receipt, intact JSON stdout and no animated progress.
func TestRunRangeReceiptsOptInEmitsPUTReceipts(t *testing.T) {
	t.Setenv(rangeReceiptsEnv, "1")
	server := newUploadSuccessServer(t)
	defer server.Close()
	filePath := writeUploadFixture(t, "archive.zip", []byte("opt-in receipts"))

	exitCode, stdout, stderr := captureRunOutput(t, []string{"--json", "--server", server.URL, filePath})
	failIf(t, exitCode != 0, "Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	result := decodeJSONEnvelope(t, stdout)
	failIf(t, result.Result == nil || result.Result.URL != server.URL+"/AbC123", "result=%+v, want JSON success with URL", result.Result)
	failIf(t, strings.Contains(stderr, "\r") || strings.Contains(stderr, "\x1b["), "opt-in stderr has animated progress: %q", stderr)

	lines := receiptLines(t, stderr)
	if len(lines) != 1 {
		t.Fatalf("receipt lines=%d, want one PUT in %q", len(lines), stderr)
	}
	serverURL, err := url.Parse(server.URL)
	requireNoError(t, err, "parse server URL: %v")
	wantBytes := strconv.Itoa(len("opt-in receipts"))
	want := map[string]string{
		"op": "PUT", "host": serverURL.Hostname(), "start": "0", "end": wantBytes,
		"status": "200", "bytes": wantBytes, "cache": "-", "pop": "-", "chunk": "0", "attempt": "0",
	}
	for key, value := range want {
		if lines[0][key] != value {
			t.Fatalf("PUT receipt %s=%q, want %q in %q", key, lines[0][key], value, stderr)
		}
	}
}

// TestRunRangeReceiptsOptInKeepsExplicitLineProgress proves the opt-in
// suppresses only automatic progress: explicit --progress=lines still emits
// timestamped lines next to the receipts, with URL stdout intact.
func TestRunRangeReceiptsOptInKeepsExplicitLineProgress(t *testing.T) {
	t.Setenv(rangeReceiptsEnv, "1")
	server := newUploadSuccessServer(t)
	defer server.Close()
	filePath := writeUploadFixture(t, "archive.zip", []byte("line receipts"))

	exitCode, stdout, stderr := captureRunOutput(t, []string{"--progress=lines", "--server", server.URL, filePath})
	failIf(t, exitCode != 0, "Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	failIf(t, stdout != server.URL+"/AbC123\n", "stdout=%q, want only URL", stdout)
	failIf(t, !hasRangeReceipt(stderr), "stderr=%q, want an opt-in receipt", stderr)
	failIf(t, !strings.Contains(stderr, "complete"), "stderr=%q, want line completion", stderr)
	failIf(t, strings.Contains(stderr, "\r") || strings.Contains(stderr, "\x1b["), "opt-in line stderr has dynamic output: %q", stderr)
	for _, line := range strings.Split(strings.TrimSpace(stderr), "\n") {
		if strings.HasPrefix(line, "receipt op=") {
			continue
		}
		if _, err := time.Parse(time.RFC3339Nano, strings.Fields(line)[0]); err != nil {
			t.Fatalf("line progress line has no RFC3339 timestamp: %q", line)
		}
	}
}

// TestRunRangeReceiptsCoversDownloadRanges checks GET end to end: no receipts
// without the opt-in, one receipt per range with it, and the stdout path and
// downloaded payload unchanged in both cases.
func TestRunRangeReceiptsCoversDownloadRanges(t *testing.T) {
	payload := []byte("hello planned download")
	const fileID = "Rcpt01"
	const fileName = "file.bin"
	var rangeRequests atomic.Int64
	server := newDownloadPlanFixture(t, payload, fileID, fileName, &rangeRequests)
	defer server.Close()
	fileURL := server.URL + "/" + fileID + "/" + fileName

	t.Setenv(rangeReceiptsEnv, "")
	plainPath := filepath.Join(t.TempDir(), "plain.bin")
	exitCode, stdout, stderr := captureRunOutput(t, []string{
		"--download", "--server", server.URL, "--parallel", "2",
		"--download-output", plainPath, fileURL,
	})
	failIf(t, exitCode != 0, "Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	failIf(t, stdout != plainPath+"\n", "stdout=%q, want output path", stdout)
	failIf(t, hasRangeReceipt(stderr), "stderr=%q, want no receipts without %s", stderr, rangeReceiptsEnv)
	got, err := os.ReadFile(plainPath)
	requireNoError(t, err, "read plain download: %v")
	failIf(t, string(got) != string(payload), "downloaded body=%q, want %q", got, payload)

	t.Setenv(rangeReceiptsEnv, "1")
	optInPath := filepath.Join(t.TempDir(), "opt-in.bin")
	exitCode, stdout, stderr = captureRunOutput(t, []string{
		"--download", "--server", server.URL, "--parallel", "2",
		"--download-output", optInPath, fileURL,
	})
	failIf(t, exitCode != 0, "opt-in Run exitCode=%d stdout=%q stderr=%q", exitCode, stdout, stderr)
	failIf(t, stdout != optInPath+"\n", "opt-in stdout=%q, want output path", stdout)
	got, err = os.ReadFile(optInPath)
	requireNoError(t, err, "read opt-in download: %v")
	failIf(t, string(got) != string(payload), "opt-in downloaded body=%q, want %q", got, payload)
	failIf(t, strings.Contains(stderr, "\r") || strings.Contains(stderr, "\x1b["), "opt-in download stderr has animated progress: %q", stderr)

	lines := receiptLines(t, stderr)
	if len(lines) != 2 {
		t.Fatalf("receipt lines=%d, want two GET receipts in %q", len(lines), stderr)
	}
	serverURL, err := url.Parse(server.URL)
	requireNoError(t, err, "parse server URL: %v")
	byChunk := make(map[string]map[string]string, len(lines))
	for _, line := range lines {
		if line["op"] != "GET" || line["host"] != serverURL.Hostname() || line["status"] != "206" || line["cache"] != "-" || line["pop"] != "-" {
			t.Fatalf("GET receipt=%v, want GET from %s with status 206", line, serverURL.Hostname())
		}
		byChunk[line["chunk"]] = line
	}
	first, second := byChunk["0"], byChunk["1"]
	if first == nil || second == nil {
		t.Fatalf("receipt chunks=%v, want 0 and 1", byChunk)
	}
	if first["start"] != "0" || first["end"] != "5" || first["bytes"] != "5" {
		t.Fatalf("first GET receipt=%v, want bytes 0-4", first)
	}
	if second["start"] != "5" || second["end"] != strconv.Itoa(len(payload)) || second["bytes"] != strconv.Itoa(len(payload)-5) {
		t.Fatalf("second GET receipt=%v, want bytes 5-%d", second, len(payload)-1)
	}
}
