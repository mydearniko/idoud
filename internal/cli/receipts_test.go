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
	"testing"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

// receiptTestHost is a reserved .test name; the client dials the local
// httptest server regardless, so no real route or environment is referenced.
const receiptTestHost = "node.test"

// TestReceiptLinesForChunkPUTAndRangeGET drives one chunk PUT and one range GET
// through the real transfer paths against a local server that is dialed under
// the production hostname shape. It pins the receipt line contract: one line
// per attempt, request host, exclusive byte range, status, body bytes and a
// CLOCK_MONOTONIC window.
func TestReceiptLinesForChunkPUTAndRangeGET(t *testing.T) {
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
		opts:   options{chunkSize: int64(len(payload)), requestTimeout: 5 * time.Second},
		client: client,
	}
	src := &sourceFile{
		readerAt: bytes.NewReader(payload),
		size:     int64(len(payload)),
		uploadRouteTargets: []uploadRouteTarget{
			{rawURL: putURL, parsedURL: putParsed, maxParallel: 1},
		},
	}
	d := &downloader{opts: options{requestTimeout: 5 * time.Second}, client: client}
	out, err := os.Create(filepath.Join(t.TempDir(), "out.bin"))
	requireNoError(t, err, "create download output: %v")
	defer out.Close()
	rangeSpec := protocol.DownloadRange{Index: 0, Offset: 0, End: int64(len(payload)) - 1, Size: int64(len(payload))}
	getURL := "http://" + receiptTestHost + "/download/receipt"

	var putStatus int
	var putErr, getErr error
	stderr := captureStderr(t, func() {
		_, putStatus, putErr = u.uploadChunkOnce(context.Background(), src, 0, false, 0)
		_, getErr = d.downloadRangeOnce(context.Background(), out, protocol.DownloadMirror{URL: getURL}, rangeSpec, int64(len(payload)), 0)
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

	receipts := receiptFields(t, stderr)
	if len(receipts) != 2 {
		t.Fatalf("receipt lines=%d, want one PUT and one GET in %q", len(receipts), stderr)
	}
	wantBytes := strconv.Itoa(len(payload))
	assertReceipt(t, receipts, "PUT", map[string]string{
		"op": "PUT", "host": receiptTestHost, "start": "0", "end": wantBytes,
		"status": "200", "bytes": wantBytes, "cache": "-", "pop": "-", "chunk": "0", "attempt": "0",
	})
	assertReceipt(t, receipts, "GET", map[string]string{
		"op": "GET", "host": receiptTestHost, "start": "0", "end": wantBytes,
		"status": "206", "bytes": wantBytes, "cache": "HIT", "pop": "AMS", "chunk": "0", "attempt": "0",
	})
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

// receiptsOnly reports whether every non-empty stderr line is a transfer
// receipt line, i.e. the run added no other diagnostics.
func receiptsOnly(stderr string) bool {
	for _, line := range strings.Split(stderr, "\n") {
		if line == "" {
			continue
		}
		if !strings.HasPrefix(line, "receipt op=") {
			return false
		}
	}
	return true
}

// receiptFields parses receipt lines into per-op field maps and rejects any
// duplicate or malformed line.
func receiptFields(t *testing.T, stderr string) map[string]map[string]string {
	t.Helper()
	out := make(map[string]map[string]string)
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
			if !ok {
				t.Fatalf("receipt token %q is not key=value in %q", token, line)
			}
			fields[key] = value
		}
		op := fields["op"]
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
