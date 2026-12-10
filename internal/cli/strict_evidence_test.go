package cli

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// TestStrictEvidence drives the env-gated recording RoundTripper and wall
// writer against a 127.0.0.1 mock. It exercises the wrapper directly (no
// production transport, no production host): two chunk PUTs and one range GET
// are payload requests; a HEAD probe and a plan GET without Range are control
// requests that must not be recorded.
func TestStrictEvidence(t *testing.T) {
	dir := t.TempDir()
	receiptsPath := filepath.Join(dir, "receipts.jsonl")
	wallPath := filepath.Join(dir, "wall.json")
	t.Setenv(strictReceiptsEnv, receiptsPath)
	t.Setenv(strictWallEnv, wallPath)
	resetStrictEvidence(t)

	uploadPayload := bytes.Repeat([]byte("u"), 4096)
	downloadPayload := bytes.Repeat([]byte("d"), 4096)

	var uploadMu sync.Mutex
	var uploaded int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut:
			n, _ := io.Copy(io.Discard, r.Body)
			uploadMu.Lock()
			uploaded += n
			uploadMu.Unlock()
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && strings.HasPrefix(r.Header.Get("Range"), "bytes="):
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(downloadPayload)-1, len(downloadPayload)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(downloadPayload)
		case r.Method == http.MethodGet:
			// Download plan / health probe: no Range, never a payload row.
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"plan":true}`))
		default:
			// Finalization HEAD probe: never a payload row.
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	client := &http.Client{Transport: strictWrapTransport(http.DefaultTransport)}
	host := srv.Listener.Addr().(*net.TCPAddr).IP.String()

	// Two chunk PUTs: the row range comes from Content-Range, the row bytes
	// from the request body the transport actually reads.
	for i := range 2 {
		chunk := uploadPayload[i*2048 : (i+1)*2048]
		req, err := http.NewRequest(http.MethodPut, srv.URL+"/chunk", bytes.NewReader(chunk))
		if err != nil {
			t.Fatalf("build PUT %d: %v", i, err)
		}
		req.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/*", i*2048, (i+1)*2048-1))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("PUT %d: %v", i, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}

	// Excluded control requests.
	headReq, _ := http.NewRequest(http.MethodHead, srv.URL+"/file", nil)
	if resp, err := client.Do(headReq); err != nil {
		t.Fatalf("HEAD probe: %v", err)
	} else {
		_ = resp.Body.Close()
	}
	planReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/plan", nil)
	if resp, err := client.Do(planReq); err != nil {
		t.Fatalf("plan GET: %v", err)
	} else {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}

	// One download range GET.
	getReq, err := http.NewRequest(http.MethodGet, srv.URL+"/file", nil)
	if err != nil {
		t.Fatalf("build range GET: %v", err)
	}
	getReq.Header.Set("Range", fmt.Sprintf("bytes=0-%d", len(downloadPayload)-1))
	resp, err := client.Do(getReq)
	if err != nil {
		t.Fatalf("range GET: %v", err)
	}
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("range GET status=%d, want 206", resp.StatusCode)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatalf("read range GET: %v", err)
	}
	_ = resp.Body.Close()

	if uploaded != int64(len(uploadPayload)) {
		t.Fatalf("server received %d upload bytes, want %d", uploaded, len(uploadPayload))
	}

	srcPath := filepath.Join(dir, "source.bin")
	if err := os.WriteFile(srcPath, uploadPayload, 0o644); err != nil {
		t.Fatalf("write upload source: %v", err)
	}
	strictMarkReady()
	strictWriteWallInfo("upload", 0, nil, strictRunInfo{SrcPath: srcPath, SrcSize: int64(len(uploadPayload))})

	rows := readStrictRows(t, receiptsPath)
	if len(rows) != 3 {
		t.Fatalf("receipt rows=%d, want 3 (2 PUT + 1 GET): %+v", len(rows), rows)
	}
	var putBytes, getBytes int64
	for _, row := range rows {
		if row.Host != host {
			t.Errorf("row host=%q, want mock host %q", row.Host, host)
		}
		if row.TStartNS > row.TEndNS {
			t.Errorf("row t_start_ns=%d > t_end_ns=%d", row.TStartNS, row.TEndNS)
		}
		switch row.Op {
		case http.MethodPut:
			putBytes += row.Bytes
			if row.Status != http.StatusOK {
				t.Errorf("PUT status=%d, want 200", row.Status)
			}
		case http.MethodGet:
			getBytes += row.Bytes
			if row.Status != http.StatusPartialContent {
				t.Errorf("GET status=%d, want 206", row.Status)
			}
		default:
			t.Errorf("unexpected op %q", row.Op)
		}
	}
	if putBytes != int64(len(uploadPayload)) {
		t.Errorf("PUT bytes=%d, want %d", putBytes, len(uploadPayload))
	}
	if getBytes != int64(len(downloadPayload)) {
		t.Errorf("GET bytes=%d, want %d", getBytes, len(downloadPayload))
	}

	wall := readStrictWall(t, wallPath)
	if wall.Clock != strictClockName {
		t.Errorf("wall clock=%q, want %q", wall.Clock, strictClockName)
	}
	if wall.TLaunchNS != 0 {
		t.Errorf("wall t_launch_ns=%d, want 0 (process-start origin)", wall.TLaunchNS)
	}
	if wall.TReadyNS == nil || *wall.TReadyNS <= 0 {
		t.Fatalf("wall t_ready_ns missing: %+v", wall)
	}
	for _, row := range rows {
		if row.TEndNS > *wall.TReadyNS {
			t.Errorf("row t_end_ns=%d exceeds wall t_ready_ns=%d", row.TEndNS, *wall.TReadyNS)
		}
	}
	if strings.Join(wall.Argv, "\x00") != strings.Join(os.Args, "\x00") {
		t.Errorf("wall argv=%q, want %q", wall.Argv, os.Args)
	}
	if wall.Op != "upload" || wall.Direction != "upload" || wall.RC != 0 {
		t.Errorf("wall op/direction/rc=%q/%q/%d, want upload/upload/0", wall.Op, wall.Direction, wall.RC)
	}
	if wall.SpawnError != nil {
		t.Errorf("wall spawn_error=%v, want null", wall.SpawnError)
	}
	if wall.SrcSHA256 != hexDigest(uploadPayload) {
		t.Errorf("wall src_sha256=%q, want %q", wall.SrcSHA256, hexDigest(uploadPayload))
	}
	if wall.SrcSize == nil || *wall.SrcSize != int64(len(uploadPayload)) {
		t.Errorf("wall src_size=%v, want %d", wall.SrcSize, len(uploadPayload))
	}
	if wall.OutSHA256 != "" || wall.OutSize != nil {
		t.Errorf("upload wall must not invent an output digest: %+v", wall)
	}
	if !isHexSHA256(wall.BinarySHA256) {
		t.Errorf("wall binary_sha256=%q, want a non-zero 64-character hex digest", wall.BinarySHA256)
	}
	if raw := readFileString(t, wallPath); !strings.Contains(raw, `"spawn_error":null`) {
		t.Errorf("wall must carry spawn_error:null, got %s", raw)
	}

	t.Logf("SYNTHETIC receipts.jsonl:\n%s", readFileString(t, receiptsPath))
	t.Logf("SYNTHETIC wall.json:\n%s", readFileString(t, wallPath))

	// Download terminal and failure wall use the same origin and schema.
	t.Run("download wall", func(t *testing.T) {
		downloadWallPath := filepath.Join(dir, "wall-download.json")
		t.Setenv(strictWallEnv, downloadWallPath)
		strictReadyNS.Store(0)
		strictIntactNS.Store(0)
		outPath := filepath.Join(dir, "downloaded.bin")
		if err := os.WriteFile(outPath, downloadPayload, 0o644); err != nil {
			t.Fatalf("write download output: %v", err)
		}
		strictMarkIntact()
		strictWriteWallInfo("download", 0, nil, strictRunInfo{OutPath: outPath})

		doc := readStrictWall(t, downloadWallPath)
		if doc.Clock != strictClockName || doc.TLaunchNS != 0 {
			t.Errorf("download wall clock/launch=%q/%d", doc.Clock, doc.TLaunchNS)
		}
		if doc.TIntactNS == nil || *doc.TIntactNS <= 0 {
			t.Fatalf("download wall t_intact_ns missing: %+v", doc)
		}
		last := rows[len(rows)-1]
		if *doc.TIntactNS < last.TEndNS {
			t.Errorf("t_intact_ns=%d precedes last receipt t_end_ns=%d", *doc.TIntactNS, last.TEndNS)
		}
		if doc.Op != "download" || doc.RC != 0 {
			t.Errorf("download wall op/rc=%q/%d", doc.Op, doc.RC)
		}
		if doc.TReadyNS != nil {
			t.Errorf("download wall must not carry t_ready_ns: %+v", doc.TReadyNS)
		}
		if doc.OutSHA256 != hexDigest(downloadPayload) {
			t.Errorf("download wall out_sha256=%q, want %q", doc.OutSHA256, hexDigest(downloadPayload))
		}
		if doc.OutSize == nil || *doc.OutSize != int64(len(downloadPayload)) {
			t.Errorf("download wall out_size=%v, want %d", doc.OutSize, len(downloadPayload))
		}
		if doc.SrcSize == nil || *doc.SrcSize != int64(len(downloadPayload)) {
			t.Errorf("download wall src_size=%v, want %d", doc.SrcSize, len(downloadPayload))
		}
		if doc.HashStartNS == nil || doc.HashEndNS == nil ||
			*doc.HashStartNS < *doc.TIntactNS || *doc.HashEndNS < *doc.HashStartNS {
			t.Errorf("download hash window invalid: %+v", doc)
		}
		if doc.TExitNS < *doc.HashEndNS {
			t.Errorf("t_exit_ns=%d precedes hash_end_ns=%d", doc.TExitNS, *doc.HashEndNS)
		}
		t.Logf("SYNTHETIC wall-download.json:\n%s", readFileString(t, downloadWallPath))
	})

	t.Run("failure wall", func(t *testing.T) {
		failureWallPath := filepath.Join(dir, "wall-failure.json")
		t.Setenv(strictWallEnv, failureWallPath)
		strictReadyNS.Store(0)
		strictIntactNS.Store(0)
		strictWriteWall("upload", 1, errors.New("mock transfer failure"))

		doc := readStrictWall(t, failureWallPath)
		if doc.RC != 1 || doc.Error != "mock transfer failure" {
			t.Errorf("failure wall rc/error=%d/%q", doc.RC, doc.Error)
		}
		if doc.TReadyNS != nil {
			t.Errorf("failure wall must not invent t_ready_ns: %+v", doc.TReadyNS)
		}
		if doc.SrcSHA256 != "" || doc.OutSHA256 != "" || doc.SrcSize != nil {
			t.Errorf("failure wall must not invent digests or sizes: %+v", doc)
		}
	})
}

// TestStrictWallArgvRedaction pins privacy of the explicit upload key in the
// strict wall without changing argv parsing or adding wall fields. The key is
// synthetic and never appears in the test output.
func TestStrictWallArgvRedaction(t *testing.T) {
	dir := t.TempDir()
	wallPath := filepath.Join(dir, "wall.json")
	t.Setenv(strictWallEnv, wallPath)
	resetStrictEvidence(t)
	synthetic := "SYNTHETIC-KEY-DO-NOT-USE"

	t.Run("all accepted spellings redacted", func(t *testing.T) {
		got := strictRedactedArgv([]string{
			"idoud", "--no-progress", "-S", "-L", "1024",
			"-k", synthetic, "--k", synthetic,
			"-upload-key", synthetic, "--upload-key", synthetic,
			"-k=" + synthetic, "--k=" + synthetic,
			"-upload-key=" + synthetic, "--upload-key=" + synthetic,
			"-p", "8", "-o", "url",
		})
		want := []string{
			"idoud", "--no-progress", "-S", "-L", "1024",
			"-k", "[REDACTED]", "--k", "[REDACTED]",
			"-upload-key", "[REDACTED]", "--upload-key", "[REDACTED]",
			"-k=[REDACTED]", "--k=[REDACTED]",
			"-upload-key=[REDACTED]", "--upload-key=[REDACTED]",
			"-p", "8", "-o", "url",
		}
		if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
			t.Fatalf("redacted argv mismatch:\n got %q\nwant %q", got, want)
		}
		if strings.Contains(strings.Join(got, " "), synthetic) {
			t.Fatal("synthetic key leaked into redacted argv")
		}
	})

	t.Run("ordinary flags unchanged", func(t *testing.T) {
		plain := []string{"idoud", "--no-progress", "-S", "-L", "1024", "-c", "64", "-p", "8", "-o", "url"}
		got := strictRedactedArgv(plain)
		if strings.Join(got, "\x00") != strings.Join(plain, "\x00") {
			t.Fatalf("ordinary argv changed: got %q want %q", got, plain)
		}
	})

	t.Run("normal argv round-trips exactly", func(t *testing.T) {
		normal := []string{"/usr/local/bin/idoud", "--no-progress", "-S", "--server", "https://idoud.cc", "-o", "url", "/tmp/payload.bin"}
		got := strictRedactedArgv(normal)
		if strings.Join(got, "\x00") != strings.Join(normal, "\x00") {
			t.Fatalf("normal argv changed: got %q want %q", got, normal)
		}
	})

	t.Run("url credentials stripped from recorded copies", func(t *testing.T) {
		synthetic := "SYNTHETIC-PASSWORD-DO-NOT-USE"
		got := strictRedactedArgv([]string{
			"idoud",
			"--server", "https://u:" + synthetic + "@a.test:8443/base?token=SYNTHETIC-TOKEN#frag,https://b.test/y?z=2",
			"-s=https://u:" + synthetic + "@c.test/path?q=1",
			"https://u:" + synthetic + "@node.test/f?t=SYNTHETIC-TOKEN#frag",
		})
		want := []string{
			"idoud",
			"--server", "https://a.test:8443/base,https://b.test/y",
			"-s=https://c.test/path",
			"https://node.test/f",
		}
		if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
			t.Fatalf("redacted argv mismatch:\n got %q\nwant %q", got, want)
		}
		joined := strings.Join(got, " ")
		for _, leak := range []string{synthetic, "SYNTHETIC-TOKEN", "#frag", "?q=1"} {
			if strings.Contains(joined, leak) {
				t.Fatalf("recorded argv leaked %q: %q", leak, joined)
			}
		}
		if len(got) != 5 {
			t.Fatalf("argv count changed: got %d want 5", len(got))
		}
	})
}

// TestStrictEvidenceDisabled pins the zero-behaviour gate: with the variables
// unset the transport is returned unchanged and no receipts file is created.
func TestStrictEvidenceDisabled(t *testing.T) {
	t.Setenv(strictReceiptsEnv, "")
	t.Setenv(strictWallEnv, "")
	resetStrictEvidence(t)

	base := &http.Transport{}
	if got := strictWrapTransport(base); got != http.RoundTripper(base) {
		t.Fatalf("strictWrapTransport returned a wrapper with receipts unset")
	}
	if strictReceipts() != nil {
		t.Fatalf("receipts writer opened with receipts unset")
	}
	strictMarkReady()
	strictMarkIntact()
	if strictReadyNS.Load() != 0 || strictIntactNS.Load() != 0 {
		t.Fatalf("terminal timestamps recorded with wall unset")
	}
}

func resetStrictEvidence(t *testing.T) {
	t.Helper()
	strictReceiptsOnce = sync.Once{}
	strictReceiptsWriter = nil
	strictReadyNS.Store(0)
	strictIntactNS.Store(0)
	t.Cleanup(func() {
		strictReceiptsOnce = sync.Once{}
		strictReceiptsWriter = nil
		strictReadyNS.Store(0)
		strictIntactNS.Store(0)
	})
}

func readStrictRows(t *testing.T, path string) []strictReceiptRow {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var rows []strictReceiptRow
	for number, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var row strictReceiptRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("receipts line %d: %v (%q)", number+1, err, line)
		}
		rows = append(rows, row)
	}
	return rows
}

func readStrictWall(t *testing.T, path string) strictWallDoc {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var doc strictWallDoc
	if err := json.Unmarshal(data, &doc); err != nil {
		t.Fatalf("wall %s: %v", path, err)
	}
	return doc
}

func readFileString(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

func hexDigest(payload []byte) string {
	return fmt.Sprintf("%x", sha256.Sum256(payload))
}

func isHexSHA256(value string) bool {
	if len(value) != 64 || value == strings.Repeat("0", 64) {
		return false
	}
	for _, c := range value {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
