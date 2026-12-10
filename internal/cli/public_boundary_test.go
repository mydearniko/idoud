package cli

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// TestPrepareHTTPErrorHidesServerBodyInStderrAndJSON drives a real run against
// a loopback server that answers prepare with a private marker. The status,
// exit code and JSON schema stay intact; the server text must not appear on
// any public surface.
func TestPrepareHTTPErrorHidesServerBodyInStderrAndJSON(t *testing.T) {
	const marker = "SYNTHETIC-PRIVATE-MARKER backend provider internal scheduler"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/uploads/prepare" {
			http.Error(w, marker, http.StatusForbidden)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	filePath := writeUploadFixture(t, "payload.bin", []byte("blocked"))

	exitCode, stdout, stderr := captureRunOutput(t, []string{"--verbose", "--server", server.URL, filePath})
	if exitCode != 1 {
		t.Fatalf("text run exit=%d, want 1 (stdout=%q stderr=%q)", exitCode, stdout, stderr)
	}
	if stdout != "" {
		t.Fatalf("text run stdout=%q, want empty", stdout)
	}
	if !strings.Contains(stderr, "http status 403") {
		t.Fatalf("text run lost the HTTP status: %q", stderr)
	}
	if strings.Contains(stderr, marker) || strings.Contains(stderr, "SYNTHETIC-PRIVATE-MARKER") {
		t.Fatalf("text/verbose stderr leaked server body: %q", stderr)
	}
	assertNoPublicPrivateBoundaryTerms(t, "prepare verbose error", stderr)

	exitCode, stdout, stderr = captureRunOutput(t, []string{"--json", "--server", server.URL, filePath})
	if exitCode != 1 {
		t.Fatalf("json run exit=%d, want 1 (stdout=%q stderr=%q)", exitCode, stdout, stderr)
	}
	if strings.Contains(stderr, marker) || strings.Contains(stderr, "SYNTHETIC-PRIVATE-MARKER") {
		t.Fatalf("json stderr leaked server body: %q", stderr)
	}
	payload := decodeJSONEnvelope(t, stdout)
	if payload.SchemaVersion != outputJSONSchemaVersion || payload.Type != "error" || payload.OK || payload.ExitCode != 1 {
		t.Fatalf("json envelope=%+v, want schema %d error exit 1", payload, outputJSONSchemaVersion)
	}
	if payload.Error == nil || payload.Error.Code != "upload_failed" {
		t.Fatalf("json error=%+v, want upload_failed", payload.Error)
	}
	if !strings.Contains(payload.Error.Detail, "403") {
		t.Fatalf("json detail lost the HTTP status: %q", payload.Error.Detail)
	}
	if strings.Contains(payload.Error.Detail, "SYNTHETIC-PRIVATE-MARKER") {
		t.Fatalf("json detail leaked server body: %q", payload.Error.Detail)
	}
}

// TestPrepareMalformedPublicLinkHidesServerText covers a 2xx prepare response
// whose body is arbitrary text rather than a public link: the run must fail
// with a generic category and never echo that text on stdout or stderr.
func TestPrepareMalformedPublicLinkHidesServerText(t *testing.T) {
	const marker = "SYNTHETIC-PRIVATE-MARKER arbitrary 2xx body"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/v1/uploads/prepare" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(marker))
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	filePath := writeUploadFixture(t, "payload.bin", []byte("blocked"))
	exitCode, stdout, stderr := captureRunOutput(t, []string{"--verbose", "--server", server.URL, filePath})
	if exitCode == 0 {
		t.Fatalf("run succeeded stdout=%q stderr=%q, want generic failure", stdout, stderr)
	}
	if strings.Contains(stdout, "SYNTHETIC") || strings.Contains(stderr, "SYNTHETIC") {
		t.Fatalf("arbitrary 2xx body leaked: stdout=%q stderr=%q", stdout, stderr)
	}
	if !strings.Contains(stderr, "upload failed") || !strings.Contains(stderr, "invalid public URL") {
		t.Fatalf("stderr=%q, want generic invalid-public-URL failure", stderr)
	}
}

func TestPublicResultURLBoundary(t *testing.T) {
	if got := publicResultURL("https://idoud.cc/AbC123/file.bin", false); got != "https://idoud.cc/AbC123/file.bin" {
		t.Fatalf("valid link rejected: %q", got)
	}
	for _, raw := range []string{
		"",
		"arbitrary 2xx acknowledgement",
		"https://user:pass@idoud.cc/f",
		"https://idoud.cc/f\ninjected",
		"javascript:alert(1)",
		"speedtest://node",
	} {
		if got := publicResultURL(raw, false); got != "" {
			t.Fatalf("publicResultURL(%q, false)=%q, want empty", raw, got)
		}
	}
	if got := publicResultURL("speedtest://node", true); got != "speedtest://node" {
		t.Fatalf("documented speedtest result rejected: %q", got)
	}
	if got := publicResultURL("speedtest://bad value", true); got != "" {
		t.Fatalf("malformed speedtest result accepted: %q", got)
	}
}
func TestPublicTransportErrorDropsCredentialURL(t *testing.T) {
	raw := "https://user:secret@node.test/upload.bin?token=SYNTHETIC-TOKEN#frag"
	inner := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	wrapped := &url.Error{Op: "Get", URL: raw, Err: inner}

	text := redactTransportError("download range", wrapped).Error()
	if strings.Contains(text, "secret") || strings.Contains(text, "user") ||
		strings.Contains(text, "SYNTHETIC-TOKEN") || strings.Contains(text, "10.1.2.3") ||
		strings.Contains(text, "node.test") || strings.Contains(text, "frag") {
		t.Fatalf("public transport error leaked request detail: %q", text)
	}
	if !strings.Contains(text, "connection refused") {
		t.Fatalf("public transport error lost its category: %q", text)
	}
	if !errors.Is(redactTransportError("x", wrapped), inner) {
		t.Fatal("redacted transport error no longer unwraps to the original cause")
	}
}

func TestPublicUploadErrorBodyAllowlist(t *testing.T) {
	private := "Discord provider URL https://cdn.discordapp.com/private/webhook token idou-master"
	if got := publicUploadErrorBody(private); got != "" {
		t.Fatalf("unrecognized server body survived allowlist: %q", got)
	}
	if got := publicUploadErrorBody("upload route unavailable"); got != "upload route unavailable" {
		t.Fatalf("known public category was dropped: %q", got)
	}
	err := (&requestError{status: http.StatusForbidden, body: publicUploadErrorBody(private)}).Error()
	if err != "http status 403" {
		t.Fatalf("requestError.Error()=%q, want status-only", err)
	}
}

func TestReceiptHeaderValuesAreSanitized(t *testing.T) {
	header := http.Header{}
	header.Set("cf-cache-status", "HIT")
	header.Set("cf-ray", "8f1c2d3e4a5b-AMS")
	if got := receiptCacheStatus(header); got != "HIT" {
		t.Fatalf("cache=%q, want HIT", got)
	}
	if got := receiptPop(header); got != "AMS" {
		t.Fatalf("pop=%q, want AMS", got)
	}

	header.Set("cf-cache-status", "private upstream detail")
	header.Set("cf-ray", "malformed value with spaces")
	if got := receiptCacheStatus(header); got != "" {
		t.Fatalf("malformed cache value survived: %q", got)
	}
	if got := receiptPop(header); got != "" {
		t.Fatalf("malformed cf-ray suffix survived: %q", got)
	}
}

func TestStrictWallArgvRedactsPassword(t *testing.T) {
	synthetic := "SYNTHETIC-PASSWORD-DO-NOT-USE"
	got := strictRedactedArgv([]string{
		"idoud", "-P", synthetic, "--password", synthetic,
		"-password=" + synthetic, "--P=" + synthetic,
		"-k", synthetic, "-o", "url",
	})
	joined := strings.Join(got, " ")
	if strings.Contains(joined, synthetic) {
		t.Fatalf("secret leaked into wall argv: %q", joined)
	}
	want := []string{"idoud", "-P", "[REDACTED]", "--password", "[REDACTED]", "-password=[REDACTED]", "--P=[REDACTED]", "-k", "[REDACTED]", "-o", "url"}
	if strings.Join(got, "\x00") != strings.Join(want, "\x00") {
		t.Fatalf("redacted argv=%q, want %q", got, want)
	}
}

func TestStrictEvidenceFilesArePrivate(t *testing.T) {
	dir := t.TempDir()
	receiptsPath := filepath.Join(dir, "receipts.jsonl")
	wallPath := filepath.Join(dir, "wall.json")
	t.Setenv(strictReceiptsEnv, receiptsPath)
	t.Setenv(strictWallEnv, wallPath)
	resetStrictEvidence(t)

	if strictReceipts() == nil {
		t.Fatal("strictReceipts() returned nil with the variable set")
	}
	strictWriteWallInfo("download", 1, redactTransportError("download plan",
		&url.Error{Op: "Get", URL: "https://node.test/plan?token=SYNTHETIC", Err: context.DeadlineExceeded}), strictRunInfo{})

	for _, path := range []string{receiptsPath, wallPath} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("%s mode=%o, want 600", filepath.Base(path), perm)
		}
	}
	wall, err := os.ReadFile(wallPath)
	if err != nil {
		t.Fatalf("read wall: %v", err)
	}
	if strings.Contains(string(wall), "SYNTHETIC") || strings.Contains(string(wall), "node.test") {
		t.Fatalf("wall error leaked request detail: %s", wall)
	}
}

func TestPublicRunErrorDropsLocalPaths(t *testing.T) {
	err := &os.PathError{Op: "open", Path: "/root/.cache/idoud/resume.json", Err: os.ErrPermission}
	text := publicRunError(err)
	if strings.Contains(text, "/root/") || !strings.Contains(text, "open") {
		t.Fatalf("publicRunError=%q, want operation without local path", text)
	}
}

func TestValidatePublicURL(t *testing.T) {
	if got, err := validatePublicURL("https://idoud.cc/AbC123/file.bin"); err != nil || got == "" {
		t.Fatalf("valid public URL rejected: %q, %v", got, err)
	}
	for _, raw := range []string{
		"",
		"https://user:pass@idoud.cc/f",
		"javascript:alert(1)",
		"https://idoud.cc/f\ninjected",
		"not a url",
	} {
		if _, err := validatePublicURL(raw); err == nil {
			t.Fatalf("validatePublicURL(%q) accepted an unsafe value", raw)
		}
	}
}
