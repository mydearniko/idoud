package cli

// Strict acceptance evidence, gated by environment variables. Nothing in this
// file runs, allocates or opens a file unless the matching variable is set:
//
//	IDOUD_STRICT_RECEIPTS=<path>  append one JSON row per payload request
//	IDOUD_STRICT_WALL=<path>      write one JSON object when the run ends
//
// Payload requests are upload chunk PUT/POST (identified by Content-Range) and
// download range GET (identified by a Range header). Prepare/finalize POSTs,
// metadata and plan GETs, route health probes and finalization HEAD probes carry
// neither header and are never recorded.
//
// Every timestamp is raw CLOCK_MONOTONIC nanoseconds minus strictOriginNS, the
// package-init reading. The origin is shared by receipts and wall, so
// t_launch_ns is 0 at process start and both files are directly comparable.
// Wall-clock time never appears here.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	strictReceiptsEnv = "IDOUD_STRICT_RECEIPTS"
	strictWallEnv     = "IDOUD_STRICT_WALL"
	strictClockName   = "CLOCK_MONOTONIC"
)

// strictOriginNS anchors every strict-evidence timestamp. Package init is the
// documented launch origin, so t_launch_ns is 0 by construction.
var strictOriginNS = monotonicNowNS()

var (
	strictReadyNS  atomic.Int64
	strictIntactNS atomic.Int64
)

func strictNowNS() int64 { return monotonicNowNS() - strictOriginNS }

func strictEnvSet(name string) bool { return strings.TrimSpace(os.Getenv(name)) != "" }

// strictReceiptRow is the receipts.jsonl contract: one row per payload request
// actually sent on the wire, including failed and zero-byte attempts.
type strictReceiptRow struct {
	Op       string `json:"op"`
	Host     string `json:"host"`
	Start    int64  `json:"start"`
	End      int64  `json:"end"`
	Status   int    `json:"status"`
	Bytes    int64  `json:"bytes"`
	TStartNS int64  `json:"t_start_ns"`
	TEndNS   int64  `json:"t_end_ns"`
}

// strictReceiptWriter serializes rows so concurrent range workers cannot
// splice two JSON objects together.
type strictReceiptWriter struct {
	mu   sync.Mutex
	file *os.File
}

func (w *strictReceiptWriter) write(row strictReceiptRow) {
	if w == nil || w.file == nil {
		return
	}
	line, err := json.Marshal(row)
	if err != nil {
		return
	}
	line = append(line, '\n')
	w.mu.Lock()
	_, _ = w.file.Write(line)
	w.mu.Unlock()
}

var (
	strictReceiptsOnce   sync.Once
	strictReceiptsWriter *strictReceiptWriter
)

// strictReceipts returns the process-wide receipts file, opening it on first
// use. A failed open disables receipts (and is reported) instead of changing
// transfer behaviour.
func strictReceipts() *strictReceiptWriter {
	strictReceiptsOnce.Do(func() {
		path := strings.TrimSpace(os.Getenv(strictReceiptsEnv))
		if path == "" {
			return
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			stderrLogf("strict receipts: open %s: %v", path, err)
			return
		}
		strictReceiptsWriter = &strictReceiptWriter{file: file}
	})
	return strictReceiptsWriter
}

// strictWrapTransport installs the recording RoundTripper only when receipts
// are requested. When the variable is empty the transport is returned as-is,
// so the transfer path is byte-identical to a build without this file.
func strictWrapTransport(base http.RoundTripper) http.RoundTripper {
	if !strictEnvSet(strictReceiptsEnv) {
		return base
	}
	writer := strictReceipts()
	if writer == nil {
		return base
	}
	if base == nil {
		base = http.DefaultTransport
	}
	return &strictRoundTripper{base: base, writer: writer}
}

type strictRoundTripper struct {
	base   http.RoundTripper
	writer *strictReceiptWriter
}

func (t *strictRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return t.base.RoundTrip(req)
	}
	host := req.URL.Hostname()
	if host == "" {
		host = req.Host
	}
	switch req.Method {
	case http.MethodPut, http.MethodPost:
		start, end, ok := strictUploadRange(req.Header.Get("Content-Range"))
		if !ok {
			return t.base.RoundTrip(req)
		}
		return t.roundTripUpload(req, host, start, end)
	case http.MethodGet:
		start, end, ok := strictDownloadRange(req.Header.Get("Range"))
		if !ok {
			return t.base.RoundTrip(req)
		}
		return t.roundTripDownload(req, host, start, end)
	default:
		return t.base.RoundTrip(req)
	}
}

// roundTripUpload records bytes the transport reads from the request body. The
// row is emitted when that body reaches EOF or is closed and the response
// status is known, whichever happens last.
func (t *strictRoundTripper) roundTripUpload(req *http.Request, host string, start, end int64) (*http.Response, error) {
	attempt := &strictUploadAttempt{
		writer:   t.writer,
		method:   req.Method,
		host:     host,
		start:    start,
		end:      end,
		tStartNS: strictNowNS(),
	}
	body := req.Body
	if body == nil || body == http.NoBody {
		// Do not replace an absent body: a non-nil wrapper would change
		// Request.outgoingLength from 0 to -1 and switch the request to
		// chunked framing. A zero-byte attempt is still recorded.
		resp, err := t.base.RoundTrip(req)
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		attempt.response(status)
		attempt.finishBody()
		return resp, err
	}
	req.Body = &strictCountingBody{body: body, attempt: attempt}
	resp, err := t.base.RoundTrip(req)
	status := 0
	if resp != nil {
		status = resp.StatusCode
	}
	attempt.response(status)
	if err != nil {
		// A transport error can leave the body neither fully read nor closed;
		// still record the attempt with the bytes that reached the transport.
		attempt.finishBody()
	}
	return resp, err
}

type strictUploadAttempt struct {
	writer   *strictReceiptWriter
	method   string
	host     string
	start    int64
	end      int64
	tStartNS int64

	mu       sync.Mutex
	bytes    int64
	status   int
	bodyDone bool
	respDone bool
	tEndNS   int64
	emitted  bool
}

func (a *strictUploadAttempt) addBytes(n int64) {
	a.mu.Lock()
	a.bytes += n
	a.mu.Unlock()
}

func (a *strictUploadAttempt) finishBody() {
	a.mu.Lock()
	if !a.bodyDone {
		a.bodyDone = true
		a.tEndNS = strictNowNS()
		a.maybeEmitLocked()
	}
	a.mu.Unlock()
}

func (a *strictUploadAttempt) response(status int) {
	a.mu.Lock()
	a.status = status
	a.respDone = true
	a.maybeEmitLocked()
	a.mu.Unlock()
}

func (a *strictUploadAttempt) maybeEmitLocked() {
	if a.emitted || !a.bodyDone || !a.respDone {
		return
	}
	a.emitted = true
	a.writer.write(strictReceiptRow{
		Op:       a.method,
		Host:     a.host,
		Start:    a.start,
		End:      a.end,
		Status:   a.status,
		Bytes:    a.bytes,
		TStartNS: a.tStartNS,
		TEndNS:   a.tEndNS,
	})
}

// strictCountingBody counts bytes handed to the transport and reports EOF or
// Close as the request-body completion edge.
type strictCountingBody struct {
	body    io.ReadCloser
	attempt *strictUploadAttempt
}

func (b *strictCountingBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	if n > 0 {
		b.attempt.addBytes(int64(n))
	}
	if err == io.EOF {
		b.attempt.finishBody()
	}
	return n, err
}

func (b *strictCountingBody) Close() error {
	b.attempt.finishBody()
	return b.body.Close()
}

// roundTripDownload records bytes read from the response body. The status is
// known before the body is handed back, so the row is emitted at EOF or Close.
func (t *strictRoundTripper) roundTripDownload(req *http.Request, host string, start, end int64) (*http.Response, error) {
	attempt := &strictDownloadAttempt{
		writer:   t.writer,
		host:     host,
		start:    start,
		end:      end,
		tStartNS: strictNowNS(),
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		attempt.setStatus(0)
		attempt.finish()
		return nil, err
	}
	attempt.setStatus(resp.StatusCode)
	if resp.Body == nil {
		attempt.finish()
		return resp, nil
	}
	resp.Body = &strictCountingResponseBody{body: resp.Body, attempt: attempt}
	return resp, nil
}

type strictDownloadAttempt struct {
	writer   *strictReceiptWriter
	host     string
	start    int64
	end      int64
	tStartNS int64

	status int

	mu      sync.Mutex
	bytes   int64
	done    bool
	tEndNS  int64
	emitted bool
}

func (a *strictDownloadAttempt) addBytes(n int64) {
	a.mu.Lock()
	a.bytes += n
	a.mu.Unlock()
}

func (a *strictDownloadAttempt) setStatus(status int) {
	a.mu.Lock()
	a.status = status
	a.mu.Unlock()
}

func (a *strictDownloadAttempt) finish() {
	a.mu.Lock()
	if !a.done {
		a.done = true
		a.tEndNS = strictNowNS()
	}
	a.emitLocked()
	a.mu.Unlock()
}

func (a *strictDownloadAttempt) emitLocked() {
	if a.emitted {
		return
	}
	a.emitted = true
	a.writer.write(strictReceiptRow{
		Op:       http.MethodGet,
		Host:     a.host,
		Start:    a.start,
		End:      a.end,
		Status:   a.status,
		Bytes:    a.bytes,
		TStartNS: a.tStartNS,
		TEndNS:   a.tEndNS,
	})
}

type strictCountingResponseBody struct {
	body    io.ReadCloser
	attempt *strictDownloadAttempt
}

func (b *strictCountingResponseBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	if n > 0 {
		b.attempt.addBytes(int64(n))
	}
	if err == io.EOF {
		b.attempt.finish()
	}
	return n, err
}

func (b *strictCountingResponseBody) Close() error {
	b.attempt.finish()
	return b.body.Close()
}

// strictUploadRange reuses the existing receipt parser: the CLI sends
// "bytes <start>-<last>/*" and the row stores an exclusive end.
func strictUploadRange(value string) (start, end int64, ok bool) {
	start, end = receiptContentRange(value)
	return start, end, end > start
}

// strictDownloadRange parses the single "bytes=<start>-<last>" range the
// downloader sends and returns an exclusive end.
func strictDownloadRange(value string) (start, end int64, ok bool) {
	value = strings.TrimSpace(value)
	span, found := strings.CutPrefix(value, "bytes=")
	if !found {
		return 0, 0, false
	}
	first, last, found := strings.Cut(span, "-")
	if !found {
		return 0, 0, false
	}
	start, err := parseInt64Trim(first)
	if err != nil {
		return 0, 0, false
	}
	lastOffset, err := parseInt64Trim(last)
	if err != nil || lastOffset < start {
		return 0, 0, false
	}
	return start, lastOffset + 1, true
}

func parseInt64Trim(value string) (int64, error) {
	return strconv.ParseInt(strings.TrimSpace(value), 10, 64)
}

// strictHashFile returns the lowercase hex SHA-256 of path. It runs only when
// the wall file is requested, so unset runs never open or read these files.
func strictHashFile(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.CopyBuffer(hash, file, make([]byte, 1<<20)); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

var (
	strictBinaryOnce sync.Once
	strictBinarySum  string
)

// strictBinarySHA256 digests the running executable for the wall record.
func strictBinarySHA256() string {
	strictBinaryOnce.Do(func() {
		path, err := os.Executable()
		if err != nil {
			return
		}
		strictBinarySum, _ = strictHashFile(path)
	})
	return strictBinarySum
}

// strictMarkReady records the first client-observed server READY. It is a
// no-op, with no clock read, unless the wall file is requested.
func strictMarkReady() {
	if !strictEnvSet(strictWallEnv) {
		return
	}
	strictReadyNS.CompareAndSwap(0, strictNowNS())
}

// strictMarkIntact records the moment the downloaded output is fully written,
// closed, synced and published. It is a no-op unless the wall file is
// requested.
func strictMarkIntact() {
	if !strictEnvSet(strictWallEnv) {
		return
	}
	strictIntactNS.CompareAndSwap(0, strictNowNS())
}

type strictWallDoc struct {
	Clock        string   `json:"clock"`
	TLaunchNS    int64    `json:"t_launch_ns"`
	TReadyNS     *int64   `json:"t_ready_ns,omitempty"`
	TIntactNS    *int64   `json:"t_intact_ns,omitempty"`
	TExitNS      int64    `json:"t_exit_ns"`
	Argv         []string `json:"argv"`
	Op           string   `json:"op"`
	Direction    string   `json:"direction"`
	RC           int      `json:"rc"`
	SpawnError   any      `json:"spawn_error"`
	SrcSHA256    string   `json:"src_sha256,omitempty"`
	SrcSize      *int64   `json:"src_size,omitempty"`
	OutSHA256    string   `json:"out_sha256,omitempty"`
	OutSize      *int64   `json:"out_size,omitempty"`
	BinarySHA256 string   `json:"binary_sha256,omitempty"`
	HashStartNS  *int64   `json:"hash_start_ns,omitempty"`
	HashEndNS    *int64   `json:"hash_end_ns,omitempty"`
	Error        string   `json:"error,omitempty"`
}

// strictRedactedArgv preserves the recorded argv shape for evidence while
// replacing the value of an explicit upload key or password and stripping
// request credentials from recorded URLs. Go's flag package accepts one or two
// dashes for registered names and an optional =VALUE, so the flag-name portion
// is normalized before matching. Only the copied value is changed; actual argv
// is never mutated, wire URLs are untouched, and no field or argument is added
// or removed.
func strictRedactedArgv(argv []string) []string {
	if len(argv) == 0 {
		return nil
	}
	out := append([]string(nil), argv...)
	for i := 0; i < len(out); i++ {
		arg := out[i]
		if len(arg) < 2 || arg[0] != '-' || arg == "--" {
			continue
		}
		name, _, hasValue := strictFlagParts(arg)
		switch name {
		case "k", "upload-key", "P", "password":
		default:
			continue
		}
		if hasValue {
			out[i] = strings.SplitN(arg, "=", 2)[0] + "=[REDACTED]"
			continue
		}
		if i+1 < len(out) {
			out[i+1] = "[REDACTED]"
		}
	}
	for i := range out {
		arg := out[i]
		if strings.HasPrefix(arg, "-") && arg != "-" {
			if name, value, inline := strictFlagParts(arg); inline && (name == "server" || name == "s") {
				out[i] = strings.SplitN(arg, "=", 2)[0] + "=" + strictRedactedServerList(value)
			}
			continue
		}
		if i > 0 && strings.HasPrefix(out[i-1], "-") && out[i-1] != "-" {
			if name, _, inline := strictFlagParts(out[i-1]); !inline && (name == "server" || name == "s") {
				out[i] = strictRedactedServerList(arg)
				continue
			}
		}
		out[i] = strictRedactedURL(arg)
	}
	return out
}

// strictFlagParts splits "-name=value", "--name=value" or "-name".
func strictFlagParts(arg string) (name, value string, inline bool) {
	name = strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-")
	if eq := strings.IndexByte(name, '='); eq >= 0 {
		return name[:eq], name[eq+1:], true
	}
	return name, "", false
}

// strictRedactedURL removes URL userinfo, query and fragment from the recorded
// copy. Paths and origins are kept so the evidence still names the endpoint.
func strictRedactedURL(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil || parsed == nil || parsed.Scheme == "" || parsed.Host == "" {
		return raw
	}
	if parsed.User == nil && parsed.RawQuery == "" && !parsed.ForceQuery && parsed.Fragment == "" {
		return raw
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	parsed.RawFragment = ""
	return parsed.String()
}

// strictRedactedServerList sanitizes each origin in a comma-separated
// --server value without changing the argument count or order.
func strictRedactedServerList(raw string) string {
	parts := strings.Split(raw, ",")
	for i, part := range parts {
		parts[i] = strictRedactedURL(strings.TrimSpace(part))
	}
	return strings.Join(parts, ",")
}

// strictRunInfo carries the paths a successful run can certify. Exit points
// that have no source or output file (failures, stdin, archives) pass the
// zero value.
type strictRunInfo struct {
	SrcPath string // upload source file
	SrcSize int64  // declared source size, <= 0 when unknown
	OutPath string // download output file
}

// strictWriteWall writes the terminal record for exits that have no source or
// output path to certify.
func strictWriteWall(op string, rc int, runErr error) {
	strictWriteWallInfo(op, rc, runErr, strictRunInfo{})
}

// strictWriteWallInfo writes the run's terminal record. The server finalize
// value is deliberately absent: the READY response is a plain-text public URL
// with no timestamp or duration, and this code never estimates one.
//
// A successful download is hashed here, after the output was written, synced
// and published, and a successful file upload is hashed here as well. The CLI
// has no expected digest to compare against, so the download hash window
// (hash_start_ns/hash_end_ns) starts after t_intact_ns and validate_strict.py
// compares out_sha256 with manifest.src_sha256. Both digests are computed only
// when IDOUD_STRICT_WALL is set, and only after the transfer finished.
func strictWriteWallInfo(op string, rc int, runErr error, info strictRunInfo) {
	path := strings.TrimSpace(os.Getenv(strictWallEnv))
	if path == "" {
		return
	}
	doc := strictWallDoc{
		Clock:     strictClockName,
		TLaunchNS: 0,
		Argv:      strictRedactedArgv(os.Args),
		Op:        op,
		Direction: op,
		RC:        rc,
	}
	if op == "upload" {
		if ready := strictReadyNS.Load(); ready > 0 {
			doc.TReadyNS = &ready
		}
		if info.SrcSize > 0 {
			size := info.SrcSize
			doc.SrcSize = &size
		}
		if rc == 0 && info.SrcPath != "" {
			doc.SrcSHA256, _ = strictHashFile(info.SrcPath)
		}
	} else if op == "download" {
		if intact := strictIntactNS.Load(); intact > 0 {
			doc.TIntactNS = &intact
		}
		if rc == 0 && info.OutPath != "" {
			start := strictNowNS()
			sum, hashErr := strictHashFile(info.OutPath)
			end := strictNowNS()
			if hashErr == nil {
				doc.OutSHA256 = sum
				doc.HashStartNS = &start
				doc.HashEndNS = &end
			}
			if stat, statErr := os.Stat(info.OutPath); statErr == nil {
				size := stat.Size()
				doc.OutSize = &size
				doc.SrcSize = &size
			}
		}
	}
	doc.BinarySHA256 = strictBinarySHA256()
	doc.TExitNS = strictNowNS()
	if runErr != nil {
		doc.Error = publicRunError(runErr)
	}
	line, err := json.Marshal(doc)
	if err != nil {
		return
	}
	line = append(line, '\n')
	if err := os.WriteFile(path, line, 0o600); err != nil {
		stderrLogf("strict wall: write %s: %v", path, err)
	}
}
