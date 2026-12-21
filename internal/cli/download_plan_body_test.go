package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

func largeDownloadPlanBody(t *testing.T) []byte {
	t.Helper()
	const (
		size  = int64(68719476736)
		chunk = int64(10485689)
		count = 6554
	)
	mirrors := make([]protocol.DownloadMirror, 11)
	for i := range mirrors {
		mirrors[i] = protocol.DownloadMirror{
			Index:         i,
			URL:           fmt.Sprintf("http://mirror-%d.invalid/file", i),
			Weight:        1,
			MaxParallel:   4,
			SupportsRange: true,
		}
	}
	ranges := make([]protocol.DownloadRange, count)
	for i := range ranges {
		offset := int64(i) * chunk
		end := offset + chunk - 1
		if end >= size {
			end = size - 1
		}
		indexes := make([]int, len(mirrors))
		for j := range indexes {
			indexes[j] = j
		}
		ranges[i] = protocol.DownloadRange{
			Index:         i,
			Offset:        offset,
			End:           end,
			Size:          end - offset + 1,
			PrimaryMirror: i % len(mirrors),
			MirrorIndexes: indexes,
		}
	}
	plan := protocol.DownloadPlan{
		Version:        "multi-node-download-v1",
		FileID:         "large-plan",
		FileName:       "large.bin",
		Size:           size,
		ChunkSize:      chunk,
		ChunkCount:     count,
		PublicURL:      "http://plan.invalid/large.bin",
		DownloadURL:    "http://plan.invalid/large.bin?download=1",
		ETag:           `"large"`,
		AcceptRanges:   "bytes",
		AssignmentMode: "weighted_round_robin_ranges",
		Mirrors:        mirrors,
		Ranges:         ranges,
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		t.Fatalf("marshal plan: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal plan: %v", err)
	}
	payload["padding"] = strings.Repeat("x", maxResponseBodyBytes)
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal padded plan: %v", err)
	}
	if len(body) <= maxResponseBodyBytes {
		t.Fatalf("test plan body %d is not larger than old limit %d", len(body), maxResponseBodyBytes)
	}
	if len(body) > maxPlanBodyBytes {
		t.Fatalf("test plan body %d exceeds new limit %d", len(body), maxPlanBodyBytes)
	}
	return body
}

func fetchPlanFromHandler(t *testing.T, handler http.HandlerFunc) (protocol.DownloadPlan, error) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	d := &downloader{opts: options{requestTimeout: 5 * time.Second}, client: srv.Client()}
	return d.fetchDownloadPlan(context.Background(), downloadRef{planURL: srv.URL})
}

func TestFetchDownloadPlanImplicitMirrorsPreservesRouting(t *testing.T) {
	plan, err := fetchPlanFromHandler(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Idoud-Implicit-Mirrors") != "1" {
			w.WriteHeader(http.StatusNotAcceptable)
			return
		}
		_, _ = w.Write([]byte(`{"size":2,"mirrors":[{"index":0,"url":"https://a.example","supportsRange":true},{"index":1,"url":"https://b.example","supportsRange":true}],"ranges":[{"primaryMirror":1},{"mirrorIndexes":[1]}]}`))
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := eligibleDownloadMirrors(plan, plan.Ranges[0]); !slices.Equal(got, []int{1, 0}) {
		t.Fatalf("implicit primary and fallback: %v", got)
	}
	if got := eligibleDownloadMirrors(plan, plan.Ranges[1]); !slices.Equal(got, []int{1}) {
		t.Fatalf("restricted mirrors: %v", got)
	}
}

func TestFetchDownloadPlanAcceptsBoundedLargePlan(t *testing.T) {
	body := largeDownloadPlanBody(t)
	plan, err := fetchPlanFromHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
	if err != nil {
		t.Fatalf("fetch large plan: %v", err)
	}
	if len(plan.Ranges) != 6554 {
		t.Fatalf("ranges=%d, want 6554", len(plan.Ranges))
	}
	if len(plan.Mirrors) != 11 {
		t.Fatalf("mirrors=%d, want 11", len(plan.Mirrors))
	}
	if plan.Size != 68719476736 || plan.ChunkSize != 10485689 {
		t.Fatalf("plan size=%d chunk=%d", plan.Size, plan.ChunkSize)
	}
	last := plan.Ranges[len(plan.Ranges)-1]
	if last.Size != 6756719 {
		t.Fatalf("last range size=%d, want 6756719", last.Size)
	}
}

func TestFetchDownloadPlanRejectsTruncatedBody(t *testing.T) {
	body := largeDownloadPlanBody(t)
	_, err := fetchPlanFromHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = w.Write(body[:len(body)/2])
	})
	if err == nil {
		t.Fatal("truncated plan was accepted")
	}
	if !strings.Contains(err.Error(), "unexpected EOF") {
		t.Fatalf("error=%v, want unexpected EOF", err)
	}
	if strings.Contains(err.Error(), "decode download plan") {
		t.Fatalf("truncated plan reached JSON decode: %v", err)
	}
}

func TestFetchDownloadPlanRejectsInvalidFraming(t *testing.T) {
	const payload = `{"size":42}`
	const size = int64(len(payload))
	finalErr := errors.New("transport failed on final byte")
	for _, tc := range []struct {
		length int64
		err    error
	}{
		{size - 1, nil},
		{size + 1, nil},
		{size, finalErr},
		{-1, finalErr},
	} {
		d := downloader{opts: options{requestTimeout: time.Second}}
		d.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, ContentLength: tc.length,
				Body: &finalByteErrorReader{data: []byte(payload), err: tc.err}}, nil
		})}
		_, err := d.fetchDownloadPlan(context.Background(), downloadRef{planURL: "https://node.example/plan"})
		if err == nil || (tc.err != nil && !errors.Is(err, tc.err)) {
			t.Errorf("length %d, final error %v: got %v", tc.length, tc.err, err)
		}
	}
}

func TestFetchDownloadPlanRejectsOverLimitBody(t *testing.T) {
	body := bytes.Repeat([]byte(" "), maxPlanBodyBytes+1)
	_, err := fetchPlanFromHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("error=%v, want explicit body-limit rejection", err)
	}
}

func TestFetchDownloadPlanPreservesStatusError(t *testing.T) {
	body := bytes.Repeat([]byte(" "), maxPlanBodyBytes+1)
	_, err := fetchPlanFromHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write(body)
	})
	var statusErr *downloadStatusError
	if !errors.As(err, &statusErr) || statusErr.status != http.StatusServiceUnavailable {
		t.Fatalf("error=%v, want status 503", err)
	}
}

func TestFetchDownloadPlanRequiresExplicitSize(t *testing.T) {
	for _, tc := range []struct {
		body string
		code int
	}{
		{`{}`, 200},
		{`{"size":null}`, 200},
		{`{"size":42,"size":0}`, 200},
		{`{"size":0,"Size":null}`, 200},
		{`{"size":0}`, 206},
	} {
		_, err := fetchPlanFromHandler(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.code)
			_, _ = w.Write([]byte(tc.body))
		})
		if err == nil || !permanentDownloadError(err) {
			t.Errorf("HTTP %d %s: expected permanent failure, got %v", tc.code, tc.body, err)
		}
	}
	plan := protocol.DownloadPlan{FileID: "Zero01", FileName: "empty", ChunkCount: 1,
		Mirrors: []protocol.DownloadMirror{{URL: "https://mirror.example/data"}}}
	if validateDownloadPlan(plan) == nil {
		t.Fatal("accepted chunks for a zero-byte file")
	}
}
