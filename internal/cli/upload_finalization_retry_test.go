package cli

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFinalizeRequiresCompleteMatchingReply(t *testing.T) {
	const link = "https://idoud.cc/AbC123/file.bin"
	for _, tc := range []struct {
		name    string
		code    int
		body    string
		size    int64
		invalid bool
	}{
		{"accepted", 202, link, 0, false},
		{"timeout", 408, "", 0, false},
		{"truncated", 200, link, int64(len(link) + 1), false},
		{"empty truncated", 200, "", 1, false},
		{"wrong file", 200, "https://idoud.cc/XxYyZz/file.bin", 0, true},
		{"oversized", 200, link + strings.Repeat("x", maxResponseBodyBytes), 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			u := newFinalizeTestUploader(func(req *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					return &http.Response{StatusCode: tc.code, ContentLength: tc.size, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(link))}, nil
			})
			ready, err := u.waitForReadyAttempt(context.Background(), link, time.Second)
			if tc.invalid {
				if err == nil || ready || calls != 1 {
					t.Fatalf("invalid confirmation: ready=%v err=%v calls=%d", ready, err, calls)
				}
			} else if err != nil || !ready || calls != 2 {
				t.Fatalf("confirmation retry: ready=%v err=%v calls=%d", ready, err, calls)
			}
		})
	}
}

func TestRequestFinalizeUploadObservesHTTPDateSharedCooldown(t *testing.T) {
	var calls atomic.Int64
	retryAt := time.Now().Add(3 * time.Second).Truncate(time.Second)
	u := newFinalizeTestUploader(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header: http.Header{
				"Retry-After":        []string{retryAt.Format(http.TimeFormat)},
				"X-RateLimit-Bucket": []string{"finalize-shared"},
				"X-RateLimit-Scope":  []string{"shared"},
			},
			Body: http.NoBody,
		}, nil
	})

	result, err := u.requestFinalizeUpload(context.Background(), "AbC123", 30*time.Millisecond)
	requireNoError(t, err, "")

	failIf(t, result.ready || result.failed || !result.retryAfterSet || result.retryAfter < time.Second, "finalize result=%+v, want retryable HTTP-date delay", result)
	target := uploadRouteTarget{rawURL: "https://idoud.cc/v1/uploads/AbC123/finalize"}
	if remaining := u.cooldowns.remaining(target, time.Now()); remaining < time.Second {
		t.Fatalf("shared finalize cooldown=%s, want HTTP-date deadline", remaining)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	if _, err := u.requestFinalizeUpload(ctx, "AbC123", 30*time.Millisecond); err != nil {
		t.Fatalf("deadline-limited retry returned error=%v, want transient not-ready", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("finalize transport calls=%d, want shared cooldown to suppress the second dispatch", got)
	}
}

func TestWaitForReadyAttemptHonorsRetryAfterBeforeNextPoll(t *testing.T) {
	var calls atomic.Int64
	var mu sync.Mutex
	var firstAt time.Time
	var secondAt time.Time
	u := newFinalizeTestUploader(func(*http.Request) (*http.Response, error) {
		call := calls.Add(1)
		now := time.Now()
		mu.Lock()
		if call == 1 {
			firstAt = now
		} else if call == 2 {
			secondAt = now
		}
		mu.Unlock()
		if call == 1 {
			return &http.Response{
				StatusCode: http.StatusTooManyRequests,
				Header:     http.Header{"Retry-After": []string{"0.06"}},
				Body:       http.NoBody,
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       http.NoBody,
		}, nil
	})
	u.opts.finalizePollInterval = time.Millisecond

	ready, err := u.waitForReadyAttempt(context.Background(), "https://idoud.cc/AbC123/file.bin", time.Second)
	failIf(t, err != nil || !ready, "waitForReadyAttempt ready=%t err=%v", ready, err)
	if got := calls.Load(); got != 2 {
		t.Fatalf("finalize transport calls=%d, want exactly one delayed retry", got)
	}
	mu.Lock()
	gap := secondAt.Sub(firstAt)
	mu.Unlock()
	failIf(t, gap < 50*time.Millisecond, "finalize retry gap=%s, want Retry-After delay before the next poll", gap)
}

func TestRequestFinalizeUploadHeaderless429UsesConservativeCooldown(t *testing.T) {
	u := newFinalizeTestUploader(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusTooManyRequests, Body: http.NoBody}, nil
	})
	u.opts.finalizePollInterval = time.Millisecond

	result, err := u.requestFinalizeUpload(context.Background(), "AbC123", 30*time.Millisecond)
	requireNoError(t, err, "")

	if !result.retryAfterSet || result.retryAfter < time.Second {
		t.Fatalf("headerless 429 retry delay=%s set=%t, want at least 1s", result.retryAfter, result.retryAfterSet)
	}
	target := uploadRouteTarget{rawURL: "https://idoud.cc/v1/uploads/AbC123/finalize"}
	if remaining := u.cooldowns.remaining(target, time.Now()); remaining < 900*time.Millisecond {
		t.Fatalf("headerless 429 shared cooldown=%s, want approximately 1s", remaining)
	}
}

func TestFinalChunkRateLimitDefersFinalizeProbe(t *testing.T) {
	const publicURL = "https://idoud.cc/AbC123/file.bin"
	for _, tc := range []struct {
		name       string
		probeCodes []int
		wantProbes int
		wantTries  int
	}{
		{"bare 409 stops after one probe", []int{http.StatusConflict}, 1, 2},
		{"200 ready stops after one probe", []int{http.StatusOK}, 1, 1},
		{"202 then 200 probes twice", []int{http.StatusAccepted, http.StatusOK}, 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var probeTimes []time.Time
			var waitValues []string
			tries := 0
			start := time.Now()

			u := newFinalizeTestUploader(func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodPost || req.URL.Path != "/v1/uploads/AbC123/finalize" {
					t.Fatalf("unexpected finalize request %s %s", req.Method, req.URL.Path)
				}
				mu.Lock()
				probeTimes = append(probeTimes, time.Now())
				waitValues = append(waitValues, req.URL.Query().Get("wait_ms"))
				n := len(probeTimes)
				mu.Unlock()

				code := http.StatusOK
				if n <= len(tc.probeCodes) {
					code = tc.probeCodes[n-1]
				}
				return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(publicURL))}, nil
			})
			u.opts.resumeTimeout = 3 * time.Second
			u.opts.finalizeRecover = time.Second
			u.opts.finalizeTimeout = time.Second
			u.opts.finalizePollInterval = time.Millisecond

			urls := &urlCapture{}
			urls.set(publicURL)
			err := u.retryChunkUpload(context.Background(), 36, 4, true, urls, "stream-unknown", func(_ context.Context, attempt int) (string, int, error) {
				mu.Lock()
				tries++
				mu.Unlock()
				if attempt == 0 {
					return "", http.StatusTooManyRequests, &requestError{
						status:        http.StatusTooManyRequests,
						retryAfterSet: true,
						retryAfter:    40 * time.Millisecond,
					}
				}
				return "", http.StatusOK, nil
			})
			requireNoError(t, err, "retryChunkUpload error = %v")

			mu.Lock()
			defer mu.Unlock()
			failIf(t, len(probeTimes) == 0, "no finalize probe observed")
			failIf(t, probeTimes[0].Sub(start) < 40*time.Millisecond, "first finalize probe at %s, want no finalize before 40ms", probeTimes[0].Sub(start))
			failIf(t, waitValues[0] != "1", "first finalize wait_ms=%q, want 1", waitValues[0])
			failIf(t, len(probeTimes) != tc.wantProbes, "finalize probes=%d, want %d", len(probeTimes), tc.wantProbes)
			failIf(t, tries != tc.wantTries, "upload attempts=%d, want %d", tries, tc.wantTries)
		})
	}
}
