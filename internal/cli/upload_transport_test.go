package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"
)

func TestBuildHTTP2TransportNegotiatesHTTP2(t *testing.T) {
	proto := make(chan int, 1)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proto <- r.ProtoMajor
		w.WriteHeader(http.StatusNoContent)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	client := &http.Client{Transport: buildHTTP2Transport(true, false, 32, "", bindConfig{})}
	resp, err := client.Get(srv.URL)
	requireNoError(t, err, "HTTP/2 request failed: %v")

	_ = resp.Body.Close()
	if got := <-proto; got != 2 {
		t.Fatalf("protocol major=%d, want 2", got)
	}
}

func TestBuildChunkClientsCreatesHTTP2Pool(t *testing.T) {
	opts := options{parallel: 512, http2Connections: 32, insecureTLS: true}
	clients := buildChunkClients(opts, bindConfig{})
	if len(clients) != 32 {
		t.Fatalf("client count=%d, want 32", len(clients))
	}
	transport, ok := clients[0].Transport.(*http.Transport)
	if !ok {
		t.Fatalf("transport type=%T, want *http.Transport", clients[0].Transport)
	}
	if !transport.ForceAttemptHTTP2 || transport.MaxConnsPerHost != 1 || transport.TLSNextProto != nil {
		t.Fatalf("unexpected HTTP/2 transport config: force=%t max=%d next=%v", transport.ForceAttemptHTTP2, transport.MaxConnsPerHost, transport.TLSNextProto)
	}
}

func TestUploadBodyGateSeparatesBodyWritesFromRequestLifetime(t *testing.T) {
	u := &uploader{uploadBodies: make(chan struct{}, 1)}
	firstLease, err := u.acquireUploadBody(context.Background(), 0)
	requireNoError(t, err, "acquire first body: %v")

	secondAcquired := make(chan *uploadBodyLease, 1)
	go func() {
		lease, acquireErr := u.acquireUploadBody(context.Background(), 1)
		if acquireErr == nil {
			secondAcquired <- lease
		}
	}()
	select {
	case <-secondAcquired:
		t.Fatal("second body acquired before the first body write completed")
	case <-time.After(30 * time.Millisecond):
	}

	firstLease.releaseWritten()
	firstLease.releaseRequest() // WroteRequest and the request defer may both release.
	select {
	case secondLease := <-secondAcquired:
		secondLease.releaseRequest()
	case <-time.After(time.Second):
		t.Fatal("second body did not start after the first body released its slot")
	}
}

func TestUploadBodyGateReusesHTTP2ConnectionAfterBodyWrite(t *testing.T) {
	lanes := make(chan int, 2)
	lanes <- 0
	lanes <- 1
	u := &uploader{
		uploadBodies:   make(chan struct{}, 4),
		chunkBodyLanes: lanes,
	}
	firstLease, err := u.acquireUploadBody(context.Background(), 0)
	requireNoError(t, err, "acquire first connection body: %v")

	secondLease, err := u.acquireUploadBody(context.Background(), 1)
	requireNoError(t, err, "acquire second connection body: %v")

	thirdAcquired := make(chan *uploadBodyLease, 1)
	go func() {
		lease, acquireErr := u.acquireUploadBody(context.Background(), 2)
		if acquireErr == nil {
			thirdAcquired <- lease
		}
	}()
	select {
	case <-thirdAcquired:
		t.Fatal("third body acquired while both HTTP/2 connections were occupied")
	case <-time.After(30 * time.Millisecond):
	}

	secondLease.releaseWritten()
	select {
	case lease := <-thirdAcquired:
		if lease.connectionLane != secondLease.connectionLane {
			t.Fatalf("reused lane=%d, want body-complete lane=%d", lease.connectionLane, secondLease.connectionLane)
		}
		lease.releaseRequest()
	case <-time.After(time.Second):
		t.Fatal("body did not start after WroteRequest released the HTTP/2 lane")
	}
	// The response defer is allowed to run after WroteRequest and must not put
	// the same lane into the pool twice.
	secondLease.releaseRequest()
	firstLease.releaseRequest()
}

func TestEffectiveUploadBodyConcurrencyAutoCapsOnlyLargeWindows(t *testing.T) {
	if got := effectiveUploadBodyConcurrency(32, 0); got != 32 {
		t.Fatalf("small automatic body concurrency=%d, want 32", got)
	}
	if got := effectiveUploadBodyConcurrency(512, 0); got != 96 {
		t.Fatalf("large automatic body concurrency=%d, want 96", got)
	}
	if got := effectiveUploadBodyConcurrency(512, 96); got != 96 {
		t.Fatalf("configured body concurrency=%d, want 96", got)
	}
	if got := effectiveUploadBodyConcurrency(512, 0, true); got != defaultStreamBodyWrites {
		t.Fatalf("stream body concurrency=%d, want %d", got, defaultStreamBodyWrites)
	}
}

func TestUploadNonFinalChunksPacesStartsAfterBurst(t *testing.T) {
	target, err := url.Parse("https://node.example/file.bin")
	requireNoError(t, err, "")

	var mu sync.Mutex
	starts := make([]time.Time, 0, 4)
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var firstStartedOnce sync.Once
	u := &uploader{
		opts: options{
			parallel:        4,
			chunkSize:       1,
			uploadKey:       "key",
			requestTimeout:  time.Second,
			uploadRampRPS:   10,
			uploadRampBurst: 1,
		},
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			mu.Lock()
			starts = append(starts, time.Now())
			isFirst := len(starts) == 1
			mu.Unlock()
			if isFirst {
				firstStartedOnce.Do(func() { close(firstStarted) })
				<-releaseFirst
			}
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, ContentLength: 0}, nil
		})},
	}
	src := &sourceFile{
		readerAt:        bytes.NewReader(make([]byte, 4)),
		size:            4,
		knownSize:       true,
		uploadURL:       target.String(),
		uploadURLParsed: target,
	}

	started := time.Now()
	done := make(chan error, 1)
	go func() {
		done <- u.uploadNonFinalChunks(context.Background(), src, 4, newURLCapture(src))
	}()
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("first request did not start")
	}
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	startedBeforeConfirmation := len(starts)
	mu.Unlock()
	failIf(t, startedBeforeConfirmation != 1, "requests before first confirmation=%d, want 1", startedBeforeConfirmation)
	close(releaseFirst)
	requireNoError(t, <-done, "uploadNonFinalChunks: %v")

	elapsed := time.Since(started)
	if len(starts) != 4 {
		t.Fatalf("request starts=%d, want 4", len(starts))
	}
	failIf(t, elapsed < 250*time.Millisecond, "elapsed=%s, want paced duration of at least 250ms", elapsed)
}

func TestUploadKnownFileStartsFinalChunkInsideInitialConcurrencyWindow(t *testing.T) {
	target, err := url.Parse("https://node.example/file.bin")
	requireNoError(t, err, "")

	started := make(chan bool, 4)
	release := make(chan struct{})
	u := &uploader{
		opts: options{
			parallel: 2, chunkSize: 1, uploadKey: "key",
			requestTimeout: time.Second, finalChunkTimeout: time.Second,
		},
		client: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			started <- req.Header.Get(headerUploadFinalChunk) == "1"
			<-release
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, ContentLength: 0}, nil
		})},
	}
	src := &sourceFile{
		readerAt:        bytes.NewReader(make([]byte, 4)),
		size:            4,
		knownSize:       true,
		uploadURL:       target.String(),
		uploadURLParsed: target,
	}

	done := make(chan error, 1)
	go func() {
		done <- u.uploadKnownFileChunks(context.Background(), src, 3, newURLCapture(src))
	}()
	first := <-started
	second := <-started
	if first == second {
		close(release)
		t.Fatalf("initial requests final flags=%t/%t, want one final and one non-final", first, second)
	}
	close(release)
	requireNoError(t, <-done, "uploadKnownFileChunks: %v")

	finalCount := 0
	if first {
		finalCount++
	}
	if second {
		finalCount++
	}
	for i := 0; i < 2; i++ {
		if <-started {
			finalCount++
		}
	}
	failIf(t, finalCount != 1, "final request count=%d, want 1", finalCount)
}

func TestUploadKnownFileContinuesOnFreeNode(t *testing.T) {
	u, src := aliasPlan(t, []int{0, 1})
	u.opts.chunkSize = 1
	data := "abcdefghijklmnop"
	src.readerAt = bytes.NewReader([]byte(data))
	src.size, src.knownSize = int64(len(data)), true
	for _, i := range []int64{1, 3, 5, 7, 8, 10, 12, 14} {
		src.markChunkCommitted(i)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	// The first node cannot acknowledge until all of the second node's
	// missing parts arrive. A shared FIFO gets stuck behind its third PUT.
	freeDone := make(chan struct{})
	var mu sync.Mutex
	seen := make(map[string]string)
	var free int
	u.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(r.Body)
		r.Body.Close()
		if err != nil {
			return nil, err
		}
		mu.Lock()
		key := r.Header.Get("Content-Range")
		if _, ok := seen[key]; ok {
			t.Errorf("duplicate PUT %s", key)
		}
		seen[key] = r.URL.Host + ":" + string(body)
		if r.URL.Host == "b.example" {
			free++
			if free == 4 {
				close(freeDone)
			}
		}
		mu.Unlock()
		if r.URL.Host == "a.example" {
			select {
			case <-freeDone:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	requireNoError(t, u.uploadKnownFileChunks(ctx, src, 15, newURLCapture(src)), "upload: %v")
	for _, i := range []int64{0, 2, 4, 6, 9, 11, 13, 15} {
		want := []string{"a.example:", "b.example:"}[i%2] + data[i:i+1]
		if got := seen[buildContentRange(i, i+1)]; got != want {
			t.Fatalf("chunk %d: got %q, want %q", i, got, want)
		}
	}
	if len(seen) != 8 {
		t.Fatalf("replayed committed ranges: %v", seen)
	}
}

func TestUploadKnownFileCancelStopsAllQueues(t *testing.T) {
	u, src := aliasPlan(t, []int{0, 1})
	u.opts.chunkSize = 1
	src.readerAt = bytes.NewReader([]byte("abcdefgh"))
	src.size, src.knownSize = 8, true
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var mu sync.Mutex
	started := map[string]bool{}
	u.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		defer r.Body.Close()
		mu.Lock()
		started[r.URL.Host] = true
		if len(started) == 2 {
			cancel()
		}
		mu.Unlock()
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}
	err := u.uploadKnownFileChunks(ctx, src, 7, newURLCapture(src))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled upload returned %v", err)
	}
}

func TestUploadKnownFileSerialResumeAcrossNodes(t *testing.T) {
	for _, paced := range []bool{false, true} {
		u, src := aliasPlan(t, []int{1, 0})
		u.opts.parallel, u.opts.chunkSize = 1, 1
		if paced {
			u.opts.uploadRampRPS, u.opts.uploadRampBurst = 100, 2
		}
		src.readerAt = bytes.NewReader([]byte("abcdef"))
		src.size, src.knownSize = 6, true
		src.markChunkCommitted(2)
		var mu sync.Mutex
		var sent bytes.Buffer
		u.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			defer r.Body.Close()
			mu.Lock()
			defer mu.Unlock()
			_, err := sent.ReadFrom(r.Body)
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, err
		})}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		err := u.uploadKnownFileChunks(ctx, src, 5, newURLCapture(src))
		if err == nil {
			// A second pass over an already completed plan must send nothing.
			err = u.uploadKnownFileChunks(ctx, src, 5, newURLCapture(src))
		}
		cancel()
		if err != nil || sent.String() != "afbde" {
			t.Fatalf("paced=%t sent=%q err=%v", paced, sent.String(), err)
		}
	}
}
