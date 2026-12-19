package cli

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestUploadBodyWindowRecoversFromCongestion(t *testing.T) {
	u := &uploader{opts: options{parallel: 192, chunkSize: 1024, streamMemory: 1 << 20}}
	u.configureUploadBodies(&sourceFile{stream: strings.NewReader("")})
	acquire := func() *uploadBodyLease {
		l, err := u.acquireUploadBody(t.Context(), 0)
		requireNoError(t, err, "acquire writer: %v")
		return l
	}
	checkFull := func() {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := u.acquireUploadBody(ctx, 1); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected a queued writer, got %v", err)
		}
	}
	stream := newAdaptiveStreamController(u, 192, 1024)
	for range 12 {
		l := acquire()
		checkFull()
		l.finishWrite(30 * time.Second)
		stream.finishChunk(1024, stream.beginChunk(), true)
	}
	if target, _ := stream.pool.stats(); target > 5 {
		t.Fatalf("slow upload packed %d parts ahead", target)
	}
	// Let the link recover, then reduce it again with old successful writes
	// still outstanding. They must not undo the reduction.
	w := u.bodyWindow
	w.recoverAt = time.Time{}
	acquire().finishWrite(50 * time.Millisecond)
	a, b := acquire(), acquire()
	a.finishWrite(50 * time.Millisecond)
	c, d, e := acquire(), acquire(), acquire()
	c.finishWrite(6 * time.Second)
	if w.limit != 2 {
		t.Fatalf("slow part left %d writers", w.limit)
	}
	w.failed(http.StatusRequestTimeout)
	b.finishWrite(10 * time.Millisecond)
	d.finishWrite(10 * time.Millisecond)
	checkFull()
	e.releaseRequest()
	last := acquire()
	checkFull()
	last.releaseRequest()
}

func TestUploadBodyWindowSpeedChanges(t *testing.T) {
	u := &uploader{opts: options{parallel: 192}}
	u.configureUploadBodies(&sourceFile{})
	w := u.bodyWindow
	// Full 10 MiB writes on a shared link, including a collapse with no
	// HTTP failure and a recovery after the cooldown. Finish old leases too.
	round := func(mbps int) {
		t.Helper()
		leases := make([]*uploadBodyLease, w.limit)
		for i := range leases {
			var err error
			leases[i], err = u.acquireUploadBody(t.Context(), int64(i))
			requireNoError(t, err, "acquire writer: %v")
		}
		elapsed := time.Duration(defaultChunkSize * 8 * int64(len(leases)) * 1000 / int64(mbps))
		for _, l := range leases {
			l.finishWrite(elapsed)
		}
	}
	round(1)
	if w.limit != 1 {
		t.Fatal("1 Mbps must remain serial")
	}
	for range 6 {
		round(1000)
	}
	if w.limit < 4 {
		t.Fatalf("no ramp on fast link: %d", w.limit)
	}
	round(10)
	if w.limit != 1 {
		t.Fatalf("did not reset after collapse: %d", w.limit)
	}
	w.recoverAt = time.Time{}
	round(100)
	if w.limit != 2 {
		t.Fatalf("did not recover at 100 Mbps: %d", w.limit)
	}
}

func TestUploadBodyWindowSkipsCanceledWriter(t *testing.T) {
	u := &uploader{opts: options{parallel: 4}}
	u.configureUploadBodies(&sourceFile{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := u.acquireUploadBody(ctx, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled writer acquired the available slot: %v", err)
	}
	live, err := u.acquireUploadBody(t.Context(), 1)
	requireNoError(t, err, "acquire after cancellation: %v")
	live.releaseRequest()
}

func TestUploadBodyWindowHonorsManualLimit(t *testing.T) {
	u := &uploader{opts: options{parallel: 32, uploadBodyConcurrency: 2}}
	u.configureUploadBodies(&sourceFile{})
	a, err := u.acquireUploadBody(t.Context(), 0)
	requireNoError(t, err, "first: %v")
	b, err := u.acquireUploadBody(t.Context(), 1)
	requireNoError(t, err, "second: %v")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := u.acquireUploadBody(ctx, 2); !errors.Is(err, context.Canceled) {
		t.Fatalf("third writer bypassed -b 2: %v", err)
	}
	a.releaseRequest()
	b.releaseRequest()
}
