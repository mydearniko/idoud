package cli

import (
	"runtime/debug"
	"testing"
	"time"
)

func TestExhaustedRuntimeLimitKeepsOnlyRequiredStreamBuffers(t *testing.T) {
	previous := debug.SetMemoryLimit(-1)
	defer debug.SetMemoryLimit(previous)
	for _, limit := range []int64{0, 1} {
		debug.SetMemoryLimit(limit)
		if n := streamBufferLimit(64, browserChunkSize, 0, 0); n != 2 {
			t.Fatalf("limit=%d: got %d buffers, want pending and lookahead only", limit, n)
		}
		if policy := automaticArchivePrefetchPolicy(streamMemoryAvailable(), 4); policy.workers != 0 {
			t.Fatalf("limit=%d: unexpected archive prefetch: %+v", limit, policy)
		}
	}
}

func TestStreamBufferLimitScalesWithHeadroom(t *testing.T) {
	low := automaticStreamMemoryBudget(256 * 1024 * 1024)
	high := automaticStreamMemoryBudget(8 * 1024 * 1024 * 1024)
	failIf(t, low >= high, "budgets low=%d high=%d, want scaling", low, high)
	failIf(t, high != maximumAutoStreamMemory, "high budget=%d, want cap %d", high, maximumAutoStreamMemory)
}

func TestStreamBufferLimitHonorsConfiguredBudgetAndWorkerCap(t *testing.T) {
	got := streamBufferLimit(512, browserChunkSize, 64*1024*1024, 0)
	failIf(t, got != int((64*1024*1024)/browserChunkSize), "stream buffer count=%d", got)
	got = streamBufferLimit(3, browserChunkSize, 4*1024*1024*1024, 0)
	failIf(t, got != 4, "worker-capped buffers=%d, want 4", got)
}

func TestStreamBufferPoolAllocatesLazilyAndShrinks(t *testing.T) {
	pool := newStreamBufferPool(1024, 16, 8)
	if _, allocated := pool.stats(); allocated != 0 {
		t.Fatalf("allocated=%d before acquire, want 0", allocated)
	}
	ctx := t.Context()
	bufs := make([][]byte, 0, 8)
	for range 8 {
		buf, err := pool.acquire(ctx)
		requireNoError(t, err, "")

		bufs = append(bufs, buf)
	}
	if _, allocated := pool.stats(); allocated != 8 {
		t.Fatalf("allocated=%d, want 8", allocated)
	}
	pool.setTarget(3)
	for _, buf := range bufs {
		pool.release(buf)
	}
	if target, allocated := pool.stats(); target != 3 || allocated != 3 {
		t.Fatalf("pool target/allocated=%d/%d, want 3/3", target, allocated)
	}
}

func TestStreamBufferPoolShrinksWhileProducerPaused(t *testing.T) {
	pool := newStreamBufferPool(1024, 8, 8)
	var bufs [][]byte
	for range 8 {
		buf, err := pool.acquire(t.Context())
		requireNoError(t, err, "acquire")
		bufs = append(bufs, buf)
	}
	for _, buf := range bufs[1:] {
		pool.release(buf)
	}
	pool.setTarget(2)
	if _, allocated := pool.stats(); allocated != 2 || len(pool.free) != 1 {
		t.Fatalf("paused producer retained %d buffers (%d idle)", allocated, len(pool.free))
	}
	bufs[0][0] = 1
	next, err := pool.acquire(t.Context())
	requireNoError(t, err, "resume")
	next[0] = 2
	if bufs[0][0] != 1 {
		t.Fatal("resuming overwrote an in-flight request")
	}
	pool.release(bufs[0])
	pool.release(next)
}

func TestStreamBufferPoolSlowProducerReusesReleasedBodies(t *testing.T) {
	pool := newStreamBufferPool(1024, 16, 8)
	// Hold the pending part until the next read proves it isn't final.
	pending, err := pool.acquire(t.Context())
	requireNoError(t, err, "pending part")
	for i := range 16 {
		pending[0] = byte(i + 1)
		next, err := pool.acquire(t.Context())
		requireNoError(t, err, "next part")
		next[0] = 0
		if pending[0] != byte(i+1) {
			t.Fatal("read overwrote the pending part")
		}
		pool.release(pending)
		pending = next
	}
	pool.release(pending)
	if _, allocated := pool.stats(); allocated != 2 {
		t.Fatalf("slow producer retained %d buffers for two live parts", allocated)
	}
}

func TestStreamBufferPoolReusesBurstBeforeGrowingAgain(t *testing.T) {
	pool := newStreamBufferPool(1024, 33, 33)
	take := func() []byte {
		buf, err := pool.acquire(t.Context())
		requireNoError(t, err, "acquire")
		return buf
	}
	pending := take()
	pending[0] = 1
	var burst [][]byte
	for range 5 {
		burst = append(burst, take())
	}
	for _, buf := range burst {
		pool.release(buf)
	}
	for range 64 {
		buf := take()
		buf[0] = 0
		pool.release(buf)
	}
	if _, allocated := pool.stats(); allocated > 6 {
		t.Fatalf("slow tail grew the pool to %d buffers", allocated)
	}
	for range 32 {
		take()[0] = 0
	}
	if pending[0] != 1 {
		t.Fatal("second burst overwrote an in-flight part")
	}
}

func TestAdaptiveStreamControllerRampsAndBacksOff(t *testing.T) {
	u := &uploader{opts: options{
		parallel:     384,
		chunkSize:    1024,
		streamMemory: 1024 * 1024,
	}}
	controller := newAdaptiveStreamController(u, 384, 1024)
	starts := make([]time.Time, 64)
	for i := range starts {
		starts[i] = controller.beginChunk()
	}
	for i := 0; i < 8; i++ {
		controller.finishChunk(1024, starts[i], true)
	}
	controller.mu.Lock()
	grown := controller.activeTarget
	controller.mu.Unlock()
	failIf(t, grown != 128, "grown target=%d, want 128", grown)

	controller.observeRetry(429)
	controller.mu.Lock()
	reduced := controller.activeTarget
	controller.mu.Unlock()
	failIf(t, reduced != 64, "reduced target=%d, want 64", reduced)
}
