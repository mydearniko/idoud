package cli

import (
	"context"
	"sync"
	"time"
)

// streamBufferPool owns complete, independently retryable request bodies. It
// grows lazily: increasing the target grants allocation permission but does
// not allocate RAM until the stream can actually produce another chunk.
type streamBufferPool struct {
	chunkSize int
	max       int
	free      chan []byte
	grew      chan struct{}

	mu        sync.Mutex
	target    int
	allocated int
}

func newStreamBufferPool(chunkSize, maxBuffers, targetBuffers int) *streamBufferPool {
	if chunkSize < 1 {
		chunkSize = 1
	}
	if maxBuffers < 1 {
		maxBuffers = 1
	}
	if targetBuffers < 1 {
		targetBuffers = 1
	}
	if targetBuffers > maxBuffers {
		targetBuffers = maxBuffers
	}
	return &streamBufferPool{
		chunkSize: chunkSize,
		max:       maxBuffers,
		free:      make(chan []byte, maxBuffers),
		grew:      make(chan struct{}, 1),
		target:    targetBuffers,
	}
}

func (p *streamBufferPool) acquire(ctx context.Context) ([]byte, error) {
	if p == nil {
		return nil, context.Canceled
	}
	for {
		p.mu.Lock()
		// Reuse returned bodies while the producer fits the initial
		// single-writer window. Once it outpaces that window, grow ahead
		// of demand so allocations don't stall a burst of parallel PUTs.
		if p.allocated < p.target && (p.allocated > 4 || len(p.free) == 0) {
			p.allocated++
			p.mu.Unlock()
			return make([]byte, p.chunkSize), nil
		}
		p.mu.Unlock()

		select {
		case <-p.grew:
			continue
		case buf := <-p.free:
			if cap(buf) < p.chunkSize {
				buf = make([]byte, p.chunkSize)
			} else {
				buf = buf[:p.chunkSize]
			}
			return buf, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (p *streamBufferPool) release(buf []byte) {
	if p == nil || buf == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.allocated > p.target {
		p.allocated--
		return
	}

	select {
	case p.free <- buf:
	default:
		// A full free queue can only happen during cancellation or duplicate
		// cleanup. Drop the buffer and keep accounting internally consistent.
		if p.allocated > 0 {
			p.allocated--
		}
	}
}

func (p *streamBufferPool) setTarget(target int) {
	if p == nil {
		return
	}
	if target < 1 {
		target = 1
	}
	if target > p.max {
		target = p.max
	}
	p.mu.Lock()
	// The single reader may already be asleep with every buffer in
	// flight. A larger limit need not wait for a storage confirmation.
	if target > p.target && p.allocated >= p.target {
		select {
		case p.grew <- struct{}{}:
		default:
		}
	}
	p.target = target
	// Drop idle bodies now, even if the producer has stopped reading.
	// In-flight bodies retire on release. Never wait for the reader.
	for p.allocated > target {
		select {
		case <-p.free:
			p.allocated--
		default:
			p.mu.Unlock()
			return
		}
	}
	p.mu.Unlock()
}

func (p *streamBufferPool) stats() (target, allocated int) {
	if p == nil {
		return 0, 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.target, p.allocated
}

func (u *uploader) streamBufferCountLimit(workers int, ownedBytes int64) int {
	configured := int64(0)
	chunkSize := defaultChunkSize
	if u != nil {
		configured = u.opts.streamMemory
		if u.opts.chunkSize > 0 {
			chunkSize = u.opts.chunkSize
		}
	}
	return streamBufferLimit(workers, chunkSize, configured, ownedBytes)
}

func (u *uploader) streamParallelLimit(workers int) int {
	if workers < 1 {
		return 1
	}
	limit := u.streamBufferCountLimit(workers, 0)
	// The minimum pool can look ahead by a byte instead of a whole part.
	if limit > 2 {
		limit--
	}
	return min(workers, limit)
}

// adaptiveStreamController raises the number of complete request bodies only
// after the source has proven it can keep the current window occupied. It
// doubles quickly on healthy high-bandwidth paths and contracts on transport,
// server, or rate-limit retries. Route-specific limits remain authoritative in
// uploadPUT; this controller only governs client RAM and aggregate in-flight
// work.
type adaptiveStreamController struct {
	u           *uploader
	pool        *streamBufferPool
	chunkSize   int64
	maxActive   int
	floorActive int

	mu             sync.Mutex
	activeTarget   int
	inFlight       int
	peakInFlight   int
	completed      int
	completedBytes int64
	epochStarted   time.Time
	totalRTT       time.Duration
	lastDecrease   time.Time
}

func newAdaptiveStreamController(u *uploader, workers int, chunkSize int64) *adaptiveStreamController {
	if workers < 1 {
		workers = 1
	}
	if chunkSize < 1 {
		chunkSize = defaultChunkSize
	}
	allowed := u.streamBufferCountLimit(workers, 0) - 1
	if allowed < 1 {
		allowed = 1
	}
	if allowed > workers {
		allowed = workers
	}
	initial := u.streamRequestLimit(defaultStreamInitialParallel)
	if initial > allowed {
		initial = allowed
	}
	if initial > workers {
		initial = workers
	}
	if initial < 1 {
		initial = 1
	}
	floor := 4
	if floor > initial {
		floor = initial
	}
	pool := newStreamBufferPool(int(chunkSize), workers+1, initial+1)
	c := &adaptiveStreamController{
		u:            u,
		pool:         pool,
		chunkSize:    chunkSize,
		maxActive:    workers,
		floorActive:  floor,
		activeTarget: initial,
		epochStarted: time.Now(),
		peakInFlight: 0,
		lastDecrease: time.Time{},
	}
	if u != nil {
		u.logf("stream window start active=%d max=%d buffers=%d memory=%s", initial, allowed, initial+1, formatByteSize(int64(initial+1)*chunkSize))
	}
	return c
}

func (c *adaptiveStreamController) beginChunk() time.Time {
	if c == nil {
		return time.Now()
	}
	c.mu.Lock()
	c.inFlight++
	if c.inFlight > c.peakInFlight {
		c.peakInFlight = c.inFlight
	}
	c.mu.Unlock()
	return time.Now()
}

// A fast full body proves that the uplink can use more writers even when
// the provider hasn't confirmed any parts yet. Never grow on a retry burst.
func (c *adaptiveStreamController) writerWindowGrew() {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if now.Sub(c.lastDecrease) < 2*time.Second {
		return
	}
	limit := c.u.streamRequestLimit(c.maxActive)
	if limit <= c.activeTarget {
		return
	}
	_, allocated := c.pool.stats()
	allowed := c.u.streamBufferCountLimit(c.maxActive, int64(allocated)*c.chunkSize) - 1
	next := min(limit, allowed, 2*c.activeTarget)
	if next > c.activeTarget {
		c.activeTarget = next
		c.resetEpochLocked(now)
		c.pool.setTarget(next + 1)
	}
}

func (c *adaptiveStreamController) finishChunk(size int64, started time.Time, success bool) {
	if c == nil {
		return
	}
	now := time.Now()
	duration := now.Sub(started)
	c.mu.Lock()
	if c.inFlight > 0 {
		c.inFlight--
	}
	limit := c.u.streamRequestLimit(c.maxActive)
	if limit < c.activeTarget {
		c.activeTarget = limit
		c.pool.setTarget(limit + 1)
		c.resetEpochLocked(now)
	}
	if !success {
		c.decreaseLocked(0, now)
		c.mu.Unlock()
		return
	}
	c.completed++
	c.completedBytes += size
	c.totalRTT += duration

	threshold := min(12, max(1, c.activeTarget/8))
	if c.completed < threshold {
		c.mu.Unlock()
		return
	}

	current := c.activeTarget
	saturatedAt := current * 3 / 4
	if saturatedAt < 1 {
		saturatedAt = 1
	}
	saturated := c.peakInFlight >= saturatedAt
	elapsed := now.Sub(c.epochStarted)
	bytesDone := c.completedBytes
	avgRTT := time.Duration(0)
	if c.completed > 0 {
		avgRTT = c.totalRTT / time.Duration(c.completed)
	}
	c.resetEpochLocked(now)
	if !saturated || current >= limit {
		c.mu.Unlock()
		return
	}

	_, allocated := c.pool.stats()
	ownedBytes := int64(allocated) * c.chunkSize
	allowed := c.u.streamBufferCountLimit(c.maxActive, ownedBytes) - 1
	allowed = min(allowed, limit)
	if allowed <= current {
		c.mu.Unlock()
		return
	}
	next := current * 2
	if next < current+4 {
		next = current + 4
	}
	if next > allowed {
		next = allowed
	}
	c.activeTarget = next
	c.pool.setTarget(next + 1)
	c.mu.Unlock()

	if c.u != nil {
		rate := float64(0)
		if elapsed > 0 {
			rate = float64(bytesDone) / elapsed.Seconds()
		}
		c.u.logf("stream window grow active=%d->%d measured=%s/s avg_rtt=%s memory=%s", current, next, formatByteSize(int64(rate)), avgRTT.Round(time.Millisecond), formatByteSize(int64(next+1)*c.chunkSize))
	}
}

func (c *adaptiveStreamController) resetEpochLocked(now time.Time) {
	c.completed = 0
	c.completedBytes = 0
	c.totalRTT = 0
	c.peakInFlight = c.inFlight
	c.epochStarted = now
}

func (c *adaptiveStreamController) observeRetry(status int) {
	if c == nil || (status > 0 && status != 408 && status < 429) || (status > 429 && status < 500) {
		return
	}
	now := time.Now()
	c.mu.Lock()
	c.decreaseLocked(status, now)
	c.mu.Unlock()
}

func (c *adaptiveStreamController) decreaseLocked(status int, now time.Time) {
	if !c.lastDecrease.IsZero() && now.Sub(c.lastDecrease) < 500*time.Millisecond {
		return
	}
	current := c.activeTarget
	next := current * 3 / 4
	if status == 429 || status == 408 {
		next = current / 2
	}
	next = min(next, c.u.streamRequestLimit(c.maxActive))
	if next < c.floorActive {
		next = c.floorActive
	}
	if next >= current {
		return
	}
	c.activeTarget = next
	c.pool.setTarget(next + 1)
	c.lastDecrease = now
	c.resetEpochLocked(now)
	if c.u != nil {
		c.u.logf("stream window reduce active=%d->%d status=%d", current, next, status)
	}
}
