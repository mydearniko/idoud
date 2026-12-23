package cli

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	routeProbeTimeout       = 2 * time.Second
	routeProbeJoinGrace     = 250 * time.Millisecond
	routeProbeEscalateAfter = 500 * time.Millisecond
	routeFailureBaseBackoff = 30 * time.Second
	routeFailureMaxBackoff  = 2 * time.Minute
	// Short transfers can justify a brief startup wait for the public origin.
	uploadCanonicalJoinMaxChunks = 5
)

type routeCircuitState struct {
	failures     int
	blockedUntil time.Time
}

type routeCircuitSet struct {
	mu     sync.Mutex
	states map[string]routeCircuitState
}

func newRouteCircuitSet() *routeCircuitSet {
	return &routeCircuitSet{states: make(map[string]routeCircuitState)}
}

func (u *uploader) ensureRouteState() {
	if u == nil {
		return
	}
	u.routeInit.Do(func() {
		if u.routes == nil {
			u.routes = newRouteCircuitSet()
		}
		if u.routeLimits == nil {
			u.routeLimits = newRouteLimiterSet()
		}
		if u.cooldowns == nil {
			u.cooldowns = newUploadCooldownSet()
		}
	})
}

func routeOriginKey(raw string) string {
	// Common mirror URLs already begin with the canonical origin. Keep
	// escaped paths, unusual authorities and large backing strings on the
	// standard parser so invalid URLs retain their original circuit keys.
	if len(raw) <= 1024 && strings.HasPrefix(raw, "https://") {
		const start = len("https://")
		for i := start; i < len(raw); i++ {
			c := raw[i]
			if c == '/' && i > start {
				if strings.IndexFunc(raw[i:], func(r rune) bool { return r < ' ' || r == 127 || r == '%' }) < 0 {
					return raw[:i]
				}
				break
			}
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '.' || c == '-') {
				break
			}
		}
	}
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed == nil || parsed.Scheme == "" || parsed.Host == "" {
		return strings.TrimSpace(raw)
	}
	return strings.ToLower(parsed.Scheme + "://" + parsed.Host)
}

func (s *routeCircuitSet) available(raw string, now time.Time) bool {
	if s == nil {
		return true
	}
	if now.IsZero() {
		now = time.Now()
	}
	key := routeOriginKey(raw)
	s.mu.Lock()
	state, ok := s.states[key]
	s.mu.Unlock()
	return !ok || !state.blockedUntil.After(now)
}

func routeFailure(status int, err error) bool {
	if err != nil {
		var statusErr *requestError
		if errors.As(err, &statusErr) && statusErr != nil {
			// Node upload-buffer pressure is a retryable scheduling signal, not
			// evidence that the origin is unhealthy. Keep the route available and
			// honor its Retry-After instead of opening the circuit for 30 seconds.
			if statusErr.backpressure {
				return false
			}
			if statusErr.status > 0 {
				status = statusErr.status
			} else {
				var netErr net.Error
				if errors.As(err, &netErr) || errors.Is(err, context.DeadlineExceeded) {
					return true
				}
				if status == 0 {
					return false
				}
			}
		} else {
			var netErr net.Error
			if errors.As(err, &netErr) || errors.Is(err, context.DeadlineExceeded) {
				return true
			}
			if status == 0 {
				return false
			}
		}
	}
	switch status {
	case http.StatusRequestTimeout,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
		520, 522, 523, 524, 525, 526, 530:
		return true
	default:
		return false
	}
}

func (s *routeCircuitSet) failure(raw string, status int, err error) {
	if s == nil || !routeFailure(status, err) {
		return
	}
	key := routeOriginKey(raw)
	if key == "" {
		return
	}
	now := time.Now()
	s.mu.Lock()
	state := s.states[key]
	state.failures++
	shift := state.failures - 1
	if shift > 2 {
		shift = 2
	}
	backoff := routeFailureBaseBackoff * time.Duration(1<<uint(shift))
	if backoff > routeFailureMaxBackoff {
		backoff = routeFailureMaxBackoff
	}
	deadline := now.Add(backoff)
	if deadline.After(state.blockedUntil) {
		state.blockedUntil = deadline
	}
	s.states[key] = state
	s.mu.Unlock()
}

func (s *routeCircuitSet) probing(raw string, until time.Time) routeCircuitState {
	if s == nil || until.IsZero() {
		return routeCircuitState{}
	}
	key := routeOriginKey(raw)
	if key == "" {
		return routeCircuitState{}
	}
	s.mu.Lock()
	state := s.states[key]
	if until.After(state.blockedUntil) {
		state.blockedUntil = until
	}
	s.states[key] = state
	s.mu.Unlock()
	return state
}

func (s *routeCircuitSet) snapshot(origin string) routeCircuitState {
	if s == nil {
		return routeCircuitState{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.states[origin]
}

// A probe or range response must not clear a newer failure.
func (s *routeCircuitSet) probeSuccess(raw string, pending routeCircuitState) bool {
	if s == nil {
		return false
	}
	key := routeOriginKey(raw)
	s.mu.Lock()
	defer s.mu.Unlock()
	if state, ok := s.states[key]; !ok || state != pending {
		return false
	}
	delete(s.states, key)
	return true
}

type routeLimiter struct {
	sem chan struct{}
}

type routeLimiterSet struct {
	mu     sync.Mutex
	limits map[string]*routeLimiter
	nodes  map[string]*routeLimiter
}

func newRouteLimiterSet() *routeLimiterSet {
	return &routeLimiterSet{limits: make(map[string]*routeLimiter), nodes: make(map[string]*routeLimiter)}
}

func (s *routeLimiterSet) configure(targets []uploadRouteTarget) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, target := range targets {
		if target.maxParallel < 1 {
			continue
		}
		key := routeOriginKey(target.rawURL)
		if key == "" {
			continue
		}
		if existing := s.limits[key]; existing == nil {
			s.limits[key] = &routeLimiter{sem: make(chan struct{}, target.maxParallel)}
		}
		// Aliases of one physical node share its configured limit. The
		// node-wide gate keeps N aliases from multiplying advertised capacity.
		if nodeKey := uploadPhysicalNodeKey(target); nodeKey != "" {
			if existing := s.nodes[nodeKey]; existing == nil {
				s.nodes[nodeKey] = &routeLimiter{sem: make(chan struct{}, target.maxParallel)}
			}
		}
	}
}

func (s *routeLimiterSet) acquireTarget(ctx context.Context, target uploadRouteTarget) (func(), error) {
	if s == nil {
		return func() {}, nil
	}
	nodeKey := uploadPhysicalNodeKey(target)
	s.mu.Lock()
	nodeLimit := s.nodes[nodeKey]
	s.mu.Unlock()
	if nodeLimit == nil || nodeKey == "" {
		return s.acquire(ctx, target.rawURL)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case nodeLimit.sem <- struct{}{}:
		releaseOrigin, err := s.acquire(ctx, target.rawURL)
		if err != nil {
			<-nodeLimit.sem
			return nil, err
		}
		var once sync.Once
		return func() {
			once.Do(func() {
				releaseOrigin()
				<-nodeLimit.sem
			})
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *routeLimiterSet) acquire(ctx context.Context, raw string) (func(), error) {
	if s == nil {
		return func() {}, nil
	}
	key := routeOriginKey(raw)
	s.mu.Lock()
	limiter := s.limits[key]
	s.mu.Unlock()
	if limiter == nil {
		return func() {}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case limiter.sem <- struct{}{}:
		var once sync.Once
		return func() { once.Do(func() { <-limiter.sem }) }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func allUploadRouteTargets(src *sourceFile) []uploadRouteTarget {
	if src == nil {
		return nil
	}
	out := make([]uploadRouteTarget, 0, len(src.uploadRouteTargets)+len(src.uploadFallbackTargets))
	out = append(out, src.uploadRouteTargets...)
	out = append(out, src.uploadFallbackTargets...)
	return out
}

func uploadPhysicalNodeKey(target uploadRouteTarget) string {
	if nodeID := strings.TrimSpace(target.nodeID); nodeID != "" {
		return "node\x00" + nodeID
	}
	if origin := routeOriginKey(target.rawURL); origin != "" {
		return "origin\x00" + origin
	}
	return ""
}

// scheduledPendingNodeKeys returns the physical nodes that own at least one
// uncommitted chunk. Chunk ownership is periodic under the alias schedule, so
// counting assigned chunks per node and subtracting committed chunks avoids
// materializing every pending chunk of a large upload. Single-part alias
// uploads only require the preferred node's alias group; only seekable
// multi-part sources can skip committed chunks, while known-size streams still
// upload every chunk.
func scheduledPendingNodeKeys(u *uploader, src *sourceFile, targets []uploadRouteTarget) map[string]struct{} {
	required := make(map[string]struct{})
	if u == nil || src == nil || len(targets) == 0 {
		return required
	}
	if !src.knownSize || src.size <= 0 || u.opts.chunkSize <= 0 {
		return scheduledPrimaryNodeKeys(src, targets)
	}
	totalChunks := (src.size-1)/u.opts.chunkSize + 1
	if totalChunks == 1 {
		preferred := scheduledUploadRouteIndex(src, len(targets), 0)
		if preferred >= 0 && preferred < len(targets) {
			if key := uploadPhysicalNodeKey(targets[preferred]); key != "" {
				required[key] = struct{}{}
			}
		}
		return required
	}
	if src.readerAt == nil {
		return scheduledPrimaryNodeKeys(src, targets)
	}
	period := 1
	if len(targets) > 1 {
		switch {
		case len(src.uploadAliasTargets) > 0:
			period = len(src.uploadAliasTargets)
			if len(src.uploadTargetSchedule) > 0 {
				period = len(src.uploadTargetSchedule)
			}
		case len(src.uploadTargetSchedule) > 0:
			period = len(src.uploadTargetSchedule)
		default:
			period = len(targets)
		}
	}
	assigned := make(map[string]int64)
	for residue := range period {
		if int64(residue) >= totalChunks {
			break
		}
		preferred := scheduledUploadRouteIndex(src, len(targets), int64(residue))
		if preferred < 0 || preferred >= len(targets) {
			continue
		}
		key := uploadPhysicalNodeKey(targets[preferred])
		if key == "" {
			continue
		}
		assigned[key] += (totalChunks-1-int64(residue))/int64(period) + 1
	}
	if len(assigned) == 0 {
		return required
	}
	committed := make(map[string]int64, len(assigned))
	src.committedMu.Lock()
	for index := range src.committedChunks {
		if index < 0 || index >= totalChunks {
			continue
		}
		preferred := scheduledUploadRouteIndex(src, len(targets), index)
		if preferred < 0 || preferred >= len(targets) {
			continue
		}
		key := uploadPhysicalNodeKey(targets[preferred])
		if _, ok := assigned[key]; !ok {
			continue
		}
		committed[key]++
	}
	src.committedMu.Unlock()
	for key, count := range assigned {
		if committed[key] < count {
			required[key] = struct{}{}
		}
	}
	return required
}

func scheduledPrimaryNodeKeys(src *sourceFile, targets []uploadRouteTarget) map[string]struct{} {
	required := make(map[string]struct{})
	add := func(index int) {
		if index < 0 || index >= len(targets) {
			return
		}
		if key := uploadPhysicalNodeKey(targets[index]); key != "" {
			required[key] = struct{}{}
		}
	}
	if src != nil && len(src.uploadAliasTargets) > 0 {
		for _, index := range src.uploadTargetSchedule {
			if index < 0 || index >= len(src.uploadAliasTargets) {
				continue
			}
			for _, target := range src.uploadAliasTargets[index] {
				if key := uploadPhysicalNodeKey(target); key != "" {
					required[key] = struct{}{}
				}
			}
		}
		if len(required) > 0 {
			return required
		}
		for _, group := range src.uploadAliasTargets {
			for _, target := range group {
				if key := uploadPhysicalNodeKey(target); key != "" {
					required[key] = struct{}{}
				}
			}
		}
		return required
	}
	if src != nil && len(src.uploadTargetSchedule) > 0 {
		for _, index := range src.uploadTargetSchedule {
			add(index)
		}
		return required
	}
	for index := range targets {
		add(index)
	}
	return required
}

type uploadRouteProbeResult struct {
	origin       string
	physicalNode string
	success      bool
	stage        int
}

type uploadRouteProbeTarget struct {
	uploadRouteTarget
	stage int
}

// uploadAliasNodeGroups returns the deduplicated aliases of every scheduled
// primary node, with the public origin first. Probe staging uses the first two
// entries of each group; the rest are deferred until a first-tier result says
// they are needed.
func uploadAliasNodeGroups(src *sourceFile, requiredNodes map[string]struct{}) map[string][]uploadRouteTarget {
	groups := make(map[string][]uploadRouteTarget, len(requiredNodes))
	if src == nil {
		return groups
	}
	for _, group := range src.uploadAliasTargets {
		if len(group) == 0 {
			continue
		}
		key := uploadPhysicalNodeKey(group[0])
		if _, needed := requiredNodes[key]; !needed {
			continue
		}
		seen := make(map[string]struct{}, len(group))
		for _, target := range group {
			origin := routeOriginKey(target.rawURL)
			if origin == "" {
				continue
			}
			if _, duplicate := seen[origin]; duplicate {
				continue
			}
			seen[origin] = struct{}{}
			groups[key] = append(groups[key], target)
		}
	}
	return groups
}

// uploadRouteProbeStage returns 0 for the initial wave (public origin and one
// sibling of each primary node) and 1 for deferred siblings. Non-alias plans
// keep the legacy behavior: every candidate is in the initial wave.
func uploadRouteProbeStage(target uploadRouteTarget, groups map[string][]uploadRouteTarget) int {
	origin := routeOriginKey(target.rawURL)
	found := false
	for _, group := range groups {
		for i, candidate := range group {
			if origin != routeOriginKey(candidate.rawURL) {
				continue
			}
			found = true
			// First-tier membership in any node wins: a duplicate origin
			// appearing as a deferred sibling elsewhere must not be demoted.
			if i < 2 {
				return 0
			}
		}
	}
	if found {
		return 1
	}
	// A target outside a known alias group keeps its legacy initial-wave lane.
	return 0
}

func uploadRouteProbeNodeHealthy(result uploadRouteProbeResult, node string, ready map[string]struct{}) bool {
	if _, done := ready[node]; done {
		return true
	}
	if result.success {
		ready[node] = struct{}{}
		return true
	}
	return false
}

func uploadRouteProbeJoinNeeded(u *uploader, src *sourceFile, targets []uploadRouteTarget) bool {
	if u == nil || src == nil || !src.knownSize || len(targets) < 2 {
		return false
	}
	pending := len(uploadWarmChunkIndexes(u, src, u.effectiveUploadParallel()))
	if pending < 2 {
		return false
	}
	seen := make(map[string]struct{}, len(targets))
	availableCapacity := 0
	hasPendingRoute := false
	now := time.Now()
	for _, target := range targets {
		origin := routeOriginKey(target.rawURL)
		if origin == "" {
			continue
		}
		if _, duplicate := seen[origin]; duplicate {
			continue
		}
		seen[origin] = struct{}{}
		if u.routes != nil && !u.routes.available(target.rawURL, now) {
			hasPendingRoute = true
			continue
		}
		// An omitted route limit is effectively bounded by the uploader's
		// global parallelism, so one ready route already has enough capacity.
		if target.maxParallel < 1 {
			return false
		}
		availableCapacity += target.maxParallel
		if availableCapacity >= pending {
			return false
		}
	}
	return hasPendingRoute && availableCapacity < pending
}

func (u *uploader) waitForUploadRouteProbeJoin(
	ctx context.Context,
	src *sourceFile,
	targets []uploadRouteTarget,
	results <-chan uploadRouteProbeResult,
	pendingResults int,
	started time.Time,
	canonicalPending map[string]struct{},
) {
	needsJoin := func() bool {
		// Alias origins share one physical node cap, so legacy per-origin
		// capacity accounting would overcount them. Only the bounded short /
		// p1 canonical wait applies to an alias plan.
		if u != nil && u.aliasPlan {
			return len(canonicalPending) > 0
		}
		return uploadRouteProbeJoinNeeded(u, src, targets)
	}
	if pendingResults < 1 || !needsJoin() {
		return
	}
	timer := time.NewTimer(routeProbeJoinGrace)
	defer timer.Stop()
	u.logf("route probe join start elapsed=%s pending_routes=%d grace=%s", time.Since(started), pendingResults, routeProbeJoinGrace)
	for pendingResults > 0 && needsJoin() {
		select {
		case result := <-results:
			delete(canonicalPending, result.origin)
			pendingResults--
		case <-timer.C:
			u.logf("route probe join timeout elapsed=%s pending_routes=%d", time.Since(started), pendingResults)
			return
		case <-ctx.Done():
			u.logf("route probe join stopped elapsed=%s err=%v", time.Since(started), ctx.Err())
			return
		}
	}
	u.logf("route probe join ready elapsed=%s pending_routes=%d", time.Since(started), pendingResults)
}

// Only HTTP/1 needs a drain to reuse a connection. A stalled error page
// must not delay a retry or the choice of a working route.
func drainHTTPError(resp *http.Response, cancel context.CancelFunc) int64 {
	const limit = 4096
	if resp.ProtoMajor != 1 || resp.Close || resp.ContentLength == 0 || resp.ContentLength > limit {
		return 0
	}
	deadline := time.AfterFunc(50*time.Millisecond, cancel)
	n, _ := io.Copy(io.Discard, io.LimitReader(resp.Body, limit))
	deadline.Stop()
	return n
}

func routeProbeOK(resp *http.Response, cancel context.CancelFunc) bool {
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		drainHTTPError(resp, cancel)
		return false
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	return true
}

func (u *uploader) probeUploadRoutes(ctx context.Context, src *sourceFile) {
	if u == nil || src == nil {
		return
	}
	u.ensureRouteState()
	targets := src.uploadRouteTargets
	if len(targets) == 0 {
		targets = legacyUploadRouteTargets(src)
	}
	requiredNodes := scheduledPrimaryNodeKeys(src, targets)
	if u.aliasPlan && src.knownSize && src.size > 0 && u.opts.chunkSize > 0 && len(targets) > 0 {
		// Only nodes with uncommitted chunks need a healthy primary route for
		// this transfer. Keep all their sibling aliases, but don't probe or
		// await nodes whose scheduled chunks are already committed.
		requiredNodes = scheduledPendingNodeKeys(u, src, targets)
	}
	unique := make([]uploadRouteTarget, 0, len(targets))
	seen := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		if u.aliasPlan {
			if _, needed := requiredNodes[uploadPhysicalNodeKey(target)]; !needed {
				continue
			}
		}
		key := routeOriginKey(target.rawURL)
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, target)
	}
	if len(unique) == 0 {
		return
	}

	aliasGroups := uploadAliasNodeGroups(src, requiredNodes)
	canonical := make(map[string]struct{}, len(aliasGroups))
	for _, group := range aliasGroups {
		if len(group) > 1 {
			canonical[routeOriginKey(group[0].rawURL)] = struct{}{}
		}
	}
	var canonicalPending map[string]struct{}
	if shouldJoinCanonicalUploadProbe(u, src) && len(canonical) > 0 {
		canonicalPending = canonical
	}
	staged := make([]uploadRouteProbeTarget, 0, len(unique))
	initialCount := 0
	for _, target := range unique {
		stage := uploadRouteProbeStage(target, aliasGroups)
		staged = append(staged, uploadRouteProbeTarget{uploadRouteTarget: target, stage: stage})
		if stage == 0 {
			initialCount++
		}
	}

	// One deadline covers the whole probe phase, including siblings escalated
	// later. Routes are marked pending only when their probe is actually
	// launched, so a never-launched deferred sibling stays eligible on retry.
	started := time.Now()
	probeDeadline := started.Add(routeProbeTimeout)
	u.logf("route probe start active=%d initial=%d deferred=%d required_nodes=%d timeout=%s",
		len(unique), initialCount, len(unique)-initialCount, len(requiredNodes), routeProbeTimeout)
	results := make(chan uploadRouteProbeResult, len(unique))
	launch := func(at uploadRouteProbeTarget, order int) {
		target := at.uploadRouteTarget
		stage := at.stage
		pending := u.routes.probing(target.rawURL, probeDeadline)
		go func() {
			origin := routeOriginKey(target.rawURL)
			physicalNode := uploadPhysicalNodeKey(target)
			success := false
			defer func() {
				results <- uploadRouteProbeResult{origin: origin, physicalNode: physicalNode, success: success, stage: stage}
			}()
			if target.parsedURL == nil {
				u.routes.failure(target.rawURL, http.StatusServiceUnavailable, errors.New("invalid route URL"))
				return
			}
			health := cloneURL(target.parsedURL)
			health.Path = "/v1/health"
			health.RawPath = ""
			health.RawQuery = ""
			health.Fragment = ""
			requestCtx, cancel := context.WithDeadline(ctx, probeDeadline)
			defer cancel()
			req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, health.String(), nil)
			if err != nil {
				u.routes.failure(target.rawURL, http.StatusServiceUnavailable, err)
				return
			}
			client := u.clientForChunk(int64(order))
			if client == nil {
				client = u.client
			}
			if client == nil {
				u.routes.failure(target.rawURL, http.StatusServiceUnavailable, errors.New("missing route probe client"))
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				probeErr := redactTransportError("route probe", err)
				u.routes.failure(target.rawURL, 0, probeErr)
				u.logf("route probe failed origin=%s stage=%d err=%v", origin, stage, probeErr)
				return
			}
			if !routeProbeOK(resp, cancel) {
				u.routes.failure(target.rawURL, http.StatusServiceUnavailable, &requestError{status: resp.StatusCode})
				u.logf("route probe failed origin=%s stage=%d status=%d", origin, stage, resp.StatusCode)
				return
			}
			success = u.routes.probeSuccess(target.rawURL, pending)
			if success {
				u.logf("route probe healthy origin=%s stage=%d elapsed=%s", origin, stage, time.Since(started))
			}
		}()
	}
	for i := range unique {
		if staged[i].stage == 0 {
			launch(staged[i], i)
		}
	}

	if len(requiredNodes) == 0 {
		u.logf("route probe ready elapsed=%s required_nodes=0", time.Since(started))
		return
	}
	// Track first-tier results per node. Deferred siblings stay unprobed until
	// neither first-tier route is healthy, which can happen by quick failure
	// or by a stalled first probe while its partner has already failed.
	firstPending := make(map[string]int, len(requiredNodes))
	for _, at := range staged {
		if at.stage == 0 {
			node := uploadPhysicalNodeKey(at.uploadRouteTarget)
			if _, required := requiredNodes[node]; required {
				firstPending[node]++
			}
		}
	}
	ready := make(map[string]struct{}, len(requiredNodes))
	pending := initialCount
	escalated := make(map[string]bool, len(requiredNodes))
	escalate := time.NewTimer(routeProbeEscalateAfter)
	defer escalate.Stop()
	escalateNode := func(node, reason string) {
		if escalated[node] {
			return
		}
		if _, healthy := ready[node]; healthy {
			return
		}
		escalated[node] = true
		for i, at := range staged {
			if at.stage == 1 && uploadPhysicalNodeKey(at.uploadRouteTarget) == node {
				launch(at, i)
				pending++
			}
		}
		u.logf("route probe escalated node=%s elapsed=%s reason=%s", node, time.Since(started), reason)
	}
	finish := func(result uploadRouteProbeResult) {
		delete(canonicalPending, result.origin)
		if _, required := requiredNodes[result.physicalNode]; !required {
			return
		}
		if firstPending[result.physicalNode] > 0 {
			firstPending[result.physicalNode]--
		}
		if uploadRouteProbeNodeHealthy(result, result.physicalNode, ready) {
			// Only the canonical's own completion clears its bounded wait; a
			// sibling becoming healthy must not release the canonical join.
			return
		}
		if firstPending[result.physicalNode] == 0 {
			// Both first-tier routes of this node failed: no reason to wait
			// for the deadline, escalate immediately.
			escalateNode(result.physicalNode, "failed")
		}
	}
	for pending > 0 {
		select {
		case result := <-results:
			pending--
			finish(result)
			if len(ready) == len(requiredNodes) {
				u.logf("route probe ready elapsed=%s healthy_nodes=%d pending_routes=%d", time.Since(started), len(ready), pending)
				u.waitForUploadRouteProbeJoin(ctx, src, targets, results, pending, started, canonicalPending)
				return
			}
		case <-escalate.C:
			// Any node still unready at the deadline gets its deferred siblings,
			// including two hung first-tier probes. The hung probes keep running
			// under the shared deadline and are not cancelled here.
			for node := range requiredNodes {
				if _, healthy := ready[node]; healthy {
					continue
				}
				escalateNode(node, "stalled")
			}
		case <-ctx.Done():
			u.logf("route probe stopped elapsed=%s err=%v", time.Since(started), ctx.Err())
			return
		}
	}
	u.logf("route probe exhausted active=%d elapsed=%s", len(unique), time.Since(started))
}

func legacyUploadRouteTargets(src *sourceFile) []uploadRouteTarget {
	if src == nil {
		return nil
	}
	targets := make([]uploadRouteTarget, 0, len(src.uploadURLs))
	for i, raw := range src.uploadURLs {
		var parsed *url.URL
		if i < len(src.uploadURLParsedByServer) {
			parsed = src.uploadURLParsedByServer[i]
		}
		if parsed == nil {
			parsed, _ = url.Parse(raw)
		}
		targets = append(targets, uploadRouteTarget{rawURL: raw, parsedURL: parsed})
	}
	if len(targets) == 0 && strings.TrimSpace(src.uploadURL) != "" {
		targets = append(targets, uploadRouteTarget{rawURL: src.uploadURL, parsedURL: src.uploadURLParsed})
	}
	return targets
}

func scheduledUploadRouteIndex(src *sourceFile, targetCount int, chunkIndex int64) int {
	if targetCount <= 1 || chunkIndex < 0 {
		return 0
	}
	if src != nil && len(src.uploadAliasTargets) > 0 {
		nodeIndex := int(chunkIndex % int64(len(src.uploadAliasTargets)))
		if len(src.uploadTargetSchedule) > 0 {
			nodeIndex = src.uploadTargetSchedule[int(chunkIndex%int64(len(src.uploadTargetSchedule)))]
		}
		for i, target := range legacyOrPrimaryTargets(src, targetCount) {
			if target.nodeIndex == nodeIndex {
				return i
			}
		}
		return 0
	}
	if src != nil && len(src.uploadTargetSchedule) > 0 {
		idx := src.uploadTargetSchedule[int(chunkIndex%int64(len(src.uploadTargetSchedule)))]
		if idx >= 0 && idx < targetCount {
			return idx
		}
	}
	return int(chunkIndex % int64(targetCount))
}

func legacyOrPrimaryTargets(src *sourceFile, targetCount int) []uploadRouteTarget {
	if src != nil && len(src.uploadRouteTargets) == targetCount {
		return src.uploadRouteTargets
	}
	return legacyUploadRouteTargets(src)
}

// scheduledUploadCandidates keeps the public origin first, with healthy
// siblings available before cross-node failover. The node cap and Retry-After
// apply to the whole group. Rotating healthy origins regressed READY under
// matched production load.
func scheduledUploadCandidates(src *sourceFile, primary []uploadRouteTarget, preferred int) []uploadRouteTarget {
	if preferred >= 0 && preferred < len(primary) {
		node := primary[preferred].nodeIndex
		if node >= 0 && node < len(src.uploadAliasTargets) && len(src.uploadAliasTargets[node]) > 0 {
			return src.uploadAliasTargets[node]
		}
	}
	return uploadRouteCandidatesForNode(primary, preferred)
}

func uploadRouteCandidatesForNode(targets []uploadRouteTarget, preferred int) []uploadRouteTarget {
	if len(targets) == 0 {
		return nil
	}
	if preferred < 0 || preferred >= len(targets) {
		preferred = 0
	}
	nodeID := strings.TrimSpace(targets[preferred].nodeID)
	out := make([]uploadRouteTarget, 0, len(targets))
	out = append(out, targets[preferred])
	for i, target := range targets {
		if i == preferred {
			continue
		}
		if nodeID != "" && strings.TrimSpace(target.nodeID) != nodeID {
			continue
		}
		out = append(out, target)
	}
	return out
}

// shouldJoinCanonicalUploadProbe controls the extra startup wait, not the
// order of data routes. Longer uploads can start on an already healthy alias.
func shouldJoinCanonicalUploadProbe(u *uploader, src *sourceFile) bool {
	if u == nil || src == nil || !u.aliasPlan || len(src.uploadAliasTargets) == 0 {
		return false
	}
	if u.effectiveUploadParallel() <= 1 {
		return true
	}
	if !src.knownSize || src.size <= 0 || u.opts.chunkSize <= 0 {
		return false
	}
	return (src.size-1)/u.opts.chunkSize < uploadCanonicalJoinMaxChunks
}

func firstAvailableUploadRoute(routes *routeCircuitSet, targets []uploadRouteTarget) (uploadRouteTarget, bool) {
	now := time.Now()
	for _, target := range targets {
		if strings.TrimSpace(target.rawURL) == "" || target.parsedURL == nil {
			continue
		}
		if routes == nil || routes.available(target.rawURL, now) {
			return target, true
		}
	}
	return uploadRouteTarget{}, false
}

func (u *uploader) selectUploadRoute(src *sourceFile, chunkIndex int64) (uploadRouteTarget, error) {
	if src == nil {
		return uploadRouteTarget{}, errors.New("missing upload source")
	}
	u.ensureRouteState()
	primary := src.uploadRouteTargets
	if len(primary) == 0 {
		primary = legacyUploadRouteTargets(src)
	}
	preferred := scheduledUploadRouteIndex(src, len(primary), chunkIndex)
	var routes *routeCircuitSet
	if u != nil {
		routes = u.routes
	}
	if target, ok := firstAvailableUploadRoute(routes, scheduledUploadCandidates(src, primary, preferred)); ok {
		return target, nil
	}
	if target, ok := firstAvailableUploadRoute(routes, src.uploadFallbackTargets); ok {
		target.fallback = true
		return target, nil
	}
	if u != nil && u.opts.serverBase != nil {
		master := cloneURL(u.opts.serverBase)
		if len(primary) > 0 && preferred >= 0 && preferred < len(primary) && primary[preferred].parsedURL != nil {
			master.Path = primary[preferred].parsedURL.Path
			master.RawPath = primary[preferred].parsedURL.RawPath
			master.RawQuery = primary[preferred].parsedURL.RawQuery
		}
		master.Fragment = ""
		return uploadRouteTarget{
			rawURL:      master.String(),
			parsedURL:   master,
			fallback:    true,
			master:      true,
			maxParallel: 12,
		}, nil
	}
	return uploadRouteTarget{}, errors.New("no healthy upload route")
}
