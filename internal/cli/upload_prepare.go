package cli

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mydearniko/idoud/internal/protocol"
)

const uploadPrepareTargetAlreadyExists = "upload target already exists"

// canonicalAliasOrigin validates an advertised alias as an absolute HTTPS
// origin with no credentials, path, query or fragment, and returns a stable
// key that normalizes the default HTTPS port and host case.
func canonicalAliasOrigin(raw string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed == nil || !strings.EqualFold(parsed.Scheme, "https") || parsed.Host == "" ||
		parsed.User != nil || (parsed.EscapedPath() != "" && parsed.EscapedPath() != "/") || parsed.ForceQuery || parsed.RawQuery != "" || strings.Contains(raw, "#") {
		return "", fmt.Errorf("invalid HTTPS upload alias: %q", raw)
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return "", fmt.Errorf("invalid HTTPS upload alias: %q", raw)
	}
	port := parsed.Port()
	if port != "" {
		value, err := strconv.Atoi(port)
		if err != nil || value < 1 || value > 65535 {
			return "", fmt.Errorf("invalid HTTPS upload alias port: %q", raw)
		}
		if value != 443 {
			return (&url.URL{Scheme: "https", Host: net.JoinHostPort(host, strconv.Itoa(value))}).String(), nil
		}
	}
	if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	return (&url.URL{Scheme: "https", Host: host}).String(), nil
}

func (u *uploader) prepareUpload(ctx context.Context, src *sourceFile) error {
	if u == nil || src == nil || u.opts.speedtest {
		return nil
	}
	started := time.Now()
	var lastErr error
	resumeKeyRefreshed := false
	for attempt := 0; ; attempt++ {
		if lastErr != nil && !u.retryFits(started, 0) {
			return fmt.Errorf("upload prepare resume timeout: %w", lastErr)
		}
		err := u.prepareUploadOnce(ctx, src)
		if err == nil {
			return nil
		}
		lastErr = err
		var reqErr *requestError
		if !resumeKeyRefreshed && u.canRefreshCompletedResumeTarget(err) {
			nextKey, refreshErr := refreshUploadResumeKey(ctx, u.resumeID, u.opts.uploadKey)
			if refreshErr != nil {
				return fmt.Errorf("refresh completed upload resume state: %w", refreshErr)
			}
			u.opts.uploadKey = nextKey
			resumeKeyRefreshed = true
			u.logf("upload prepare found a completed automatic resume target; refreshed the resume key")
			if u.ui != nil {
				u.ui.retried()
				u.ui.emitInfo("resume", "previous upload is complete"+u.ui.separator()+"starting a fresh upload")
			}
			continue
		}
		if !errors.As(err, &reqErr) || reqErr == nil || !retryablePrepareFailure(ctx, reqErr) {
			return err
		}
		delay := retryBackoff(attempt + 1)
		if attempt >= u.opts.retries {
			delay = 10 * time.Second
		}
		delay = retryDelayForError(delay, err)
		if !u.retryFits(started, delay) {
			return fmt.Errorf("upload prepare resume timeout: %w", err)
		}
		u.logf("upload prepare retry attempt=%d status=%d delay=%s retry_after=%s err=%v", attempt+1, reqErr.status, delay, reqErr.retryAfter, err)
		if u.ui != nil {
			u.ui.retried()
		}
		if err := u.ui.waitForRetry(ctx, delay); err != nil {
			return err
		}
	}
}

func (u *uploader) canRefreshCompletedResumeTarget(err error) bool {
	if u == nil || u.opts.uploadKeyExplicit || strings.TrimSpace(u.resumeID) == "" {
		return false
	}
	var reqErr *requestError
	if !errors.As(err, &reqErr) || reqErr == nil {
		return false
	}
	return reqErr.status == http.StatusBadRequest && strings.TrimSpace(reqErr.body) == uploadPrepareTargetAlreadyExists
}

func retryablePrepareFailure(ctx context.Context, err *requestError) bool {
	if err == nil {
		return false
	}
	if err.cause != nil {
		// A retry cannot repair the certificate chain or the local trust store.
		var certErr *tls.CertificateVerificationError
		return (ctx == nil || ctx.Err() == nil) && !errors.As(err.cause, &certErr)
	}
	switch err.status {
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests,
		http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable,
		http.StatusGatewayTimeout, 520, 522, 523, 524:
		return true
	default:
		return false
	}
}

func (u *uploader) prepareUploadOnce(ctx context.Context, src *sourceFile) error {
	if u.opts.serverBase == nil {
		return errors.New("missing server base")
	}

	payload := protocol.UploadPrepareRequest{Name: src.uploadName}
	if src.knownSize && src.size >= 0 {
		payload.Size = src.size
	}
	var body bytes.Buffer
	if err := json.NewEncoder(&body).Encode(payload); err != nil {
		return fmt.Errorf("encode upload prepare payload: %w", err)
	}

	reqCtx, cancel := context.WithTimeout(ctx, u.opts.requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, buildUploadPrepareURL(u.opts.serverBase), &body)
	if err != nil {
		return fmt.Errorf("build upload prepare request: %w", err)
	}
	req.Header.Set(headerContentType, "application/json")
	req.Header.Set(headerCacheControl, cacheControlNoStoreNoCache)
	req.Header.Set(headerUploadKey, u.opts.uploadKey)
	req.Header.Set(headerUploadPlan, uploadPlanMultiNodeV1)
	if u.opts.password != "" {
		req.Header.Set(headerUploadPassword, u.opts.password)
	}
	if u.opts.downloadLimit > 0 {
		req.Header.Set(headerUploadDownloadLimit, fmt.Sprintf("%d", u.opts.downloadLimit))
	}

	resp, err := u.client.Do(req)
	if err != nil {
		return &requestError{cause: redactTransportError("upload prepare", err)}
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	bodyText := strings.TrimSpace(string(respBody))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		retryAfter, retryAfterSet := retryAfterFromResponse(resp, time.Now())
		return fmt.Errorf("upload prepare failed: %w", &requestError{
			status:        resp.StatusCode,
			body:          publicUploadErrorBody(bodyText),
			retryAfter:    retryAfter,
			retryAfterSet: retryAfterSet,
			rateBucket:    uploadCooldownHeaderValue(resp.Header, "X-RateLimit-Bucket"),
			rateScope:     uploadCooldownHeaderValue(resp.Header, "X-RateLimit-Scope"),
		})
	}
	if bodyText == "" {
		return errors.New("upload prepare returned an empty plan")
	}

	contentType := resp.Header.Get(headerContentType)
	if strings.Contains(contentType, "application/json") || strings.HasPrefix(bodyText, "{") {
		var plan protocol.UploadPrepareResponse
		if err := json.Unmarshal(respBody, &plan); err != nil {
			return fmt.Errorf("decode upload prepare plan: %w", err)
		}
		return u.applyUploadPreparePlan(src, plan)
	}
	return u.applyPreparedUploadURL(src, bodyText)
}

// publicUploadErrorBody maps a server-supplied error body to a known public
// protocol category. Anything unrecognized is dropped: the caller still shows
// the HTTP status, but never arbitrary upstream text.
func publicUploadErrorBody(body string) string {
	body = strings.TrimSpace(body)
	switch body {
	case "upload password is too long",
		"invalid upload download limit",
		"x-upload-key is required",
		"x-upload-key is too long",
		"invalid upload prepare payload",
		"invalid upload size",
		"invalid upload path",
		"invalid archive entry path",
		"invalid archive entry size",
		"failed to resolve upload target",
		uploadPrepareTargetAlreadyExists,
		"upload access options mismatch",
		"upload route unavailable",
		"failed to store archive sizes",
		"failed to apply archive sizes",
		"failed to start upload",
		"upload buffer is busy, retry",
		"upload buffer unavailable",
		"request timed out while waiting for upload buffer":
		return body
	default:
		return ""
	}
}

func (u *uploader) applyUploadPreparePlan(src *sourceFile, plan protocol.UploadPrepareResponse) error {
	if plan.ChunkSize <= 0 {
		return errors.New("upload prepare returned an invalid chunk size")
	}
	publicURL := strings.TrimSpace(plan.URL)
	if publicURL == "" {
		return errors.New("upload prepare returned an empty public URL")
	}
	publicURL, err := validatePublicURL(publicURL)
	if err != nil {
		return errors.New("upload prepare returned an invalid public URL")
	}
	if u.opts.chunkSizeExplicit && u.opts.chunkSize != plan.ChunkSize {
		return fmt.Errorf("server selected chunk size %d bytes; remove --chunk-size", plan.ChunkSize)
	}
	u.opts.chunkSize = plan.ChunkSize
	src.preparedPublicURL = publicURL
	src.committedChunks = make(map[int64]struct{}, len(plan.CommittedChunks))
	for _, index := range plan.CommittedChunks {
		if index >= 0 {
			src.committedChunks[index] = struct{}{}
		}
	}

	uploadPath := strings.TrimSpace(plan.UploadPath)
	if uploadPath == "" {
		uploadPath = uploadPathFromPreparedURL(publicURL)
	}
	if uploadPath == "" || !strings.HasPrefix(uploadPath, "/") {
		return errors.New("upload prepare returned an invalid upload path")
	}

	// Advertised HTTPS aliases are alternate origins of the same physical node.
	// Every target keeps the node's identity, schedule index and configured
	// limit; only the origin (and therefore the HTTP connection) differs.
	buildTargets := func(nodes []protocol.UploadPrepareNode, fallback bool) ([]string, []uploadRouteTarget, [][]uploadRouteTarget, error) {
		targets := make([]string, 0, len(nodes))
		routes := make([]uploadRouteTarget, 0, len(nodes))
		aliases := make([][]uploadRouteTarget, len(nodes))
		for nodeIndex, node := range nodes {
			nodeID := strings.TrimSpace(node.ID)
			// Validate and dedupe advertised aliases by canonical HTTPS origin.
			// An explicit PublicURL is retained when it is not itself listed.
			var bases []string
			seenOrigins := make(map[string]struct{}, len(node.UploadURLs)+1)
			for _, raw := range node.UploadURLs {
				origin, err := canonicalAliasOrigin(raw)
				if err != nil {
					return nil, nil, nil, err
				}
				if _, exists := seenOrigins[origin]; exists {
					continue
				}
				seenOrigins[origin] = struct{}{}
				bases = append(bases, origin)
			}
			if len(bases) > 0 {
				if origin, err := canonicalAliasOrigin(node.PublicURL); err == nil {
					// Keep the server's public origin first even if uploadUrls
					// advertises an alternate before it or omits it altogether.
					if _, listed := seenOrigins[origin]; !listed {
						bases = append(bases, origin)
					}
					for i, base := range bases {
						if base == origin {
							copy(bases[1:i+1], bases[:i])
							bases[0] = origin
							break
						}
					}
				}
			} else {
				bases = append(bases, node.PublicURL)
			}
			if len(node.UploadURLs) > 0 && nodeID == "" {
				// A stable group key is required for the shared node cap and
				// Retry-After scope; never derive it from a single origin.
				nodeID = "upload-group\x00" + strconv.Itoa(nodeIndex)
			}
			group := make([]uploadRouteTarget, 0, len(bases))
			usable := false
			for _, base := range bases {
				base = strings.TrimSpace(base)
				if base == "" {
					continue
				}
				target, err := joinUploadBaseAndPath(base, uploadPath)
				if err != nil {
					return nil, nil, nil, err
				}
				parsed, err := url.Parse(target)
				if err != nil || parsed == nil || parsed.Scheme == "" || parsed.Host == "" {
					return nil, nil, nil, errors.New("invalid upload node URL")
				}
				route := uploadRouteTarget{
					rawURL:           target,
					parsedURL:        parsed,
					nodeID:           nodeID,
					nodeIndex:        nodeIndex,
					maxParallel:      node.MaxParallel,
					failoverPriority: node.FailoverPriority,
					fallback:         fallback,
					alias:            len(node.UploadURLs) > 0,
				}
				routes = append(routes, route)
				group = append(group, route)
				usable = true
				if len(group) == 1 {
					// src.uploadURLs and targetSchedule are indexed by physical
					// node; keep exactly one representative per node there.
					targets = append(targets, target)
				}
			}
			if !usable {
				return nil, nil, nil, fmt.Errorf("upload node %d has no usable upload URL", nodeIndex)
			}
			aliases[nodeIndex] = group
		}
		return targets, routes, aliases, nil
	}
	targets, primaryRoutes, primaryAliases, err := buildTargets(plan.Nodes, false)
	if err != nil {
		return err
	}
	_, fallbackRoutes, fallbackAliases, err := buildTargets(plan.FallbackNodes, true)
	if err != nil {
		return err
	}
	planMaxParallel := 0
	allTargetsBounded := len(plan.Nodes) > 0
	for _, node := range plan.Nodes {
		if strings.TrimSpace(node.PublicURL) == "" {
			continue
		}
		if node.MaxParallel < 1 {
			allTargetsBounded = false
		} else if planMaxParallel <= int(^uint(0)>>1)-node.MaxParallel {
			planMaxParallel += node.MaxParallel
		} else {
			allTargetsBounded = false
		}
	}
	if len(targets) == 0 {
		target, err := preparedPlanFallbackTarget(publicURL, uploadPath)
		if err != nil {
			return err
		}
		targets = append(targets, target)
	}
	if err := u.applyPreparedUploadTargets(src, targets, plan.TargetSchedule); err != nil {
		return err
	}
	src.uploadRouteTargets = primaryRoutes
	src.uploadFallbackTargets = fallbackRoutes
	if u.routes == nil {
		u.routes = newRouteCircuitSet()
	}
	if u.routeLimits == nil {
		u.routeLimits = newRouteLimiterSet()
	}
	u.routeLimits.configure(allUploadRouteTargets(src))
	if hasUploadAliases(primaryAliases) || hasUploadAliases(fallbackAliases) {
		src.uploadAliasTargets = primaryAliases
		u.aliasPlan = true
	} else {
		src.uploadAliasTargets = nil
		u.aliasPlan = false
	}
	if allTargetsBounded && planMaxParallel > 0 {
		u.planMaxParallel = planMaxParallel
	} else {
		u.planMaxParallel = 0
	}
	return nil
}

func (u *uploader) effectiveUploadParallel() int {
	parallel := 1
	if u != nil && u.opts.parallel > 0 {
		parallel = u.opts.parallel
	}
	if u != nil && u.planMaxParallel > 0 && parallel > u.planMaxParallel {
		parallel = u.planMaxParallel
	}
	return parallel
}

func preparedPlanFallbackTarget(publicURL string, uploadPath string) (string, error) {
	if strings.TrimSpace(publicURL) == "" {
		return "", errors.New("upload prepare returned no upload targets")
	}
	parsed, err := url.Parse(strings.TrimSpace(publicURL))
	if err != nil || parsed == nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", errors.New("upload prepare returned an invalid target URL")
	}
	parsed.RawQuery = ""
	parsed.Fragment = ""
	if strings.TrimSpace(uploadPath) != "" {
		parsed.Path = uploadPath
		parsed.RawPath = ""
	}
	return parsed.String(), nil
}

func joinUploadBaseAndPath(rawBase string, uploadPath string) (string, error) {
	base, err := normalizeServerURL(rawBase)
	if err != nil {
		return "", errors.New("invalid upload node URL")
	}
	base.RawQuery = ""
	base.Fragment = ""
	basePath := strings.TrimRight(base.Path, "/")
	base.Path = basePath + uploadPath
	base.RawPath = ""
	return base.String(), nil
}

func uploadPathFromPreparedURL(raw string) string {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed == nil || parsed.Path == "" {
		return ""
	}
	return parsed.EscapedPath()
}

func applyPreparedUploadURL(src *sourceFile, raw string) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return errors.New("upload prepare returned an empty upload URL")
	}
	publicURL, err := validatePublicURL(raw)
	if err != nil {
		return errors.New("upload prepare returned an invalid public URL")
	}
	return applyPreparedUploadTargets(src, []string{publicURL}, nil)
}

func (u *uploader) applyPreparedUploadURL(src *sourceFile, raw string) error {
	if err := applyPreparedUploadURL(src, raw); err != nil {
		return err
	}
	if u != nil {
		u.subdomains = nil
		u.aliasPlan = false
	}
	if src != nil {
		src.preparedPublicURL = strings.TrimSpace(raw)
		src.uploadRouteTargets = legacyUploadRouteTargets(src)
		src.uploadAliasTargets = nil
	}
	return nil
}

func (u *uploader) applyPreparedUploadTargets(src *sourceFile, targets []string, schedule []int) error {
	if err := applyPreparedUploadTargets(src, targets, schedule); err != nil {
		return err
	}
	if u != nil {
		u.subdomains = nil
		u.aliasPlan = false
		if u.routes == nil {
			u.routes = newRouteCircuitSet()
		}
		if u.routeLimits == nil {
			u.routeLimits = newRouteLimiterSet()
		}
	}
	return nil
}

func applyPreparedUploadTargets(src *sourceFile, targets []string, schedule []int) error {
	if src == nil {
		return errors.New("missing upload source")
	}
	uploadURLs := make([]string, 0, len(targets))
	parsedURLs := make([]*url.URL, 0, len(targets))
	for _, target := range targets {
		target = strings.TrimSpace(target)
		if target == "" {
			continue
		}
		parsed, err := url.Parse(target)
		if err != nil || parsed == nil || parsed.Scheme == "" || parsed.Host == "" {
			return errors.New("upload prepare returned an invalid upload target URL")
		}
		uploadURLs = append(uploadURLs, parsed.String())
		parsedURLs = append(parsedURLs, parsed)
	}
	if len(uploadURLs) == 0 {
		return errors.New("upload prepare returned no usable upload targets")
	}
	src.uploadURL = uploadURLs[0]
	src.uploadURLParsed = parsedURLs[0]
	src.uploadURLs = uploadURLs
	src.uploadURLParsedByServer = parsedURLs
	src.uploadTargetSchedule = normalizeUploadTargetSchedule(schedule, len(uploadURLs))
	src.uploadRouteTargets = legacyUploadRouteTargets(src)
	src.uploadFallbackTargets = nil
	return nil
}

func normalizeUploadTargetSchedule(schedule []int, targetCount int) []int {
	if targetCount <= 1 || len(schedule) == 0 {
		return nil
	}
	out := make([]int, 0, len(schedule))
	for _, idx := range schedule {
		if idx < 0 || idx >= targetCount {
			continue
		}
		out = append(out, idx)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func hasUploadAliases(groups [][]uploadRouteTarget) bool {
	for _, group := range groups {
		if len(group) > 1 {
			return true
		}
	}
	return false
}
