package olla

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/thushan/olla/internal/adapter/proxy/common"
	"github.com/thushan/olla/internal/adapter/proxy/core"
	"github.com/thushan/olla/internal/app/middleware"
	"github.com/thushan/olla/internal/core/constants"
	"github.com/thushan/olla/internal/core/domain"
	"github.com/thushan/olla/internal/core/ports"
	"github.com/thushan/olla/internal/logger"
)

// ProxyRequestToEndpointsWithRetry proxies the request with retry logic for connection failures
func (s *Service) ProxyRequestToEndpointsWithRetry(ctx context.Context, w http.ResponseWriter, r *http.Request, endpoints []*domain.Endpoint, stats *ports.RequestStats, rlog logger.StyledLogger) error {
	s.IncrementRequests()

	// Use context logger if available
	ctxLogger := middleware.GetLogger(ctx)
	if ctxLogger != nil {
		ctxLogger.Debug("Olla proxy request started",
			"method", r.Method,
			"url", r.URL.String(),
			"endpoint_count", len(endpoints))
	} else {
		rlog.Debug("proxy request started", "method", r.Method, "url", r.URL.String())
	}

	if len(endpoints) == 0 {
		if ctxLogger != nil {
			ctxLogger.Error("No healthy endpoints available for request")
		} else {
			rlog.Error("no healthy endpoints available")
		}
		s.RecordFailure(ctx, nil, time.Since(stats.StartTime), common.ErrNoHealthyEndpoints)
		return common.ErrNoHealthyEndpoints
	}

	// Define the proxy function for a single endpoint
	proxyFunc := func(ctx context.Context, w http.ResponseWriter, r *http.Request, endpoint *domain.Endpoint, stats *ports.RequestStats) error {
		return s.proxyToSingleEndpoint(ctx, w, r, endpoint, stats, rlog)
	}

	// Use the shared retry handler
	return s.retryHandler.ExecuteWithRetry(ctx, w, r, endpoints, s.Selector, stats, proxyFunc)
}

// proxyToSingleEndpoint handles proxying to a single endpoint with Olla's optimizations
func (s *Service) proxyToSingleEndpoint(ctx context.Context, w http.ResponseWriter, r *http.Request, endpoint *domain.Endpoint, stats *ports.RequestStats, rlog logger.StyledLogger) error {
	stats.EndpointName = endpoint.Name

	// Snapshot config once for this request so all reads below are coherent even
	// if UpdateConfig races concurrently.
	cfg := s.configuration.Load()

	// Check circuit breaker first
	cb := s.GetCircuitBreaker(endpoint.Name)
	if cb != nil && cb.IsOpen() {
		rlog.Warn("Circuit breaker is open for endpoint", "endpoint", endpoint.Name)
		err := fmt.Errorf("circuit breaker open for endpoint %s", endpoint.Name)
		s.RecordFailure(ctx, endpoint, time.Since(stats.StartTime), err)
		return err
	}

	// Build target URL using common function that respects preserve_path
	targetURL := common.BuildTargetURL(r, endpoint, cfg.GetProxyPrefix())
	stats.TargetUrl = targetURL.String()

	// Log request dispatch after target URL is computed
	ctxLogger := middleware.GetLogger(ctx)
	if ctxLogger != nil {
		ctxLogger.Info("Request dispatching",
			"endpoint", endpoint.Name,
			"target", stats.TargetUrl,
			"model", stats.Model)
	} else {
		rlog.Info("Request dispatching", "endpoint", endpoint.Name, "target", stats.TargetUrl, "model", stats.Model)
	}

	// Get endpoint-specific connection pool and transport
	pool := s.getOrCreateEndpointPool(endpoint.Name)
	transport := pool.transport

	// Rewrite model name in request body if this is an alias-resolved request
	core.RewriteModelForAlias(ctx, r, endpoint)

	// log at DEBUG when a model alias rewrite occurred so operators can correlate
	// the alias name the client sent with the actual model dispatched to the backend
	if aliasMap, ok := ctx.Value(constants.ContextModelAliasMapKey).(map[string]string); ok {
		if actualModel, ok := aliasMap[endpoint.GetURLString()]; ok && actualModel != stats.Model {
			rlog.Debug("Model alias rewritten for backend",
				"alias", stats.Model,
				"actual_model", actualModel,
				"endpoint", endpoint.Name)
		}
	}

	// Buffer the request body once so each failover attempt can re-send it. The body
	// is a one-shot reader (already alias-rewritten above), so we snapshot the bytes
	// and hand each attempt a fresh bytes.Reader over them.
	var bodyBytes []byte
	if r.Body != nil {
		var readErr error
		bodyBytes, readErr = io.ReadAll(r.Body)
		r.Body.Close()
		if readErr != nil {
			if cb != nil {
				cb.RecordFailure()
			}
			s.RecordFailure(ctx, endpoint, time.Since(stats.StartTime), readErr)
			return fmt.Errorf("failed to buffer request body: %w", readErr)
		}
	}

	// Determine the ordered same-endpoint failover chain. Without an alias chain in
	// context this is a single entry, preserving today's exact behaviour.
	attempts := failoverModels(ctx, endpoint)

	// Failover loop: try each model in the chain against the SAME endpoint. On a
	// retryable status (e.g. 429) with a further model available, rewrite the body
	// and re-dispatch — nothing is committed to the client until a final response is
	// chosen, so streaming/SSE for the winning response is unaffected.
	var resp *http.Response
	for i, model := range attempts {
		// Build a fresh body for this attempt with the model field rewritten to the
		// attempt's actual model (no-op rewrite when model is empty).
		attemptBody := core.RewriteModelInBody(bodyBytes, model)
		r.Body = io.NopCloser(bytes.NewReader(attemptBody))
		r.ContentLength = int64(len(attemptBody))

		proxyReq, prepErr := s.prepareProxyRequest(ctx, r, targetURL, endpoint, stats)
		if prepErr != nil {
			if cb != nil {
				cb.RecordFailure()
			}
			s.RecordFailure(ctx, endpoint, time.Since(stats.StartTime), prepErr)
			return fmt.Errorf("failed to create proxy request: %w", prepErr)
		}

		// The body is an io.NopCloser(*bytes.Reader), whose length net/http cannot
		// auto-detect, so proxyReq.ContentLength defaults to 0 and the request would
		// be sent chunked (no Content-Length header). Set it explicitly so backends
		// that read Content-Length see the real body rather than an empty one.
		proxyReq.ContentLength = int64(len(attemptBody))

		rlog.Debug("making round-trip request", "target", targetURL.String())
		backendStart := time.Now()
		rtResp, rtErr := transport.RoundTrip(proxyReq)
		stats.BackendResponseMs = time.Since(backendStart).Milliseconds()

		if rtErr != nil {
			if cb != nil {
				cb.RecordFailure()
			}
			// Don't log as error if it's a connection failure - the retry handler will handle it
			if core.IsConnectionError(rtErr) {
				rlog.Debug("round-trip connection failed", "error", rtErr)
			} else {
				rlog.Error("round-trip failed", "error", rtErr)
			}
			s.RecordFailure(ctx, endpoint, time.Since(stats.StartTime), rtErr)
			duration := time.Since(stats.StartTime)
			return common.MakeUserFriendlyError(rtErr, duration, "backend", cfg.GetResponseTimeout())
		}

		// If the backend returned a retryable status and the alias chain has a further
		// model, fail over to it on this same endpoint. The 429 check happens BEFORE any
		// header copy or WriteHeader, so the client sees nothing until the chain settles.
		if retryOnStatus[rtResp.StatusCode] && i < len(attempts)-1 {
			nextModel := attempts[i+1]
			rlog.Info("429 failover",
				"from_model", model,
				"to_model", nextModel,
				"endpoint", endpoint.Name,
				"status", rtResp.StatusCode)
			if ctxLogger != nil {
				ctxLogger.Info("429 failover",
					"from_model", model,
					"to_model", nextModel,
					"endpoint", endpoint.Name)
			}
			rtResp.Body.Close()
			continue
		}

		resp = rtResp
		break
	}
	defer resp.Body.Close()

	// Record success with circuit breaker
	if cb != nil {
		cb.RecordSuccess()
	}

	rlog.Debug("round-trip success", "status", resp.StatusCode)

	core.SetResponseHeaders(w, stats, endpoint)
	core.SetStickySessionHeaders(w, r)

	// Copy response headers, stripping any sensitive headers the upstream may reflect
	core.CopyResponseHeaders(w.Header(), resp.Header, endpoint)

	w.WriteHeader(resp.StatusCode)

	// Stream the response through with Olla's optimizations
	rlog.Debug("starting response stream")
	streamStart := time.Now()
	stats.FirstDataMs = time.Since(stats.StartTime).Milliseconds()

	buffer, poolErr := s.bufferPool.Get()
	if poolErr != nil {
		s.RecordFailure(ctx, endpoint, time.Since(stats.StartTime), poolErr)
		return fmt.Errorf("olla: stream buffer unavailable: %w", poolErr)
	}
	defer s.bufferPool.Put(buffer)

	// Separate client and upstream contexts for proper cancellation handling
	upstreamCtx := ctx
	if resp != nil && resp.Request != nil {
		upstreamCtx = resp.Request.Context()
	}

	// Stream with Olla's optimized streaming
	// Use r.Context() for client context and upstreamCtx for upstream context
	bytesWritten, lastChunk, streamErr := s.streamResponse(r.Context(), upstreamCtx, w, resp, *buffer, rlog)
	stats.StreamingMs = time.Since(streamStart).Milliseconds()
	stats.TotalBytes = bytesWritten

	if streamErr != nil && !errors.Is(streamErr, context.Canceled) {
		rlog.Error("streaming failed", "error", streamErr)
		s.RecordFailure(ctx, endpoint, time.Since(stats.StartTime), streamErr)
		return common.MakeUserFriendlyError(streamErr, time.Since(stats.StartTime), "streaming", cfg.GetResponseTimeout())
	}

	// We've successfully written the response
	duration := time.Since(stats.StartTime)
	s.RecordSuccess(endpoint, duration.Milliseconds(), int64(bytesWritten))

	s.PublishEvent(core.ProxyEvent{
		Type:      core.EventTypeProxySuccess,
		RequestID: stats.RequestID,
		Endpoint:  endpoint.Name,
		Duration:  duration,
		Metadata: core.ProxyEventMetadata{
			BytesSent:  int64(bytesWritten),
			StatusCode: resp.StatusCode,
			Model:      stats.Model,
		},
	})

	// Stats update
	stats.EndTime = time.Now()
	stats.Latency = stats.EndTime.Sub(stats.StartTime).Milliseconds()
	stats.TotalBytes = bytesWritten

	// Extract metrics from response if available
	core.ExtractProviderMetrics(ctx, s.MetricsExtractor, lastChunk, endpoint, stats, rlog, "Olla")

	// Log detailed completion metrics at Debug level
	logFields := []interface{}{
		"endpoint", endpoint.Name,
		"latency_ms", stats.Latency,
		"processing_ms", stats.RequestProcessingMs,
		"backend_ms", stats.BackendResponseMs,
		"first_data_ms", stats.FirstDataMs,
		"streaming_ms", stats.StreamingMs,
		"selection_ms", stats.SelectionMs,
		"header_ms", stats.HeaderProcessingMs,
		"total_bytes", stats.TotalBytes,
		"bytes_formatted", middleware.FormatBytes(int64(stats.TotalBytes)),
		"status", resp.StatusCode,
	}

	// Add provider metrics if available
	if stats.ProviderMetrics != nil {
		logFields = core.AppendProviderMetricsToLog(logFields, stats.ProviderMetrics)
	}

	if ctxLogger != nil {
		logFields = append(logFields, "request_id", middleware.GetRequestID(ctx))
		ctxLogger.Debug("Olla proxy metrics", logFields...)
	}

	return nil
}

// retryOnStatus lists backend HTTP status codes that trigger same-endpoint,
// next-model failover for alias-resolved requests.
// TODO: make configurable via retry_on_status
var retryOnStatus = map[int]bool{429: true}

// failoverModels returns the ordered list of actual model names to try for this
// endpoint, starting with the model currently selected for it. When the alias's
// ordered chain is present in context, the returned slice is the suffix of that
// chain beginning at the current model, so callers fail over to subsequent models
// on the same endpoint. Returns a single-element slice (today's behaviour, with an
// empty string meaning "don't rewrite") when no chain is configured.
func failoverModels(ctx context.Context, endpoint *domain.Endpoint) []string {
	aliasMap, _ := ctx.Value(constants.ContextModelAliasMapKey).(map[string]string)
	current := aliasMap[endpoint.GetURLString()]

	chain, _ := ctx.Value(constants.ContextAliasModelChainKey).([]string)
	if len(chain) == 0 {
		return []string{current}
	}

	// Start at the current model's position so we only fail over to models that
	// come after it in the alias's ordered list.
	start := 0
	for i, m := range chain {
		if m == current {
			start = i
			break
		}
	}
	return chain[start:]
}

// ProxyRequestWithRetry is an alias for ProxyRequestToEndpointsWithRetry
func (s *Service) ProxyRequestWithRetry(ctx context.Context, w http.ResponseWriter, r *http.Request, stats *ports.RequestStats, rlog logger.StyledLogger) error {
	endpoints, err := s.DiscoveryService.GetHealthyEndpoints(ctx)
	if err != nil {
		return err
	}
	return s.ProxyRequestToEndpointsWithRetry(ctx, w, r, endpoints, stats, rlog)
}
