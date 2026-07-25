package harness

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/myzhan/boomer"

	"loadharness/pkg/metrics"
)

// This file is the single place where the three reporting sinks are wired
// together. Every request outcome is recorded in:
//   1. boomer   — feeds the Locust master's live RPS/failure-rate UI
//   2. metrics  — Prometheus counters/histograms scraped into Grafana
//   3. faillog  — per-worker JSONL failure log for post-run forensics
// Scenario code never calls these sinks directly; it goes through Do /
// DoRetry / RecordSuccess / RecordFailure so the three can never drift apart.

// RecordSuccess records one successful request in boomer + Prometheus.
func (rt *Runtime) RecordSuccess(method, action string, elapsedMs int64, status int, contentLength int64) {
	boomer.RecordSuccess(method, action, elapsedMs, contentLength)
	metrics.RecordHTTP(method, action, strconv.Itoa(status), float64(elapsedMs)/1000.0, 0, contentLength)
}

// RecordFailure records one failed request in boomer + Prometheus + the JSONL
// failure log. Pass status 0 for transport-level failures (no HTTP response).
func (rt *Runtime) RecordFailure(method, action string, elapsedMs int64, status int, reason string, body []byte) {
	statusLabel := "error"
	if status > 0 {
		statusLabel = strconv.Itoa(status)
	}
	boomer.RecordFailure(method, action, elapsedMs, reason)
	metrics.RecordHTTP(method, action, statusLabel, float64(elapsedMs)/1000.0, 0, 0)
	LogFailure(rt.Cfg.Scenario, method, action, status, elapsedMs, reason, body)
}

// NewRequest builds a request with the standard header set, the auth token,
// and any extra headers. A nil ctx means context.Background().
func (rt *Runtime) NewRequest(ctx context.Context, method, reqURL string, body []byte, token string, extra map[string]string) *http.Request {
	if ctx == nil {
		ctx = context.Background()
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, _ := http.NewRequestWithContext(ctx, method, reqURL, reader)
	rt.SetStandardHeaders(req, token)
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	return req
}

// Do executes one request and handles ALL record-keeping under the given
// action name. On transport error or HTTP >= 400 it consumes and closes the
// response body, records the failure, and returns ok=false with a snippet of
// the error body. On success it records and returns the response with the
// body still open — the caller owns closing it.
func (rt *Runtime) Do(client *http.Client, req *http.Request, action string) (resp *http.Response, elapsedMs int64, failBody []byte, ok bool) {
	start := time.Now()
	resp, err := client.Do(req)
	elapsedMs = time.Since(start).Milliseconds()

	if err != nil {
		rt.RecordFailure(req.Method, action, elapsedMs, 0, err.Error(), nil)
		return nil, elapsedMs, nil, false
	}
	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		rt.RecordFailure(req.Method, action, elapsedMs, resp.StatusCode, strconv.Itoa(resp.StatusCode), body)
		return resp, elapsedMs, body, false
	}
	rt.RecordSuccess(req.Method, action, elapsedMs, resp.StatusCode, resp.ContentLength)
	return resp, elapsedMs, nil, true
}

// DoRetry is Do plus a retry loop for transient failures: transport errors
// and 401/429/502/503 responses (auth caches and gateways shed exactly these
// under heavy load) are retried up to MaxRetries times with exponential
// backoff (500ms, 1s, 2s, ...). The request is rebuilt from bodyBytes on
// every attempt since the body reader is consumed. It also blocks on the
// per-worker rate limiter (MAX_RPS) before each attempt.
func (rt *Runtime) DoRetry(ctx context.Context, client *http.Client, method, reqURL string, bodyBytes []byte, token string, extra map[string]string, action string) (resp *http.Response, elapsedMs int64, failBody []byte, ok bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	var lastErr error

	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(1<<uint(attempt-1)) * 500 * time.Millisecond
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				rt.RecordFailure(method, action, elapsedMs, 0, ctx.Err().Error(), nil)
				return nil, elapsedMs, nil, false
			}
		}

		rt.WaitForRateLimit(ctx)

		req := rt.NewRequest(ctx, method, reqURL, bodyBytes, token, extra)
		start := time.Now()
		resp, lastErr = client.Do(req)
		elapsedMs = time.Since(start).Milliseconds()

		if lastErr != nil {
			if attempt < rt.Cfg.MaxRetries {
				continue
			}
			rt.RecordFailure(method, action, elapsedMs, 0, lastErr.Error(), nil)
			return nil, elapsedMs, nil, false
		}

		// Retry transient auth failures (server overwhelmed) / gateway errors.
		if resp.StatusCode == 401 || resp.StatusCode == 429 || resp.StatusCode == 502 || resp.StatusCode == 503 {
			if attempt < rt.Cfg.MaxRetries {
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				continue
			}
		}
		break
	}

	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		rt.RecordFailure(method, action, elapsedMs, resp.StatusCode, strconv.Itoa(resp.StatusCode), body)
		return resp, elapsedMs, body, false
	}
	rt.RecordSuccess(method, action, elapsedMs, resp.StatusCode, resp.ContentLength)
	return resp, elapsedMs, nil, true
}
