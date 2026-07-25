// Package metrics defines the Prometheus metrics every scenario shares, plus
// the FlowTracer helper for structured step-by-step flow logging. All metrics
// use the "loadtest_" prefix; the provisioned Grafana dashboards under
// monitoring/grafana/dashboards query these exact names.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Rate (Throughput)
	HTTPRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "loadtest_http_requests_total",
		Help: "Total HTTP requests made, labeled by method, action, and status_code.",
	}, []string{"method", "action", "status_code"})

	NetworkBytesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "loadtest_network_bytes_total",
		Help: "Total network bytes transferred, labeled by direction (rx or tx).",
	}, []string{"direction"})

	// Duration (Latency)
	HTTPRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "loadtest_http_request_duration_seconds",
		Help:    "Duration of HTTP requests, labeled by method and action.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "action", "status_code"})

	SSEConnectDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "loadtest_sse_connect_duration_seconds",
		Help:    "Time to establish an SSE connection (TTFB), labeled by action and status_code.",
		Buckets: prometheus.DefBuckets,
	}, []string{"action", "status_code"})

	MatchmakingWaitDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "loadtest_matchmaking_wait_duration_seconds",
		Help:    "Duration from joining the queue to receiving the matched event.",
		Buckets: []float64{0.5, 1, 2, 3, 5, 10, 15, 30, 60, 120},
	})

	// Funnel and State
	FunnelEventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "loadtest_funnel_events_total",
		Help: "Total funnel events (e.g., join_queue, match_found, match_completed) labeled by scenario.",
	}, []string{"mode", "step"})

	QuestionsSeenTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "loadtest_questions_seen_total",
		Help: "Total questions that appeared on screen via SSE.",
	}, []string{"mode"})

	ActiveUsersGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "loadtest_active_users",
		Help: "Users currently mid-flow on this worker.",
	})

	UsersCompletedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "loadtest_users_completed_total",
		Help: "Total simulated users that finished every assigned session.",
	})

	PoolSizeGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "loadtest_pool_size_total",
		Help: "Total users (tokens) loaded into this worker's pool at startup.",
	})

	FlowOutcomesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "loadtest_flow_outcomes_total",
		Help: "Total simulated user flows, labeled by mode, role, outcome, and failed_at.",
	}, []string{"mode", "role", "outcome", "failed_at"})
)

// RecordHTTP records total and duration for one HTTP call.
func RecordHTTP(method, action, statusCode string, durationSec float64, bytesSent, bytesReceived int64) {
	HTTPRequestsTotal.WithLabelValues(method, action, statusCode).Inc()
	HTTPRequestDuration.WithLabelValues(method, action, statusCode).Observe(durationSec)
	if bytesSent > 0 {
		NetworkBytesTotal.WithLabelValues("tx").Add(float64(bytesSent))
	}
	if bytesReceived > 0 {
		NetworkBytesTotal.WithLabelValues("rx").Add(float64(bytesReceived))
	}
}

// RecordSSEConnect records one SSE connection attempt.
func RecordSSEConnect(action, statusCode string, durationSec float64) {
	SSEConnectDuration.WithLabelValues(action, statusCode).Observe(durationSec)
}

// RecordFunnelEvent records a stage in the user flow.
func RecordFunnelEvent(mode, step string) {
	FunnelEventsTotal.WithLabelValues(mode, step).Inc()
}

// RecordFlowOutcome records the final status of a user's flow.
func RecordFlowOutcome(mode, role, outcome, failedAt string) {
	FlowOutcomesTotal.WithLabelValues(mode, role, outcome, failedAt).Inc()
}
