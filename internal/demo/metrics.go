package demo

import (
	"bytes"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/common/expfmt"
)

// Metrics owns one API's registry. It never registers with the global gatherer.
type Metrics struct {
	registry                             *prometheus.Registry
	queries                              *prometheus.CounterVec
	queryTime                            *prometheus.HistogramVec
	wait                                 prometheus.Histogram
	probes                               prometheus.Counter
	requests                             *prometheus.CounterVec
	requestTime                          *prometheus.HistogramVec
	queryCount, requestCount, probeCount atomic.Uint64
	logger                               *slog.Logger
}

// NewMetrics builds an independent registry with classic duration histograms.
func NewMetrics() *Metrics {
	duration := func(name, help string) prometheus.HistogramOpts {
		return prometheus.HistogramOpts{
			Name: name, Help: help,
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5},
		}
	}
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		queries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "demo_db_queries_total", Help: "Business SQL attempts started.",
		}, []string{"operation"}),
		queryTime: prometheus.NewHistogramVec(duration("demo_db_query_duration_seconds",
			"Business SQL time through scan or rows close."), []string{"operation"}),
		wait: prometheus.NewHistogram(duration("demo_db_pool_wait_seconds",
			"Business admission and pool acquisition time, including failed waits.")),
		probes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "demo_probe_queries_total", Help: "Readiness SQL attempts including transaction control.",
		}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "demo_http_requests_total", Help: "Business HTTP responses by route and status family.",
		}, []string{"route", "class"}),
		requestTime: prometheus.NewHistogramVec(duration("demo_http_request_duration_seconds",
			"Business HTTP duration through response writing."), []string{"route"}),
	}
	m.registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.queries, m.queryTime, m.wait, m.probes, m.requests, m.requestTime)
	return m
}

// Snapshot holds exact in-process totals for a single API instance.
type Snapshot struct {
	Requests, Queries, ProbeQueries uint64
}

// Snapshot reads independent counters. Compare deltas at quiescent boundaries
// because simultaneous updates need not be visible as one atomic group.
func (m *Metrics) Snapshot() Snapshot {
	return Snapshot{Requests: m.requestCount.Load(), Queries: m.queryCount.Load(), ProbeQueries: m.probeCount.Load()}
}

// ObserveQuery counts one business SQL start. Defer the returned function
// immediately before execution so failures and row scans are timed too.
func (m *Metrics) ObserveQuery(operation string) func() {
	switch operation {
	case "detail", "products", "categories", "reviews", "trending":
	default:
		operation = "other"
	}
	duration := m.queryTime.WithLabelValues(operation)
	m.queries.WithLabelValues(operation).Inc()
	m.queryCount.Add(1)
	start := time.Now()
	return func() { duration.Observe(time.Since(start).Seconds()) }
}

func (m *Metrics) probeStart() {
	if m != nil {
		m.probes.Inc()
		m.probeCount.Add(1)
	}
}

// Use only registered templates, never URL paths or client-supplied labels.
func (m *Metrics) observeHTTP(pattern string, status int, elapsed time.Duration) {
	route := strings.TrimPrefix(pattern, "GET ")
	switch route {
	case "/v1/products/{id}", "/v1/products", "/v1/categories", "/v1/products/{id}/reviews", "/v1/trending":
	default:
		route = "other"
	}
	class := "5xx"
	switch status / 100 {
	case 2:
		class = "2xx"
	case 3:
		class = "3xx"
	case 4:
		class = "4xx"
	}
	m.requests.WithLabelValues(route, class).Inc()
	m.requestTime.WithLabelValues(route).Observe(elapsed.Seconds())
	m.requestCount.Add(1)
	if m.logger != nil && status >= 500 {
		m.logger.Warn("request failed", "component", "api", "route", route, "code", status,
			"duration_seconds", elapsed.Seconds(), "stage", "response", "mode", "direct")
	}
}

// Buffer the finite registry before writing headers so a collector failure
// returns a sanitized 503 instead of partial metrics or driver diagnostics.
func (m *Metrics) scrape(w http.ResponseWriter, r *http.Request) {
	families, err := m.registry.Gather()
	var body bytes.Buffer
	if err == nil {
		for _, family := range families {
			if _, err = expfmt.MetricFamilyToText(&body, family); err != nil {
				break
			}
		}
	}
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "unavailable", "Metrics unavailable", true)
		return
	}
	w.Header().Set("Content-Type", string(expfmt.FmtText))
	if r.Method != http.MethodHead {
		_, _ = w.Write(body.Bytes())
	}
}
