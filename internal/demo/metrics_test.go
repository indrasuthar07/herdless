package demo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
)

func scrapeMetrics(t *testing.T, h *Handler) string {
	t.Helper()
	w := httptest.NewRecorder()
	h.routes(true).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") {
		t.Fatal("expected private Prometheus text")
	}
	return w.Body.String()
}

func requireSamples(t *testing.T, text string, samples ...string) {
	t.Helper()
	for _, sample := range samples {
		if !strings.Contains(text, "\n"+sample+"\n") {
			t.Errorf("missing metric sample %s", sample)
		}
	}
}

func TestMetricsRegistries(t *testing.T) {
	const canary = "9007199254740993"
	var logs bytes.Buffer
	build := func() *Handler {
		m := NewMetrics()
		h := NewHandler(func(_ context.Context, _, id int64) (Product, error) {
			defer m.ObserveQuery("detail")()
			if id == 101 {
				return Product{ID: id, Revision: 1}, nil
			}
			return Product{}, errors.New("secret-canary")
		})
		h.metrics = m
		m.logger = slog.New(slog.NewJSONHandler(&logs, nil))
		h.SetReady(true)
		return h
	}
	first, second := build(), build()
	for _, h := range []*Handler{first, second} {
		if h.metrics.Snapshot() != (Snapshot{}) {
			t.Fatal("registry inherited another server's totals")
		}
		public, admin := h.routes(false), h.routes(true)
		if request(t, public, "GET", "/v1/products/101").Code != 200 ||
			h.metrics.Snapshot() != (Snapshot{Requests: 1, Queries: 1}) {
			t.Fatal("expected one response and one SQL start")
		}
		r := httptest.NewRequest("GET", "/v1/products/"+canary, nil)
		r.Header.Set("Authorization", "Bearer header-canary")
		w := httptest.NewRecorder()
		public.ServeHTTP(w, r)
		checkHTTPError(t, w, 503, "unavailable", true)
		checkHTTPError(t, request(t, public, "GET", "/path-canary"), 404, "not_found", false)
		checkHTTPError(t, request(t, public, "GET", "/v1/trending?token=query-canary"), 400, "invalid_query", false)
		checkHTTPError(t, request(t, public, "GET", "/metrics"), 404, "not_found", false)
		checkHTTPError(t, request(t, admin, "POST", "/metrics"), 405, "method_not_allowed", false)
		checkHTTPError(t, request(t, admin, "GET", "/metrics?key=query-canary"), 400, "invalid_request", false)
		for _, path := range []string{"/readyz", "/healthz"} {
			if request(t, admin, "GET", path).Code != 200 {
				t.Fatal("probe failed")
			}
		}
		text := scrapeMetrics(t, h)
		requireSamples(t, text,
			`demo_http_requests_total{class="2xx",route="/v1/products/{id}"} 1`,
			`demo_http_requests_total{class="5xx",route="/v1/products/{id}"} 1`,
			`demo_http_requests_total{class="4xx",route="other"} 1`,
			`demo_http_requests_total{class="4xx",route="/v1/trending"} 1`,
			`demo_http_request_duration_seconds_count{route="/v1/products/{id}"} 2`,
			`demo_db_queries_total{operation="detail"} 2`,
			`demo_db_query_duration_seconds_count{operation="detail"} 2`)
		if !strings.Contains(text, "\ngo_goroutines ") || !strings.Contains(text, "\nprocess_cpu_seconds_total ") {
			t.Fatal("missing runtime collectors")
		}
		if !json.Valid(logs.Bytes()) || !strings.Contains(logs.String(), `"route":"/v1/products/{id}"`) {
			t.Fatal("expected a structured log with the route template")
		}
		for _, secret := range []string{canary, "canary", "/healthz", "/readyz", "/metrics"} {
			if strings.Contains(text, secret) || strings.Contains(logs.String(), secret) {
				t.Fatal("unexpected diagnostic data")
			}
		}
		logs.Reset()
		if h.metrics.Snapshot() != (Snapshot{Requests: 4, Queries: 2}) {
			t.Fatal("probe, scrape or rejection distorted business totals")
		}
	}
	if first.metrics.Snapshot() != second.metrics.Snapshot() {
		t.Fatal("registries are not independent")
	}
}

func TestMetricsWaitAndScan(t *testing.T) {
	h := NewHandler(nil)
	c := NewCatalog(&Pool{metrics: h.metrics}, nil)
	synctest.Test(t, func(t *testing.T) {
		acquire := func(_ context.Context, use func(*pgx.Conn) error) error {
			time.Sleep(25 * time.Millisecond)
			return use(nil)
		}
		err := c.withQuery(t.Context(), "detail", acquire, func(*pgx.Conn) error {
			if h.metrics.Snapshot().Queries != 1 {
				t.Fatal("query not counted at execution")
			}
			time.Sleep(5 * time.Millisecond)
			return context.Canceled
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatal("query error lost")
		}
		denied := func(context.Context, func(*pgx.Conn) error) error {
			time.Sleep(75 * time.Millisecond)
			return context.DeadlineExceeded
		}
		if err := c.withQuery(t.Context(), "detail", denied, nil); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("admission deadline lost")
		}
	})
	requireSamples(t, scrapeMetrics(t, h),
		"demo_db_pool_wait_seconds_count 2", "demo_db_pool_wait_seconds_sum 0.1",
		`demo_db_queries_total{operation="detail"} 1`,
		`demo_db_query_duration_seconds_sum{operation="detail"} 0.005`,
		`demo_db_query_duration_seconds_count{operation="detail"} 1`)
}

func TestMetricsConcurrent(t *testing.T) {
	h := NewHandler(nil)
	var group sync.WaitGroup
	for range 64 {
		group.Go(func() {
			defer h.metrics.ObserveQuery("secret-canary")()
			h.metrics.observeHTTP("/path-canary", 404, time.Millisecond)
		})
	}
	group.Wait()
	if h.metrics.Snapshot() != (Snapshot{Requests: 64, Queries: 64}) {
		t.Fatal("concurrent observations lost")
	}
	text := scrapeMetrics(t, h)
	requireSamples(t, text, `demo_db_queries_total{operation="other"} 64`,
		`demo_http_requests_total{class="4xx",route="other"} 64`)
	if strings.Contains(text, "canary") {
		t.Fatal("unknown labels were not bounded")
	}
}

func TestMetricsCollectorFailure(t *testing.T) {
	h := NewHandler(nil)
	// An invalid collected value must not expose diagnostics to the scraper.
	h.metrics.registry.MustRegister(brokenCollector{})
	checkHTTPError(t, request(t, h.routes(true), http.MethodGet, "/metrics"), 503, "unavailable", true)
}

type brokenCollector struct{}

func (brokenCollector) Describe(chan<- *prometheus.Desc) {}
func (brokenCollector) Collect(ch chan<- prometheus.Metric) {
	ch <- prometheus.NewInvalidMetric(prometheus.NewDesc("broken", "test", nil, nil), errors.New("secret-canary"))
}
