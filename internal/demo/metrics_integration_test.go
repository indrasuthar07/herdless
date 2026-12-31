//go:build integration

package demo

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

func TestIntegrationMetrics(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	batch, err := readMigrations(ctx, os.DirFS("../../migrations"))
	if err != nil {
		t.Fatal(err)
	}
	cfg := fixtureConfig(t)
	trace := &productTrace{}
	cfg.pool.ConnConfig.Tracer = trace
	pool := catalogPool(t, cfg)
	c := NewCatalog(pool, nil)
	h := NewHandler(c.Product)
	pool.metrics = h.metrics
	if !schemaReady(ctx, pool, batch) || trace.starts != 3 || h.metrics.Snapshot() != (Snapshot{ProbeQueries: 3}) {
		t.Fatal("probe SQL disagrees with pgx or entered business totals")
	}
	h.SetReady(true)
	before := h.metrics.Snapshot()
	if request(t, h.routes(false), "GET", "/v1/products/101").Code != 200 {
		t.Fatal("detail failed")
	}
	after := h.metrics.Snapshot()
	if after.Requests-before.Requests != 1 || after.Queries-before.Queries != 1 || trace.starts != 4 {
		t.Fatal("one detail should issue one business query")
	}
	// Return text to an integer field to force a driver scan failure after
	// successful acquisition and SQL execution.
	type row struct{ Value int64 }
	_, err = readList[row](ctx, c, "products", "SELECT 'secret-canary'::text")
	if err == nil || err.Error() != "catalogue query failed" {
		t.Fatal("expected sanitized scan failure")
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := c.Trending(canceled, 1, 1); !errors.Is(err, context.Canceled) {
		t.Fatal("expected canceled admission")
	}
	if trace.starts != 5 || h.metrics.Snapshot() != (Snapshot{Requests: 1, Queries: 2, ProbeQueries: 3}) {
		t.Fatal("query and probe counts disagree with driver")
	}
	requireSamples(t, scrapeMetrics(t, h),
		"demo_probe_queries_total 3", "demo_db_pool_wait_seconds_count 3",
		`demo_db_queries_total{operation="products"} 1`,
		`demo_db_query_duration_seconds_count{operation="products"} 1`,
		`demo_db_query_duration_seconds_count{operation="detail"} 1`)
	checkReadReleased(t, pool)
	if len(pool.auxiliary) != 0 {
		t.Fatal("auxiliary slot leaked")
	}
}
