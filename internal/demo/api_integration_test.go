//go:build integration

package demo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestCatalogueFlow reconciles real HTTP responses with the small fixture
// and business SQL attempts, including work admitted just before shutdown.
func TestCatalogueFlow(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cfg := fixtureConfig(t)
	batch, err := readMigrations(ctx, os.DirFS("../../migrations"))
	if err != nil {
		t.Fatal(err)
	}

	// Check the fixture before measurement. Then drop idle connections and
	// refuse new ones only in this pool until readiness reports the outage.
	var unavailable atomic.Bool
	cfg.pool.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		if unavailable.Load() {
			return errors.New("fixture temporarily unavailable")
		}
		return nil
	}
	pool := catalogPool(t, cfg)
	if err := pool.WithAuxiliary(ctx, func(conn *pgx.Conn) error {
		digest := checkSmallFixture(ctx, t, conn, 5)
		t.Logf("small seed=42, 1000 products and 5 reviews per product per tenant, SHA-256 %s", digest)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	unavailable.Store(true)
	pool.db.Reset()
	cfg.httpAddr, cfg.adminAddr = "127.0.0.1:0", "127.0.0.1:0"
	public, admin, err := listen(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	base, private := "http://"+public.Addr().String(), "http://"+admin.Addr().String()

	// Park two admitted detail requests after acquisition, before execution.
	var park atomic.Bool
	entered := make(chan struct{}, 2)
	gate, release := context.WithCancel(ctx)
	h := newCatalogHandler(NewCatalog(pool, func() {
		if park.Load() {
			select {
			case entered <- struct{}{}:
				<-gate.Done()
			case <-gate.Done():
			}
		}
	}))
	s := newServer(h, pool)
	service, stop := context.WithCancel(ctx)
	firstProbe := make(chan bool, 1)
	done := make(chan struct{})
	var serveErr error
	go func() {
		defer close(done)
		var first sync.Once
		serveErr = s.serve(service, public, admin, func(ctx context.Context) bool {
			ready := schemaReady(ctx, pool, batch)
			first.Do(func() { firstProbe <- ready })
			return ready
		})
	}()
	client := &http.Client{Transport: &http.Transport{}, Timeout: 3 * time.Second}
	var readers sync.WaitGroup
	defer func() {
		stop()
		release()
		<-done
		readers.Wait()
		client.CloseIdleConnections()
		if serveErr != nil {
			t.Error(serveErr)
		}
	}()

	get := func(url string, want int, out any) http.Header {
		t.Helper()
		resp, err := client.Get(url)
		if err != nil {
			t.Fatal("catalogue request failed")
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		if err != nil || resp.StatusCode != want || resp.Header.Get("Content-Type") != "application/json" ||
			!json.Valid(body) || (out != nil && json.Unmarshal(body, out) != nil) {
			t.Fatalf("expected valid JSON with HTTP %d, got status %d", want, resp.StatusCode)
		}
		return resp.Header
	}
	waitReady := func(want int) {
		t.Helper()
		for ctx.Err() == nil {
			resp, err := client.Get(private + "/readyz")
			if err != nil {
				t.Fatal("readiness request failed")
			}
			_, err = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if err == nil && resp.StatusCode == want {
				return
			}
			select {
			case <-ctx.Done():
			case <-time.After(10 * time.Millisecond):
			}
		}
		t.Fatalf("readiness never reached %d", want)
	}
	select {
	case ready := <-firstProbe:
		if ready {
			t.Fatal("unavailable database reported ready")
		}
	case <-ctx.Done():
		t.Fatal("no readiness probe")
	}
	const detail = "/v1/products/101"
	get(private+"/readyz", 503, nil)
	get(private+"/healthz", 200, nil)
	get(base+detail, 503, nil)
	unavailable.Store(false)
	waitReady(200)
	get(base+"/v1/products/01", 400, nil)
	before := h.metrics.Snapshot()
	if before.Requests != 2 || before.Queries != 0 || before.ProbeQueries == 0 {
		t.Fatal("readiness traffic or rejected requests inflated business SQL")
	}
	t.Log("database unavailable: readiness 503, liveness 200, detail 503; recovered to ready, invalid ID 400, zero business SQL")

	var product detailResponse
	headers := get(base+detail, 200, &product)
	after := h.metrics.Snapshot()
	if after.Requests-before.Requests != 1 || after.Queries-before.Queries != 1 {
		t.Fatal("cold detail did not yield exactly one response and one SQL start")
	}
	if product.ID != 101 || product.PriceCents != 53784 || product.Revision != 1 || headers.Get("ETag") != `"1"` ||
		product.ReviewCount != 5 || product.MeanRating == nil || *product.MeanRating != 2.8 {
		t.Fatal("unexpected small-fixture detail")
	}
	t.Log("cold detail 200, revision 1, five reviews, mean 2.8, HTTP +1, business SQL +1")

	checkCataloguePages(t, base, get)
	checkCatalogueScrape(t, client, private)

	park.Store(true)
	for range 2 {
		readers.Go(func() {
			resp, err := client.Get(base + detail)
			if err != nil {
				t.Error("admitted request interrupted")
				return
			}
			defer resp.Body.Close()
			var item detailResponse
			if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&item) != nil || item.ID != 101 {
				t.Error("invalid response during drain")
			}
		})
	}
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("concurrent requests never acquired connections")
		}
	}
	stop()
	waitReady(503)
	if pool.db.Stat().AcquiredConns() != 2 {
		t.Fatal("drain did not preserve both in-flight connections")
	}
	release()
	readers.Wait()
	<-done
	final := h.metrics.Snapshot()
	if final.Requests != 10 || final.Queries != 8 {
		t.Fatalf("got %d responses and %d SQL starts, want 10 and 8", final.Requests, final.Queries)
	}
	checkReadReleased(t, pool)
	if pool.db.Stat().TotalConns() != 0 || len(pool.auxiliary) != 0 || len(h.slots) != 0 {
		t.Fatal("drain retained connections or admission slots")
	}
	t.Logf("drained two concurrent reads, HTTP %d, business SQL %d, probe SQL %d, zero pool connections or held slots", final.Requests, final.Queries, final.ProbeQueries)
}

func checkCataloguePages(t *testing.T, base string, get func(string, int, any) http.Header) {
	t.Helper()
	var page ProductPage
	get(base+"/v1/products?limit=2", 200, &page)
	if len(page.Items) != 2 || page.Items[0].ID != 1 || page.Items[1].ID != 2 || page.Next == nil || *page.Next != 2 {
		t.Fatal("unexpected first page or continuation")
	}
	var next ProductPage
	get(base+"/v1/products?limit=2&after="+strconv.FormatInt(*page.Next, 10), 200, &next)
	if len(next.Items) != 2 || next.Items[0].ID != 3 || next.Items[1].ID != 4 {
		t.Fatal("gap or duplicate across pages")
	}
	var taxonomy struct {
		Items []Category `json:"items"`
	}
	get(base+"/v1/categories", 200, &taxonomy)
	if len(taxonomy.Items) != 10 || taxonomy.Items[0].Slug != "category-1" || taxonomy.Items[9].ID != 10 {
		t.Fatal("unexpected taxonomy")
	}
	var reviews ReviewPage
	get(base+"/v1/products/101/reviews", 200, &reviews)
	if len(reviews.Items) != 5 || reviews.Next != nil {
		t.Fatal("unexpected review page")
	}
	for i, id := range []int64{505, 504, 501, 502, 503} {
		if reviews.Items[i].ID != id {
			t.Fatal("review order disagrees with fixture")
		}
	}
	var top TrendingResult
	get(base+"/v1/trending?limit=3", 200, &top)
	want := []TrendingProduct{{ProductID: 34, ReviewCount: 5}, {ProductID: 37, ReviewCount: 5}, {ProductID: 63, ReviewCount: 5}}
	if !top.AsOf.Equal(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)) || !slices.Equal(top.Items, want) {
		t.Fatal("incorrect ranking or manifest anchor")
	}
	t.Log("two adjacent pages, ten categories, five ordered reviews and three tied leaders at 2026-01-01T00:00:00Z matched the fixture")
}

func checkCatalogueScrape(t *testing.T, client *http.Client, private string) {
	t.Helper()
	resp, err := client.Get(private + "/metrics")
	if err != nil {
		t.Fatal("metrics request failed")
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil || resp.StatusCode != 200 {
		t.Fatal("failed to scrape the private registry")
	}
	requireSamples(t, string(body),
		`demo_http_requests_total{class="2xx",route="/v1/products/{id}"} 1`,
		`demo_http_requests_total{class="4xx",route="/v1/products/{id}"} 1`,
		`demo_http_requests_total{class="5xx",route="/v1/products/{id}"} 1`,
		`demo_db_queries_total{operation="detail"} 1`,
		`demo_db_queries_total{operation="products"} 2`,
		`demo_db_queries_total{operation="categories"} 1`,
		`demo_db_queries_total{operation="reviews"} 1`,
		`demo_db_queries_total{operation="trending"} 1`)
}
