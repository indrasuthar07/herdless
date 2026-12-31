//go:build integration

package demo

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"
)

func TestIntegrationReviews(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg, conn := seedDatabase(ctx, t, "reviews")
	if _, err := Seed(ctx, cfg, SeedOptions{Size: "small", Seed: 42}); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `
		INSERT INTO catalog.reviews VALUES
			(1,1,101,4,'one','2025-01-01 00:00:00.123456Z'),
			(1,3,101,4,'three','2025-01-01 00:00:00.123456Z'),
			(1,2,101,4,'two','2025-01-01 00:00:00.123456Z'),
			(1,9,101,4,'older','2025-01-01 00:00:00.123455Z'),
			(2,3,101,5,'other','2025-01-02Z')`); err != nil {
		t.Fatal("cannot prepare review fixture")
	}
	trace := &productTrace{}
	cfg.pool.ConnConfig.Tracer = trace
	pool := catalogPool(t, cfg)
	c := NewCatalog(pool, nil)
	first, err := c.Reviews(ctx, 1, 101, nil, 2)
	if err != nil || len(first.Items) != 2 || first.Items[0].ID != 3 || first.Items[1].ID != 2 ||
		first.Items[1].Rating != 4 || first.Items[1].Body != "two" || first.Next == nil ||
		first.Next.ID != 2 || first.Next.CreatedAt != time.Date(2025, 1, 1, 0, 0, 0, 123456000, time.UTC) {
		t.Fatal("incorrect order or cursor for equal timestamps")
	}
	second, err := c.Reviews(ctx, 1, 101, first.Next, 2)
	if err != nil || len(second.Items) != 2 || second.Items[0].ID != 1 || second.Items[1].ID != 9 || second.Next != nil {
		t.Fatal("gap, duplicate or extra continuation on exact final page")
	}
	last := second.Items[1]
	for _, tc := range []struct {
		product int64
		after   *ReviewCursor
	}{{101, &ReviewCursor{CreatedAt: last.CreatedAt, ID: last.ID}}, {102, nil}} {
		page, err := c.Reviews(ctx, 1, tc.product, tc.after, 50)
		if err != nil || page.Items == nil || len(page.Items) != 0 || page.Next != nil {
			t.Fatal("expected an empty terminal page")
		}
	}
	if _, err := conn.Exec(ctx, "UPDATE catalog.products SET deleted_at=now() WHERE tenant_id=1 AND id=101"); err != nil {
		t.Fatal("cannot hide product")
	}
	for _, id := range []int64{101, 1001} {
		if _, err := c.Reviews(ctx, 1, id, first.Next, 2); !errors.Is(err, ErrProductNotFound) {
			t.Fatal("missing or deleted parent did not return absence")
		}
	}
	other, err := c.Reviews(ctx, 2, 101, nil, 2)
	if err != nil || len(other.Items) != 1 || other.Items[0].Body != "other" {
		t.Fatal("tenant isolation failed")
	}
	if trace.starts != 7 || len(pool.auxiliary) != 0 {
		t.Fatal("expected one query per page and no retained slots")
	}
	checkReadReleased(t, pool)
}

func TestIntegrationTrending(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg, conn := seedDatabase(ctx, t, "trending")
	if _, err := Seed(ctx, cfg, SeedOptions{Size: "small", Seed: 42}); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `
		UPDATE catalog.fixture_manifest SET as_of='2025-03-10 12:00:00Z';
		UPDATE catalog.products SET deleted_at=now() WHERE tenant_id=1 AND id=4;
		INSERT INTO catalog.reviews
		SELECT tenant,id,product,4,'tied',as_of + delta
		FROM catalog.fixture_manifest CROSS JOIN (VALUES
			(1,1,3,interval '-168 hours'),
			(1,2,3,interval '-1 microsecond'),
			(1,3,2,interval '-1 hour'),
			(1,4,1,interval '-1 hour'),
			(1,5,1,interval '-168 hours -1 microsecond'),
			(1,6,2,interval '0'),
			(1,7,2,interval '1 microsecond'),
			(1,8,4,interval '-1 hour'),
			(2,1,1,interval '-1 hour')
		) AS fixture(tenant,id,product,delta)`); err != nil {
		t.Fatal("cannot prepare ranking fixture")
	}
	pool := catalogPool(t, cfg)
	c := NewCatalog(pool, nil)
	anchor := time.Date(2025, 3, 10, 12, 0, 0, 0, time.UTC)
	want := []TrendingProduct{{ProductID: 3, ReviewCount: 2}, {ProductID: 1, ReviewCount: 1}, {ProductID: 2, ReviewCount: 1}}
	for _, limit := range []int{20, 2, 1, 20} {
		got, err := c.Trending(ctx, 1, limit)
		if err != nil || got.AsOf != anchor || !slices.Equal(got.Items, want[:min(limit, len(want))]) {
			t.Fatalf("incorrect window, visibility or tie order with limit %d", limit)
		}
	}
	empty, err := c.Trending(ctx, 3, 20)
	if err != nil || empty.AsOf != anchor || empty.Items == nil || len(empty.Items) != 0 {
		t.Fatal("empty ranking lost the manifest anchor")
	}
	checkReadReleased(t, pool)
}

func TestIntegrationTrendingTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg := fixtureConfig(t)
	conn := migrationObserver(ctx, t, cfg)
	cfg.pool.ConnConfig.RuntimeParams["statement_timeout"] = "50ms"
	pool := catalogPool(t, cfg)
	c := NewCatalog(pool, nil)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal("cannot begin lock holder")
	}
	defer Rollback(tx)
	if _, err := tx.Exec(ctx, "LOCK TABLE catalog.reviews IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal("cannot block ranking")
	}
	if _, err := c.Trending(ctx, 1, 20); !errors.Is(err, context.DeadlineExceeded) || len(pool.auxiliary) != 0 {
		t.Fatal("blocked ranking lost timeout or retained a slot")
	}
	checkReadReleased(t, pool)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal("cannot unblock ranking")
	}
	if _, err := c.Trending(ctx, 1, 20); err != nil {
		t.Fatal("ranking did not recover")
	}
	checkReadReleased(t, pool)
}

func TestIntegrationAuxiliaryReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	batch, err := readMigrations(ctx, os.DirFS("../../migrations"))
	if err != nil {
		t.Fatal(err)
	}
	pool := catalogPool(t, fixtureConfig(t))
	for _, mode := range []string{"ranking", "mixed"} {
		t.Run(mode, func(t *testing.T) {
			// Hold four acquired connections just before SQL. A fifth call
			// must time out at admission without reaching the query hook.
			entered := make(chan struct{}, 5)
			release := make(chan struct{})
			ctx, stop := context.WithCancel(ctx)
			defer stop()
			c := NewCatalog(pool, func() {
				entered <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
				}
			})
			trend := func() error { _, err := c.Trending(ctx, 1, 20); return err }
			reads := []func() error{trend, trend, trend, trend}
			if mode == "mixed" {
				reads[0] = func() error { _, err := c.ListProducts(ctx, 1, ProductQuery{Limit: 1}); return err }
				reads[1] = func() error { _, err := c.Categories(ctx, 1); return err }
				reads[2] = func() error { _, err := c.Reviews(ctx, 1, 101, nil, 1); return err }
			}
			done := make(chan error, len(reads))
			for _, read := range reads {
				go func() { done <- read() }()
			}
			for range reads {
				select {
				case <-entered:
				case <-ctx.Done():
					t.Fatal("admission barrier timed out")
				case <-done:
					t.Fatal("read returned before reaching the barrier")
				}
			}
			if len(pool.auxiliary) != 4 || len(pool.source) != 0 || pool.db.Stat().AcquiredConns() != 4 {
				t.Fatal("reads did not share four auxiliary connections")
			}
			if err := trend(); !errors.Is(err, context.DeadlineExceeded) || len(entered) != 0 {
				t.Fatal("fifth ranking bypassed admission")
			}
			if schemaReady(ctx, pool, batch) {
				t.Fatal("probe bypassed admission")
			}
			close(release)
			for range reads {
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}
			if !schemaReady(ctx, pool, batch) || len(pool.auxiliary) != 0 {
				t.Fatal("probe or auxiliary slots did not recover")
			}
			checkReadReleased(t, pool)
		})
	}
}
