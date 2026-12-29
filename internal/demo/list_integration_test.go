//go:build integration

package demo

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestIntegrationListProducts(t *testing.T) {
	cfg := fixtureConfig(t)
	trace := &productTrace{}
	cfg.pool.ConnConfig.Tracer = trace
	pool := catalogPool(t, cfg)
	starts := 0
	c := NewCatalog(pool, func() {
		starts++
		if len(pool.auxiliary) != 1 || len(pool.source) != 0 || pool.db.Stat().AcquiredConns() != 1 {
			t.Error("expected one auxiliary connection")
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, tc := range []struct {
		category, first, step int64
		total, limit          int
	}{
		{0, 1, 1, 1000, 37}, // final page is short
		{3, 3, 10, 100, 50}, // exact multiple, no extra empty page
	} {
		q := ProductQuery{CategoryID: tc.category, Limit: tc.limit}
		for seen := 0; seen < tc.total; {
			observed, actual := starts, trace.starts
			page, err := c.ListProducts(ctx, 1, q)
			if err != nil || len(page.Items) != min(tc.limit, tc.total-seen) {
				t.Fatal("wrong page length or failed read")
			}
			if starts != observed+1 || trace.starts != actual+1 || len(pool.auxiliary) != 0 {
				t.Fatal("expected one observed query with auxiliary slot released")
			}
			checkReadReleased(t, pool)
			for _, item := range page.Items {
				if item.ID != tc.first+int64(seen)*tc.step || item.CategoryID != (item.ID-1)%10+1 {
					t.Fatal("gap, duplicate or incorrect category")
				}
				seen++
			}
			if seen == tc.total {
				if page.Next != nil {
					t.Fatal("last page advertised another page")
				}
			} else {
				if page.Next == nil || *page.Next != page.Items[len(page.Items)-1].ID {
					t.Fatal("cursor did not point to the last returned product")
				}
				q.After = *page.Next
			}
		}
	}

	for _, q := range []ProductQuery{{After: 1000, Limit: 1}, {CategoryID: 100, Limit: 50}} {
		page, err := c.ListProducts(ctx, 1, q)
		if err != nil || page.Items == nil || len(page.Items) != 0 || page.Next != nil {
			t.Fatal("expected an empty terminal page")
		}
	}
	before := starts
	for _, q := range []ProductQuery{{Limit: 0}, {Limit: 51}, {Limit: 1, After: -1}, {Limit: 1, CategoryID: 101}, {Limit: 1, CategoryID: -1}} {
		if _, err := c.ListProducts(ctx, 1, q); err == nil {
			t.Fatal("invalid query accepted")
		}
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := c.ListProducts(canceled, 1, ProductQuery{Limit: 1}); !errors.Is(err, context.Canceled) {
		t.Fatal("list cancellation lost")
	}
	if _, err := c.Categories(canceled, 1); !errors.Is(err, context.Canceled) {
		t.Fatal("taxonomy cancellation lost")
	}
	if starts != before || len(pool.auxiliary) != 0 {
		t.Fatal("invalid or canceled read started SQL or held a slot")
	}
	checkReadReleased(t, pool)
}

func TestIntegrationListDeletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg, conn := seedDatabase(ctx, t, "list")
	if _, err := Seed(ctx, cfg, SeedOptions{Size: "small", Seed: 42}); err != nil {
		t.Fatal(err)
	}
	pool := catalogPool(t, cfg)
	c := NewCatalog(pool, nil)
	q := ProductQuery{CategoryID: 1, Limit: 2}
	first, err := c.ListProducts(ctx, 1, q)
	if err != nil || len(first.Items) != 2 || first.Items[0].ID != 1 || first.Items[1].ID != 11 || first.Next == nil || *first.Next != 11 {
		t.Fatal("incorrect first filtered page")
	}
	// Remove the cursor row and the lookahead between independent statements.
	tag, err := conn.Exec(ctx, "UPDATE catalog.products SET deleted_at=CURRENT_TIMESTAMP WHERE tenant_id=1 AND id IN (11,21)")
	if err != nil || tag.RowsAffected() != 2 {
		t.Fatal("could not prepare deleted products")
	}
	q.After = *first.Next
	second, err := c.ListProducts(ctx, 1, q)
	if err != nil || len(second.Items) != 2 || second.Items[0].ID != 31 || second.Items[1].ID != 41 {
		t.Fatal("second page skipped a visible row or exposed a deleted row")
	}
	other, err := c.ListProducts(ctx, 2, q)
	if err != nil || len(other.Items) != 2 || other.Items[0].ID != 21 || other.Items[1].ID != 31 {
		t.Fatal("deletions leaked across tenants")
	}
	unfiltered, err := c.ListProducts(ctx, 1, ProductQuery{After: 10, Limit: 1})
	if err != nil || len(unfiltered.Items) != 1 || unfiltered.Items[0].ID != 12 {
		t.Fatal("unfiltered page included deleted product")
	}
	checkReadReleased(t, pool)
}

func TestIntegrationCategories(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg, conn := seedDatabase(ctx, t, "taxonomy")
	if _, err := conn.Exec(ctx, `
		INSERT INTO catalog.categories(tenant_id,id,slug,name)
		SELECT 1, i, 'category-'||i, 'First' FROM generate_series(101,1,-1) AS i;
		INSERT INTO catalog.categories VALUES (2,1,'other','Second')`); err != nil {
		t.Fatal("cannot prepare category fixture")
	}
	pool := catalogPool(t, cfg)
	starts := 0
	c := NewCatalog(pool, func() {
		starts++
		if len(pool.auxiliary) != 1 || len(pool.source) != 0 {
			t.Error("taxonomy used the wrong gate")
		}
	})
	for _, tc := range []struct {
		tenant int64
		count  int
		name   string
	}{{1, 100, "First"}, {2, 1, "Second"}, {3, 0, ""}} {
		items, err := c.Categories(ctx, tc.tenant)
		if err != nil || items == nil || len(items) != tc.count {
			t.Fatal("incorrect category count")
		}
		for i, item := range items {
			if item.ID != int64(i+1) || item.Name != tc.name || item.Slug == "" {
				t.Fatal("unordered or cross-tenant taxonomy")
			}
		}
		checkReadReleased(t, pool)
	}
	if starts != 3 || len(pool.auxiliary) != 0 {
		t.Fatal("unexpected SQL count or held auxiliary slot")
	}
}
