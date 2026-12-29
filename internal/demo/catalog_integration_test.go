//go:build integration

package demo

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Count driver calls independently of the repository's observation hook.
type productTrace struct{ starts int }

func (tr *productTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	tr.starts++
	return ctx
}

func (*productTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func catalogPool(t *testing.T, cfg Config) *Pool {
	t.Helper()
	p, err := OpenPool(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func checkReadReleased(t *testing.T, p *Pool) {
	t.Helper()
	if p.db.Stat().AcquiredConns() != 0 || len(p.source) != 0 {
		t.Fatal("read retained a connection or source slot")
	}
}

func TestIntegrationCatalogProduct(t *testing.T) {
	cfg := fixtureConfig(t)
	trace := &productTrace{}
	cfg.pool.ConnConfig.Tracer = trace
	p := catalogPool(t, cfg)
	starts := 0
	c := NewCatalog(p, func() {
		if p.db.Stat().AcquiredConns() != 1 || len(p.source) != 1 {
			t.Error("query observation outside the source guard")
		}
		starts++
	})

	for _, tc := range []struct {
		tenant, price int64
		mean          float64
		description   string
	}{
		{1, 53784, 2.8, "Catalogue 1 item 101"},
		{2, 87922, 3.2, "Catalogue 2 item 101"},
		{1, 53784, 2.8, "Catalogue 1 item 101"},
	} {
		before, observed := trace.starts, starts
		got, err := c.Product(t.Context(), tc.tenant, 101)
		checkReadReleased(t, p)
		if err != nil || got.ID != 101 || got.CategoryID != 1 || got.SKU != "SKU-101" ||
			got.Name != "Product 101" || got.Description != tc.description || got.PriceCents != tc.price ||
			got.Currency != "USD" || got.Revision != 1 || got.ReviewCount != 5 ||
			got.MeanRating == nil || *got.MeanRating != tc.mean {
			t.Fatal("unexpected product or tenant review summary")
		}
		if trace.starts != before+1 || starts != observed+1 {
			t.Fatal("expected one SQL statement and one observation per product read")
		}
	}
	for _, key := range [][2]int64{{1, 1001}, {3, 101}} {
		got, err := c.Product(t.Context(), key[0], key[1])
		checkReadReleased(t, p)
		if !errors.Is(err, ErrProductNotFound) || got != (Product{}) {
			t.Fatal("missing product or tenant did not return absence")
		}
	}
}

func TestIntegrationCatalogVisibility(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg, conn := seedDatabase(ctx, t, "visibility")
	if _, err := Seed(ctx, cfg, SeedOptions{Size: "small", Seed: 42}); err != nil {
		t.Fatal(err)
	}
	p := catalogPool(t, cfg)
	c := NewCatalog(p, nil)
	got, err := c.Product(ctx, 1, 101)
	checkReadReleased(t, p)
	if err != nil || got.ID != 101 || got.ReviewCount != 0 || got.MeanRating != nil {
		t.Fatal("expected a visible product with zero reviews and a null mean")
	}

	if _, err := conn.Exec(ctx, `
		UPDATE catalog.products SET deleted_at = CURRENT_TIMESTAMP WHERE tenant_id = 1 AND id = 101;
		INSERT INTO catalog.reviews (tenant_id, id, product_id, rating, body)
		VALUES (2, 1, 101, 1, ''), (2, 2, 101, 2, ''), (2, 3, 101, 2, '')`); err != nil {
		t.Fatal("cannot prepare visibility fixture")
	}
	got, err = c.Product(ctx, 1, 101)
	checkReadReleased(t, p)
	if !errors.Is(err, ErrProductNotFound) || got != (Product{}) {
		t.Fatal("soft-deleted product was not absent")
	}
	got, err = c.Product(ctx, 2, 101)
	checkReadReleased(t, p)
	if err != nil || got.ReviewCount != 3 || got.MeanRating == nil || *got.MeanRating != 1.67 {
		t.Fatal("expected the other tenant's visible product and rounded mean")
	}
}

func TestIntegrationCatalogAdmission(t *testing.T) {
	p := catalogPool(t, fixtureConfig(t))
	starts := 0
	c := NewCatalog(p, func() { starts++ })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Product(ctx, 1, 101); !errors.Is(err, context.Canceled) {
		t.Fatal("expected cancellation before admission")
	}
	checkReadReleased(t, p)

	// Occupy the same gate used by every source reader, leaving pgx available.
	if cap(p.source) != 8 {
		t.Fatal("expected eight shared source slots")
	}
	for range 8 {
		p.source <- struct{}{}
	}
	_, err := c.Product(t.Context(), 1, 101)
	for range 8 {
		<-p.source
	}
	checkReadReleased(t, p)
	if !errors.Is(err, context.DeadlineExceeded) || starts != 0 {
		t.Fatal("a rejected read must not start SQL")
	}
	if _, err := c.Product(t.Context(), 1, 101); err != nil || starts != 1 {
		t.Fatal("read did not recover after admission timeout")
	}
	checkReadReleased(t, p)
}

func TestIntegrationCatalogCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := fixtureConfig(t)
	cfg.pool.MaxConns = 1
	p := catalogPool(t, cfg)
	c := NewCatalog(p, nil)
	// Warm the prepared statement before blocking execution on the review table.
	if _, err := c.Product(ctx, 1, 101); err != nil {
		t.Fatal(err)
	}
	blocker := migrationObserver(ctx, t, cfg)
	tx, err := blocker.Begin(ctx)
	if err != nil {
		t.Fatal("cannot begin lock fixture")
	}
	defer func() {
		if err := Rollback(tx); err != nil {
			t.Error(err)
		}
	}()
	if _, err := tx.Exec(ctx, "LOCK TABLE catalog.reviews IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal("cannot block the review aggregate")
	}

	read, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := c.Product(read, 1, 101)
		done <- err
	}()
	// Cancel only after PostgreSQL confirms that the read is in flight.
	var waiting bool
	for !waiting {
		err = tx.QueryRow(ctx, `SELECT EXISTS (
			SELECT FROM pg_locks WHERE relation = 'catalog.reviews'::regclass
			AND mode = 'AccessShareLock' AND NOT granted)`).Scan(&waiting)
		if err != nil || len(done) != 0 {
			break
		}
	}
	stop()
	readErr := <-done
	if err != nil || !waiting || !errors.Is(readErr, context.Canceled) {
		t.Fatal("blocked SQL read did not preserve cancellation")
	}
	// pgx can discard a canceled connection asynchronously. Reacquiring the
	// only slot waits for that cleanup without a sleep or a timing assumption.
	conn, err := p.db.Acquire(ctx)
	if err != nil {
		t.Fatal("canceled read did not return the only pool slot")
	}
	conn.Release()
	checkReadReleased(t, p)

	// Let the server's lock timeout fail a second call with a live context.
	got, err := c.Product(ctx, 1, 101)
	checkReadReleased(t, p)
	if err == nil || errors.Is(err, ErrProductNotFound) || ctx.Err() != nil || got != (Product{}) {
		t.Fatal("database failure must remain distinct from absence")
	}
	if err := Rollback(tx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Product(ctx, 1, 101); err != nil {
		t.Fatal("read did not recover after cancellation and lock timeout")
	}
	checkReadReleased(t, p)
}
