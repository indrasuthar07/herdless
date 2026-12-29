//go:build integration

package demo

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Each mutable test gets a fresh migrated database in the disposable project.
func seedDatabase(ctx context.Context, t *testing.T, suffix string) (Config, *pgx.Conn) {
	t.Helper()
	cfg := fixtureConfig(t)
	admin := migrationObserver(ctx, t, cfg)
	db := cfg.pool.ConnConfig.Database + "_seed_" + suffix
	identifier := pgx.Identifier{db}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+identifier); err != nil {
		t.Fatal("cannot create seed database")
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		if _, err := admin.Exec(cleanup, "DROP DATABASE "+identifier); err != nil {
			t.Error("cannot remove seed database")
		}
	})
	cfg.pool.ConnConfig.Database = db
	if err := Migrate(ctx, cfg, os.DirFS("../../migrations")); err != nil {
		t.Fatal(err)
	}
	return cfg, migrationObserver(ctx, t, cfg)
}

func checkSmallFixture(ctx context.Context, t *testing.T, conn *pgx.Conn, reviews int) string {
	t.Helper()
	var digest string
	err := conn.QueryRow(ctx, `SELECT checksum FROM catalog.fixture_manifest
        WHERE size='small' AND seed=42 AND reviews_per_product=$1 AND as_of='2026-01-01 00:00:00+00'`, reviews).Scan(&digest)
	if err != nil || len(digest) != 64 {
		t.Fatal("missing or incorrect fixture manifest")
	}
	for tenant := 1; tenant <= 2; tenant++ {
		var categories, products, total, at101 int
		var countsMatch bool
		err := conn.QueryRow(ctx, `SELECT
            (SELECT count(*) FROM catalog.categories WHERE tenant_id=$1),
            (SELECT count(*) FROM catalog.products WHERE tenant_id=$1),
            (SELECT count(*) FROM catalog.reviews WHERE tenant_id=$1),
            (SELECT count(*) FROM catalog.products WHERE tenant_id=$1 AND id=101 AND deleted_at IS NULL),
            NOT EXISTS (SELECT FROM catalog.products p LEFT JOIN catalog.reviews r
                ON (r.tenant_id,r.product_id)=(p.tenant_id,p.id)
                WHERE p.tenant_id=$1 GROUP BY p.id HAVING count(r.id)<>$2)`,
			tenant, reviews).Scan(&categories, &products, &total, &at101, &countsMatch)
		if err != nil || categories != 10 || products != 1000 || total != 1000*reviews || at101 != 1 || !countsMatch {
			t.Fatalf("unexpected small fixture counts for tenant %d", tenant)
		}
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal("cannot open digest snapshot")
	}
	defer func() {
		if err := Rollback(tx); err != nil {
			t.Error(err)
		}
	}()
	got, err := FixtureDigest(ctx, tx)
	if err != nil || got != digest {
		t.Fatal("stored rows do not match the manifest")
	}
	return digest
}

func checkNextProductID(ctx context.Context, t *testing.T, conn *pgx.Conn, tenant int) {
	t.Helper()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal("cannot begin identity check")
	}
	defer func() {
		if err := Rollback(tx); err != nil {
			t.Error(err)
		}
	}()
	var id int
	err = tx.QueryRow(ctx, `INSERT INTO catalog.products
		(tenant_id,category_id,sku,name,description,price_cents,currency)
		VALUES ($1,1,'probe','Probe','',1,'USD') RETURNING id`, tenant).Scan(&id)
	if err != nil || id != 1000+tenant {
		t.Fatal("incorrect next product ID")
	}
}

func TestIntegrationSeed(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	// The harness must seed its own database before running tagged tests.
	primary := migrationObserver(ctx, t, fixtureConfig(t))
	want := checkSmallFixture(ctx, t, primary, 5)
	cfg, conn := seedDatabase(ctx, t, "repeat")
	opts := SeedOptions{Size: "small", Seed: 42, ReviewsPerProduct: 5}
	got, err := Seed(ctx, cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	if got != want || checkSmallFixture(ctx, t, conn, 5) != want {
		t.Fatal("isolated small seeds differ")
	}

	// Rollback leaves a sequence gap. A repeated seed must not rewind it.
	for tenant := 1; tenant <= 2; tenant++ {
		checkNextProductID(ctx, t, conn, tenant)
		repeat, err := Seed(ctx, cfg, opts)
		if err != nil || repeat != want {
			t.Fatal("repeat changed the fixture")
		}
	}

	other := opts
	other.Seed++
	if _, err := Seed(ctx, cfg, other); err == nil || !strings.Contains(err.Error(), "conflict") {
		t.Fatal("conflicting settings accepted")
	}
	if checkSmallFixture(ctx, t, conn, 5) != want {
		t.Fatal("conflicting seed modified catalogue")
	}
	if _, err := conn.Exec(ctx, "UPDATE catalog.reviews SET body='changed' WHERE tenant_id=2 AND id=5000"); err != nil {
		t.Fatal("cannot arrange existing data mismatch")
	}
	if _, err := Seed(ctx, cfg, opts); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatal("changed final review was not detected")
	}
	var unchanged bool
	if err := conn.QueryRow(ctx, `SELECT body='changed' FROM catalog.reviews WHERE tenant_id=2 AND id=5000`).Scan(&unchanged); err != nil || !unchanged {
		t.Fatal("reseed overwrote a modified review")
	}
}

func TestIntegrationSeedZeroReviews(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg, conn := seedDatabase(ctx, t, "empty")
	opts := SeedOptions{Size: "small", Seed: 42}
	got, err := Seed(ctx, cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	if got != checkSmallFixture(ctx, t, conn, 0) {
		t.Fatal("zero-review checksum mismatch")
	}
	var count int
	var mean *float64
	err = conn.QueryRow(ctx, "SELECT count(*),avg(rating)::float8 FROM catalog.reviews").Scan(&count, &mean)
	if err != nil || count != 0 || mean != nil {
		t.Fatal("expected empty review aggregate with null mean")
	}
}

func TestIntegrationSeedRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg, conn := seedDatabase(ctx, t, "rollback")
	opts := SeedOptions{Size: "small", Seed: 42, ReviewsPerProduct: 5}
	// Reject a row after at least one review batch has been copied.
	if _, err := conn.Exec(ctx, "ALTER TABLE catalog.reviews ADD CHECK (id < 2500)"); err != nil {
		t.Fatal("cannot arrange COPY failure")
	}
	if _, err := Seed(ctx, cfg, opts); err == nil || !strings.Contains(err.Error(), "23514") {
		t.Fatal("expected a failed COPY")
	}
	var clean bool
	if err := conn.QueryRow(ctx, `SELECT NOT EXISTS (SELECT FROM catalog.categories)
        AND NOT EXISTS (SELECT FROM catalog.products) AND NOT EXISTS (SELECT FROM catalog.reviews)
        AND to_regclass('catalog.fixture_manifest') IS NULL`).Scan(&clean); err != nil || !clean {
		t.Fatal("failed batch left partial state")
	}
	if _, err := conn.Exec(ctx, "INSERT INTO catalog.categories VALUES (1,1,'existing','Existing')"); err != nil {
		t.Fatal("cannot arrange untracked rows")
	}
	if _, err := Seed(ctx, cfg, opts); err == nil || !strings.Contains(err.Error(), "without a manifest") {
		t.Fatal("existing untracked catalogue accepted")
	}
}

func TestLargeFixtureGenerator(t *testing.T) {
	anchor := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	opts := SeedOptions{Size: "large", Seed: 42, ReviewsPerProduct: 5}
	var counts [2]map[string]int
	for i := range counts {
		counts[i] = make(map[string]int)
	}
	err := generateFixture(t.Context(), opts, anchor, func(table string, columns []string, rows [][]any) error {
		if len(rows) == 0 || len(rows) > seedBatchSize {
			t.Fatal("unbounded or empty batch")
		}
		for _, row := range rows {
			tenant := row[0].(int)
			if tenant < 1 || tenant > 2 || len(row) != len(columns) {
				t.Fatal("invalid generated row")
			}
			counts[tenant-1][table]++
			if row[1].(int) != counts[tenant-1][table] {
				t.Fatal("nonsequential row ID within tenant")
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range counts {
		if n["categories"] != 100 || n["products"] != 100000 || n["reviews"] != 500000 {
			t.Fatal("wrong large fixture totals")
		}
	}
	for _, n := range []int{-1, 0, 20, 21} {
		opts.ReviewsPerProduct = n
		_, _, err := opts.dimensions()
		if (err == nil) != (n >= 0 && n <= 20) {
			t.Errorf("unexpected review limit validation for %d", n)
		}
	}
}
