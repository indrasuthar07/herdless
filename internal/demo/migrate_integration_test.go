//go:build integration

package demo

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func migrationObserver(ctx context.Context, t *testing.T, cfg Config) *pgx.Conn {
	t.Helper()
	conn, err := pgx.ConnectConfig(ctx, cfg.pool.ConnConfig.Copy())
	if err != nil {
		t.Fatal("cannot connect to the migration fixture")
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := conn.Close(cleanup); err != nil {
			t.Error("cannot close migration observer")
		}
	})
	return conn
}

type ledgerRow struct {
	Version   int
	Checksum  string
	AppliedAt time.Time
}

func ledger(ctx context.Context, t *testing.T, conn *pgx.Conn) []ledgerRow {
	t.Helper()
	rows, err := conn.Query(ctx, "SELECT version, checksum, applied_at FROM catalog.schema_migrations ORDER BY version")
	if err != nil {
		t.Fatal("migration ledger unavailable")
	}
	records, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ledgerRow])
	if err != nil {
		t.Fatal("cannot read migration history")
	}
	return records
}

func TestIntegrationMigrate(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cfg := fixtureConfig(t)
	admin := migrationObserver(ctx, t, cfg)
	data, err := os.ReadFile("../../migrations/001_catalog.sql")
	if err != nil {
		t.Fatal(err)
	}
	checksum := fmt.Sprintf("%x", sha256.Sum256(data))
	installed := ledger(ctx, t, admin)
	if len(installed) != 1 || installed[0].Version != 1 || installed[0].Checksum != checksum || installed[0].AppliedAt.IsZero() {
		t.Fatal("harness did not install the expected catalogue migration")
	}

	// Keep the synthetic upgrade out of the harness's catalogue.
	db := cfg.pool.ConnConfig.Database + "_upgrade"
	identifier := pgx.Identifier{db}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+identifier); err != nil {
		t.Fatal("cannot create isolated upgrade database")
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		if _, err := admin.Exec(cleanup, "DROP DATABASE "+identifier); err != nil {
			t.Error("cannot remove upgrade database")
		}
	})
	cfg.pool.ConnConfig.Database = db
	conn := migrationObserver(ctx, t, cfg)
	files := fstest.MapFS{"001_catalog.sql": {Data: data}}
	if err := Migrate(ctx, cfg, files); err != nil {
		t.Fatal(err)
	}
	before := ledger(ctx, t, conn)
	if len(before) != 1 || before[0].Version != 1 || before[0].Checksum != checksum {
		t.Fatal("initial migration was not recorded")
	}
	checkUnchanged := func() {
		t.Helper()
		if !slices.Equal(before, ledger(ctx, t, conn)) {
			t.Fatal("migration changed the existing ledger")
		}
		var absent bool
		if err := conn.QueryRow(ctx, "SELECT to_regclass('catalog.upgrade_probe') IS NULL").Scan(&absent); err != nil || !absent {
			t.Fatal("partial upgrade survived")
		}
	}
	if err := Migrate(ctx, cfg, files); err != nil {
		t.Fatal(err)
	}
	checkUnchanged()

	const upgrade = "CREATE TABLE catalog.upgrade_probe (id integer);"
	files["002_probe.sql"] = &fstest.MapFile{Data: []byte(upgrade)}
	files["002_duplicate.sql"] = &fstest.MapFile{Data: []byte("SELECT 1")}
	if err := Migrate(ctx, cfg, files); err == nil || !strings.Contains(err.Error(), "duplicate migration version") {
		t.Fatal("duplicate version was not rejected")
	}
	delete(files, "002_duplicate.sql")
	checkUnchanged()

	files["001_catalog.sql"].Data = []byte("SELECT 1")
	if err := Migrate(ctx, cfg, files); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatal("changed migration was not rejected")
	}
	checkUnchanged()
	files["001_catalog.sql"].Data = data
	files["002_probe.sql"].Data = []byte(upgrade + " ALTER TABLE catalog.upgrade_probe ADD COLUMN id integer;")
	if err := Migrate(ctx, cfg, files); err == nil || !strings.Contains(err.Error(), "42701") {
		t.Fatal("expected duplicate-column failure in version 2")
	}
	checkUnchanged()

	files["002_probe.sql"].Data = []byte(upgrade)
	if err := Migrate(ctx, cfg, files); err != nil {
		t.Fatal(err)
	}
	after := ledger(ctx, t, conn)
	if len(after) != 2 || after[0] != before[0] || after[1].Version != 2 ||
		after[1].Checksum != fmt.Sprintf("%x", sha256.Sum256([]byte(upgrade))) {
		t.Fatal("corrected upgrade did not append exactly one version")
	}
	if _, err := conn.Exec(ctx, "SELECT id FROM catalog.upgrade_probe"); err != nil {
		t.Fatal("corrected upgrade did not install its table")
	}
	delete(files, "002_probe.sql")
	if err := Migrate(ctx, cfg, files); err == nil || !strings.Contains(err.Error(), "history mismatch") {
		t.Fatal("missing applied version was not rejected")
	}
	if !slices.Equal(after, ledger(ctx, t, conn)) {
		t.Fatal("missing file changed the ledger")
	}
}

func TestIntegrationCatalogueConstraints(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn := migrationObserver(ctx, t, fixtureConfig(t))
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal("cannot start constraint checks")
	}
	defer func() {
		if err := Rollback(tx); err != nil {
			t.Error(err)
		}
	}()

	if _, err := tx.Exec(ctx, `
        INSERT INTO catalog.categories (tenant_id,id,slug,name) VALUES (101,1,'mugs','Mugs'), (102,2,'mugs','Mugs');
        INSERT INTO catalog.products (tenant_id,id,category_id,sku,name,description,price_cents,currency)
        VALUES (101,1,1,'mug','Mug','',2400,'USD')`); err != nil {
		t.Fatal("valid catalogue rows rejected")
	}

	for _, tc := range []struct{ name, sql, code string }{
		{"cross-tenant category", "UPDATE catalog.products SET category_id=2 WHERE tenant_id=101 AND id=1", "23503"},
		{"cross-tenant product", "INSERT INTO catalog.reviews (tenant_id,id,product_id,rating,body) VALUES (102,1,1,5,'')", "23503"},
		{"referenced category", "DELETE FROM catalog.categories WHERE tenant_id=101 AND id=1", "23001"},
		{"rating", "INSERT INTO catalog.reviews (tenant_id,id,product_id,rating,body) VALUES (101,1,1,6,'')", "23514"},
		{"description bytes", "UPDATE catalog.products SET description=repeat('é',2049) WHERE tenant_id=101 AND id=1", "23514"},
		{"revision", "UPDATE catalog.products SET revision=0 WHERE tenant_id=101 AND id=1", "23514"},
		{"price", "UPDATE catalog.products SET price_cents=100000001 WHERE tenant_id=101 AND id=1", "23514"},
		{"currency", "UPDATE catalog.products SET currency='XXX' WHERE tenant_id=101 AND id=1", "23514"},
		{"duplicate slug", "INSERT INTO catalog.categories (tenant_id,id,slug,name) VALUES (101,2,'mugs','Other')", "23505"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			savepoint, err := tx.Begin(ctx)
			if err != nil {
				t.Fatal("cannot create savepoint")
			}
			defer func() {
				if err := Rollback(savepoint); err != nil {
					t.Error(err)
				}
			}()
			_, err = savepoint.Exec(ctx, tc.sql)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) {
				t.Fatalf("expected PostgreSQL error %s", tc.code)
			}
			if pgErr.Code != tc.code {
				t.Fatalf("SQLSTATE %s, want %s", pgErr.Code, tc.code)
			}
		})
	}
}

// Pause after the test-only DDL and its ledger insert, before commit.
// The second migrator must wait in PostgreSQL.
type migrationBarrier struct {
	locked chan uint32
}

const pauseStatement = "SELECT 1 /* cancellation barrier */"

func (b migrationBarrier) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if data.SQL == pauseStatement {
		b.locked <- conn.PgConn().PID()
		<-ctx.Done()
	}
	return ctx
}

func (migrationBarrier) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestIntegrationMigrationCancellation(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	var workers sync.WaitGroup
	defer workers.Wait()
	defer stop()
	cfg := fixtureConfig(t)
	observer := migrationObserver(ctx, t, cfg)
	before := ledger(ctx, t, observer)
	data, err := os.ReadFile("../../migrations/001_catalog.sql")
	if err != nil {
		t.Fatal(err)
	}
	files := fstest.MapFS{
		"001_catalog.sql": {Data: data},
		"002_probe.sql":   {Data: []byte("CREATE TABLE catalog.cancel_probe (id integer)")},
		"003_pause.sql":   {Data: []byte(pauseStatement)},
	}
	holder := fixtureConfig(t)
	barrier := migrationBarrier{locked: make(chan uint32, 1)}
	holder.pool.ConnConfig.Tracer = barrier
	first, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	workers.Go(func() { done <- Migrate(first, holder, files) })
	var pid uint32
	select {
	case pid = <-barrier.locked:
	case err := <-done:
		t.Fatalf("holder exited before the barrier: %v", err)
	case <-ctx.Done():
		t.Fatal("holder never acquired migration lock")
	}

	source := os.DirFS("../../migrations")
	if err := Migrate(ctx, cfg, source); err == nil || !strings.Contains(err.Error(), "55P03") {
		t.Fatal("expected bounded advisory lock timeout")
	}
	waiting := make(chan error, 1)
	workers.Go(func() { waiting <- Migrate(ctx, cfg, source) })
	for {
		var blocked bool
		err := observer.QueryRow(ctx, `SELECT EXISTS (
            SELECT FROM pg_locks WHERE locktype='advisory' AND NOT granted
            AND $1::integer = ANY(pg_blocking_pids(pid)))`, pid).Scan(&blocked)
		if err != nil {
			t.Fatal("cannot inspect migration waiter")
		}
		if blocked {
			break
		}
		select {
		case err := <-waiting:
			t.Fatalf("waiter exited before cancellation: %v", err)
		case <-ctx.Done():
			t.Fatal("waiter never blocked on holder")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("holder did not return cancellation: %v", err)
	}
	if err := <-waiting; err != nil {
		t.Fatalf("waiting migrator failed: %v", err)
	}
	var clean bool
	if err := observer.QueryRow(ctx, `SELECT to_regclass('catalog.cancel_probe') IS NULL AND NOT EXISTS (
        SELECT FROM pg_locks WHERE locktype='advisory'
        AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))`).Scan(&clean); err != nil || !clean {
		t.Fatal("migration left a table or advisory lock behind")
	}
	if !slices.Equal(before, ledger(ctx, t, observer)) {
		t.Fatal("cancellation changed the ledger")
	}
}
