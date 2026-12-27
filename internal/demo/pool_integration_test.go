//go:build integration

package demo

import (
	"context"
	"errors"
	"os"
	"regexp"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Use only the harness's loopback endpoint, never a workstation DATABASE_URL.
func fixtureConfig(t *testing.T) Config {
	t.Helper()
	project := os.Getenv("HERDLESS_TEST_PROJECT")
	password := os.Getenv("HERDLESS_TEST_PASSWORD")
	port := os.Getenv("HERDLESS_TEST_PORT")
	if !regexp.MustCompile("^herdless-it-[0-9a-f]{24}$").MatchString(project) ||
		!regexp.MustCompile("^[0-9a-f]{64}$").MatchString(password) ||
		!regexp.MustCompile("^[1-9][0-9]{0,4}$").MatchString(port) {
		t.Fatal("missing or invalid fixture settings, run bash scripts/integration.sh")
	}
	cfg, err := ReadConfig(map[string]string{
		"DATABASE_URL": "postgres://herdless:" + password + "@127.0.0.1:" + port + "/" + project + "?sslmode=disable",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Each test gets its own pool and session identity in the run's database.
	cfg.pool.ConnConfig.RuntimeParams["application_name"] = t.Name()
	return cfg
}

func TestIntegrationPoolPing(t *testing.T) {
	cfg := fixtureConfig(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p, err := OpenPool(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.WithAuxiliary(ctx, func(conn *pgx.Conn) error {
		return conn.Ping(ctx)
	}); err != nil {
		t.Fatal("authenticated pool ping failed")
	}

	// A successful ping alone would also pass with trust authentication.
	bad := cfg.pool.ConnConfig.Copy()
	bad.Password = "invalid"
	conn, err := pgx.ConnectConfig(ctx, bad)
	if err == nil {
		if closeErr := conn.Close(ctx); closeErr != nil {
			t.Error("failed to close unexpected connection")
		}
		t.Fatal("server accepted the wrong password")
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "28P01" {
		t.Fatal("expected PostgreSQL to reject the password")
	}
}

func TestIntegrationPoolAcquireCancellation(t *testing.T) {
	cfg := fixtureConfig(t)
	// Shrink only the test pool. Leave the admission gates available so the
	// second caller blocks inside pgx rather than waiting for a source slot.
	cfg.pool.MaxConns = 1
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	p, err := OpenPool(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	checkExhaustedPool(ctx, t, p)
	if err := p.WithSource(ctx, func(conn *pgx.Conn) error {
		return conn.Ping(ctx)
	}); err != nil {
		t.Fatal("pool did not recover after the canceled acquire")
	}
}

func checkExhaustedPool(ctx context.Context, t *testing.T, p *Pool) {
	t.Helper()
	held, err := p.db.Acquire(ctx)
	if err != nil {
		t.Fatal("could not reserve the only connection")
	}
	defer held.Release()
	wait, stop := context.WithTimeout(ctx, 25*time.Millisecond)
	defer stop()
	start := time.Now()
	err = p.WithSource(wait, func(*pgx.Conn) error {
		t.Fatal("acquired a second connection")
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) || wait.Err() == nil || time.Since(start) > time.Second {
		t.Fatal("acquisition did not respect the caller deadline")
	}
	if p.db.Stat().CanceledAcquireCount() != 1 || len(p.source) != 0 {
		t.Fatal("expected one canceled pgx acquire and no held source slot")
	}
}
