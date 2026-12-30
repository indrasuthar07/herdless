package demo

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
)

const testURL = "postgres://demo:dsn-canary@127.0.0.1:5432/catalogue?sslmode=disable"

func testConfig(t *testing.T) Config {
	t.Helper()
	cfg, err := ReadConfig(map[string]string{"DATABASE_URL": testURL})
	if err != nil {
		t.Fatal("valid database settings rejected")
	}
	return cfg
}

func TestReadConfig(t *testing.T) {
	for _, tc := range []struct {
		name            string
		settings        map[string]string
		maxConns        int32
		sources         int
		acquire, ping   time.Duration
		statement, lock string
	}{
		{"defaults", map[string]string{"DATABASE_URL": testURL},
			12, 8, 75 * time.Millisecond, time.Second, "800ms", "150ms"},
		{"lower limits", map[string]string{
			"DATABASE_URL":         "postgresql://demo@localhost/catalogue",
			"DB_MAX_CONNS":         "7",
			"REFRESH_LIMIT":        "3",
			"DB_ACQUIRE_TIMEOUT":   "30ms",
			"DB_PING_TIMEOUT":      "500ms",
			"DB_STATEMENT_TIMEOUT": "400ms",
			"DB_LOCK_TIMEOUT":      "20ms",
		}, 7, 3, 30 * time.Millisecond, 500 * time.Millisecond, "400ms", "20ms"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := ReadConfig(tc.settings)
			if err != nil {
				t.Fatal("valid settings rejected")
			}
			p := cfg.pool
			if p.MaxConns != tc.maxConns || cfg.sourceSlots != tc.sources ||
				p.MinConns != 0 || p.MinIdleConns != 0 {
				t.Error("incorrect pool limits")
			}
			if cfg.acquireTimeout != tc.acquire || p.PingTimeout != tc.ping ||
				p.ConnConfig.ConnectTimeout != tc.acquire {
				t.Error("incorrect acquisition, ping or connect timeout")
			}
			params := p.ConnConfig.RuntimeParams
			if params["statement_timeout"] != tc.statement || params["lock_timeout"] != tc.lock {
				t.Error("incorrect PostgreSQL session timeouts")
			}
		})
	}
}

func TestContainerListeners(t *testing.T) {
	settings := map[string]string{"DATABASE_URL": testURL, "HERDLESS_CONTAINER": "true"}
	cfg, err := ReadConfig(settings)
	if err != nil || cfg.httpAddr != "0.0.0.0:8080" || cfg.adminAddr != "127.0.0.1:9091" {
		t.Fatal("container must expose only the business listener")
	}
	for _, key := range []string{"HTTP_ADDR", "ADMIN_ADDR"} {
		settings[key] = "127.0.0.1:12345"
		if _, err := ReadConfig(settings); err == nil {
			t.Fatal("unexpected container listener override")
		}
		delete(settings, key)
	}
	settings["HERDLESS_CONTAINER"] = "false"
	if cfg, err := ReadConfig(settings); err != nil || cfg.httpAddr != "127.0.0.1:8080" {
		t.Fatal("host listener must remain on loopback")
	}
}

func TestReadConfigRejectsInvalidSettings(t *testing.T) {
	for _, tc := range []struct{ name, field, value string }{
		{"container mode", "HERDLESS_CONTAINER", "yes"},
		{"empty URL", "DATABASE_URL", ""},
		{"wrong scheme", "DATABASE_URL", "http://dsn-canary@localhost/db"},
		{"missing host", "DATABASE_URL", "postgres:///dsn-canary"},
		{"missing database", "DATABASE_URL", "postgres://dsn-canary@localhost/"},
		{"malformed URL", "DATABASE_URL", "postgres://dsn-canary@localhost/%zz"},
		{"driver error", "DATABASE_URL", "postgres://localhost/db?sslmode=dsn-canary"},
		{"duplicate option", "DATABASE_URL", testURL + "&sslmode=require"},
		{"pool override", "DATABASE_URL", testURL + "&pool_max_conns=100"},
		{"statement override", "DATABASE_URL", testURL + "&statement_timeout=0"},
		{"unknown option", "DATABASE_URL", testURL + "&extra=dsn-canary"},
		{"malformed limit", "DB_MAX_CONNS", "dsn-canary"},
		{"too few connections", "DB_MAX_CONNS", "4"},
		{"too many connections", "DB_MAX_CONNS", "13"},
		{"zero refresh", "REFRESH_LIMIT", "0"},
		{"refresh above pool", "REFRESH_LIMIT", "13"},
		{"auxiliary slots stolen", "REFRESH_LIMIT", "9"},
		{"negative acquisition", "DB_ACQUIRE_TIMEOUT", "-1ms"},
		{"long acquisition", "DB_ACQUIRE_TIMEOUT", "76ms"},
		{"no ping", "DB_PING_TIMEOUT", "0"},
		{"long ping", "DB_PING_TIMEOUT", "2s"},
		{"malformed statement", "DB_STATEMENT_TIMEOUT", "dsn-canary"},
		{"fractional millisecond", "DB_STATEMENT_TIMEOUT", "500us"},
		{"long statement", "DB_STATEMENT_TIMEOUT", "801ms"},
		{"no lock limit", "DB_LOCK_TIMEOUT", "0ms"},
		{"long lock", "DB_LOCK_TIMEOUT", "151ms"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings := map[string]string{"DATABASE_URL": testURL}
			settings[tc.field] = tc.value
			cfg, err := ReadConfig(settings)
			if err == nil || err.Error() != "invalid "+tc.field || cfg != (Config{}) {
				t.Fatal("expected only the invalid field name and an empty config")
			}
		})
	}
	if _, err := ReadConfig(nil); err == nil || err.Error() != "invalid DATABASE_URL" {
		t.Error("missing DATABASE_URL was not rejected safely")
	}
	if _, err := ReadConfig(map[string]string{"DATABASE_URL": testURL, "dsn-canary": testURL}); err == nil || err.Error() != "unknown database setting" {
		t.Error("unknown setting was not rejected safely")
	}
}

func TestOpenPoolFailure(t *testing.T) {
	if p, err := OpenPool(t.Context(), Config{}); err == nil || p != nil {
		t.Fatal("accepted uninitialized config")
	}
	cfg := testConfig(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if p, err := OpenPool(ctx, cfg); !errors.Is(err, context.Canceled) || p != nil {
		t.Fatal("ignored cancellation")
	}
	cfg.pool.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		return errors.New("dsn-canary")
	}
	if p, err := OpenPool(t.Context(), cfg); p != nil || err == nil || err.Error() != "database ping failed" {
		t.Fatal("startup must fail without exposing driver errors")
	}
}

func TestSharedAcquisitionBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig(t)
		connecting := make(chan struct{})
		finish := make(chan struct{})
		cfg.pool.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
			close(connecting)
			<-finish
			return errors.New("connection stopped")
		}
		p, err := newPool(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		defer close(finish)
		if cap(p.source) != 8 || cap(p.auxiliary) != 4 {
			t.Fatal("expected eight source and four auxiliary slots")
		}
		for range cap(p.source) {
			p.source <- struct{}{}
		}
		for range cap(p.auxiliary) {
			p.auxiliary <- struct{}{}
		}
		// Virtual time advances only while the goroutines are blocked.
		start := time.Now()
		time.AfterFunc(50*time.Millisecond, func() { <-p.source })
		err = p.WithSource(t.Context(), nil)
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 75*time.Millisecond {
			t.Fatal("slot and pool waits did not share the acquisition deadline")
		}
		select {
		case <-connecting:
		default:
			t.Fatal("never reached the pool")
		}
		if len(p.source) != 7 {
			t.Fatal("failed acquisition leaked a source slot")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
		defer cancel()
		start = time.Now()
		err = p.WithAuxiliary(ctx, nil)
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 5*time.Millisecond {
			t.Fatal("auxiliary wait exceeded caller deadline")
		}
	})
}

// Exercise pgx over a pipe so the test controls when the server responds.
func pingConfig(t *testing.T, stall bool) Config {
	t.Helper()
	cfg := testConfig(t)
	client, server := net.Pipe()
	if err := server.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	cfg.pool.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		return client, nil
	}
	done := make(chan error, 1)
	go func() {
		defer server.Close()
		done <- respondToPing(server, stall)
	}()
	t.Cleanup(func() {
		client.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return cfg
}

func respondToPing(conn net.Conn, stall bool) error {
	b := pgproto3.NewBackend(conn, conn)
	if _, err := b.ReceiveStartupMessage(); err != nil {
		return err
	}
	b.Send(&pgproto3.AuthenticationOk{})
	b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err := b.Flush(); err != nil {
		return err
	}
	msg, err := b.Receive()
	if err != nil {
		return err
	}
	if _, ok := msg.(*pgproto3.Query); !ok {
		return errors.New("expected startup ping")
	}
	if !stall {
		b.Send(&pgproto3.EmptyQueryResponse{})
		b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if err := b.Flush(); err != nil {
			return err
		}
	}
	msg, err = b.Receive()
	if err != nil {
		return err
	}
	if _, ok := msg.(*pgproto3.Terminate); !ok {
		return errors.New("expected connection shutdown")
	}
	return nil
}

func TestOpenPoolPingAndRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, err := OpenPool(t.Context(), pingConfig(t, false))
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		want := errors.New("callback error")
		err = p.WithSource(t.Context(), func(*pgx.Conn) error {
			if len(p.source) != 1 || len(p.auxiliary) != 0 {
				t.Error("wrong slot held")
			}
			return want
		})
		if !errors.Is(err, want) || len(p.source) != 0 || p.db.Stat().AcquiredConns() != 0 {
			t.Fatal("connection, slot or callback error not returned")
		}
	})
}

func TestOpenPoolPingDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := pingConfig(t, true)
		start := time.Now()
		p, err := OpenPool(t.Context(), cfg)
		if p != nil {
			p.Close()
			t.Fatal("startup succeeded without a ping response")
		}
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Fatalf("unexpected ping result after %v: %v", time.Since(start), err)
		}
	})
}

type rollbackProbe struct {
	pgx.Tx
	check func(context.Context) error
}

func (p rollbackProbe) Rollback(ctx context.Context) error { return p.check(ctx) }

func TestRollbackBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tx := rollbackProbe{check: func(ctx context.Context) error {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) != 100*time.Millisecond || ctx.Err() != nil {
				t.Fatal("cleanup needs a fresh bounded context")
			}
			return pgx.ErrTxClosed
		}}
		if err := Rollback(tx); err != nil {
			t.Error("a committed transaction needs no further cleanup")
		}
		tx.check = func(context.Context) error { return errors.New("dsn-canary") }
		if err := Rollback(tx); err == nil || err.Error() != "database rollback failed" {
			t.Fatal("rollback failure not reported safely")
		}
	})
}
