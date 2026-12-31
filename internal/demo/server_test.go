package demo

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestServerAddresses(t *testing.T) {
	cfg := testConfig(t)
	if cfg.httpAddr != "127.0.0.1:8080" || cfg.adminAddr != "127.0.0.1:9091" {
		t.Fatal("expected separate loopback defaults")
	}
	for _, field := range []string{"HTTP_ADDR", "ADMIN_ADDR"} {
		for _, bad := range []string{"", ":80", "0.0.0.0:80", "[::]:80", "example.org:8080", "127.0.0.1:65536"} {
			_, err := ReadConfig(map[string]string{"DATABASE_URL": testURL, field: bad})
			if err == nil || err.Error() != "invalid "+field {
				t.Fatal("unsafe or invalid listener accepted")
			}
		}
	}
}

func TestServerStartupCleanup(t *testing.T) {
	// Reserve two addresses, then force the second bind to fail.
	cfg := testConfig(t)
	cfg.httpAddr, cfg.adminAddr = "127.0.0.1:0", "127.0.0.1:0"
	a, b, err := listen(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	cfg.httpAddr, cfg.adminAddr = a.Addr().String(), b.Addr().String()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	files := fstest.MapFS{"001_catalog.sql": {Data: []byte("SELECT 1")}}
	err = Run(t.Context(), cfg, files)
	if err == nil || !strings.Contains(err.Error(), "ADMIN_ADDR") {
		t.Fatal("expected private listener failure")
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a failed pool startup without contacting a database.
	cfg.pool.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("canary")
	}
	err = Run(t.Context(), cfg, files)
	if err == nil || strings.Contains(err.Error(), "canary") {
		t.Fatal("expected a sanitized startup failure")
	}
	a, b, err = listen(t.Context(), cfg)
	if err != nil {
		t.Fatal("startup retained a listener")
	}
	a.Close()
	b.Close()
}

// Use real loopback sockets and a controlled PostgreSQL connection. The
// request cannot complete until the test has observed the draining state.
func TestServerDrain(t *testing.T) {
	t.Run("graceful", func(t *testing.T) { exerciseDrain(t, false) })
	t.Run("deadline", func(t *testing.T) { exerciseDrain(t, true) })
}

func exerciseDrain(t *testing.T, stall bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cfg := pingConfig(t, false)
	cfg.httpAddr, cfg.adminAddr = "127.0.0.1:0", "127.0.0.1:0"
	pool, err := OpenPool(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	public, admin, err := listen(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	h := NewHandler(func(ctx context.Context, _, id int64) (Product, error) {
		err := pool.WithSource(ctx, func(*pgx.Conn) error {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("request has no deadline")
			}
			close(started)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		return Product{ID: id, Revision: 1}, err
	})
	s := newServer(h, pool)
	if stall {
		s.drain = 250 * time.Millisecond
	}
	service, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- s.serve(service, public, admin, func(context.Context) bool { return true }) }()

	client := &http.Client{Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()
	get := func(ln net.Listener, path string) int {
		resp, err := client.Get("http://" + ln.Addr().String() + path)
		if err != nil {
			return 0
		}
		defer resp.Body.Close()
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			return 0
		}
		return resp.StatusCode
	}
	waitReady := func(want int) {
		t.Helper()
		for ctx.Err() == nil {
			if get(admin, "/readyz") == want {
				return
			}
		}
		t.Fatalf("readiness did not reach %d", want)
	}
	waitReady(200)
	if get(public, "/healthz") != 404 || get(public, "/readyz") != 404 || get(admin, "/v1/products/101") != 404 {
		t.Fatal("public and private routes overlap")
	}
	result := make(chan int, 1)
	go func() { result <- get(public, "/v1/products/101") }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("request never acquired a connection")
	}
	stop()
	waitReady(503)
	if get(admin, "/healthz") != 200 || pool.db.Stat().AcquiredConns() != 1 {
		t.Fatal("private checks or database closed before drain")
	}
	if status := get(public, "/v1/products/102"); status != 0 && status != 503 {
		t.Fatal("new read admitted while draining")
	}
	t.Log("readiness 503, liveness 200, one held connection, new work rejected")
	if stall {
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("stalled HTTP request did not fail shutdown visibly")
			}
		case <-ctx.Done():
			t.Fatal("HTTP shutdown exceeded its budget")
		}
		if <-result != 0 || get(admin, "/healthz") != 0 {
			t.Fatal("expected forced connection closure after failed drain")
		}
		return
	}
	close(release)
	if status := <-result; status != 200 {
		t.Fatalf("in-flight response status %d", status)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("drain did not finish")
	}
	if get(admin, "/healthz") != 0 || get(public, "/v1/products/101") != 0 || pool.db.Stat().TotalConns() != 0 {
		t.Fatal("listener or pool survived successful shutdown")
	}
	t.Log("in-flight response 200, both listeners closed and pool empty")
}

func TestServerSlowPoolClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := pingConfig(t, false)
		release := make(chan struct{})
		cfg.pool.BeforeClose = func(*pgx.Conn) { <-release }
		pool, err := OpenPool(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		s := newServer(NewHandler(nil), pool)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err = s.Shutdown(ctx)
		close(release)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("slow socket close exceeded the shutdown deadline silently")
		}
		if err := s.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestServerShutdownDeadline(t *testing.T) {
	pool, err := OpenPool(t.Context(), pingConfig(t, false))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	held, err := pool.db.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	s := newServer(NewHandler(nil), pool)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Shutdown(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) || pool.db.Stat().AcquiredConns() != 1 {
			t.Fatal("expected a visible timeout with the connection still held")
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown blocked on pool.Close")
	}
	held.Release()
	// A failed drain must not leave a background Close waiting on the borrower.
	ctx2, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	conn, err := pool.db.Acquire(ctx2)
	if err != nil {
		t.Fatal("pool closed before the borrower finished")
	}
	conn.Release()
	if err := s.Shutdown(ctx2); err != nil {
		t.Fatal(err)
	}
}

func TestServerConnectionLimit(t *testing.T) {
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := limitListener(raw, 1)
	client, err := net.DialTimeout("tcp", raw.Addr().String(), time.Second)
	if err != nil {
		raw.Close()
		t.Fatal(err)
	}
	defer client.Close()
	conn, err := ln.Accept()
	if err != nil {
		raw.Close()
		t.Fatal(err)
	}
	defer conn.Close()
	if len(ln.slots) != 1 {
		t.Fatal("accepted connection not counted")
	}
	done := make(chan error, 1)
	go func() { _, err := ln.Accept(); done <- err }()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatal("expected closed listener")
		}
	case <-time.After(time.Second):
		t.Fatal("saturated listener did not stop")
	}
	conn.Close()
	if len(ln.slots) != 0 {
		t.Fatal("connection permit leaked")
	}
}
