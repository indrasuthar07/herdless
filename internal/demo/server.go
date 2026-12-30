package demo

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// Run owns both listeners and the database pool until cancellation or a serve
// failure. A failed drain is fatal to the process and must reach its supervisor.
func Run(ctx context.Context, cfg Config, source fs.FS) error {
	if source == nil || cfg.pool == nil {
		return errors.New("missing API configuration or migrations")
	}
	batch, err := readMigrations(ctx, source)
	if err != nil {
		return err
	}
	public, admin, err := listen(ctx, cfg)
	if err != nil {
		return err
	}
	pool, err := OpenPool(ctx, cfg)
	if err != nil {
		return errors.Join(err, admin.Close(), public.Close())
	}
	h := newCatalogHandler(NewCatalog(pool, nil))
	h.metrics.logger = slog.New(slog.NewJSONHandler(os.Stderr, nil))
	s := newServer(h, pool)
	return s.serve(ctx, public, admin, func(ctx context.Context) bool {
		return schemaReady(ctx, pool, batch)
	})
}

func newCatalogHandler(catalog *Catalog) *Handler {
	h := NewHandler(catalog.Product)
	catalog.pool.metrics = h.metrics
	h.list = catalog.ListProducts
	h.categories = catalog.Categories
	h.reviews = catalog.Reviews
	h.trending = catalog.Trending
	return h
}

func listen(ctx context.Context, cfg Config) (net.Listener, net.Listener, error) {
	var lc net.ListenConfig
	public, err := lc.Listen(ctx, "tcp", cfg.httpAddr)
	if err != nil {
		return nil, nil, errors.New("cannot bind HTTP_ADDR")
	}
	admin, err := lc.Listen(ctx, "tcp", cfg.adminAddr)
	if err != nil {
		return nil, nil, errors.Join(errors.New("cannot bind ADMIN_ADDR"), public.Close())
	}
	return public, admin, nil
}

// Check the full ledger without applying migrations. Probes read the cached
// result, so frequent readiness requests never multiply database work.
func schemaReady(ctx context.Context, pool *Pool, batch []migration) bool {
	ctx, cancel := context.WithTimeout(ctx, maxPing)
	defer cancel()
	err := pool.WithAuxiliary(ctx, func(conn *pgx.Conn) (err error) {
		pool.metrics.probeStart() // BEGIN
		tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		if err != nil {
			return err
		}
		defer func() {
			pool.metrics.probeStart() // ROLLBACK
			err = errors.Join(err, Rollback(tx))
		}()
		pool.metrics.probeStart() // ledger SELECT
		applied, err := checkLedger(ctx, tx, batch)
		if err != nil {
			return err
		}
		if applied != len(batch) {
			return errors.New("incomplete migration ledger")
		}
		return nil
	})
	return err == nil
}

type server struct {
	public, admin *http.Server
	handler       *Handler
	pool          *Pool
	drain         time.Duration
	closeOnce     sync.Once
	poolClosed    chan struct{}
}

func newServer(h *Handler, pool *Pool) *server {
	makeHTTP := func(private bool) *http.Server {
		return &http.Server{
			Handler:           h.routes(private),
			ReadHeaderTimeout: 2 * time.Second,
			ReadTimeout:       4 * time.Second,
			WriteTimeout:      5 * time.Second,
			IdleTimeout:       30 * time.Second,
			MaxHeaderBytes:    16 << 10,
			// Default net/http logs can include untrusted request details.
			ErrorLog: log.New(io.Discard, "", 0),
		}
	}
	return &server{
		public: makeHTTP(false), admin: makeHTTP(true), handler: h, pool: pool,
		drain: drainTimeout, poolClosed: make(chan struct{}),
	}
}

func (s *server) serve(ctx context.Context, public, admin net.Listener, ready func(context.Context) bool) error {
	var servers sync.WaitGroup
	failures := make(chan error, 2)
	start := func(srv *http.Server, ln net.Listener, limit int) {
		servers.Go(func() {
			err := srv.Serve(limitListener(ln, limit))
			if !errors.Is(err, http.ErrServerClosed) {
				failures <- errors.New("HTTP listener failed")
			}
		})
	}
	start(s.public, public, maxHTTPConnections)
	start(s.admin, admin, maxAdminConnections)

	// This loop owns all readiness checks. No probe can outlive the drain.
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	var serveErr error
running:
	for ctx.Err() == nil {
		s.handler.SetReady(ready(ctx))
		select {
		case <-ticker.C:
		case <-ctx.Done():
			break running
		case serveErr = <-failures:
			break running
		}
	}

	drain, cancel := context.WithTimeout(context.Background(), s.drain)
	defer cancel()
	err := s.Shutdown(drain)
	servers.Wait()
	return errors.Join(serveErr, err)
}

// Shutdown stops admission first. Keep the private listener alive until public
// requests have drained so readiness reports 503 throughout that interval.
func (s *server) Shutdown(ctx context.Context) error {
	s.handler.BeginDrain()
	publicErr := s.public.Shutdown(ctx)
	adminErr := s.admin.Shutdown(ctx)
	if err := errors.Join(publicErr, adminErr); err != nil {
		// Do not close the pool under an unresolved handler.
		return errors.Join(err, s.public.Close(), s.admin.Close())
	}

	// pgxpool.Close has no context and waits for all borrowers. After the HTTP
	// servers and probe loop stop, no new acquisitions can start.
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		stat := s.pool.db.Stat()
		if stat.AcquiredConns() == 0 && stat.ConstructingConns() == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
	// Even idle sockets may take time to close. A retry waits on the same
	// finalizer, and the caller always retains its original shutdown deadline.
	s.closeOnce.Do(func() {
		go func() {
			s.pool.Close()
			close(s.poolClosed)
		}()
	})
	select {
	case <-s.poolClosed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Limit before Accept so the kernel backlog absorbs excess connections.
// Closing a saturated listener must also unblock an Accept waiting for a slot.
type cappedListener struct {
	net.Listener
	slots chan struct{}
	done  chan struct{}
	stop  sync.Once
}

func limitListener(ln net.Listener, limit int) *cappedListener {
	return &cappedListener{Listener: ln, slots: make(chan struct{}, limit), done: make(chan struct{})}
}

func (l *cappedListener) Accept() (net.Conn, error) {
	select {
	case l.slots <- struct{}{}:
	case <-l.done:
		return nil, net.ErrClosed
	}
	c, err := l.Listener.Accept()
	if err != nil {
		<-l.slots
		return nil, err
	}
	return &cappedConn{Conn: c, release: sync.OnceFunc(func() { <-l.slots })}, nil
}

func (l *cappedListener) Close() error {
	l.stop.Do(func() { close(l.done) })
	return l.Listener.Close()
}

type cappedConn struct {
	net.Conn
	release func()
}

func (c *cappedConn) Close() error {
	err := c.Conn.Close()
	c.release()
	return err
}
