package demo

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The source read budget includes admission, pool acquisition and the scan.
const maxSourceRead = time.Second

// Pool shares one PostgreSQL pool across two independent admission limits.
// Use a single instance for the lifetime of the demo process.
type Pool struct {
	db             *pgxpool.Pool
	metrics        *Metrics // Set once by the API before serving.
	source         chan struct{}
	auxiliary      chan struct{}
	acquireTimeout time.Duration
}

// OpenPool returns a pool only after a bounded startup ping succeeds.
// The caller owns the pool and must close it after all users have drained.
func OpenPool(ctx context.Context, cfg Config) (*Pool, error) {
	if cfg.pool == nil {
		return nil, errors.New("invalid DATABASE_URL")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p, err := newPool(ctx, cfg)
	if err != nil {
		return nil, err
	}
	pingCtx, cancel := context.WithTimeout(ctx, cfg.pool.PingTimeout)
	defer cancel()
	err = p.WithAuxiliary(pingCtx, func(conn *pgx.Conn) error {
		return conn.Ping(pingCtx)
	})
	if err != nil {
		p.Close()
		switch {
		case errors.Is(err, context.Canceled):
			return nil, context.Canceled
		case errors.Is(err, context.DeadlineExceeded):
			return nil, context.DeadlineExceeded
		}
		return nil, errors.New("database ping failed")
	}
	return p, nil
}

func newPool(ctx context.Context, cfg Config) (*Pool, error) {
	db, err := pgxpool.NewWithConfig(ctx, cfg.pool.Copy())
	if err != nil {
		return nil, errors.New("cannot create database pool")
	}
	return &Pool{
		db:             db,
		source:         make(chan struct{}, cfg.sourceSlots),
		auxiliary:      make(chan struct{}, auxiliarySlots),
		acquireTimeout: cfg.acquireTimeout,
	}, nil
}

// Close waits for checked-out connections. Stop new work and join users first.
func (p *Pool) Close() {
	p.db.Close()
}

// WithSource lends one connection through the process-wide source gate (at
// most eight readers). Admission and acquisition share one timeout. The callback
// must use the caller's context, finish all scans and never retain the connection.
func (p *Pool) WithSource(ctx context.Context, use func(*pgx.Conn) error) error {
	return p.withConn(ctx, p.source, use)
}

// WithAuxiliary lends one connection for an entire auxiliary operation,
// including probe or transaction cleanup. It follows the same rules as WithSource.
func (p *Pool) WithAuxiliary(ctx context.Context, use func(*pgx.Conn) error) error {
	return p.withConn(ctx, p.auxiliary, use)
}

func (p *Pool) withConn(ctx context.Context, slots chan struct{}, use func(*pgx.Conn) error) error {
	// Waiting for a slot and waiting for pgx consume the same budget.
	wait, cancel := context.WithTimeout(ctx, p.acquireTimeout)
	defer cancel()
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	case <-wait.Done():
		return wait.Err()
	}
	if err := wait.Err(); err != nil {
		return err
	}
	conn, err := p.db.Acquire(wait)
	if err != nil {
		if wait.Err() != nil {
			return wait.Err()
		}
		return errors.New("database acquisition failed")
	}
	defer conn.Release()
	if err := wait.Err(); err != nil {
		return err
	}
	cancel()
	return use(conn.Conn())
}

// Rollback must be deferred immediately after a successful Begin, inside the
// connection callback. Cleanup has 100 ms even if the request was canceled.
// pgx closes a connection on rollback failure, and Release discards non-idle sessions.
func Rollback(tx pgx.Tx) error {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		return errors.New("database rollback failed")
	}
	return nil
}
