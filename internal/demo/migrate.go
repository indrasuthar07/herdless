package demo

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const migrationLock int64 = 0x686572646c657373 // "herdless"

type migration struct {
	version  int
	checksum string
	sql      string
}

// Migrate applies trusted NNN_name.sql files in one transaction on a dedicated
// connection. The applied ledger must be an unchanged prefix of the batch.
// Files contain only migration statements. Migrate owns transaction control.
func Migrate(ctx context.Context, cfg Config, source fs.FS) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if cfg.pool == nil {
		return errors.New("invalid DATABASE_URL")
	}
	if source == nil {
		return errors.New("missing migration directory")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	batch, err := readMigrations(ctx, source)
	if err != nil {
		return err
	}

	// ReadConfig supplies bounded connect, statement and lock timeouts.
	conn, err := pgx.ConnectConfig(ctx, cfg.pool.ConnConfig.Copy())
	if err != nil {
		return migrationError(ctx, "connect", err)
	}
	defer func() {
		closeCtx, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		if conn.Close(closeCtx) != nil {
			err = errors.Join(err, errors.New("close migration connection failed"))
		}
	}()

	tx, err := conn.Begin(ctx)
	if err != nil {
		return migrationError(ctx, "begin", err)
	}
	defer func() { err = errors.Join(err, Rollback(tx)) }()

	// Serialize even the first bootstrap. Commit and rollback both release the lock.
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1::bigint)", migrationLock); err != nil {
		return migrationError(ctx, "acquire migration lock", err)
	}
	if _, err := tx.Exec(ctx, `
        CREATE SCHEMA IF NOT EXISTS catalog;
        CREATE TABLE IF NOT EXISTS catalog.schema_migrations (
            version integer PRIMARY KEY CHECK (version > 0),
            checksum text NOT NULL,
            applied_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP
        )`); err != nil {
		return migrationError(ctx, "initialize migration ledger", err)
	}
	applied, err := checkLedger(ctx, tx, batch)
	if err != nil {
		return err
	}
	for _, m := range batch[applied:] {
		if _, err := tx.Exec(ctx, m.sql); err != nil {
			return migrationError(ctx, fmt.Sprintf("apply migration %d", m.version), err)
		}
		if _, err := tx.Exec(ctx,
			"INSERT INTO catalog.schema_migrations (version, checksum) VALUES ($1, $2)",
			m.version, m.checksum); err != nil {
			return migrationError(ctx, fmt.Sprintf("record migration %d", m.version), err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return migrationError(ctx, "commit migrations", err)
	}
	return nil
}

// Read and hash the exact bytes to be executed before taking the database lock.
func readMigrations(ctx context.Context, source fs.FS) ([]migration, error) {
	entries, err := fs.ReadDir(source, ".")
	if err != nil {
		return nil, errors.New("cannot read migration directory")
	}
	var batch []migration
	// ReadDir sorts by name, so fixed-width numeric prefixes sort by version.
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := entry.Name()
		if !strings.HasSuffix(name, ".sql") {
			continue
		}
		prefix, rest, ok := strings.Cut(name, "_")
		n, err := strconv.ParseUint(prefix, 10, 31)
		if !ok || len(prefix) != 3 || rest == ".sql" || err != nil || n == 0 || !entry.Type().IsRegular() {
			return nil, errors.New("expected a positive NNN_name.sql migration")
		}
		version := int(n)
		if len(batch) > 0 && batch[len(batch)-1].version == version {
			return nil, fmt.Errorf("duplicate migration version %d", version)
		}
		data, err := fs.ReadFile(source, name)
		sql := string(data)
		if err != nil || strings.TrimSpace(sql) == "" {
			return nil, fmt.Errorf("unreadable or empty migration %d", version)
		}
		batch = append(batch, migration{version, fmt.Sprintf("%x", sha256.Sum256(data)), sql})
	}
	if len(batch) == 0 {
		return nil, errors.New("no migrations found")
	}
	return batch, nil
}

func checkLedger(ctx context.Context, tx pgx.Tx, batch []migration) (int, error) {
	rows, err := tx.Query(ctx, "SELECT version, checksum FROM catalog.schema_migrations ORDER BY version")
	if err != nil {
		return 0, migrationError(ctx, "read migration ledger", err)
	}
	defer rows.Close()
	applied := 0
	for rows.Next() {
		var version int
		var checksum string
		if err := rows.Scan(&version, &checksum); err != nil {
			return 0, migrationError(ctx, "scan migration ledger", err)
		}
		if applied >= len(batch) || batch[applied].version != version {
			return 0, fmt.Errorf("migration history mismatch at version %d", version)
		}
		if batch[applied].checksum != checksum {
			return 0, fmt.Errorf("migration %d checksum mismatch", version)
		}
		applied++
	}
	if err := rows.Err(); err != nil {
		return 0, migrationError(ctx, "read migration ledger", err)
	}
	return applied, nil
}

// Preserve cancellation and SQLSTATE without exposing connection or SQL details.
func migrationError(ctx context.Context, operation string, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("%s: %w", operation, ctx.Err())
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return fmt.Errorf("%s failed (SQLSTATE %s)", operation, pgErr.Code)
	}
	return fmt.Errorf("%s failed", operation)
}
