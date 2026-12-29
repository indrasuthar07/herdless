package demo

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

const seedBatchSize = 2048

// SeedOptions selects the small or large catalogue and a fixed review count
// per product (0–20). Zero is a valid seed and a valid review count.
type SeedOptions struct {
	Size              string
	Seed              uint32
	ReviewsPerProduct int
}

func (o SeedOptions) dimensions() (categories, products int, err error) {
	if o.ReviewsPerProduct < 0 || o.ReviewsPerProduct > 20 {
		return 0, 0, errors.New("invalid REVIEWS_PER_PRODUCT")
	}
	switch o.Size {
	case "small":
		return 10, 1000, nil
	case "large":
		return 100, 100000, nil
	default:
		return 0, 0, errors.New("invalid DATASET_SIZE")
	}
}

// Seed loads both tenants in a single transaction on a dedicated connection.
// Repeating the same seed verifies the stored rows without rewriting them.
func Seed(ctx context.Context, cfg Config, opts SeedOptions) (digest string, err error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if cfg.pool == nil {
		return "", errors.New("invalid DATABASE_URL")
	}
	if _, _, err := opts.dimensions(); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, cfg.pool.ConnConfig.Copy())
	if err != nil {
		return "", migrationError(ctx, "connect for seed", err)
	}
	defer func() {
		closeCtx, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		if conn.Close(closeCtx) != nil {
			err = errors.Join(err, errors.New("close seed connection failed"))
		}
	}()

	tx, err := conn.Begin(ctx)
	if err != nil {
		return "", migrationError(ctx, "begin seed", err)
	}
	defer func() { err = errors.Join(err, Rollback(tx)) }()

	// Exclude competing writers before inspecting either the manifest or data.
	if _, err := tx.Exec(ctx, `
		LOCK TABLE catalog.categories, catalog.products, catalog.reviews IN SHARE ROW EXCLUSIVE MODE;
		CREATE TABLE IF NOT EXISTS catalog.fixture_manifest (
			singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
			size text NOT NULL, seed bigint NOT NULL, reviews_per_product integer NOT NULL,
			as_of timestamptz NOT NULL, checksum text NOT NULL
		)`); err != nil {
		return "", migrationError(ctx, "prepare fixture", err)
	}
	anchor := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var matches bool
	var recorded string
	err = tx.QueryRow(ctx, `SELECT size=$1 AND seed=$2 AND reviews_per_product=$3 AND as_of=$4, checksum
		FROM catalog.fixture_manifest FOR UPDATE`,
		opts.Size, int64(opts.Seed), opts.ReviewsPerProduct, anchor).Scan(&matches, &recorded)
	fresh := errors.Is(err, pgx.ErrNoRows)
	switch {
	case fresh:
		if err := loadFixture(ctx, tx, opts, anchor); err != nil {
			return "", err
		}
	case err != nil:
		return "", migrationError(ctx, "read fixture manifest", err)
	case !matches:
		return "", errors.New("fixture settings conflict with existing manifest")
	}

	digest, err = FixtureDigest(ctx, tx)
	if err != nil {
		return "", err
	}
	if fresh {
		if _, err := tx.Exec(ctx, `INSERT INTO catalog.fixture_manifest
			(size,seed,reviews_per_product,as_of,checksum) VALUES ($1,$2,$3,$4,$5)`,
			opts.Size, int64(opts.Seed), opts.ReviewsPerProduct, anchor, digest); err != nil {
			return "", migrationError(ctx, "record fixture manifest", err)
		}
	} else if recorded != digest {
		return "", errors.New("catalogue checksum differs from fixture manifest")
	}
	if err := tx.Commit(ctx); err != nil {
		return "", migrationError(ctx, "commit seed", err)
	}
	return digest, nil
}

func loadFixture(ctx context.Context, tx pgx.Tx, opts SeedOptions, anchor time.Time) error {
	var populated bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM catalog.categories)
		OR EXISTS (SELECT FROM catalog.products) OR EXISTS (SELECT FROM catalog.reviews)`).Scan(&populated); err != nil {
		return migrationError(ctx, "check existing catalogue", err)
	}
	if populated {
		return errors.New("refusing to seed existing data without a manifest")
	}
	err := generateFixture(ctx, opts, anchor, func(table string, columns []string, rows [][]any) error {
		n, err := tx.CopyFrom(ctx, pgx.Identifier{"catalog", table}, columns, pgx.CopyFromRows(rows))
		if err != nil {
			return migrationError(ctx, "copy "+table, err)
		}
		if n != int64(len(rows)) {
			return errors.New("incomplete fixture batch")
		}
		return nil
	})
	if err != nil {
		return err
	}
	// RESTART is transactional. Both tenants share the same identity sequence.
	var next int64
	if err := tx.QueryRow(ctx, "SELECT max(id)+1 FROM catalog.products").Scan(&next); err != nil {
		return migrationError(ctx, "read product identity", err)
	}
	if _, err := tx.Exec(ctx, "ALTER TABLE catalog.products ALTER COLUMN id RESTART WITH "+strconv.FormatInt(next, 10)); err != nil {
		return migrationError(ctx, "align product identity", err)
	}
	if _, err := tx.Exec(ctx, "ANALYZE catalog.categories, catalog.products, catalog.reviews"); err != nil {
		return migrationError(ctx, "analyze fixture", err)
	}
	return nil
}

// PCG uses the fixture seed and tenant ID as its two state words. Generate
// prices first, then ratings and review ages in ascending ID order per tenant.
func generateFixture(ctx context.Context, opts SeedOptions, anchor time.Time, emit func(string, []string, [][]any) error) error {
	categories, products, err := opts.dimensions()
	if err != nil {
		return err
	}
	batch := make([][]any, 0, seedBatchSize)
	copyRows := func(table string, columns []string, count int, row func(int) []any) error {
		for id := 1; id <= count; id++ {
			batch = append(batch, row(id))
			if len(batch) == cap(batch) || id == count {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := emit(table, columns, batch); err != nil {
					return err
				}
				batch = batch[:0]
			}
		}
		return nil
	}
	streams := [2]*rand.Rand{}
	for i := range streams {
		tenant := i + 1
		streams[i] = rand.New(rand.NewPCG(uint64(opts.Seed), uint64(tenant)))
		if err := copyRows("categories", []string{"tenant_id", "id", "slug", "name"}, categories, func(id int) []any {
			suffix := strconv.Itoa(id)
			return []any{tenant, id, "category-" + suffix, "Category " + suffix}
		}); err != nil {
			return err
		}
	}
	created := anchor.AddDate(0, 0, -30)
	for i, rng := range streams {
		tenant := i + 1
		columns := []string{"tenant_id", "id", "category_id", "sku", "name", "description", "price_cents", "currency", "created_at", "updated_at"}
		if err := copyRows("products", columns, products, func(id int) []any {
			suffix := strconv.Itoa(id)
			return []any{tenant, id, (id-1)%categories + 1, "SKU-" + suffix, "Product " + suffix,
				"Catalogue " + strconv.Itoa(tenant) + " item " + suffix, 100 + rng.IntN(99901), "USD", created, created}
		}); err != nil {
			return err
		}
	}
	for i, rng := range streams {
		tenant := i + 1
		columns := []string{"tenant_id", "id", "product_id", "rating", "body", "created_at"}
		if err := copyRows("reviews", columns, products*opts.ReviewsPerProduct, func(id int) []any {
			product := (id-1)/opts.ReviewsPerProduct + 1
			rating := 1 + rng.IntN(5)
			age := time.Duration(1+rng.IntN(14*24*60*60)) * time.Second
			return []any{tenant, id, product, rating, "Review " + strconv.Itoa(id), anchor.Add(-age)}
		}); err != nil {
			return err
		}
	}
	return nil
}

// FixtureDigest hashes the stored catalogue in primary key order, including
// nullable fields. The caller must hold a consistent snapshot or writer lock.
// Each table name and each PostgreSQL JSON row occupies one line, in UTC.
func FixtureDigest(ctx context.Context, tx pgx.Tx) (string, error) {
	if _, err := tx.Exec(ctx, "SET LOCAL TIME ZONE 'UTC'"); err != nil {
		return "", migrationError(ctx, "set fixture time zone", err)
	}
	h := sha256.New()
	for _, table := range []string{"categories", "products", "reviews"} {
		fmt.Fprintln(h, table)
		var tenant, id int64
		for {
			rows, err := tx.Query(ctx, `SELECT tenant_id, id, row_to_json(t)::text FROM catalog.`+table+` t
				WHERE (tenant_id,id) > ($1,$2) ORDER BY tenant_id,id LIMIT $3`, tenant, id, seedBatchSize)
			if err != nil {
				return "", migrationError(ctx, "read fixture rows", err)
			}
			var line []byte
			tag, err := pgx.ForEachRow(rows, []any{&tenant, &id, &line}, func() error {
				h.Write(line)
				h.Write([]byte{'\n'})
				return nil
			})
			if err != nil {
				return "", migrationError(ctx, "hash fixture rows", err)
			}
			if tag.RowsAffected() < seedBatchSize {
				break
			}
		}
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}
