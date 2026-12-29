package demo

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrProductNotFound means the tenant has no visible product with this ID.
var ErrProductNotFound = errors.New("product not found")

// Product is a visible catalogue entry and its review summary in one snapshot.
type Product struct {
	ID          int64
	CategoryID  int64
	SKU         string
	Name        string
	Description string
	PriceCents  int64
	Currency    string
	Revision    int64
	ReviewCount int64
	MeanRating  *float64 // Nil when there are no reviews.
}

// Catalog reads tenant-scoped products through the shared demo pool.
type Catalog struct {
	pool         *Pool
	onQueryStart func()
}

// NewCatalog borrows pool. The optional pre-query hook is for test barriers
// only. The API leaves it nil. No experimental delay is enabled before P02.
func NewCatalog(pool *Pool, onQueryStart func()) *Catalog {
	if onQueryStart == nil {
		onQueryStart = func() {}
	}
	return &Catalog{pool: pool, onQueryStart: onQueryStart}
}

// Admission and acquisition share a deadline. Failed waits produce no SQL
// start. Only time spent inside the driver and scanning rows is query time.
func (c *Catalog) withQuery(ctx context.Context, operation string,
	acquire func(context.Context, func(*pgx.Conn) error) error, query func(*pgx.Conn) error) error {
	m := c.pool.metrics
	start := time.Now()
	acquired := false
	err := acquire(ctx, func(conn *pgx.Conn) error {
		acquired = true
		if m != nil {
			m.wait.Observe(time.Since(start).Seconds())
		}
		c.onQueryStart()
		if err := ctx.Err(); err != nil {
			return err
		}
		if m != nil {
			defer m.ObserveQuery(operation)()
		}
		return query(conn)
	})
	if !acquired && m != nil {
		m.wait.Observe(time.Since(start).Seconds())
	}
	return err
}

const productSQL = `
	SELECT p.id, p.category_id, p.sku, p.name, p.description,
	       p.price_cents, p.currency, p.revision, s.review_count, s.mean_rating
	FROM catalog.products AS p
	LEFT JOIN LATERAL (
		SELECT count(*) AS review_count, round(avg(r.rating), 2)::float8 AS mean_rating
		FROM catalog.reviews AS r
		WHERE r.tenant_id = p.tenant_id AND r.product_id = p.id
	) AS s ON true
	WHERE p.tenant_id = $1 AND p.id = $2 AND p.deleted_at IS NULL`

// Product reads one active product, returning ErrProductNotFound only when
// the statement finds no visible row for the specified tenant.
func (c *Catalog) Product(ctx context.Context, tenantID, productID int64) (Product, error) {
	ctx, cancel := context.WithTimeout(ctx, maxSourceRead)
	defer cancel()

	var p Product
	err := c.withQuery(ctx, "detail", c.pool.WithSource, func(conn *pgx.Conn) error {
		err := conn.QueryRow(ctx, productSQL, tenantID, productID).Scan(
			&p.ID, &p.CategoryID, &p.SKU, &p.Name, &p.Description,
			&p.PriceCents, &p.Currency, &p.Revision, &p.ReviewCount, &p.MeanRating,
		)
		switch {
		case err == nil:
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case errors.Is(err, pgx.ErrNoRows):
			return ErrProductNotFound
		default:
			return errors.New("product query failed")
		}
	})
	if err != nil {
		return Product{}, err
	}
	return p, nil
}
