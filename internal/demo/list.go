package demo

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	defaultPageSize = 20
	maxPageSize     = 50
	maxCategories   = 100
)

// ProductQuery selects a page in ascending ID order. Zero CategoryID means
// all categories and zero After starts at the beginning. Limit must be 1–50.
type ProductQuery struct {
	CategoryID int64
	After      int64
	Limit      int
}

func (q ProductQuery) valid() bool {
	return q.CategoryID >= 0 && q.CategoryID <= maxCategories &&
		q.After >= 0 && q.Limit >= 1 && q.Limit <= maxPageSize
}

// ProductSummary contains the fields needed to browse a product.
type ProductSummary struct {
	ID         int64  `json:"id,string"`
	CategoryID int64  `json:"categoryId,string"`
	Name       string `json:"name"`
	PriceCents int64  `json:"priceCents"`
	Currency   string `json:"currency"`
	Revision   int64  `json:"revision,string"`
}

// ProductPage has a next ID only if the query saw another visible product.
type ProductPage struct {
	Items []ProductSummary `json:"items"`
	Next  *int64           `json:"next,string"`
}

// Category is one entry in a tenant's ordered taxonomy.
type Category struct {
	ID   int64  `json:"id,string"`
	Slug string `json:"slug"`
	Name string `json:"name"`
}

const productsSQL = `
	SELECT id, category_id, name, price_cents, currency, revision
	FROM catalog.products
	WHERE tenant_id = $1 AND id > $2 AND deleted_at IS NULL
	ORDER BY id LIMIT $3`

const productsByCategorySQL = `
	SELECT id, category_id, name, price_cents, currency, revision
	FROM catalog.products
	WHERE tenant_id = $1 AND category_id = $2 AND id > $3 AND deleted_at IS NULL
	ORDER BY id LIMIT $4`

const categoriesSQL = `
	SELECT id, slug, name FROM catalog.categories
	WHERE tenant_id = $1 ORDER BY id LIMIT $2`

// ListProducts reads one statement snapshot. Keep the category fixed when
// continuing. Changes ahead of the cursor can affect later pages, and rows
// inserted behind it are not revisited. The cursor row need not still exist.
func (c *Catalog) ListProducts(ctx context.Context, tenantID int64, q ProductQuery) (ProductPage, error) {
	if tenantID <= 0 || !q.valid() {
		return ProductPage{}, errors.New("invalid product query")
	}
	var items []ProductSummary
	var err error
	if q.CategoryID == 0 {
		items, err = readList[ProductSummary](ctx, c, "products", productsSQL, tenantID, q.After, q.Limit+1)
	} else {
		items, err = readList[ProductSummary](ctx, c, "products", productsByCategorySQL, tenantID, q.CategoryID, q.After, q.Limit+1)
	}
	if err != nil {
		return ProductPage{}, err
	}
	page := ProductPage{Items: items}
	if len(items) > q.Limit {
		page.Items = items[:q.Limit:q.Limit]
		page.Next = new(items[q.Limit-1].ID)
	}
	return page, nil
}

// Categories returns at most 100 categories in ascending ID order.
func (c *Catalog) Categories(ctx context.Context, tenantID int64) ([]Category, error) {
	if tenantID <= 0 {
		return nil, errors.New("invalid category query")
	}
	return readList[Category](ctx, c, "categories", categoriesSQL, tenantID, maxCategories)
}

// CollectRows scans and closes the bounded result before returning the
// connection. Keep driver diagnostics out of the caller-visible error.
func readList[T any](ctx context.Context, c *Catalog, operation, sql string, args ...any) ([]T, error) {
	ctx, cancel := context.WithTimeout(ctx, maxSourceRead)
	defer cancel()
	var items []T
	err := c.withQuery(ctx, operation, c.pool.WithAuxiliary, func(conn *pgx.Conn) error {
		rows, err := conn.Query(ctx, sql, args...)
		if err == nil {
			items, err = pgx.CollectRows(rows, pgx.RowToStructByPos[T])
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// A server statement or lock timeout can precede our context deadline.
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && (pgErr.Code == "57014" || pgErr.Code == "55P03") {
				return context.DeadlineExceeded
			}
			return errors.New("catalogue query failed")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return items, nil
}
