package demo

import (
	"context"
	"errors"
	"time"
)

const maxTrending = 20

// Review is one product review in the caller's tenant.
type Review struct {
	ID        int64     `json:"id,string"`
	Rating    int16     `json:"rating"`
	Body      string    `json:"body"`
	CreatedAt time.Time `json:"createdAt"`
}

// ReviewCursor identifies a position in descending (created_at, id) order.
type ReviewCursor struct {
	CreatedAt time.Time `json:"createdAt"`
	ID        int64     `json:"id,string"`
}

func (c ReviewCursor) valid() bool {
	return c.ID > 0 && !c.CreatedAt.IsZero() && c.CreatedAt.Nanosecond()%1000 == 0
}

// ReviewPage includes a continuation only when another visible review exists.
type ReviewPage struct {
	Items []Review      `json:"items"`
	Next  *ReviewCursor `json:"next"`
}

// A missing parent produces no rows. A visible parent with no remaining
// reviews produces a single null-extended row in the same statement snapshot.
const reviewsSQL = `
	SELECT r.id, r.rating, r.body, r.created_at
	FROM catalog.products AS p
	LEFT JOIN LATERAL (
		SELECT id, rating, body, created_at
		FROM catalog.reviews
		WHERE tenant_id = p.tenant_id AND product_id = p.id
		  AND (created_at, id) < (COALESCE($3::timestamptz, 'infinity'), $4)
		ORDER BY created_at DESC, id DESC
		LIMIT $5
	) AS r ON true
	WHERE p.tenant_id = $1 AND p.id = $2 AND p.deleted_at IS NULL
	ORDER BY r.created_at DESC, r.id DESC`

// Reviews reads one page for a visible product. Pass nil for the first page,
// then continue with the previous page's Next for the same tenant and product.
func (c *Catalog) Reviews(ctx context.Context, tenantID, productID int64, after *ReviewCursor, limit int) (ReviewPage, error) {
	if tenantID <= 0 || productID <= 0 || limit < 1 || limit > maxPageSize || (after != nil && !after.valid()) {
		return ReviewPage{}, errors.New("invalid review query")
	}
	var before *time.Time
	var id int64
	if after != nil {
		before, id = &after.CreatedAt, after.ID
	}
	type row struct {
		ID        *int64
		Rating    *int16
		Body      *string
		CreatedAt *time.Time
	}
	rows, err := readList[row](ctx, c, "reviews", reviewsSQL, tenantID, productID, before, id, limit+1)
	if err != nil {
		return ReviewPage{}, err
	}
	if len(rows) == 0 {
		return ReviewPage{}, ErrProductNotFound
	}
	page := ReviewPage{Items: make([]Review, 0, min(len(rows), limit))}
	for _, r := range rows {
		if r.ID == nil {
			break
		}
		if len(page.Items) == limit {
			last := page.Items[limit-1]
			page.Next = &ReviewCursor{CreatedAt: last.CreatedAt, ID: last.ID}
			break
		}
		page.Items = append(page.Items, Review{
			ID: *r.ID, Rating: *r.Rating, Body: *r.Body, CreatedAt: r.CreatedAt.UTC(),
		})
	}
	return page, nil
}

// TrendingProduct reports the number of reviews in the ranking window.
type TrendingProduct struct {
	ProductID   int64 `json:"productId,string"`
	ReviewCount int64 `json:"reviewCount"`
}

// TrendingResult retains the fixture anchor even when there are no reviews.
type TrendingResult struct {
	AsOf  time.Time         `json:"asOf"`
	Items []TrendingProduct `json:"items"`
}

const trendingSQL = `
	SELECT m.as_of, ranked.product_id, ranked.review_count
	FROM catalog.fixture_manifest AS m
	LEFT JOIN LATERAL (
		SELECT r.product_id, count(*) AS review_count
		FROM catalog.reviews AS r
		JOIN catalog.products AS p ON (p.tenant_id, p.id) = (r.tenant_id, r.product_id)
		WHERE r.tenant_id = $1 AND p.deleted_at IS NULL
		  AND r.created_at >= m.as_of - interval '168 hours'
		  AND r.created_at < m.as_of
		GROUP BY r.product_id
		ORDER BY review_count DESC, r.product_id
		LIMIT $2
	) AS ranked ON true
	WHERE m.singleton
	ORDER BY ranked.review_count DESC, ranked.product_id`

// Trending ranks active products with reviews in [asOf-7 days, asOf).
// The manifest supplies the anchor. Lower product IDs win count ties.
func (c *Catalog) Trending(ctx context.Context, tenantID int64, limit int) (TrendingResult, error) {
	if tenantID <= 0 || limit < 1 || limit > maxTrending {
		return TrendingResult{}, errors.New("invalid trending query")
	}
	type row struct {
		AsOf        time.Time
		ProductID   *int64
		ReviewCount *int64
	}
	rows, err := readList[row](ctx, c, "trending", trendingSQL, tenantID, limit)
	if err != nil {
		return TrendingResult{}, err
	}
	if len(rows) == 0 {
		return TrendingResult{}, errors.New("missing fixture manifest")
	}
	result := TrendingResult{AsOf: rows[0].AsOf.UTC(), Items: make([]TrendingProduct, 0, len(rows))}
	for _, r := range rows {
		if r.ProductID != nil {
			result.Items = append(result.Items, TrendingProduct{ProductID: *r.ProductID, ReviewCount: *r.ReviewCount})
		}
	}
	return result, nil
}
