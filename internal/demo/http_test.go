package demo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func request(t *testing.T, h http.Handler, method, target string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, target, nil))
	if w.Header().Get("Content-Type") != "application/json" || !json.Valid(w.Body.Bytes()) {
		t.Fatal("expected a JSON response")
	}
	return w
}

func checkHTTPError(t *testing.T, w *httptest.ResponseRecorder, status int, code string, retryable bool) {
	t.Helper()
	var body struct {
		Error struct {
			Code      string
			Message   string
			Retryable *bool
		}
	}
	dec := json.NewDecoder(w.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil || w.Code != status || body.Error.Code != code ||
		body.Error.Message == "" || strings.Contains(body.Error.Message, "canary") ||
		body.Error.Retryable == nil || *body.Error.Retryable != retryable || w.Header().Get("ETag") != "" {
		t.Fatalf("expected safe JSON error %d %s, got %d %s", status, code, w.Code, body.Error.Code)
	}
}

func TestHTTPDetail(t *testing.T) {
	calls := 0
	h := NewHandler(func(ctx context.Context, tenant, id int64) (Product, error) {
		calls++
		if ctx.Err() != nil || tenant != 1 || id != math.MaxInt64 {
			t.Fatal("incorrect tenant, product ID or context")
		}
		return Product{ID: id, Name: "Mug", PriceCents: 2400, Currency: "USD",
			Revision: 9007199254740993, Description: "canary", SKU: "canary"}, nil
	})
	h.SetReady(true)
	r := httptest.NewRequest("GET", "/v1/products/9223372036854775807", nil)
	r.Header.Set("X-Tenant-ID", "2")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	const want = `{"id":"9223372036854775807","name":"Mug","priceCents":2400,"currency":"USD","revision":"9007199254740993","reviewCount":0,"meanRating":null}`
	if calls != 1 || w.Code != 200 || w.Header().Get("ETag") != `"9007199254740993"` ||
		w.Header().Get("Content-Type") != "application/json" || w.Body.String() != want {
		t.Fatal("expected a public product, exact string ID and revision, null rating and quoted ETag")
	}
}

func TestHTTPInvalidRequests(t *testing.T) {
	h := NewHandler(func(context.Context, int64, int64) (Product, error) {
		t.Fatal("rejected request invoked the repository")
		return Product{}, nil
	})
	h.SetReady(true)
	for _, id := range []string{"0", "-1", "+1", "01", "1.0", "1e2", "canary", "9223372036854775808"} {
		w := request(t, h, "GET", "/v1/products/"+id)
		checkHTTPError(t, w, 400, "invalid_id", false)
	}
	for _, target := range []string{"/v1/products/", "/v1/products/%31", "/v1/products/../101", "/v1//products/101"} {
		checkHTTPError(t, request(t, h, "GET", target), 400, "invalid_path", false)
	}
	for _, target := range []string{"/v1/products/1?tenant=2", "/v1/products/1?id=2&id=3", "/readyz?probe=1"} {
		checkHTTPError(t, request(t, h, "GET", target), 400, "invalid_request", false)
	}
	for _, method := range []string{"POST", "PUT", "PATCH", "DELETE"} {
		w := request(t, h, method, "/v1/products/1")
		checkHTTPError(t, w, 405, "method_not_allowed", false)
		if w.Header().Get("Allow") != "GET, HEAD" {
			t.Fatal("missing read-only Allow header")
		}
	}
	checkHTTPError(t, request(t, h, "GET", "/unknown"), 404, "not_found", false)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/v1/products/1", strings.NewReader(strings.Repeat("x", 16385))))
	checkHTTPError(t, w, 413, "body_too_large", false)
}

func TestHTTPReadErrors(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
		retry  bool
	}{
		{ErrProductNotFound, 404, "not_found", false},
		{context.DeadlineExceeded, 504, "timeout", true},
		{context.Canceled, 408, "canceled", false},
		{errors.New("pool unavailable"), 503, "unavailable", true},
	} {
		h := NewHandler(func(context.Context, int64, int64) (Product, error) {
			return Product{}, fmt.Errorf("canary: %w", tc.err)
		})
		h.SetReady(true)
		checkHTTPError(t, request(t, h, "GET", "/v1/products/101"), tc.status, tc.code, tc.retry)
	}
	h := NewHandler(func(context.Context, int64, int64) (Product, error) {
		return Product{MeanRating: new(math.NaN())}, nil
	})
	h.SetReady(true)
	checkHTTPError(t, request(t, h, "GET", "/v1/products/101"), 500, "internal", false)
}

func TestHTTPLifecycle(t *testing.T) {
	h := NewHandler(func(context.Context, int64, int64) (Product, error) {
		t.Fatal("lifecycle checks and unready reads must not query the database")
		return Product{}, nil
	})
	checkStatus := func(path, status string) {
		t.Helper()
		w := request(t, h, "GET", path)
		if w.Code != 200 || w.Body.String() != `{"status":"`+status+`"}` {
			t.Fatalf("expected %s", status)
		}
	}
	checkHTTPError(t, request(t, h, "GET", "/readyz"), 503, "unavailable", true)
	h.SetReady(true)
	checkStatus("/readyz", "ready")
	h.SetReady(false)
	checkStatus("/healthz", "live")
	checkHTTPError(t, request(t, h, "GET", "/readyz"), 503, "unavailable", true)
	checkHTTPError(t, request(t, h, "GET", "/v1/products/101"), 503, "unavailable", true)
	h.SetReady(true)
	h.BeginDrain()
	h.SetReady(true) // A late dependency check cannot undo shutdown.
	checkStatus("/healthz", "live")
	checkHTTPError(t, request(t, h, "GET", "/readyz"), 503, "draining", true)
	checkHTTPError(t, request(t, h, "GET", "/v1/products/101"), 503, "draining", true)
}

func TestHTTPAdmissionAndCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	h := NewHandler(func(ctx context.Context, _, id int64) (Product, error) {
		if id == 101 {
			close(started)
			<-ctx.Done()
			return Product{}, ctx.Err()
		}
		return Product{ID: id, Revision: 1, ReviewCount: 5, MeanRating: new(2.8)}, nil
	})
	h.slots = make(chan struct{}, 1)
	h.SetReady(true)
	read, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(read, "GET", "/v1/products/101", nil))
		done <- w
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("reader did not start")
	}

	w := request(t, h, "GET", "/v1/products/102")
	checkHTTPError(t, w, 503, "capacity", true)
	for _, path := range []string{"/v1/products", "/v1/categories", "/v1/products/101/reviews", "/v1/trending"} {
		checkHTTPError(t, request(t, h, "GET", path), 503, "capacity", true)
	}
	if w.Header().Get("Retry-After") == "" || request(t, h, "GET", "/healthz").Code != 200 {
		t.Fatal("missing retry hint or liveness blocked behind detail")
	}
	checkHTTPError(t, request(t, h, "GET", "/v1/products/0"), 400, "invalid_id", false)
	stop()
	select {
	case w = <-done:
		checkHTTPError(t, w, 408, "canceled", false)
	case <-ctx.Done():
		t.Fatal("read did not stop after cancellation")
	}
	w = request(t, h, "GET", "/v1/products/102")
	var got detailResponse
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil ||
		got.ReviewCount != 5 || got.MeanRating == nil || *got.MeanRating != 2.8 {
		t.Fatal("expected a successful read after the canceled request released its slot")
	}
}

func TestHTTPProductPages(t *testing.T) {
	h := NewHandler(func(context.Context, int64, int64) (Product, error) {
		t.Fatal("collection routed to detail")
		return Product{}, nil
	})
	h.SetReady(true)
	const id = int64(9007199254740993)
	calls := 0
	h.list = func(_ context.Context, tenant int64, q ProductQuery) (ProductPage, error) {
		calls++
		if tenant != 1 {
			t.Fatal("wrong tenant")
		}
		switch q {
		case ProductQuery{Limit: 20}:
			return ProductPage{Items: []ProductSummary{}}, nil
		case ProductQuery{CategoryID: 3, After: 13, Limit: 1}:
			item := ProductSummary{ID: id, CategoryID: 3, Name: "Mug", PriceCents: 2400, Currency: "USD", Revision: 2}
			return ProductPage{Items: []ProductSummary{item}, Next: new(id)}, nil
		case ProductQuery{CategoryID: 100, After: math.MaxInt64, Limit: 50}:
			return ProductPage{}, errors.New("canary")
		default:
			t.Fatal("unexpected page arguments")
			return ProductPage{}, nil
		}
	}
	h.categories = func(_ context.Context, tenant int64) ([]Category, error) {
		calls++
		if tenant != 1 {
			t.Fatal("wrong taxonomy tenant")
		}
		return []Category{{ID: 3, Slug: "mugs", Name: "Mugs"}}, nil
	}
	for _, tc := range []struct{ path, body string }{
		{"/v1/products", `{"items":[],"next":null}`},
		{"/v1/products?categoryId=3&after=13&limit=1", `{"items":[{"id":"9007199254740993","categoryId":"3","name":"Mug","priceCents":2400,"currency":"USD","revision":"2"}],"next":"9007199254740993"}`},
		{"/v1/categories", `{"items":[{"id":"3","slug":"mugs","name":"Mugs"}]}`},
	} {
		w := request(t, h, "GET", tc.path)
		if w.Code != 200 || w.Body.String() != tc.body || w.Header().Get("ETag") != "" {
			t.Fatal("unexpected collection response")
		}
	}
	checkHTTPError(t, request(t, h, "GET", "/v1/products?categoryId=100&after=9223372036854775807&limit=50"), 503, "unavailable", true)
	h.BeginDrain()
	for _, path := range []string{"/v1/products", "/v1/categories", "/v1/products/101/reviews", "/v1/trending"} {
		checkHTTPError(t, request(t, h, "GET", path), 503, "draining", true)
	}
	if calls != 4 || len(h.slots) != 0 {
		t.Fatal("unexpected calls or leaked HTTP slot")
	}
}

func TestHTTPProductQueryValidation(t *testing.T) {
	h := NewHandler(func(context.Context, int64, int64) (Product, error) {
		t.Fatal("unexpected detail read")
		return Product{}, nil
	})
	h.SetReady(true)
	h.list = func(context.Context, int64, ProductQuery) (ProductPage, error) {
		t.Fatal("invalid query reached the repository")
		return ProductPage{}, nil
	}
	for _, query := range []string{
		"after=", "after=0", "after=-1", "after=01", "after=1.2", "after=%2B1", "after=9223372036854775808",
		"categoryId=0", "categoryId=101", "categoryId=-1", "limit=0", "limit=51", "limit=01",
		"limit=1&limit=2", "after=1&%61fter=2", "categoryId=1&categoryId=1", "tenant=2", "after=%zz", "after=1;limit=2",
	} {
		checkHTTPError(t, request(t, h, "GET", "/v1/products?"+query), 400, "invalid_query", false)
	}
	checkHTTPError(t, request(t, h, "GET", "/v1/categories?limit=1"), 400, "invalid_request", false)
	for _, path := range []string{"/v1/products", "/v1/categories", "/v1/products/101/reviews", "/v1/trending"} {
		checkHTTPError(t, request(t, h, "POST", path), 405, "method_not_allowed", false)
	}
}

func TestHTTPReviewRoutes(t *testing.T) {
	h := NewHandler(func(context.Context, int64, int64) (Product, error) {
		t.Fatal("review request reached detail")
		return Product{}, nil
	})
	h.SetReady(true)
	const stamp = "2025-01-01T00:00:00.123456Z"
	at := time.Date(2025, 1, 1, 0, 0, 0, 123456000, time.UTC)
	cursor := ReviewCursor{CreatedAt: at, ID: 9007199254740993}
	h.reviews = func(_ context.Context, tenant, product int64, after *ReviewCursor, limit int) (ReviewPage, error) {
		if tenant != 1 {
			t.Fatal("wrong tenant")
		}
		switch {
		case product == 102:
			return ReviewPage{}, ErrProductNotFound
		case product == 101 && after == nil && limit == 1:
			item := Review{ID: cursor.ID, Rating: 5, Body: "Nice", CreatedAt: at}
			return ReviewPage{Items: []Review{item}, Next: &cursor}, nil
		case product == 101 && after != nil && *after == cursor && limit == 20:
			return ReviewPage{Items: []Review{}}, nil
		default:
			t.Fatal("unexpected review arguments")
			return ReviewPage{}, nil
		}
	}
	h.trending = func(_ context.Context, tenant int64, limit int) (TrendingResult, error) {
		if tenant != 1 {
			t.Fatal("wrong ranking tenant")
		}
		if limit == 1 {
			return TrendingResult{}, context.DeadlineExceeded
		}
		if limit != 20 {
			t.Fatal("wrong default ranking limit")
		}
		return TrendingResult{AsOf: at, Items: []TrendingProduct{{ProductID: cursor.ID, ReviewCount: 3}}}, nil
	}
	for _, tc := range []struct{ path, body string }{
		{"/v1/products/101/reviews?limit=1", `{"items":[{"id":"9007199254740993","rating":5,"body":"Nice","createdAt":"2025-01-01T00:00:00.123456Z"}],"next":{"createdAt":"2025-01-01T00:00:00.123456Z","id":"9007199254740993"}}`},
		{"/v1/products/101/reviews?afterCreatedAt=" + stamp + "&afterId=9007199254740993", `{"items":[],"next":null}`},
		{"/v1/trending", `{"asOf":"2025-01-01T00:00:00.123456Z","items":[{"productId":"9007199254740993","reviewCount":3}]}`},
	} {
		w := request(t, h, "GET", tc.path)
		if w.Code != 200 || w.Body.String() != tc.body {
			t.Fatalf("unexpected response from %s", tc.path)
		}
	}
	checkHTTPError(t, request(t, h, "GET", "/v1/products/102/reviews"), 404, "not_found", false)
	checkHTTPError(t, request(t, h, "GET", "/v1/trending?limit=1"), 504, "timeout", true)
}

func TestHTTPReviewValidation(t *testing.T) {
	h := NewHandler(func(context.Context, int64, int64) (Product, error) {
		t.Fatal("invalid request reached detail")
		return Product{}, nil
	})
	h.SetReady(true)
	checkHTTPError(t, request(t, h, "GET", "/v1/products/01/reviews"), 400, "invalid_id", false)
	const stamp = "afterCreatedAt=2025-01-01T00:00:00Z"
	for _, query := range []string{
		"limit=0", "limit=51", "limit=1&limit=2", "tenant=2", "afterId=1", stamp,
		stamp + "&afterId=01", stamp + "&afterId=1&afterId=2", stamp + "&afterId=1&other=2",
		"afterId=1&afterCreatedAt=bad", "afterId=1&afterCreatedAt=2025-01-01T00:00:00.0000001Z",
	} {
		checkHTTPError(t, request(t, h, "GET", "/v1/products/101/reviews?"+query), 400, "invalid_query", false)
	}
	for _, query := range []string{"limit=0", "limit=21", "limit=2&limit=1", "asOf=now", "tenant=2", "limit=%zz"} {
		checkHTTPError(t, request(t, h, "GET", "/v1/trending?"+query), 400, "invalid_query", false)
	}
}
