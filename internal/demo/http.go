package demo

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Handler serves read-only catalogue routes and lifecycle checks for one demo.
type Handler struct {
	mux        http.ServeMux
	metrics    *Metrics
	read       func(context.Context, int64, int64) (Product, error)
	list       func(context.Context, int64, ProductQuery) (ProductPage, error)
	categories func(context.Context, int64) ([]Category, error)
	reviews    func(context.Context, int64, int64, *ReviewCursor, int) (ReviewPage, error)
	trending   func(context.Context, int64, int) (TrendingResult, error)
	slots      chan struct{}
	ready      atomic.Bool
	draining   atomic.Bool
}

// NewHandler accepts a product reader such as catalog.Product. The owner must
// call SetReady after checking the required dependencies and schema.
func NewHandler(read func(context.Context, int64, int64) (Product, error)) *Handler {
	h := &Handler{read: read, metrics: NewMetrics(), slots: make(chan struct{}, maxActiveDetails)}
	h.mux.HandleFunc("GET /v1/products/{id}", h.Detail)
	h.mux.HandleFunc("GET /v1/products", h.products)
	h.mux.HandleFunc("GET /v1/categories", h.taxonomy)
	h.mux.HandleFunc("GET /v1/products/{id}/reviews", h.reviewPage)
	h.mux.HandleFunc("GET /v1/trending", h.trendingPage)
	h.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "live"})
	})
	h.mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if h.available(w) {
			writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
		}
	})

	// Override ServeMux's plain-text errors for known paths and unknown routes.
	for _, route := range []string{
		"/v1/products/{id}", "/v1/products", "/v1/categories", "/v1/products/{id}/reviews",
		"/v1/trending", "/healthz", "/readyz",
	} {
		h.mux.HandleFunc(route, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Allow", "GET, HEAD")
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "Method not allowed", false)
		})
	}
	h.mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "Route not found", false)
	})
	return h
}

// SetReady publishes dependency readiness. Probes only read this cached state.
func (h *Handler) SetReady(ready bool) {
	h.ready.Store(ready)
}

// BeginDrain permanently stops new reads and marks the handler unready.
// Already admitted requests retain their original contexts.
func (h *Handler) BeginDrain() {
	h.draining.Store(true)
}

// Each listener exposes only its own routes. A request lives independently
// of the service signal so admitted work can finish during shutdown.
func (h *Handler) routes(private bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		internal := r.URL.Path == "/healthz" || r.URL.Path == "/readyz" || r.URL.Path == "/metrics"
		if internal != private {
			writeError(w, http.StatusNotFound, "not_found", "Route not found", false)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()
		if private {
			h.dispatch(w, r.WithContext(ctx), true)
			return
		}
		h.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (h *Handler) available(w http.ResponseWriter) bool {
	switch {
	case h.draining.Load():
		writeError(w, http.StatusServiceUnavailable, "draining", "Service draining", true)
	case !h.ready.Load() || h.read == nil:
		writeError(w, http.StatusServiceUnavailable, "unavailable", "Service unavailable", true)
	default:
		return true
	}
	return false
}

// All business responses go through writeJSON, which sends an explicit status.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

// ServeHTTP records one observation per business response, including rejections.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
		h.dispatch(w, r, false)
		return
	}
	start := time.Now()
	response := &statusWriter{ResponseWriter: w, status: http.StatusOK}
	h.dispatch(response, r, false)
	h.metrics.observeHTTP(r.Pattern, response.status, time.Since(start))
}

func (h *Handler) dispatch(w http.ResponseWriter, r *http.Request, private bool) {
	w.Header().Set("Cache-Control", "no-store")
	// Reject paths that ServeMux would redirect or unescape into another ID.
	if r.URL.RawPath != "" || path.Clean(r.URL.Path) != r.URL.Path {
		writeError(w, http.StatusBadRequest, "invalid_path", "Invalid path", false)
		return
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		if r.ContentLength > maxBodyBytes {
			writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "Request body too large", false)
			return
		}
		acceptsQuery := r.URL.Path == "/v1/products" || r.URL.Path == "/v1/trending" ||
			(strings.HasPrefix(r.URL.Path, "/v1/products/") && strings.HasSuffix(r.URL.Path, "/reviews"))
		if (r.URL.RawQuery != "" && !acceptsQuery) || r.ContentLength != 0 {
			writeError(w, http.StatusBadRequest, "invalid_request", "Unexpected query or body", false)
			return
		}
	}
	if private && r.URL.Path == "/metrics" {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "Method not allowed", false)
			return
		}
		h.metrics.scrape(w, r)
		return
	}
	h.mux.ServeHTTP(w, r)
}

// Detail serves a visible product and its review summary for the fixed tenant.
func (h *Handler) Detail(w http.ResponseWriter, r *http.Request) {
	id, ok := positiveID(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_id", "Invalid product ID", false)
		return
	}
	h.serveRead(w, r, func(ctx context.Context) (any, error) {
		p, err := h.read(ctx, syntheticTenantID, id)
		if err != nil {
			return nil, err
		}
		w.Header().Set("ETag", `"`+strconv.FormatInt(p.Revision, 10)+`"`)
		return detailResponse{
			ID: p.ID, Name: p.Name, PriceCents: p.PriceCents, Currency: p.Currency,
			Revision: p.Revision, ReviewCount: p.ReviewCount, MeanRating: p.MeanRating,
		}, nil
	})
}

func positiveID(raw string) (int64, bool) {
	id, err := strconv.ParseInt(raw, 10, 64)
	return id, err == nil && id > 0 && strconv.FormatInt(id, 10) == raw
}

func parseProductQuery(raw string) (ProductQuery, bool) {
	values, limit, ok := pageParams(raw, maxPageSize)
	if !ok {
		return ProductQuery{}, false
	}
	q := ProductQuery{Limit: limit}
	for key, entries := range values {
		value, ok := positiveID(entries[0])
		if !ok {
			return ProductQuery{}, false
		}
		switch key {
		case "categoryId":
			q.CategoryID = value
		case "after":
			q.After = value
		default:
			return ProductQuery{}, false
		}
	}
	return q, q.valid()
}

func (h *Handler) products(w http.ResponseWriter, r *http.Request) {
	q, ok := parseProductQuery(r.URL.RawQuery)
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_query", "Invalid product query", false)
		return
	}
	h.serveRead(w, r, func(ctx context.Context) (any, error) {
		if h.list == nil {
			return nil, errors.New("product list unavailable")
		}
		return h.list(ctx, syntheticTenantID, q)
	})
}

func (h *Handler) taxonomy(w http.ResponseWriter, r *http.Request) {
	h.serveRead(w, r, func(ctx context.Context) (any, error) {
		if h.categories == nil {
			return nil, errors.New("categories unavailable")
		}
		items, err := h.categories(ctx, syntheticTenantID)
		return map[string][]Category{"items": items}, err
	})
}

// pageParams removes the optional limit. Each route validates its remaining fields.
func pageParams(raw string, maxLimit int) (url.Values, int, bool) {
	values, err := url.ParseQuery(raw)
	if err != nil {
		return nil, 0, false
	}
	for _, entries := range values {
		if len(entries) != 1 {
			return nil, 0, false
		}
	}
	limit := min(defaultPageSize, maxLimit)
	if values.Has("limit") {
		n, ok := positiveID(values.Get("limit"))
		if !ok || n > int64(maxLimit) {
			return nil, 0, false
		}
		limit = int(n)
		values.Del("limit")
	}
	return values, limit, true
}

func parseReviewQuery(raw string) (*ReviewCursor, int, bool) {
	values, limit, ok := pageParams(raw, maxPageSize)
	if !ok || len(values) == 0 {
		return nil, limit, ok
	}
	if len(values) != 2 {
		return nil, 0, false
	}
	stamp := values.Get("afterCreatedAt")
	at, err := time.Parse(time.RFC3339Nano, stamp)
	id, validID := positiveID(values.Get("afterId"))
	cursor := ReviewCursor{CreatedAt: at, ID: id}
	if err != nil || !validID || !cursor.valid() || at.UTC().Format(time.RFC3339Nano) != stamp {
		return nil, 0, false
	}
	return &cursor, limit, true
}

func (h *Handler) reviewPage(w http.ResponseWriter, r *http.Request) {
	id, ok := positiveID(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_id", "Invalid product ID", false)
		return
	}
	after, limit, ok := parseReviewQuery(r.URL.RawQuery)
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_query", "Invalid review query", false)
		return
	}
	h.serveRead(w, r, func(ctx context.Context) (any, error) {
		if h.reviews == nil {
			return nil, errors.New("reviews unavailable")
		}
		return h.reviews(ctx, syntheticTenantID, id, after, limit)
	})
}

func (h *Handler) trendingPage(w http.ResponseWriter, r *http.Request) {
	values, limit, ok := pageParams(r.URL.RawQuery, maxTrending)
	if !ok || len(values) != 0 {
		writeError(w, http.StatusBadRequest, "invalid_query", "Invalid trending query", false)
		return
	}
	h.serveRead(w, r, func(ctx context.Context) (any, error) {
		if h.trending == nil {
			return nil, errors.New("trending unavailable")
		}
		return h.trending(ctx, syntheticTenantID, limit)
	})
}

// All business reads share one admission limit, including response encoding.
func (h *Handler) serveRead(w http.ResponseWriter, r *http.Request, read func(context.Context) (any, error)) {
	select {
	case h.slots <- struct{}{}:
		defer func() { <-h.slots }()
	default:
		writeError(w, http.StatusServiceUnavailable, "capacity", "Service busy", true)
		return
	}
	if !h.available(w) {
		return
	}

	ctx := r.Context()
	var result any
	err := ctx.Err()
	if err == nil {
		result, err = read(ctx)
	}
	switch {
	case errors.Is(err, context.Canceled):
		writeError(w, http.StatusRequestTimeout, "canceled", "Request canceled", false)
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, "timeout", "Read timed out", true)
	case errors.Is(err, ErrProductNotFound):
		writeError(w, http.StatusNotFound, "not_found", "Product not found", false)
	case err != nil:
		writeError(w, http.StatusServiceUnavailable, "unavailable", "Service unavailable", true)
	default:
		writeJSON(w, http.StatusOK, result)
	}
}

type detailResponse struct {
	ID          int64    `json:"id,string"`
	Name        string   `json:"name"`
	PriceCents  int64    `json:"priceCents"`
	Currency    string   `json:"currency"`
	Revision    int64    `json:"revision,string"`
	ReviewCount int64    `json:"reviewCount"`
	MeanRating  *float64 `json:"meanRating"`
}

func writeError(w http.ResponseWriter, status int, code, message string, retryable bool) {
	if status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	writeJSON(w, status, map[string]any{"error": map[string]any{
		"code": code, "message": message, "retryable": retryable,
	}})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	data, err := json.Marshal(value)
	if err != nil {
		w.Header().Del("ETag")
		status = http.StatusInternalServerError
		data = []byte(`{"error":{"code":"internal","message":"Internal error","retryable":false}}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// Once the status is sent, a failed write cannot be retried.
	_, _ = w.Write(data)
}
