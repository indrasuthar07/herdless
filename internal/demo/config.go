// Package demo owns the catalogue's PostgreSQL configuration and connections.
package demo

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	syntheticTenantID int64 = 1
	maxActiveDetails        = 256
	maxBodyBytes            = 16 << 10

	maxHTTPConnections  = 512
	maxAdminConnections = 16
	requestTimeout      = 2 * time.Second
	drainTimeout        = 15 * time.Second

	maxConnections = 12
	auxiliarySlots = 4
	maxSourceSlots = maxConnections - auxiliarySlots

	maxAcquire   = 75 * time.Millisecond
	maxPing      = time.Second
	maxStatement = 800 * time.Millisecond
	maxLock      = 150 * time.Millisecond
)

// Config holds validated settings for one shared pool. Construct it with ReadConfig.
type Config struct {
	httpAddr, adminAddr string
	pool                *pgxpool.Config
	sourceSlots         int
	acquireTimeout      time.Duration
}

// ReadConfig validates database settings and listeners without dialing.
// Only the explicit container profile binds the business port off loopback.
// Optional limits may lower the deployment ceilings.
func ReadConfig(settings map[string]string) (Config, error) {
	httpAddr, adminAddr := "127.0.0.1:8080", "127.0.0.1:9091"
	connections, sources := maxConnections, maxSourceSlots
	acquire, ping, statement, lock := maxAcquire, maxPing, maxStatement, maxLock
	for field, value := range settings {
		var err error
		switch field {
		case "DATABASE_URL":
			continue
		case "HERDLESS_CONTAINER":
			if value != "true" && value != "false" {
				return Config{}, errors.New("invalid HERDLESS_CONTAINER")
			}
		case "HTTP_ADDR", "ADMIN_ADDR":
			// Compose publishes port 8080 and the image probes loopback 9091.
			if settings["HERDLESS_CONTAINER"] == "true" {
				return Config{}, errors.New("container listener addresses are fixed")
			}
			addr, err := netip.ParseAddrPort(value)
			if err != nil || !addr.Addr().IsLoopback() || addr.Addr().Zone() != "" {
				return Config{}, fmt.Errorf("invalid %s", field)
			}
			if field == "HTTP_ADDR" {
				httpAddr = addr.String()
			} else {
				adminAddr = addr.String()
			}
		case "DB_MAX_CONNS":
			connections, err = strconv.Atoi(value)
		case "REFRESH_LIMIT":
			sources, err = strconv.Atoi(value)
		case "DB_ACQUIRE_TIMEOUT":
			acquire, err = time.ParseDuration(value)
		case "DB_PING_TIMEOUT":
			ping, err = time.ParseDuration(value)
		case "DB_STATEMENT_TIMEOUT":
			statement, err = time.ParseDuration(value)
		case "DB_LOCK_TIMEOUT":
			lock, err = time.ParseDuration(value)
		default:
			return Config{}, errors.New("unknown database setting")
		}
		if err != nil {
			return Config{}, fmt.Errorf("invalid %s", field)
		}
	}

	if settings["HERDLESS_CONTAINER"] == "true" {
		httpAddr = "0.0.0.0:8080"
	}
	switch {
	case connections <= auxiliarySlots || connections > maxConnections:
		return Config{}, errors.New("invalid DB_MAX_CONNS")
	case sources < 1 || sources > connections-auxiliarySlots:
		return Config{}, errors.New("invalid REFRESH_LIMIT")
	case acquire <= 0 || acquire > maxAcquire:
		return Config{}, errors.New("invalid DB_ACQUIRE_TIMEOUT")
	case ping <= 0 || ping > maxPing:
		return Config{}, errors.New("invalid DB_PING_TIMEOUT")
	case statement <= 0 || statement > maxStatement || statement%time.Millisecond != 0:
		return Config{}, errors.New("invalid DB_STATEMENT_TIMEOUT")
	case lock <= 0 || lock > maxLock || lock%time.Millisecond != 0:
		return Config{}, errors.New("invalid DB_LOCK_TIMEOUT")
	}

	dsn := settings["DATABASE_URL"]
	if !validDatabaseURL(dsn) {
		return Config{}, errors.New("invalid DATABASE_URL")
	}
	pool, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// Driver parse errors can contain the connection string.
		return Config{}, errors.New("invalid DATABASE_URL")
	}
	pool.MaxConns = int32(connections)
	pool.PingTimeout = ping
	pool.ConnConfig.ConnectTimeout = min(acquire, ping)
	pool.ConnConfig.RuntimeParams["statement_timeout"] = statement.String()
	pool.ConnConfig.RuntimeParams["lock_timeout"] = lock.String()
	return Config{
		httpAddr: httpAddr, adminAddr: adminAddr,
		pool: pool, sourceSlots: sources, acquireTimeout: acquire,
	}, nil
}

// Keep a single explicit target. Only TLS mode belongs in the URL so driver
// options cannot override the pool limits or session timeouts.
func validDatabaseURL(dsn string) bool {
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") ||
		u.Hostname() == "" || strings.Contains(u.Host, ",") || u.Fragment != "" {
		return false
	}
	db := strings.TrimPrefix(u.Path, "/")
	if strings.TrimSpace(db) == "" || strings.ContainsAny(db, "/\x00") {
		return false
	}
	params, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return false
	}
	return len(params) == 0 || (len(params) == 1 && len(params["sslmode"]) == 1 && params.Get("sslmode") != "")
}
