// Command api serves the local catalogue, private health checks and metrics.
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/Indrasuthar07/herdless/internal/demo"
)

func main() {
	if err := run(); err != nil {
		logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
		logger.Error("API failed", "component", "api", "stage", "run", "code", "api_failed", "mode", "direct")
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	settings := make(map[string]string)
	for _, name := range []string{
		"HTTP_ADDR", "ADMIN_ADDR", "HERDLESS_CONTAINER", "DATABASE_URL", "DB_MAX_CONNS", "REFRESH_LIMIT",
		"DB_ACQUIRE_TIMEOUT", "DB_PING_TIMEOUT", "DB_STATEMENT_TIMEOUT", "DB_LOCK_TIMEOUT",
	} {
		if value, ok := os.LookupEnv(name); ok {
			settings[name] = value
		}
	}
	cfg, err := demo.ReadConfig(settings)
	if err != nil {
		return err
	}
	return demo.Run(ctx, cfg, os.DirFS("migrations"))
}
