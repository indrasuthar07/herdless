// Command migrate applies the repository's ordered catalogue migrations.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/Indrasuthar07/herdless/internal/demo"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := demo.ReadConfig(map[string]string{"DATABASE_URL": os.Getenv("DATABASE_URL")})
	if err != nil {
		return err
	}
	return demo.Migrate(ctx, cfg, os.DirFS("migrations"))
}
