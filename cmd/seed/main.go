// Command seed loads a reproducible catalogue into a migrated demo database.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	"github.com/Indrasuthar07/herdless/internal/demo"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "seed:", err)
		os.Exit(1)
	}
}

func run() error {
	opts := demo.SeedOptions{Size: "small", Seed: 42, ReviewsPerProduct: 5}
	if size, ok := os.LookupEnv("DATASET_SIZE"); ok {
		opts.Size = size
	}
	if value, ok := os.LookupEnv("FIXTURE_SEED"); ok {
		seed, err := strconv.ParseUint(value, 10, 32)
		if err != nil {
			return errors.New("invalid FIXTURE_SEED")
		}
		opts.Seed = uint32(seed)
	}
	if value, ok := os.LookupEnv("REVIEWS_PER_PRODUCT"); ok {
		count, err := strconv.Atoi(value)
		if err != nil {
			return errors.New("invalid REVIEWS_PER_PRODUCT")
		}
		opts.ReviewsPerProduct = count
	}

	cfg, err := demo.ReadConfig(map[string]string{"DATABASE_URL": os.Getenv("DATABASE_URL")})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	digest, err := demo.Seed(ctx, cfg, opts)
	if err != nil {
		return err
	}
	fmt.Println("Catalogue SHA-256", digest)
	return nil
}
