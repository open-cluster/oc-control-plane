package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/open-cluster/oc-control-plane/internal/config"
	"github.com/open-cluster/oc-control-plane/internal/store/migration"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "migration: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	dsn, err := config.LoadDatabase(os.LookupEnv)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	applied, err := migration.Apply(ctx, dsn)
	if err != nil {
		return err
	}
	if len(applied) == 0 {
		fmt.Println("Database schema is current")
	}
	for _, version := range applied {
		fmt.Println("Applied", version)
	}
	return nil
}
