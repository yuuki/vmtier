package main

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
)

type postgresImportOptions struct {
	from, sourceID string
	timeout        time.Duration
}

func validateImportTimeout(timeout time.Duration) error {
	if timeout <= 0 || timeout > 24*time.Hour {
		return errors.New("catalog import timeout must be positive and at most 24h")
	}
	return nil
}

func validatePostgresImportSource(ctx context.Context, source *catalog.SQLite, c *config.Config) error {
	state, err := source.Status(ctx)
	if err != nil {
		return err
	}
	if !catalog.EqualContract(state.Contract, c.ArchiveContract()) {
		return errors.New("SQLite source catalog contract differs from configured PostgreSQL policy; refusing import")
	}
	blob, err := c.BlobLocator()
	if err != nil {
		return err
	}
	if state.Blob != blob {
		return errors.New("SQLite source blob locator differs from configured PostgreSQL blob locator; refusing import")
	}
	return nil
}

// importPostgres imports the stopped SQLite catalog of opt into the fresh
// PostgreSQL catalog that c configures.
func importPostgres(c *config.Config, opt postgresImportOptions) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, opt.timeout)
	defer cancel()
	// Opening the source takes the same lifetime lock as serve. The source
	// remains owned until validation, metadata commit, and inspection finish.
	source, err := catalog.OpenSQLite(ctx, opt.from, opt.sourceID)
	if err != nil {
		return err
	}
	defer source.Close()
	if err = validatePostgresImportSource(ctx, source, c); err != nil {
		return err
	}
	dsn, err := c.PostgresDSN()
	if err != nil {
		return err
	}
	// This command never opens the blob store: it preserves and verifies
	// catalog references, not historical payload bytes.
	destination, err := catalog.ImportSQLiteToPostgres(ctx, source, dsn, c.Catalog.ID)
	if err != nil {
		return err
	}
	defer destination.Close()
	return printCatalogStatus(ctx, destination)
}
