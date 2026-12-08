package main

import (
	"context"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
)

func initializePostgres(ctx context.Context, c *config.Config) error {
	dsn, err := c.PostgresDSN()
	if err != nil {
		return err
	}
	blob, err := c.BlobLocator()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	db, err := catalog.CreatePostgres(ctx, dsn, c.Catalog.ID, c.ArchiveContract(), blob)
	if err != nil {
		return err
	}
	defer db.Close()
	return printCatalogStatus(ctx, db)
}

// upgradePostgres upgrades the schema of the configured catalog, then opens
// it against the configuration and prints its status.
func upgradePostgres(ctx context.Context, c *config.Config) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	dsn, err := c.PostgresDSN()
	if err != nil {
		return err
	}
	if err := catalog.UpgradePostgres(ctx, dsn, c.Catalog.ID); err != nil {
		return err
	}
	db, err := openConfiguredRepository(ctx, c)
	if err != nil {
		return err
	}
	defer db.Close()
	return printCatalogStatus(ctx, db)
}
