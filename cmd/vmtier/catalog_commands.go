package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/pack"
)

// SQLite management is offline and refuses a directory owned by serve.
func initializeSQLite(ctx context.Context, c *config.Config, dir, id string) error {
	contract, blob := sqliteConfiguration(c)
	s, err := catalog.CreateSQLite(ctx, dir, id, contract, blob)
	if err != nil {
		return err
	}
	defer s.Close()
	return printCatalogStatus(ctx, s)
}

func sqliteConfiguration(c *config.Config) (catalog.Contract, catalog.BlobLocator) {
	return c.ArchiveContract(), catalog.BlobLocator{
		Type: c.Store.Type, Path: c.Store.Path, Endpoint: c.Store.Endpoint,
		Region: c.Store.Region, Bucket: c.Store.Bucket, Prefix: c.Store.Prefix,
	}
}

func printCatalogStatus(ctx context.Context, s catalog.Repository) error {
	status, err := s.Status(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(status)
}

// planQuery holds the query-plan selection flags of plan.
type planQuery struct {
	tenant               string
	start, end           int64
	maxWindows, maxPacks int
}

func (q planQuery) validate() error {
	if q.tenant == "" && (q.start != 0 || q.end != 0 || q.maxWindows != 0 || q.maxPacks != 0) {
		return errors.New("query-plan flags require -tenant, -start and -end")
	}
	if q.tenant != "" && (q.start <= 0 || q.end <= q.start) {
		return errors.New("query plans require a positive -start and an exclusive -end greater than -start")
	}
	return nil
}

// inspectRepository prints the catalog status, or with a tenant, the bounded
// query plan for [start,end).
func inspectRepository(ctx context.Context, db catalog.Repository, q planQuery) error {
	if q.tenant == "" {
		return printCatalogStatus(ctx, db)
	}
	parsed, err := pack.ParseTenant(q.tenant)
	if err != nil {
		return err
	}
	plan, err := db.Select(ctx, catalog.Selection{
		Tenant: parsed.String(), Start: q.start, End: q.end, MaxWindows: q.maxWindows, MaxPacks: q.maxPacks,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(plan)
}

// upgradeSQLite upgrades a stopped catalog in place and prints the status it
// read under the same directory lock.
func upgradeSQLite(ctx context.Context, dir, id string) error {
	status, err := catalog.UpgradeSQLite(ctx, dir, id)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(status)
}

// restoreSQLite restores a backup; a non-nil check may refuse the restored
// catalog before it is created at dest.
func restoreSQLite(ctx context.Context, backup, dest, id string, check func(context.Context, *catalog.SQLite) error) error {
	s, err := catalog.RestoreSQLiteChecked(ctx, backup, dest, id, check)
	if err != nil {
		return err
	}
	defer s.Close()
	return printCatalogStatus(ctx, s)
}

func backupSQLite(ctx context.Context, dir, id, out string) error {
	s, err := catalog.OpenSQLite(ctx, dir, id)
	if err != nil {
		return err
	}
	defer s.Close()
	return s.Backup(ctx, out)
}
