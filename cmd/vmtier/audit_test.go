package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
)

func TestRunAuditCLIOnSQLite(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	hourMS := time.Hour.Milliseconds()
	origin := (time.Now().UnixMilli()/hourMS - 6) * hourMS
	source := backfillSource(t, origin+5)
	cfg := &config.Config{
		Store:            config.Store{Type: "local", Path: filepath.Join(root, "blobs")},
		Catalog:          config.Catalog{Type: "sqlite", Path: filepath.Join(root, "catalog"), ID: "cli-audit"},
		Tenants:          []string{"1:0"},
		Sources:          []config.Source{{ID: "hot", URL: source.URL}},
		ArchiveAge:       "2h",
		HotRetention:     "24h",
		Lateness:         "1h",
		SafetyMargin:     "2h",
		Window:           "1h",
		LatenessEnforced: true,
		CoverageStart:    origin,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	blobLoc, err := cfg.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreateSQLite(ctx, cfg.Catalog.Path, cfg.Catalog.ID, cfg.ArchiveContract(), blobLoc)
	if err != nil {
		t.Fatal(err)
	}
	// The window was published empty, before the sample reached Hot.
	if _, err := db.PublishWindow(ctx, 0, catalog.Publication{Tenant: "1:0", SourceID: "hot", Start: origin, End: origin + hourMS}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	opt := auditOptions{start: origin, end: origin + hourMS}
	audit := func() (archive.AuditResult, error) {
		t.Helper()
		var buf bytes.Buffer
		runErr := runAudit(ctx, cfg, opt, &buf)
		var res archive.AuditResult
		if err := json.Unmarshal(buf.Bytes(), &res); err != nil {
			t.Fatalf("report %q: %v", buf.String(), runErr)
		}
		return res, runErr
	}
	if res, err := audit(); err == nil || !strings.Contains(err.Error(), "do not have: 1") || !res.Complete || res.MissingSeries != 1 {
		t.Fatalf("audit of a window without its series: %+v %v", res, err)
	}
	// Backfill adds the series.
	if err := runBackfill(ctx, cfg, backfillOptions{start: opt.start, end: opt.end}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if res, err := audit(); err != nil || !res.Complete || res.Windows[0].PublishedSeries != 1 {
		t.Fatalf("audit after backfill: %+v %v", res, err)
	}
	cfg.Tenants = append(cfg.Tenants, "2:0")
	if err := runAudit(ctx, cfg, opt, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "-tenant and -source") {
		t.Fatalf("audit without a selected tenant: %v", err)
	}
}

func TestAuditCommandRequiresARange(t *testing.T) {
	for _, args := range [][]string{{}, {"-config", "x"}, {"-config", "x", "-start", "2", "-end", "1"}, {"-config", "x", "-start", "1", "-end", "2", "more"}} {
		if err := runAuditCommand(append([]string{"audit"}, args...)); err == nil || !strings.Contains(err.Error(), "audit requires") {
			t.Fatalf("%v: %v", args, err)
		}
	}
}
