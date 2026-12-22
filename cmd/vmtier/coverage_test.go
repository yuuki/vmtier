package main

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuuki/vmtier/internal/catalog"
)

// verify and plan fail on a window row that is lost while its stream's
// coverage stays; status still shows the catalog.
func TestVerifyRefusesMissingWindow(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	file, dir := sqliteCatalogConfig(t, root, c, "sqlite", "sqlite-1")
	if err := run([]string{"catalog", "init", "-config", file}); err != nil {
		t.Fatal(err)
	}
	s, err := catalog.OpenSQLite(ctx, dir, "sqlite-1")
	if err != nil {
		t.Fatal(err)
	}
	const hour = 3600000
	for i := int64(1); i <= 3; i++ {
		if _, err := s.PublishWindow(ctx, uint64(i-1), catalog.Publication{Tenant: "1:2", SourceID: "hot", Start: i * hour, End: (i + 1) * hour}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	verify := []string{"verify", "-config", file}
	plan := []string{"plan", "-config", file, "-tenant", "1:2", "-start", "3600000", "-end", "14400000"}
	for _, args := range [][]string{verify, plan} {
		if err := run(args); err != nil {
			t.Fatalf("%v on a complete catalog: %v", args, err)
		}
	}
	raw, err := sql.Open("sqlite3", filepath.Join(dir, catalog.SQLiteFile))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := raw.Exec(`DELETE FROM windows WHERE start_ms=?`, 2*hour); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{verify, plan} {
		if err := run(args); err == nil || !strings.Contains(err.Error(), "are missing at 7200000") {
			t.Fatalf("%v accepted a missing window: %v", args, err)
		}
	}
	if err := run([]string{"status", "-config", file}); err != nil {
		t.Fatal(err)
	}
}
