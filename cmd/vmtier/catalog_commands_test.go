package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/yuuki/vmtier/internal/config"
)

func sqliteCLIConfig(t *testing.T, root string, s3 bool) (config.Config, string) {
	t.Helper()
	c := config.Config{
		Store:   config.Store{Type: "local", Path: filepath.Join(root, "blobs")},
		Catalog: config.Catalog{Type: "sqlite", Path: filepath.Join(root, "base"), ID: "base"},
		Tenants: []string{"1:2"}, Sources: []config.Source{{ID: "hot", URL: "http://127.0.0.1:1"}},
		ArchiveAge: "3h", HotRetention: "240h", Lateness: "30m", SafetyMargin: "30m",
		Window: "1h", LatenessEnforced: true, CoverageStart: 3600000,
	}
	if s3 {
		c.Store = config.Store{Type: "s3", Bucket: "not-contacted", Endpoint: "http://127.0.0.1:1"}
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "config.json")
	writeCLIConfig(t, file, c)
	return c, file
}

func writeCLIConfig(t *testing.T, file string, c config.Config) {
	t.Helper()
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(file, b, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestSQLiteCommandsRejectMissingState(t *testing.T) {
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	file, dir := sqliteCatalogConfig(t, root, c, "missing", "missing")
	for _, args := range [][]string{
		{"status", "-config", file},
		{"verify", "-config", file},
		{"plan", "-config", file, "-tenant", "1:2", "-start", "3600000", "-end", "7200000"},
		{"catalog", "upgrade", "-config", file},
		{"catalog", "add-streams", "-config", file},
		{"catalog", "backup", "-config", file, "-out", filepath.Join(root, "backup")},
		{"catalog", "restore", "-config", file, "-backup", filepath.Join(root, "no-backup")},
		{"catalog", "import", "-config", file, "-from", filepath.Join(root, "no-source"), "-from-id", "other"},
	} {
		if err := run(args); err == nil {
			t.Fatalf("accepted %v", args)
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Fatalf("invalid command initialized state: %v", err)
		}
	}
}
