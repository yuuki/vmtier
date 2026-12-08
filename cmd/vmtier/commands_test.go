package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
)

// sqliteCatalogConfig writes c with a SQLite catalog id at root/name and
// returns the file and the catalog directory.
func sqliteCatalogConfig(t *testing.T, root string, c config.Config, name, id string) (string, string) {
	t.Helper()
	dir := filepath.Join(root, name)
	c.Catalog = config.Catalog{Type: "sqlite", Path: dir, ID: id}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, name+".json")
	writeCLIConfig(t, file, c)
	return file, dir
}

func captureHelp(t *testing.T, args ...string) string {
	t.Helper()
	var out bytes.Buffer
	previous := helpOutput
	helpOutput = &out
	defer func() { helpOutput = previous }()
	if err := run(args); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("%v: want flag.ErrHelp, got %v", args, err)
	}
	return out.String()
}

func TestHelpListsCommandsAndIsNotAFailure(t *testing.T) {
	top := captureHelp(t, "-h")
	for _, c := range commands {
		if !strings.Contains(top, "  "+c.name+" ") {
			t.Fatalf("usage omits %q:\n%s", c.name, top)
		}
	}
	for old := range deprecatedCommands {
		if strings.Contains(top, "  "+old+"  ") {
			t.Fatalf("usage lists deprecated %q", old)
		}
	}
	group := captureHelp(t, "catalog", "-h")
	if !strings.Contains(group, "catalog import") || strings.Contains(group, "serve") || strings.Contains(group, "legacy") {
		t.Fatalf("catalog usage:\n%s", group)
	}
	if flags := captureHelp(t, "catalog", "backup", "-h"); !strings.Contains(flags, "vmtier catalog backup") || !strings.Contains(flags, "-out") || !strings.Contains(flags, "-config") {
		t.Fatalf("command usage:\n%s", flags)
	}
	if flags := captureHelp(t, "catalog-backup", "-h"); !strings.Contains(flags, "-path") {
		t.Fatalf("deprecated command usage:\n%s", flags)
	}
}

func TestUnknownAndIncompleteCommandsFail(t *testing.T) {
	for _, args := range [][]string{nil, {"backfill"}, {"catalog"}, {"legacy"}, {"catalog", "inspect"}, {"legacy", "serve"}, {"init"}} {
		err := run(args)
		if err == nil || errors.Is(err, flag.ErrHelp) {
			t.Fatalf("%v: %v", args, err)
		}
	}
	if err := run([]string{"backfill"}); !strings.Contains(err.Error(), "catalog add-streams") {
		t.Fatalf("unknown command does not list the commands: %v", err)
	}
}

func TestEveryDeprecatedCommandHasAReplacement(t *testing.T) {
	for old, d := range deprecatedCommands {
		name := strings.SplitN(d.replacement, " (", 2)[0]
		found := false
		for _, c := range commands {
			found = found || c.name == name
		}
		if !found || d.run == nil {
			t.Fatalf("deprecated %q names the unknown replacement %q", old, name)
		}
	}
}

func TestSQLiteCatalogLifecycleUsesOnlyTheConfiguration(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, true)
	file, dir := sqliteCatalogConfig(t, root, c, "sqlite", "sqlite-1")
	if err := run([]string{"status", "-config", file}); err == nil {
		t.Fatal("status opened a catalog that was never initialized")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("status initialized state: %v", err)
	}
	init := []string{"catalog", "init", "-config", file}
	if err := run(init); err != nil {
		t.Fatal(err)
	}
	if err := run(init); err == nil {
		t.Fatal("catalog init overwrote state")
	}
	backup := filepath.Join(root, "backup")
	for _, args := range [][]string{
		{"status", "-config", file},
		{"catalog", "upgrade", "-config", file},
		{"plan", "-config", file, "-tenant", "1:2", "-start", "3600000", "-end", "7200000", "-max-windows", "1", "-max-packs", "1"},
		{"catalog", "backup", "-config", file, "-out", backup},
		// The old name still opens the same catalog.
		{"catalog-inspect", "-path", dir, "-id", "sqlite-1"},
	} {
		if err := run(args); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
	}
	restoredFile, restored := sqliteCatalogConfig(t, root, c, "restored", "sqlite-2")
	if err := run([]string{"catalog", "restore", "-config", restoredFile, "-backup", backup}); err != nil {
		t.Fatal(err)
	}
	s, err := catalog.OpenSQLite(context.Background(), restored, "sqlite-2")
	if err != nil {
		t.Fatal(err)
	}
	status, err := s.Status(context.Background())
	if closeErr := s.Close(); err != nil || closeErr != nil || status.ID != "sqlite-2" {
		t.Fatalf("restored catalog: %+v, %v, %v", status, err, closeErr)
	}
	if err := run([]string{"status", "-config", restoredFile}); err != nil {
		t.Fatal(err)
	}
	// status prints a catalog whose contract the configuration does not
	// match, and then fails; plan does not compare the contract.
	changed := c
	changed.ArchiveAge = "4h"
	changedFile, _ := sqliteCatalogConfig(t, root, changed, "restored", "sqlite-2")
	if err := run([]string{"status", "-config", changedFile}); err == nil || !strings.Contains(err.Error(), "does not match the catalog") {
		t.Fatalf("status accepted a configuration with another contract: %v", err)
	}
	if err := run([]string{"plan", "-config", changedFile, "-tenant", "1:2", "-start", "3600000", "-end", "7200000"}); err != nil {
		t.Fatal(err)
	}
	// A restore never replaces an existing catalog.
	if err := run([]string{"catalog", "restore", "-config", file, "-backup", backup}); err == nil {
		t.Fatal("catalog restore overwrote state")
	}
}

func TestCommandsRejectForeignFlagsAndBackends(t *testing.T) {
	root := t.TempDir()
	c, jsonFile := sqliteCLIConfig(t, root, false)
	file, dir := sqliteCatalogConfig(t, root, c, "sqlite", "sqlite-1")
	for _, args := range [][]string{
		{"status"},
		{"status", "-config", file, "-listen", "127.0.0.1:0"},
		{"status", "-config", file, "-path", dir},
		{"status", "-config", file, "extra"},
		{"verify", "-config", file, "-start", "1"},
		{"plan", "-config", file},
		{"plan", "-config", file, "-tenant", "1:2", "-start", "2", "-end", "1"},
		{"plan", "-config", jsonFile, "-tenant", "1:2", "-start", "3600000", "-end", "7200000"},
		{"catalog", "init", "-config", file, "-id", "sqlite-1"},
		{"catalog", "init", "-config", file, "-backend", "sqlite"},
		{"catalog", "init", "-config", jsonFile},
		{"catalog", "upgrade", "-config", jsonFile},
		{"catalog", "backup", "-config", file},
		{"catalog", "backup", "-config", jsonFile, "-out", filepath.Join(root, "backup")},
		{"catalog", "restore", "-config", file},
		{"catalog", "restore", "-config", jsonFile, "-backup", filepath.Join(root, "backup")},
		{"catalog", "import", "-config", file, "-from", c.Catalog.Path},
		{"catalog", "import", "-config", file, "-from-id", "source-v2"},
		{"catalog", "import", "-config", file, "-from", c.Catalog.Path, "-from-id", "sqlite-1"},
		{"catalog", "import", "-config", file, "-from", c.Catalog.Path, "-from-id", "source-v2", "-timeout", "1m"},
		{"catalog", "import", "-config", jsonFile, "-from", c.Catalog.Path, "-from-id", "other"},
		{"legacy", "init", "-id", "new"},
		{"legacy", "init", "-path", dir, "-id", "new", "-http", "127.0.0.1:0"},
		{"legacy", "init", "-path", dir, "-id", "new", "-backend", "sqlite"},
		{"legacy", "archive", "-config", file},
		{"legacy", "archive", "-config", jsonFile, "-listen", "127.0.0.1:0"},
		{"legacy", "gateway", "-config", file},
		{"legacy", "gateway", "-config", jsonFile, "-start", "1"},
	} {
		if err := run(args); err == nil || errors.Is(err, flag.ErrHelp) {
			t.Fatalf("accepted %v: %v", args, err)
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Fatalf("%v initialized state: %v", args, err)
		}
	}
}

func TestCatalogImportMovesV2IntoTheConfiguredSQLiteCatalog(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	start, end, dataKey := writeV2Fixture(t, c)
	file, dest := sqliteCatalogConfig(t, root, c, "sqlite", "imported")
	if err := run([]string{"catalog", "import", "-config", file, "-from", c.Catalog.Path, "-from-id", "wrong-source"}); err == nil {
		t.Fatal("import opened a source with another ID")
	}
	changed := c
	changed.ArchiveAge = "4h"
	changedFile, changedDest := sqliteCatalogConfig(t, root, changed, "changed", "imported")
	if err := run([]string{"catalog", "import", "-config", changedFile, "-from", c.Catalog.Path, "-from-id", c.Catalog.ID}); err == nil {
		t.Fatal("import accepted a different archive policy")
	}
	for _, dir := range []string{dest, changedDest} {
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Fatalf("rejected import left live state: %v", err)
		}
	}
	if err := run([]string{"catalog", "import", "-config", file, "-from", c.Catalog.Path, "-from-id", c.Catalog.ID}); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"plan", "-config", file, "-tenant", "1:2", "-start", "3600000", "-end", "7200000"}); err != nil {
		t.Fatal(err)
	}
	s, err := catalog.OpenSQLite(ctx, dest, "imported")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	plan, err := s.Select(ctx, catalog.Selection{Tenant: "1:2", Start: start, End: end})
	if err != nil || plan.CoverageEnd != end || len(plan.Windows) != 1 || len(plan.Windows[0].Packs) != 1 || plan.Windows[0].Packs[0].DataKey != dataKey {
		t.Fatalf("imported window differs: %+v, %v", plan, err)
	}
}

func TestLegacyGroupRunsJSONCatalogCommands(t *testing.T) {
	root := t.TempDir()
	c, file := sqliteCLIConfig(t, root, false)
	init := []string{"legacy", "init", "-path", c.Catalog.Path, "-id", c.Catalog.ID}
	if err := run([]string{"legacy", "catalog-server", "-path", c.Catalog.Path, "-id", c.Catalog.ID, "-http", "127.0.0.1:0"}); err == nil {
		t.Fatal("missing state silently initialized")
	}
	if err := run(init); err != nil {
		t.Fatal(err)
	}
	if err := run(init); err == nil {
		t.Fatal("existing catalog overwritten by initialization")
	}
	if err := run([]string{"legacy", "catalog-server", "-path", c.Catalog.Path, "-id", "wrong-id", "-http", "127.0.0.1:0"}); err == nil {
		t.Fatal("wrong identity opened")
	}
	// status reads a JSON v2 catalog through the same configuration.
	if err := run([]string{"status", "-config", file}); err != nil {
		t.Fatal(err)
	}
}
