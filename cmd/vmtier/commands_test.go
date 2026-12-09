package main

import (
	"bytes"
	"context"
	"encoding/json"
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
		if !strings.Contains(top, "\n  "+strings.TrimSpace(c.name+" "+c.flags)+"\n") {
			t.Fatalf("usage omits %q:\n%s", c.name, top)
		}
	}
	for old := range replacedCommands {
		if strings.Contains(top, "\n  "+old+" ") || strings.Contains(top, "\n  "+old+"\n") {
			t.Fatalf("usage lists the removed %q", old)
		}
	}
	group := captureHelp(t, "catalog", "-h")
	if !strings.Contains(group, "\n  catalog import -config FILE -from DIR -from-id ID [-timeout D]\n") || strings.Contains(group, "\n  serve") {
		t.Fatalf("catalog usage:\n%s", group)
	}
	if flags := captureHelp(t, "catalog", "backup", "-h"); !strings.Contains(flags, "usage: vmtier catalog backup -config FILE -out DIR\n") || !strings.Contains(flags, "-out") || !strings.Contains(flags, "-config") {
		t.Fatalf("command usage:\n%s", flags)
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

func TestRemovedCommandsFailAndNameTheirReplacement(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	for old, replacement := range replacedCommands {
		name := strings.SplitN(replacement, " (", 2)[0]
		found := false
		for _, c := range commands {
			found = found || c.name == name
		}
		if !found {
			t.Fatalf("removed %q names the unknown replacement %q", old, name)
		}
		for _, args := range [][]string{{old}, {old, "-h"}, {old, "-path", dir, "-id", "new"}} {
			if err := run(args); err == nil || errors.Is(err, flag.ErrHelp) || !strings.Contains(err.Error(), "vmtier "+replacement) {
				t.Fatalf("%v: %v", args, err)
			}
		}
	}
	// The names of the JSON v2 runtime have no replacement command.
	for old := range removedCommands {
		for _, args := range [][]string{{old}, {old, "-h"}, {old, "init", "-path", dir, "-id", "new"}, {old, "-config", "unused"}} {
			if err := run(args); err == nil || errors.Is(err, flag.ErrHelp) || !strings.Contains(err.Error(), "JSON v2 runtime, which was removed") {
				t.Fatalf("%v: %v", args, err)
			}
		}
	}
	// The JSON v2 authority used to be "catalog -path DIR -id ID".
	if err := run([]string{"catalog", "-path", dir, "-id", "new"}); err == nil || !strings.Contains(err.Error(), "subcommand before its flags") {
		t.Fatalf("old catalog authority: %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("a removed command initialized state: %v", err)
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
	if err != nil || status.ID != "sqlite-2" || status.Generation != 0 || status.Blob.Region != "us-east-1" {
		t.Fatalf("restored identity/contract: %+v, %v", status, err)
	}
	// An offline command cannot open a state directory that has an owner.
	if err := run([]string{"status", "-config", restoredFile}); err == nil {
		t.Fatal("offline command opened an owned state directory")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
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

// Every case runs against an initialized SQLite catalog, so that only the
// named defect can make the command fail.
func TestCommandsRejectForeignFlagsAndBackends(t *testing.T) {
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	file, dir := sqliteCatalogConfig(t, root, c, "sqlite", "sqlite-1")
	if err := run([]string{"catalog", "init", "-config", file}); err != nil {
		t.Fatal(err)
	}
	newFile, newDir := sqliteCatalogConfig(t, root, c, "new", "sqlite-new")
	backup := filepath.Join(root, "backup")
	if err := run([]string{"catalog", "backup", "-config", file, "-out", backup}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		want string
		args []string
	}{
		{"requires -config FILE", []string{"status"}},
		{"not defined: -listen", []string{"status", "-config", file, "-listen", "127.0.0.1:0"}},
		{"not defined: -path", []string{"status", "-config", file, "-path", dir}},
		{"no positional arguments", []string{"status", "-config", file, "extra"}},
		{"not defined: -start", []string{"verify", "-config", file, "-start", "1"}},
		{"plan requires -tenant", []string{"plan", "-config", file}},
		{"greater than -start", []string{"plan", "-config", file, "-tenant", "1:2", "-start", "2", "-end", "1"}},
		{"not defined: -id", []string{"catalog", "init", "-config", newFile, "-id", "sqlite-new"}},
		{"not defined: -backend", []string{"catalog", "init", "-config", newFile, "-backend", "sqlite"}},
		{"requires -out DIR", []string{"catalog", "backup", "-config", file}},
		{"requires -backup DIR", []string{"catalog", "restore", "-config", newFile}},
		{"does not support catalog.type=sqlite", []string{"catalog", "import", "-config", newFile, "-from", dir, "-from-id", "sqlite-1"}},
		{"JSON v2 runtime, which was removed", []string{"legacy", "init", "-path", newDir, "-id", "new"}},
		{"version takes no arguments", []string{"version", "extra"}},
		{"not defined: -config", []string{"version", "-config", file}},
	} {
		if err := run(tc.args); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%v: want %q, got %v", tc.args, tc.want, err)
		}
		if _, err := os.Stat(newDir); !os.IsNotExist(err) {
			t.Fatalf("%v initialized state: %v", tc.args, err)
		}
	}
}

func TestHelpGoesToStandardOutput(t *testing.T) {
	if helpOutput != os.Stdout {
		t.Fatal("help does not print to standard output")
	}
	if usage := captureHelp(t, "version", "-h"); !strings.Contains(usage, "usage: vmtier version") {
		t.Fatalf("version usage:\n%s", usage)
	}
}

// status prints the stored status before it reports that the configuration
// differs, and restore refuses a configuration that the backup does not match.
func TestStatusAndRestoreCompareTheConfiguration(t *testing.T) {
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	file, _ := sqliteCatalogConfig(t, root, c, "sqlite", "sqlite-1")
	if err := run([]string{"catalog", "init", "-config", file}); err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(root, "backup")
	if err := run([]string{"catalog", "backup", "-config", file, "-out", backup}); err != nil {
		t.Fatal(err)
	}
	changed := c
	changed.ArchiveAge = "4h"
	changedFile, _ := sqliteCatalogConfig(t, root, changed, "sqlite", "sqlite-1")
	output, err := capturePostgresImport(t, []string{"status", "-config", changedFile})
	if err == nil || !strings.Contains(err.Error(), "does not match the catalog") {
		t.Fatalf("status accepted another contract: %v", err)
	}
	var printed catalog.Status
	if err := json.Unmarshal(output, &printed); err != nil || printed.ID != "sqlite-1" || printed.Contract.AgeMS != 3*3600*1000 {
		t.Fatalf("status did not print the stored status first: %q, %v", output, err)
	}
	for name, other := range map[string]func(*config.Config){
		"contract":     func(c *config.Config) { c.ArchiveAge = "4h" },
		"blob locator": func(c *config.Config) { c.Store.Path = filepath.Join(root, "other-blobs") },
	} {
		restored := c
		other(&restored)
		restoredFile, restoredDir := sqliteCatalogConfig(t, root, restored, "restored", "sqlite-2")
		if err := run([]string{"catalog", "restore", "-config", restoredFile, "-backup", backup}); err == nil || !strings.Contains(err.Error(), "does not match the backup") {
			t.Fatalf("restore accepted another %s: %v", name, err)
		}
		if _, err := os.Stat(restoredDir); !os.IsNotExist(err) {
			t.Fatalf("rejected restore left state: %v", err)
		}
	}
}
