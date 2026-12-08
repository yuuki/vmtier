package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	vmencoding "github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

func sqliteCLIConfig(t *testing.T, root string, s3 bool) (config.Config, string) {
	t.Helper()
	c := config.Config{
		Store:   config.Store{Type: "local", Path: filepath.Join(root, "blobs")},
		Catalog: config.Catalog{Type: "local", Path: filepath.Join(root, "json"), ID: "source-v2"},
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
		{"catalog", "import", "-config", file, "-from", filepath.Join(root, "no-source"), "-from-id", "source-v2"},
	} {
		if err := run(args); err == nil {
			t.Fatalf("accepted %v", args)
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Fatalf("invalid command initialized state: %v", err)
		}
	}
}

// writeV2Fixture commits one window with an empty pack to a new JSON v2
// catalog at c.Catalog.Path and returns the window and its data key.
func writeV2Fixture(t *testing.T, c config.Config) (start, end int64, dataKey string) {
	t.Helper()
	ctx := context.Background()
	legacy, err := catalog.NewLocal(c.Catalog.Path, c.Catalog.ID, true)
	if err != nil {
		t.Fatal(err)
	}
	contract, _ := sqliteConfiguration(&c)
	start, end = c.CoverageStart, c.CoverageStart+contract.WindowMS
	// An empty export still has a complete native header and a verified index.
	native := vmencoding.MarshalInt64(nil, start)
	native = vmencoding.MarshalInt64(native, end-1)
	idx, data, err := pack.Build(bytes.NewReader(native), pack.Tenant{AccountID: 1, ProjectID: 2}, start, end, pack.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	index, err := pack.MarshalIndex(idx, pack.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	blobs, err := objectstore.NewLocal(c.Store.Path, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	dataKey, indexKey := "tenants/1:2/attempts/fixture/data.pack", "tenants/1:2/attempts/fixture/index.json"
	for key, body := range map[string][]byte{dataKey: data, indexKey: index} {
		if err := blobs.Put(ctx, key, body); err != nil {
			t.Fatal(err)
		}
	}
	if err := blobs.Close(); err != nil {
		t.Fatal(err)
	}
	m := catalog.Fresh(c.Catalog.ID)
	m.Contract = contract
	m.Entries = []catalog.Entry{{Tenant: "1:2", SourceID: "hot", SourceFingerprint: contract.Sources[0].Fingerprint, Start: start, End: end, DataKey: dataKey, IndexKey: indexKey, IndexSHA256: pack.Sum(index)}}
	if _, err = catalog.Commit(ctx, legacy, m, 0); err != nil {
		t.Fatal(err)
	}
	if err = legacy.Close(); err != nil {
		t.Fatal(err)
	}
	return start, end, dataKey
}
