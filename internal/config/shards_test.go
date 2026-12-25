package config

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
)

const shardedHot = `{"id":"hot","url":"http://localhost:8481/","shards":{"label":"__name__","prefixes":["a","b"],"with":{"label":"host","prefixes":["x"]}}}`

func withSources(t *testing.T, sources ...string) Config {
	t.Helper()
	c := good()
	c.Sources = nil
	if err := json.Unmarshal([]byte("["+strings.Join(sources, ",")+"]"), &c.Sources); err != nil {
		t.Fatal(err)
	}
	return c
}

// The archiver, the reader and the catalog see the same shards.
func TestShardsOfASource(t *testing.T) {
	c := withSources(t, `{"id":"other","url":"http://localhost:1"}`, shardedHot)
	for range 2 { // Validate can run twice.
		if err := c.Validate(); err != nil {
			t.Fatal(err)
		}
	}
	contract := c.ArchiveContract()
	blob, err := c.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreateSQLite(t.Context(), t.TempDir()+"/catalog", c.Catalog.ID, contract, blob)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	reader, err := c.RepositoryReader(&objectstore.Local{}, db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.CatalogStatus(t.Context()); err != nil {
		t.Fatalf("the reader refuses its own catalog: %v", err)
	}
	archive := c.Archive(0, 0)
	var ids []string
	for i, s := range archive.Sources {
		ids = append(ids, s.ID)
		if s.ID != contract.Sources[i].ID || s.ContractFingerprint() != contract.Sources[i].Fingerprint || reader.SourceFingerprints[s.ID] != s.ContractFingerprint() || reader.Sources[i] != s.ID {
			t.Errorf("source %s differs", s.ID)
		}
		if strings.HasPrefix(s.ID, "hot") != (len(s.Shard) > 0) || strings.HasPrefix(s.ID, "hot") && s.URL != "http://localhost:8481" {
			t.Errorf("%+v", s)
		}
	}
	if !slices.Equal(ids, []string{"other", "hot.0000", "hot.0001", "hot.0002"}) || len(archive.ShardedSources) != 1 || len(reader.ShardedSources) != 1 {
		t.Fatalf("sources %v", ids)
	}
	for id, want := range map[string]string{"": "", "other": "other", "hot.0001": "hot.0001", "unknown": "unknown"} {
		if got, err := c.SelectSource(id); err != nil || got != want {
			t.Errorf("source %q: %q %v", id, got, err)
		}
	}
	if _, err := c.SelectSource("hot"); err == nil || !strings.Contains(err.Error(), "hot.0000 to hot.0002") {
		t.Errorf("a source with shards: %v", err)
	}
	for i, labels := range []map[string]string{{"__name__": "a", "host": "x1"}, {"__name__": "b"}, {"job": "nameless"}} {
		for j, s := range archive.Sources[1:] {
			if s.Shard.Matches(labels) != (i == j) {
				t.Errorf("series %v and shard %d", labels, j)
			}
		}
	}
}

func TestInvalidShards(t *testing.T) {
	many := func(n int) string {
		tree := `{"label":"l0000","prefixes":["a"]}`
		for i := 1; i < n-1; i++ {
			tree = fmt.Sprintf(`{"label":"l%04d","prefixes":["a"],"with":%s}`, i%5, tree)
		}
		return tree
	}
	for name, sources := range map[string][]string{
		"no prefix":        {`{"id":"hot","url":"http://h","shards":{"label":"a","prefixes":[]}}`},
		"overlap":          {`{"id":"hot","url":"http://h","shards":{"label":"a","prefixes":["a","ab"]}}`},
		"same ID":          {shardedHot, `{"id":"hot.0001","url":"http://h"}`},
		"same URL":         {shardedHot, `{"id":"other","url":"http://localhost:8481"}`},
		"long ID":          {`{"id":"` + strings.Repeat("h", 126) + `","url":"http://h","shards":{"label":"a","prefixes":["a"]}}`},
		"too long a shard": {`{"id":"hot","url":"http://h","shards":` + many(1025) + `}`},
	} {
		c := withSources(t, sources...)
		if err := c.Validate(); err == nil {
			t.Errorf("%s is accepted", name)
		}
	}
	// The limit of streams counts every shard of every tenant.
	c := withSources(t, `{"id":"hot","url":"http://h","shards":`+many(101)+`}`)
	for i := range 99 {
		c.Tenants = append(c.Tenants, fmt.Sprint(i+100))
	}
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "10000 streams") {
		t.Fatalf("10,100 streams: %v", err)
	}
}
