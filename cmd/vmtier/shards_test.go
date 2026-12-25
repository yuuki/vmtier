package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/config"
)

func shardedConfig(t *testing.T) *config.Config {
	t.Helper()
	b, err := os.ReadFile("../../examples/serve-sakura.json")
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	raw["lateness_enforced"], raw["coverage_start_ms"] = true, 1767225600000
	raw["tenants"] = []string{"1:2"}
	raw["sources"] = []any{map[string]any{"id": "hot", "url": "http://hot", "shards": map[string]any{"label": "__name__", "prefixes": []string{"a"}}}}
	if b, err = json.Marshal(raw); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := config.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestCommandsSelectAShard(t *testing.T) {
	c := shardedConfig(t)
	cfg, err := preflightStreamConfig(c, preflightOptions{source: "hot.0001"})
	if err != nil || len(cfg.Sources) != 1 || cfg.Sources[0].ID != "hot.0001" || len(cfg.Sources[0].Shard) != 1 {
		t.Fatalf("%+v %v", cfg.Sources, err)
	}
	if _, err = preflightStreamConfig(c, preflightOptions{source: "hot"}); err == nil || !strings.Contains(err.Error(), "shards hot.0000 to hot.0001") {
		t.Fatalf("the source instead of a shard: %v", err)
	}
	if _, err = preflightStreamConfig(c, preflightOptions{}); err == nil {
		t.Fatal("preflight chose a shard")
	}
}

func TestHistoryImportRefusesShards(t *testing.T) {
	g := historyGeneration{Retention: "720h", Sources: []config.Source{{ID: "hot", URL: "http://restore"}}}
	if _, _, err := g.validate(shardedConfig(t), time.Now()); err == nil || !strings.Contains(err.Error(), "shards") {
		t.Fatalf("got %v", err)
	}
}

func TestShardsCommandChecksItsArguments(t *testing.T) {
	c := shardedConfig(t)
	now := time.Now()
	for name, tc := range map[string]struct {
		opt  shardsOptions
		want string
	}{
		"a shard":   {shardsOptions{source: "hot.0001"}, "select one configured -source"},
		"a date":    {shardsOptions{source: "hot", date: "yesterday"}, "-date"},
		"no series": {shardsOptions{}, "must be positive"},
	} {
		if err := runShards(context.Background(), c, tc.opt, now, io.Discard); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := runShardsCommand([]string{"shards"}); err == nil || !strings.Contains(err.Error(), "requires -config") {
		t.Fatal(err)
	}
}
