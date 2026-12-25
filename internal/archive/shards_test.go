package archive

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

// shardProperty names the property in a failure for `make test-mutation`.
const shardProperty = "\n=== VERIFICATION FAILURE (shards) ===\nproperty: S-SHARD-1 EverySeriesInOneShard\n"

func shardedConfig(t *testing.T, source *groupSource, tree *seriesgroup.Node) Config {
	t.Helper()
	cfg := baseConfig("")
	cfg.HTTPClient = &http.Client{Transport: source}
	cfg.Window, cfg.CoverageStart, cfg.MaxSamples = time.Hour, groupStart, 2*source.samples
	sharded := catalog.ShardedSource{ID: "hot", URLFingerprint: pack.Sum([]byte("http://source.invalid")), Tree: tree}
	shards, err := sharded.Shards()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Sources, cfg.ShardedSources = nil, []catalog.ShardedSource{sharded}
	for _, s := range shards {
		cfg.Sources = append(cfg.Sources, Source{ID: s.ID, URL: "http://source.invalid", Shard: s.Group, Fingerprint: s.Fingerprint})
	}
	return cfg
}

// Every series is published once, in the shard that its labels select, also
// when a shard is divided into groups.
func TestShardsPublishEverySeriesOnce(t *testing.T) {
	source := &groupSource{samples: 10}
	for i := range 40 {
		source.series = append(source.series, map[string]string{"__name__": fmt.Sprintf("%c%d", 'a'+i%4, i/8), "host": fmt.Sprintf("%c%d", 'x'+i%3, i)})
	}
	source.series = append(source.series, map[string]string{"job": "nameless"}, map[string]string{"__name__": "a"})
	cfg := shardedConfig(t, source, &seriesgroup.Node{Label: "__name__", Prefixes: []string{"a", "b"},
		With: &seriesgroup.Node{Label: "host", Prefixes: []string{"x"}}, Without: &seriesgroup.Node{Label: "__name__", Prefixes: []string{"nothing"}}})
	a, _ := newSQLiteArchiver(t, cfg)
	ctx := context.Background()
	now := time.UnixMilli(groupEnd).Add(cfg.Age)
	result, err := a.RunPass(ctx, now)
	if err != nil || result.CommittedWindows != 4 {
		t.Fatalf("%s%+v: %v", shardProperty, result, err)
	}
	plan, err := a.Catalog.Select(ctx, catalog.Selection{Tenant: cfg.Tenants[0], Start: groupStart, End: groupEnd})
	if err != nil || len(plan.Windows) != 4 || plan.CoverageEnd != groupEnd {
		t.Fatalf("%+v: %v", plan, err)
	}
	if status, err := a.Catalog.Status(ctx); err != nil || !catalog.EqualContract(status.Contract, archiveContract(cfg)) || len(status.Contract.ShardedSources) != 1 {
		t.Fatalf("the contract does not declare the shards: %+v %v", status.Contract, err)
	}
	shards := map[string]seriesgroup.Group{}
	for _, s := range cfg.Sources {
		shards[s.ID] = s.Shard
	}
	seen := map[seriesID]int{}
	perShard := map[string]int{}
	for _, w := range plan.Windows {
		for _, ref := range w.Packs {
			idx := publishedIndex(t, a.Store, ref)
			for _, s := range idx.Series {
				if !shards[w.SourceID].Matches(s.Labels) {
					t.Errorf("%sseries %v is in shard %s", shardProperty, s.Labels, w.SourceID)
				}
				seen[seriesIDOf(s.Labels)]++
				perShard[w.SourceID]++
			}
		}
	}
	for _, labels := range source.series {
		if n := seen[seriesIDOf(labels)]; n != 1 {
			t.Errorf("%sseries %v is published %d times", shardProperty, labels, n)
		}
	}
	if len(seen) != len(source.series) || perShard["hot.0000"] < 3 || perShard["hot.0001"] < 3 || perShard["hot.0002"] != 0 || perShard["hot.0003"] < 3 {
		t.Fatalf("%sseries of each shard: %v", shardProperty, perShard)
	}
	if result.SeriesGroups <= 4 {
		t.Fatalf("no shard was divided: %+v", result)
	}
}

// A catalog keeps its shards: another tree, or some of the shards, is refused
// before any export.
func TestArchiverRefusesOtherShards(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c"), samples: 10}
	tree := &seriesgroup.Node{Label: "__name__", Prefixes: []string{"a"}}
	cfg := shardedConfig(t, source, tree)
	a, _ := newSQLiteArchiver(t, cfg)
	whole := cfg
	whole.Sources, whole.ShardedSources = []Source{{ID: "hot", URL: "http://source.invalid"}}, nil
	some, undeclared := cfg, cfg
	some.Sources = cfg.Sources[:1]
	undeclared.Sources, undeclared.ShardedSources = cfg.Sources[:1], nil
	for name, other := range map[string]Config{
		"some of the shards": some, "an undeclared shard": undeclared,
		"another tree":   shardedConfig(t, source, &seriesgroup.Node{Label: "__name__", Prefixes: []string{"b"}}),
		"without shards": whole,
	} {
		a.Config = other
		if result, err := a.RunPass(context.Background(), time.UnixMilli(groupEnd).Add(cfg.Age)); err == nil || len(source.exports) != 0 {
			t.Errorf("%s%s: %+v", shardProperty, name, result)
		}
	}
}

func TestCommandsThatRefuseShards(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b"), samples: 10}
	cfg := shardedConfig(t, source, &seriesgroup.Node{Label: "__name__", Prefixes: []string{"a"}})
	cfg.StartMS, cfg.EndMS = groupStart, groupEnd
	a, _ := newSQLiteArchiver(t, cfg)
	now := time.UnixMilli(groupEnd).Add(cfg.Age)
	audit := &Auditor{Store: a.Store, Catalog: a.Catalog, Config: cfg, Tenant: cfg.Tenants[0], SourceID: "hot.0000", Start: groupStart, End: groupEnd, Now: func() time.Time { return now }}
	if _, err := audit.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "shards") {
		t.Errorf("audit: %v", err)
	}
	if err := cfg.ReadOverlap(context.Background(), cfg.Tenants[0], "hot.0000", groupStart, groupEnd, nil); !errors.Is(err, errShardedHistory) {
		t.Errorf("overlap: %v", err)
	}
	if err := checkHistoryContract(archiveContract(cfg), cfg, cfg); !errors.Is(err, errShardedHistory) {
		t.Errorf("import: %v", err)
	}
}

// A backfill of a shard adds the series of that shard alone.
func TestBackfillOfAShard(t *testing.T) {
	source := &groupSource{series: namedSeries("a1", "b1"), samples: 10}
	cfg := shardedConfig(t, source, &seriesgroup.Node{Label: "__name__", Prefixes: []string{"a"}})
	a, _ := newSQLiteArchiver(t, cfg)
	ctx := context.Background()
	now := time.UnixMilli(groupEnd).Add(cfg.Age)
	if result, err := a.RunPass(ctx, now); err != nil || result.CommittedWindows != 2 {
		t.Fatalf("%+v: %v", result, err)
	}
	source.series = append(source.series, namedSeries("a2", "b2", "b3")...)
	b := &Backfiller{Store: a.Store, Catalog: a.Catalog, Config: cfg, Tenant: cfg.Tenants[0], SourceID: "hot.0001", Start: groupStart, End: groupEnd, now: func() time.Time { return now }}
	if result, err := b.Run(ctx); err != nil || result.AddedSeries != 2 {
		t.Fatalf("%s%+v: %v", shardProperty, result, err)
	}
}

// hangingSource does not answer the requests to one host.
type hangingSource struct {
	*groupSource
	hangs    map[string]bool
	requests map[string]int
}

func (s *hangingSource) RoundTrip(r *http.Request) (*http.Response, error) {
	s.requests[r.URL.Host]++
	if s.hangs[r.URL.Host] {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return s.groupSource.RoundTrip(r)
}

// Shards that wait for one source delay the other sources by a few timeouts, not
// by one for each shard, and each of them has its turn.
func TestStalledShardsDoNotDelayOtherSources(t *testing.T) {
	series := &groupSource{series: namedSeries("a", "b", "c", "d", "e", "f", "g", "h"), samples: 10}
	source := &hangingSource{series, map[string]bool{"source.invalid": true}, map[string]int{}}
	var tree *seriesgroup.Node
	for _, name := range []string{"g", "f", "e", "d", "c", "b", "a"} {
		tree = &seriesgroup.Node{Label: "__name__", Prefixes: []string{name}, Without: tree}
	}
	cfg := shardedConfig(t, series, tree)
	cfg.HTTPClient = &http.Client{Transport: source}
	cfg.Sources = append(cfg.Sources, Source{ID: "zz", URL: "http://healthy.invalid"})
	a, _ := newSQLiteArchiver(t, cfg)
	a.WindowTimeout, a.RetryInterval = 50*time.Millisecond, time.Millisecond
	tried := map[string]int{}
	a.OnWindowFailure = func(_, source string, _ error) { tried[source]++ }
	now := time.UnixMilli(groupEnd).Add(cfg.Age)
	for pass := 1; pass <= 3; pass++ {
		result, err := a.RunPass(t.Context(), now.Add(time.Duration(pass)*time.Second))
		if err == nil || result.CommittedWindows != map[int]int{1: 1}[pass] {
			t.Fatalf("pass %d: %+v %v", pass, result, err)
		}
		if n := source.requests["source.invalid"]; n != pass*maxStalls {
			t.Fatalf("pass %d: %d requests to the hanging source", pass, n)
		}
	}
	if len(tried) != 8 {
		t.Fatalf("the stalled shards did not take turns: %v", tried)
	}
	source.hangs = nil
	if result, err := a.RunPass(t.Context(), now.Add(time.Minute)); err != nil || result.CommittedWindows != 8 {
		t.Fatalf("after the recovery: %+v %v", result, err)
	}
}

func TestErrorOfAPassWithManyFailures(t *testing.T) {
	var failures []error
	for i := range 1000 {
		failures = append(failures, fmt.Errorf("stream %d", i))
	}
	err := joinFailures(append(failures, catalog.ErrLeaseLost))
	if !errors.Is(err, catalog.ErrLeaseLost) || !strings.Contains(err.Error(), "990 more streams failed") || strings.Count(err.Error(), "\n") != 11 {
		t.Fatal(err)
	}
}

func publishedIndex(t *testing.T, store interface {
	Get(context.Context, string) ([]byte, error)
}, ref catalog.PackRef) *pack.Index {
	t.Helper()
	data, err := store.Get(context.Background(), ref.IndexKey)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := pack.ParseIndex(data, pack.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	return idx
}
