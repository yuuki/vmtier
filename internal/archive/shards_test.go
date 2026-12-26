package archive

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/cold"
	"github.com/yuuki/vmtier/internal/gateway"
	"github.com/yuuki/vmtier/internal/objectstore"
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

// recordingRepository keeps the sources and the packs of the last plan.
type recordingRepository struct {
	catalog.Repository
	sources []string
	packs   []catalog.PackRef
}

func (r *recordingRepository) Select(ctx context.Context, sel catalog.Selection) (catalog.QueryPlan, error) {
	plan, err := r.Repository.Select(ctx, sel)
	r.sources, r.packs = nil, nil
	for _, w := range plan.Windows {
		r.sources = append(r.sources, strings.TrimPrefix(w.SourceID, "hot.000"))
		r.packs = append(r.packs, w.Packs...)
	}
	return plan, err
}

func shardReader(a *Archiver, cfg Config, catalogPath string) (*cold.Reader, *recordingRepository) {
	repository := &recordingRepository{Repository: a.Catalog}
	contract := archiveContract(cfg)
	reader := &cold.Reader{Store: a.Store, Repository: repository, Tenants: map[string]bool{cfg.Tenants[0]: true}, SourceFingerprints: map[string]string{},
		BlobLocator:    catalog.BlobLocator{Type: "local", Path: filepath.Join(filepath.Dir(catalogPath), "blobs")},
		ShardedSources: contract.ShardedSources, CoverageStart: cfg.CoverageStart, DedupMS: 1, LatenessMS: cfg.Lateness.Milliseconds(), Age: cfg.Age, Window: cfg.Window}
	for _, s := range contract.Sources {
		reader.Sources, reader.SourceFingerprints[s.ID] = append(reader.Sources, s.ID), s.Fingerprint
	}
	return reader, repository
}

// A query reads only the shards that can have its series, and finds every one.
func TestQueriesReadTheirShards(t *testing.T) {
	const property = "\n=== VERIFICATION FAILURE (shards) ===\nproperty: S-SHARD-2 LeftOutShardHasNoMatch\n"
	source := &groupSource{samples: 10}
	for i := range 24 {
		source.series = append(source.series, map[string]string{"__name__": fmt.Sprintf("%c%d", 'a'+i%4, i/12), "host": fmt.Sprintf("%c%d", 'x'+i%3, i)})
	}
	source.series = append(source.series, map[string]string{"job": "nameless"}, map[string]string{"__name__": "a0"})
	// The shards: a* and b* with host x*, other a* and b*, c*, the rest.
	cfg := shardedConfig(t, source, &seriesgroup.Node{Label: "__name__", Prefixes: []string{"a", "b"},
		With: &seriesgroup.Node{Label: "host", Prefixes: []string{"x"}}, Without: &seriesgroup.Node{Label: "__name__", Prefixes: []string{"c"}}})
	a, catalogPath := newSQLiteArchiver(t, cfg)
	if result, err := a.RunPass(t.Context(), time.UnixMilli(groupEnd).Add(cfg.Age)); err != nil || result.CommittedWindows != 4 {
		t.Fatalf("%+v: %v", result, err)
	}
	reader, repository := shardReader(a, cfg, catalogPath)
	is := func(key, value string) storage.TagFilter {
		return storage.TagFilter{Key: []byte(key), Value: []byte(value)}
	}
	re := func(key, value string) storage.TagFilter {
		return storage.TagFilter{Key: []byte(key), Value: []byte(value), IsRegexp: true}
	}
	not := func(f storage.TagFilter) storage.TagFilter { f.IsNegative = true; return f }
	for _, c := range []struct {
		filters [][]storage.TagFilter
		shards  string
	}{
		{nil, "0 1 2 3"},
		{[][]storage.TagFilter{{is("", "a0")}}, "0 1"},
		{[][]storage.TagFilter{{is("", "a0"), is("host", "x0")}}, "0"},
		{[][]storage.TagFilter{{is("", "b0"), is("host", "")}}, "1"},
		{[][]storage.TagFilter{{is("", "a0"), re("host", "x.*")}}, "0 1"},
		{[][]storage.TagFilter{{is("", "c1")}}, "2"},
		{[][]storage.TagFilter{{re("", "c0|d1")}}, "2 3"},
		{[][]storage.TagFilter{{re("", "c.*")}}, "0 1 2 3"},
		{[][]storage.TagFilter{{is("", "")}}, "3"},
		{[][]storage.TagFilter{{not(re("", ".*"))}}, "3"},
		{[][]storage.TagFilter{{not(is("", "a0"))}}, "0 1 2 3"},
		{[][]storage.TagFilter{{is("", "c0")}, {is("", "d0")}}, "2 3"},
		{[][]storage.TagFilter{{is("", "d0")}, {is("host", "x0")}}, "0 2 3"},
		{[][]storage.TagFilter{{is("", "c0"), is("", "d0")}}, ""},
		{[][]storage.TagFilter{{is("", "missing")}}, "3"},
	} {
		blocks, err := reader.Search(t.Context(), &storage.SearchQuery{AccountID: 7, ProjectID: 3, MinTimestamp: groupStart, MaxTimestamp: groupEnd - 1, TagFilterss: c.filters})
		if err != nil {
			t.Fatalf("%s%v: %v", property, c.filters, err)
		}
		found := map[string]bool{}
		for _, b := range blocks {
			found[string(b.MetricName)] = true
		}
		matcher, err := gateway.CompileMatcher(c.filters)
		if err != nil {
			t.Fatal(err)
		}
		for _, labels := range source.series {
			name := string(pack.MetricName(pack.Tenant{AccountID: 7, ProjectID: 3}, labels).Marshal(nil))
			if found[name] != matcher.MatchLabels(labels) {
				t.Errorf("%s%v: series %v found: %v", property, c.filters, labels, found[name])
			}
			delete(found, name)
		}
		if len(found) != 0 {
			t.Errorf("%s%v: %d unknown series", property, c.filters, len(found))
		}
		if got := strings.Join(repository.sources, " "); got != c.shards {
			t.Errorf("%v: shards %s, want %s", c.filters, got, c.shards)
		}
	}
}

// A shard that is behind fails also the queries that leave it out.
func TestQueryRequiresTheCoverageOfEveryShard(t *testing.T) {
	cfg := shardedConfig(t, &groupSource{samples: 10}, &seriesgroup.Node{Label: "__name__", Prefixes: []string{"a"}})
	a, catalogPath := newSQLiteArchiver(t, cfg)
	reader, repository := shardReader(a, cfg, catalogPath)
	query := &storage.SearchQuery{AccountID: 7, ProjectID: 3, MinTimestamp: groupStart, MaxTimestamp: groupEnd - 1,
		TagFilterss: [][]storage.TagFilter{{{Value: []byte("a0")}}}}
	for generation, shard := range []string{"hot.0000", "hot.0001"} {
		state, err := a.Catalog.Status(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Catalog.(*catalog.SQLite).PublishWindow(t.Context(), state.Generation, catalog.Publication{Tenant: cfg.Tenants[0], SourceID: shard, Start: groupStart, End: groupEnd}); err != nil {
			t.Fatal(err)
		}
		_, err = reader.Search(t.Context(), query)
		if behind := generation == 0; behind != (err != nil && strings.Contains(err.Error(), "unarchived required interval")) || !behind && err != nil {
			t.Fatalf("after %s: %v", shard, err)
		}
		if got := strings.Join(repository.sources, " "); got != "0" {
			t.Fatalf("shards %s", got)
		}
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
	// Long enough for the healthy source on a busy machine.
	a.WindowTimeout, a.RetryInterval = 250*time.Millisecond, time.Millisecond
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
	source.hangs, a.WindowTimeout = nil, time.Minute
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

func auditedShards(t *testing.T, source *groupSource) *Auditor {
	t.Helper()
	cfg := shardedConfig(t, source, &seriesgroup.Node{Label: "__name__", Prefixes: []string{"a", "b"},
		With: &seriesgroup.Node{Label: "host", Prefixes: []string{"x"}}})
	a, _ := newSQLiteArchiver(t, cfg)
	return auditOf(t, a, cfg, "hot")
}

func shardSeries() []map[string]string {
	var series []map[string]string
	for i := range 40 {
		series = append(series, map[string]string{"__name__": fmt.Sprintf("%c%d", 'a'+i%4, i/8), "host": fmt.Sprintf("%c%d", 'x'+i%3, i)})
	}
	return append(series, map[string]string{"job": "nameless"}, map[string]string{"__name__": "a"})
}

// The audit compares the lists of the source with all shards together, and
// finds a series that belongs to any of them.
func TestAuditOfShards(t *testing.T) {
	source := &groupSource{series: shardSeries(), samples: 10}
	audit := auditedShards(t, source)
	result, err := audit.Run(context.Background())
	if err != nil || !result.Complete || result.Shards != 3 || len(result.Windows) != 1 || result.Windows[0].PublishedSeries != 42 || result.Windows[0].ListedSeries != 42 {
		t.Fatalf("%+v: %v", result, err)
	}
	missing := []map[string]string{{"__name__": "a0", "host": "x"}, {"__name__": "b0"}, {"__name__": "z"}, {"job": "other"}}
	shards := []string{"hot.0000", "hot.0001", "hot.0002", "hot.0002"}
	source.series = append(slices.Clone(source.series), missing...)
	result, err = audit.Run(context.Background())
	if !errors.Is(err, ErrSeriesMissing) || !result.Complete || result.MissingSeries != len(missing) {
		t.Fatalf("%+v: %v", result, err)
	}
	for i, labels := range missing {
		if !slices.ContainsFunc(result.Windows[0].Examples, func(m MissingSeries) bool {
			return maps.Equal(m.Labels, labels) && m.Shard == shards[i]
		}) {
			t.Errorf("%v of %s is not in %+v", labels, shards[i], result.Windows[0].Examples)
		}
	}

	for name, tc := range map[string]struct {
		change func(*Auditor)
		want   string
	}{
		"one shard": {func(a *Auditor) { a.SourceID = "hot.0001" }, "audit all shards of source hot together"},
		"a shard without a window": {func(a *Auditor) {
			a.Catalog = lostShard{a.Catalog, "hot.0002"}
		}, "source hot.0002: no window is published"},
	} {
		changed := *audit
		tc.change(&changed)
		if result, err := changed.Run(context.Background()); err == nil || !strings.Contains(err.Error(), tc.want) || result.Complete || len(result.Windows) != 0 {
			t.Errorf("%s: %+v: %v", name, result, err)
		}
	}
}

// A series in a shard whose conditions it does not meet can be in two shards.
func TestAuditFindsSeriesInAnotherShard(t *testing.T) {
	audit := auditedShards(t, &groupSource{series: shardSeries(), samples: 10})
	sources := audit.Config.Sources
	sources[0].Shard, sources[1].Shard = sources[1].Shard, sources[0].Shard
	result, err := audit.Run(context.Background())
	incomplete(t, result, err, "in the shard hot.0000 do not meet its conditions")
	if result.MissingSeries != 0 || result.Windows[0].ProblemCount != 2 {
		t.Fatalf("%+v", result)
	}
}

// lostShard has no windows of one shard.
type lostShard struct {
	catalog.Repository
	shard string
}

func (c lostShard) Select(ctx context.Context, q catalog.Selection) (catalog.QueryPlan, error) {
	plan, err := c.Repository.Select(ctx, q)
	if q.SourceID != c.shard {
		return plan, err
	}
	plan.Windows = nil
	return plan, err
}

// One shard has one window for both hours, as a compaction leaves it, and the
// other shards have two. Each hour is audited alone.
func TestAuditOfShardsWithOtherBounds(t *testing.T) {
	source := &groupSource{series: shardSeries(), samples: 10}
	audit := auditedShards(t, source)
	end := groupEnd + 3_600_000
	audit.Now = func() time.Time { return time.UnixMilli(end).Add(audit.Config.Age) }
	audit.End = end
	// The second hour has no samples, but is in the same index of a day.
	source.silent = func(labels map[string]string) bool { return labels["host"] != "late" }
	compacted := &compactedShard{Repository: audit.Catalog, store: audit.Store, shard: "hot.0001", end: end, t: t}
	audit.Catalog = compacted
	result, err := audit.Run(context.Background())
	if err != nil || len(result.Windows) != 2 || result.Windows[0].EndMS != groupEnd || result.Windows[1].EndMS != end {
		t.Fatalf("%+v: %v", result, err)
	}
	// The long window holds 20 series minus those of the first shard, and all
	// their blocks are in the first hour.
	if first, second := result.Windows[0].PublishedSeries, result.Windows[1].PublishedSeries; first != 42 || second != 0 {
		t.Fatalf("published series: %d and %d", first, second)
	}
	source.series = append(slices.Clone(source.series), map[string]string{"__name__": "b0", "host": "late"})
	result, err = audit.Run(context.Background())
	if !errors.Is(err, ErrSeriesMissing) || !result.Complete || result.Windows[0].Missing != 1 || result.Windows[0].Examples[0].Shard != "hot.0001" {
		t.Fatalf("%+v: %v", result, err)
	}
	// A series with samples in the second hour has a block there or is missing.
	silent := source.silent
	source.silent = func(labels map[string]string) bool { return silent(labels) && labels["__name__"] != "b0" }
	if result, err = audit.Run(context.Background()); !errors.Is(err, ErrSeriesMissing) || result.Windows[1].Missing < 2 {
		t.Fatalf("%+v: %v", result, err)
	}
}

// compactedShard has the published first hour. In the second hour the shards
// have an empty window, and one shard has a single window for both hours.
type compactedShard struct {
	catalog.Repository
	store objectstore.BlobStore
	shard string
	end   int64
	t     *testing.T
}

func (c *compactedShard) Select(ctx context.Context, q catalog.Selection) (catalog.QueryPlan, error) {
	first := q
	first.Start, first.End = groupStart, groupStart+1
	plan, err := c.Repository.Select(ctx, first)
	if err != nil {
		return plan, err
	}
	w := &plan.Windows[0]
	if q.SourceID != c.shard {
		if q.Start >= groupEnd {
			w.Start, w.End, w.Packs = groupEnd, c.end, nil
		}
		return plan, nil
	}
	w.End = c.end
	for i, ref := range w.Packs {
		idx := publishedIndex(c.t, c.store, ref)
		idx.End = c.end
		data, err := pack.MarshalBinaryIndex(idx, pack.Limits{})
		if err != nil {
			c.t.Fatal(err)
		}
		ref.IndexKey, ref.IndexBytes, ref.IndexSHA256 = "long/"+ref.IndexKey, int64(len(data)), pack.Sum(data)
		if _, err := c.store.Get(ctx, ref.IndexKey); err != nil {
			if err := c.store.Put(ctx, ref.IndexKey, data); err != nil {
				c.t.Fatal(err)
			}
		}
		w.Packs[i] = ref
	}
	return plan, nil
}

// A window of any shard can be replaced during the audit.
func TestAuditFollowsAReplacedShard(t *testing.T) {
	source := &groupSource{series: shardSeries(), samples: 10}
	audit := auditedShards(t, source)
	repository := &replacedShard{Repository: audit.Catalog, shard: "hot.0002"}
	audit.Catalog = repository
	if result, err := audit.Run(context.Background()); err != nil || !result.Complete || result.Windows[0].PublishedSeries != 42 || repository.selects < 4 {
		t.Fatalf("%d selections, %+v: %v", repository.selects, result, err)
	}
}

// replacedShard gives a shard without packs at the second read, the first one
// that the audit uses.
type replacedShard struct {
	catalog.Repository
	shard   string
	selects int
}

func (r *replacedShard) Select(ctx context.Context, q catalog.Selection) (catalog.QueryPlan, error) {
	plan, err := r.Repository.Select(ctx, q)
	if err == nil && q.SourceID == r.shard {
		if r.selects++; r.selects == 2 {
			plan.Windows[0].Packs = nil
		}
	}
	return plan, err
}

// Another source can have an ID like that of a shard, and series that are
// missing in the shards. They do not hide the missing ones.
func TestAuditOfShardsLeavesOutOtherSources(t *testing.T) {
	hot, other := &groupSource{series: shardSeries(), samples: 10}, &groupSource{series: shardSeries(), samples: 10}
	extra := map[string]string{"__name__": "z"}
	other.series = append(other.series, extra)
	cfg := shardedConfig(t, hot, &seriesgroup.Node{Label: "__name__", Prefixes: []string{"a", "b"}})
	cfg.Sources = append(cfg.Sources, Source{ID: "hot.0007", URL: "http://other.invalid"})
	cfg.HTTPClient = &http.Client{Transport: hostSources{"source.invalid": hot, "other.invalid": other}}
	a, _ := newSQLiteArchiver(t, cfg)
	for _, id := range []string{"hot.0007", "hot"} {
		hot.series = shardSeries()
		if result, err := auditOf(t, a, cfg, id).Run(context.Background()); err != nil || !result.Complete {
			t.Fatalf("%s: %+v: %v", id, result, err)
		}
	}
	hot.series = append(hot.series, extra)
	if result, err := auditOf(t, a, cfg, "hot").Run(context.Background()); !errors.Is(err, ErrSeriesMissing) || result.MissingSeries != 1 {
		t.Fatalf("%+v: %v", result, err)
	}
}

type hostSources map[string]*groupSource

func (s hostSources) RoundTrip(r *http.Request) (*http.Response, error) {
	return s[r.URL.Host].RoundTrip(r)
}
