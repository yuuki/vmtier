package archive

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/gateway"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

// A query reads only the packs whose metric names include one of its own, and finds
// every series.
func TestQueriesReadTheirPacks(t *testing.T) {
	const property = "\n=== VERIFICATION FAILURE (names) ===\nproperty: S-READ-6 LeftOutPackHasNoMatch\n"
	source := &groupSource{samples: 10, series: []map[string]string{{"job": "nameless"}}}
	for i := range 23 {
		source.series = append(source.series, map[string]string{"__name__": fmt.Sprintf("m%02d", i/2), "host": fmt.Sprint(i)})
	}
	cfg := shardedConfig(t, source, &seriesgroup.Node{Label: "__name__", Prefixes: []string{"m0"}})
	cfg.MaxSamples, cfg.PackLimits.MaxBlocks = 1000, 4
	a, catalogPath := newSQLiteArchiver(t, cfg)
	if result, err := a.RunPass(t.Context(), time.UnixMilli(groupEnd).Add(cfg.Age)); err != nil || result.CommittedWindows != 2 {
		t.Fatalf("%+v: %v", result, err)
	}
	reader, repository := shardReader(a, cfg, catalogPath)
	search := func(filters ...[]storage.TagFilter) (found map[string]bool, packs int) {
		t.Helper()
		blocks, err := reader.Search(t.Context(), &storage.SearchQuery{AccountID: 7, ProjectID: 3, MinTimestamp: groupStart, MaxTimestamp: groupEnd - 1, TagFilterss: filters})
		if err != nil {
			t.Fatalf("%s%v: %v", property, filters, err)
		}
		found = map[string]bool{}
		for _, b := range blocks {
			found[string(b.MetricName)] = true
		}
		return found, len(repository.packs)
	}
	_, all := search()
	for _, ref := range repository.packs {
		if idx := publishedIndex(t, a.Store, ref); !ref.Names.Recorded || !ref.Names.Agree(idx.Series) {
			t.Errorf("%spack with %d series has the names %+v", property, len(idx.Series), ref.Names)
		}
	}
	name := func(value string) []storage.TagFilter { return []storage.TagFilter{{Value: []byte(value)}} }
	either := []storage.TagFilter{{Value: []byte("m03|m09"), IsRegexp: true}}
	least := all
	for i := range 13 {
		first, second := name(fmt.Sprintf("m%02d", i)), name(fmt.Sprintf("m%02d", 11-min(i, 11)))
		for _, filters := range [][][]storage.TagFilter{{first}, {first, second}, {name("")}, {either}, {first, {{Key: []byte("host"), Value: []byte("5")}}}} {
			found, packs := search(filters...)
			least = min(least, packs)
			matcher, err := gateway.CompileMatcher(filters)
			if err != nil {
				t.Fatal(err)
			}
			for _, labels := range source.series {
				key := string(pack.MetricName(pack.Tenant{AccountID: 7, ProjectID: 3}, labels).Marshal(nil))
				if found[key] != matcher.MatchLabels(labels) {
					t.Errorf("%s%v: series %v found: %v", property, filters, labels, found[key])
				}
				delete(found, key)
			}
			if len(found) != 0 {
				t.Errorf("%s%v: %d unknown series", property, filters, len(found))
			}
		}
	}
	if all < 6 || least > 1 {
		t.Errorf("%d packs, at least %d read", all, least)
	}
	if got := strings.Join(repository.sources, " "); got != "0 1" {
		t.Errorf("shards %s", got)
	}
}

// A committed pack and a pack that was read back must have the names that the
// catalog records, because the digest covers a wrong range too.
func TestRecordedNamesMustAgreeWithTheIndex(t *testing.T) {
	tenant := pack.Tenant{AccountID: 7, ProjectID: 3}
	w := catalog.Window{Tenant: tenant.String(), Start: groupStart, End: groupEnd}
	var series []pack.CompactedSeries
	for _, name := range []string{"a", "c"} {
		labels := map[string]string{"__name__": name}
		series = append(series, pack.CompactedSeries{Labels: labels, NativeName: pack.MetricName(tenant, labels).MarshalNoAccountIDProjectID(nil), Samples: []pack.DecimalSample{pack.DecimalSampleFromFloat(groupStart, 1)}})
	}
	_, err := pack.BuildCompactedPacks(tenant, w.Start, w.End, series, pack.DefaultLimits(), 1, func(idx *pack.Index, data []byte) error {
		index, err := pack.MarshalIndex(idx, pack.DefaultLimits())
		if err != nil {
			return err
		}
		for _, c := range []struct {
			names catalog.NameRange
			ok    bool
		}{
			{catalog.NameRange{Recorded: true, Min: "a", Max: "c"}, true},
			{catalog.NameRange{}, true},
			{catalog.NameRange{Recorded: true, Min: "a", Max: "b"}, false},
		} {
			ref := catalog.PackRef{DataBytes: idx.Size, DataSHA256: idx.SHA256, Names: c.names}
			if got := indexAgrees(idx, tenant, w, ref); got != c.ok {
				t.Errorf("committed pack with %+v: %v", c.names, got)
			}
			if err := verifyReadBackPack(tenant, w.Start, w.End, ref, index, data, newWindowVerifier(nil, nil, w.Start, w.End)); (err == nil) != c.ok {
				t.Errorf("read back pack with %+v: %v", c.names, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
