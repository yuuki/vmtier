package seriesgroup

import (
	"context"
	"fmt"
	"math/rand"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/prompb"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/VictoriaMetrics/metricsql"

	"github.com/yuuki/vmtier/internal/pack"
)

// stockIndex is the storage engine of the pinned VictoriaMetrics with one
// sample for each series.
type stockIndex struct {
	storage *storage.Storage
	series  map[string]map[string]string
	now     int64
}

func openStockIndex(t *testing.T, series []map[string]string, globalIndex bool) *stockIndex {
	t.Helper()
	x := &stockIndex{storage: storage.MustOpenStorage(t.TempDir(), storage.OpenOptions{Retention: 90 * 24 * time.Hour, DisablePerDayIndex: globalIndex}), series: map[string]map[string]string{}, now: time.Now().UnixMilli()}
	t.Cleanup(x.storage.MustClose)
	var rows []storage.MetricRow
	for _, labels := range series {
		var raw []prompb.Label
		for name, value := range labels {
			raw = append(raw, prompb.Label{Name: name, Value: value})
		}
		if name := nativeName(labels); x.series[name] == nil {
			x.series[name] = labels
			rows = append(rows, storage.MetricRow{MetricNameRaw: storage.MarshalMetricNameRaw(nil, 1, 2, raw), Timestamp: x.now, Value: 1})
		}
	}
	x.storage.AddRows(rows, 64)
	x.storage.DebugFlush()
	return x
}

// search parses a selector as vmselect does and returns the names that the
// engine finds, in days days.
func (x *stockIndex) search(t *testing.T, selector string, days int64) []string {
	t.Helper()
	expr, err := metricsql.Parse("{" + selector + "}")
	if err != nil {
		t.Fatalf("parse %s: %v", selector, err)
	}
	me, ok := expr.(*metricsql.MetricExpr)
	if !ok {
		t.Fatalf("selector %s is a %T", selector, expr)
	}
	var filters []*storage.TagFilters
	for _, group := range me.LabelFilterss {
		tfs := storage.NewTagFilters(1, 2)
		for _, f := range group {
			key := []byte(f.Label)
			if f.Label == NameLabel {
				key = nil
			}
			if err := tfs.Add(key, []byte(f.Value), f.IsNegative, f.IsRegexp); err != nil {
				t.Fatalf("filter %s: %v", selector, err)
			}
		}
		filters = append(filters, tfs)
	}
	names, err := x.storage.SearchMetricNames(context.Background(), nil, filters, storage.TimeRange{MinTimestamp: x.now - days*24*time.Hour.Milliseconds(), MaxTimestamp: x.now}, 1e6)
	if err != nil {
		t.Fatalf("search %s: %v", selector, err)
	}
	for i, name := range names {
		// The engine has its own order of labels.
		var mn storage.MetricName
		if err := mn.UnmarshalString(name); err != nil {
			t.Fatal(err)
		}
		labels := map[string]string{NameLabel: string(mn.MetricGroup)}
		for _, tag := range mn.Tags {
			labels[string(tag.Key)] = string(tag.Value)
		}
		names[i] = nativeName(labels)
	}
	slices.Sort(names)
	return names
}

func nativeName(labels map[string]string) string {
	return string(pack.MetricName(pack.Tenant{AccountID: 1, ProjectID: 2}, labels).Marshal(nil))
}

func (x *stockIndex) want(g Group) []string {
	var names []string
	for name, labels := range x.series {
		if g.Matches(labels) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// The pinned storage engine must select exactly the series for which Matches is
// true, for a predicate and for its negation. The engine searches the index of
// each day of a range. It uses its index of a whole month only when the index of
// the days is disabled, and that search is covered as well.
func TestStockIndexSelectsTheSeriesOfEachGroup(t *testing.T) {
	for name, globalIndex := range map[string]bool{"days": false, "month": true} {
		t.Run(name, func(t *testing.T) { testStockIndex(t, globalIndex) })
	}
}

func testStockIndex(t *testing.T, globalIndex bool) {
	r := rand.New(rand.NewSource(2))
	var series []map[string]string
	for range 1500 {
		if labels := randomSeries(r); len(labels) > 0 {
			series = append(series, labels)
		}
	}
	x := openStockIndex(t, series, globalIndex)
	if got := x.search(t, Group(nil).Selector(), 0); len(got) != len(x.series) {
		t.Fatalf("the source has %d of %d series", len(got), len(x.series))
	}
	some := 0
	check := func(groups []Group) {
		t.Helper()
		for _, g := range groups {
			want := x.want(g)
			if len(want) > 0 && len(want) < len(x.series) {
				some++
			}
			for _, days := range []int64{0, 45} {
				if got := x.search(t, g.Selector(), days); !slices.Equal(got, want) {
					t.Fatalf("%d days, %s: the source selects %d series, the group has %d", days, g.Selector(), len(got), len(want))
				}
			}
		}
	}
	for i := range 400 {
		prefixes := randomPrefixes(r, 1+r.Intn(5))
		if i%20 == 0 {
			prefixes = manyPrefixes(r)
		}
		groups, err := (&Node{Label: labelNames[r.Intn(len(labelNames))], Prefixes: prefixes}).Groups()
		if err != nil {
			t.Fatal(err)
		}
		check(groups)
	}
	for i := range 45 {
		tree := randomTree(r, 4)
		if i%9 == 0 {
			// Many conditions in one selector.
			for range 12 {
				tree = &Node{Label: labelNames[r.Intn(len(labelNames))], Prefixes: randomPrefixes(r, 1), Without: tree}
			}
		}
		groups, err := tree.Groups()
		if err != nil {
			t.Fatal(err)
		}
		check(groups)
	}
	if some < 500 {
		t.Fatalf("only %d groups have a part of the series", some)
	}
}

// manyPrefixes returns more alternatives than the 100 that the engine expands.
// Some of them select series.
func manyPrefixes(r *rand.Rand) []string {
	var out []string
	for i := range 130 {
		out = append(out, fmt.Sprintf("n%03d", i))
	}
	for _, p := range randomPrefixes(r, 20) {
		if p[0] != 'n' {
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}

// These are the reasons for the narrow form of the predicates. If one of them
// changes with the pin, the form can be reconsidered.
func TestStockIndexDoesNotComplementEveryExpression(t *testing.T) {
	x := openStockIndex(t, []map[string]string{{NameLabel: "with", "job": "a"}, {NameLabel: "without"}, {NameLabel: "invalid", "job": "\xff"}, {NameLabel: "escaped", "job": "\x00"}, {NameLabel: "text", "job": `C:\x01\log`}, {NameLabel: "other text", "job": `C:\x001`}}, false)
	for _, tc := range []struct {
		filter string
		want   int
	}{
		// A series without the label is in both halves.
		{`job=~".*"`, 6}, {`job!~".*"`, 1},
		// An invalid byte matches the replacement character.
		{fmt.Sprintf("job=~%q", "(\ufffd|b).*"), 1},
		// The value "\x00" is on the wrong side of both halves.
		{fmt.Sprintf("job=~%q", "(\x01|b).*"), 1}, {fmt.Sprintf("job!~%q", "(\x01|b).*"), 5},
	} {
		if got := x.search(t, tc.filter, 0); len(got) != tc.want {
			t.Errorf("%s selects %d series, want %d", tc.filter, len(got), tc.want)
		}
	}
	// A quoted backslash before x01 is read as the escape of the byte 1, and
	// the search finds the text \x001 instead of \x01.
	got := x.search(t, fmt.Sprintf("job=~%q", regexp.QuoteMeta(`C:\x01`)+".*|b.*"), 0)
	if want := nativeName(map[string]string{NameLabel: "other text", "job": `C:\x001`}); !slices.Equal(got, []string{want}) {
		t.Errorf("the text of an escape selects %q", got)
	}
}
