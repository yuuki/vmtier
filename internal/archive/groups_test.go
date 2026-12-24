package archive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/VictoriaMetrics/metricsql"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

const (
	groupStart = int64(1_699_920_000_000) // 2023-11-14 00:00 UTC
	groupEnd   = groupStart + 3_600_000
)

// groupSource serves the series that match the selector of each request, with
// samples one second apart, and counts its requests.
type groupSource struct {
	series  []map[string]string
	samples int
	// scales gives the blocks of a series scales with no common one, so that
	// the series is not normalizable.
	scales func(labels map[string]string) bool
	// export replaces the series of an export.
	export func(matching []map[string]string) []map[string]string
	// refuse answers a request with an error of the source.
	refuse  func(path string, matching int) (status int, message string)
	exports [][]map[string]string
	index   int
}

// matching evaluates a selector as the source does: a missing label is empty,
// and a regular expression is anchored.
func (s *groupSource) matching(selector string) []map[string]string {
	if selector == "" {
		return s.series
	}
	expr, err := metricsql.Parse(selector)
	if err != nil {
		panic(err)
	}
	compiled := map[string]*regexp.Regexp{}
	for _, filters := range expr.(*metricsql.MetricExpr).LabelFilterss {
		for _, f := range filters {
			if f.IsRegexp && compiled[f.Value] == nil {
				compiled[f.Value] = regexp.MustCompile("^(?:" + f.Value + ")$")
			}
		}
	}
	var out []map[string]string
	for _, labels := range s.series {
		if slices.ContainsFunc(expr.(*metricsql.MetricExpr).LabelFilterss, func(filters []metricsql.LabelFilter) bool {
			return !slices.ContainsFunc(filters, func(f metricsql.LabelFilter) bool {
				matches := labels[f.Label] == f.Value
				if f.IsRegexp {
					matches = compiled[f.Value].MatchString(labels[f.Label])
				}
				return matches == f.IsNegative
			})
		}) {
			out = append(out, labels)
		}
	}
	return out
}

var rollupArgument = regexp.MustCompile(`^(?:(\w+)\()?(\{.*\})\[\d+ms\](?:\) keep_metric_names)?$`)

func (s *groupSource) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	q := r.URL.Query()
	path := r.URL.Path[strings.LastIndex(r.URL.Path, "/v1/")+4:]
	function, selector := "", q.Get("match[]")
	if path == "query" {
		m := rollupArgument.FindStringSubmatch(q.Get("query"))
		if m == nil {
			return nil, fmt.Errorf("unexpected query %q", q.Get("query"))
		}
		function, selector = m[1], m[2]
	}
	matching := s.matching(selector)
	respond := func(status int, contentType string, body []byte) (*http.Response, error) {
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(bytes.NewReader(body))}, nil
	}
	if s.refuse != nil {
		if status, message := s.refuse(path, len(matching)); status != 0 {
			return respond(status, "application/json", []byte(message))
		}
	}
	switch path {
	case "export/native":
		if s.export != nil {
			matching = s.export(matching)
		}
		s.exports = append(s.exports, matching)
		return respond(http.StatusOK, "VictoriaMetrics/native", s.native(matching))
	case "status/tsdb":
		s.index++
		if q.Get("date") != "2023-11-14" {
			return nil, fmt.Errorf("unexpected date %q", q.Get("date"))
		}
		return respond(http.StatusOK, "application/json", indexStatistics(matching, q.Get("focusLabel")))
	case "query":
		return respond(http.StatusOK, "application/json", s.answer(function, matching))
	}
	return nil, fmt.Errorf("unexpected request %q", path)
}

func (s *groupSource) native(series []map[string]string) []byte {
	body := encoding.MarshalInt64(nil, groupStart)
	body = encoding.MarshalInt64(body, groupEnd-1)
	for _, labels := range series {
		name := pack.MetricName(pack.Tenant{}, labels).MarshalNoAccountIDProjectID(nil)
		blocks := []int16{0}
		if s.scales != nil && s.scales(labels) {
			blocks = []int16{0, 40}
		}
		for b, scale := range blocks {
			var ts, values []int64
			for i := b; i < s.samples; i += len(blocks) {
				ts, values = append(ts, groupStart+int64(i)*1000), append(values, 1)
			}
			var block storage.Block
			block.Init(&storage.TSID{}, ts, values, scale, 64)
			payload := block.MarshalPortable(nil)
			body = append(encoding.MarshalUint32(body, uint32(len(name))), name...)
			body = append(encoding.MarshalUint32(body, uint32(len(payload))), payload...)
		}
	}
	return body
}

func (s *groupSource) answer(function string, series []map[string]string) []byte {
	result := []any{}
	for _, labels := range series {
		metric := maps.Clone(labels)
		if metric["__name__"] == "" {
			delete(metric, "__name__")
		}
		switch function {
		case "":
			var values []any
			for i := range s.samples {
				value := "1"
				if i%2 == 1 && s.scales != nil && s.scales(labels) {
					value = "1" + strings.Repeat("0", 40)
				}
				values = append(values, []any{groupStart/1000 + int64(i), value})
			}
			result = append(result, map[string]any{"metric": metric, "values": values})
		case "count_over_time":
			result = append(result, map[string]any{"metric": metric, "value": []any{0, fmt.Sprint(s.samples)}})
		}
	}
	kind := "vector"
	if function == "" {
		kind = "matrix"
	}
	body, _ := json.Marshal(map[string]any{"status": "success", "isPartial": false, "data": map[string]any{"resultType": kind, "result": result}})
	return body
}

// indexStatistics counts series as the pinned VM does: a series without a
// metric name is in no name and not in the total.
func indexStatistics(series []map[string]string, focus string) []byte {
	names, values, byLabel := map[string]int{}, map[string]int{}, map[string]map[string]bool{}
	total := 0
	for _, labels := range series {
		if labels["__name__"] != "" {
			names[labels["__name__"]]++
			total++
		}
		if labels[focus] != "" {
			values[labels[focus]]++
		}
		for k, v := range labels {
			if byLabel[k] == nil {
				byLabel[k] = map[string]bool{}
			}
			byLabel[k][v] = true
		}
	}
	entries := func(counts map[string]int) []weighted {
		out := []weighted{}
		for name, n := range counts {
			out = append(out, weighted{name, int64(n)})
		}
		return out
	}
	labelValues := map[string]int{}
	for k, v := range byLabel {
		labelValues[k] = len(v)
	}
	body, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{
		"totalSeries": total, "seriesCountByMetricName": entries(names),
		"seriesCountByFocusLabelValue": entries(values), "labelValueCountByLabelName": entries(labelValues),
	}})
	return body
}

func (s *groupSource) config(maxSamples int) Config {
	return Config{HTTPClient: &http.Client{Transport: s}, MaxSamples: maxSamples, Groups: &GroupHints{}}
}

// keptSeries is a sink that counts how often each series was kept.
type keptSeries struct {
	kept    map[string]int
	staged  map[string]int
	emitted int
	packs   int
}

func (k *keptSeries) sink() packSink {
	k.kept = map[string]int{}
	return packSink{
		begin: func() { k.staged = map[string]int{} },
		emit: func(idx *pack.Index, _ []byte) error {
			k.emitted++
			for _, s := range idx.Series {
				key, _ := json.Marshal(s.Labels)
				k.staged[string(key)]++
			}
			return nil
		},
		keep: func() error {
			for key, n := range k.staged {
				k.kept[key] += n
			}
			k.packs++
			return nil
		},
	}
}

func (k *keptSeries) build(cfg Config) (windowBuild, error) {
	return buildVerifiedPacks(context.Background(), cfg, Source{ID: "hot", URL: "http://source.invalid"}, pack.Tenant{}, groupStart, groupEnd, k.sink())
}

func (k *keptSeries) requireEachOnce(t *testing.T, series []map[string]string) {
	t.Helper()
	want := map[string]int{}
	for _, labels := range series {
		key, _ := json.Marshal(labels)
		want[string(key)] = 1
	}
	if !maps.Equal(k.kept, want) {
		t.Fatalf("kept %v, want each of %d series once", k.kept, len(want))
	}
}

func namedSeries(names ...string) []map[string]string {
	var out []map[string]string
	for _, name := range names {
		out = append(out, map[string]string{"__name__": name, "job": "a"})
	}
	return out
}

func TestWindowIsBuiltFromGroupsOfSeries(t *testing.T) {
	names := namedSeries("cpu", "cpu_total", "disk", "go_a", "go_b", "go_c", "mem", "net", "up", "日本")
	oneName := []map[string]string{}
	for i := range 9 {
		oneName = append(oneName, map[string]string{"__name__": "x", "instance": fmt.Sprintf("host-%d", i), "job": "a"})
	}
	missing := []map[string]string{{"__name__": "x"}, {"__name__": "x", "zone": "a"}, {"__name__": "", "job": "a"}, {"__name__": "x", "zone": "b"}}
	for name, series := range map[string][]map[string]string{
		"metric names": names, "one metric": oneName, "missing labels": missing,
		"both": slices.Concat(names, oneName),
	} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{series: series, samples: 10}
			cfg := source.config(20) // two series
			var k keptSeries
			build, err := k.build(cfg)
			if err != nil {
				t.Fatal(err)
			}
			k.requireEachOnce(t, series)
			if build.samples != uint64(10*len(series)) || build.stats.StoredSamples != 10*len(series) || build.groups < len(series)/2 || !build.normalized || build.fallback {
				t.Fatalf("%+v", build)
			}
			if k.packs != build.groups || k.emitted != build.packs {
				t.Fatalf("kept %d groups, emitted %d packs: %+v", k.packs, k.emitted, build)
			}
			// The next window starts with the groups of this one.
			source.exports, source.index = nil, 0
			if _, err := k.build(cfg); err != nil {
				t.Fatal(err)
			}
			k.requireEachOnce(t, series)
			if len(source.exports) != build.groups || source.index != 0 {
				t.Fatalf("%d exports and %d index requests for %d groups", len(source.exports), source.index, build.groups)
			}
		})
	}
}

// A window within the limits is exported once, and its source is not asked
// for index statistics.
func TestSmallWindowIsOneGroup(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c"), samples: 10}
	var k keptSeries
	build, err := k.build(source.config(30))
	if err != nil || build.groups != 1 || len(source.exports) != 1 || source.index != 0 {
		t.Fatalf("%+v %d exports %d index: %v", build, len(source.exports), source.index, err)
	}
	k.requireEachOnce(t, source.series)
}

// A group can exceed a limit of the source after its packs were emitted. They
// are not kept, and the parts emit packs of their own.
func TestPacksOfASplitGroupAreNotKept(t *testing.T) {
	for _, message := range []string{
		"the number of matching timeseries exceeds 2; either narrow down the search or increase -search.max* command-line flag values",
		"cannot select more than -search.maxSamplesPerQuery=20 samples; possible solutions: ...",
		"the response contains more than -search.maxResponseSeries=2 time series: 5 series",
		"not enough memory for processing x, which returns 1 data points across 5 time series with 1 points in each time series according to -search.maxMemoryPerQuery=1; requested memory: 2 bytes",
	} {
		source := &groupSource{series: namedSeries("a", "b", "c", "d", "e"), samples: 10}
		source.refuse = func(path string, matching int) (int, string) {
			if path == "query" && matching > 2 {
				return http.StatusUnprocessableEntity, `{"status":"error","error":"` + message + `"}`
			}
			return 0, ""
		}
		var k keptSeries
		build, err := k.build(source.config(1000))
		if err != nil {
			t.Fatal(err)
		}
		k.requireEachOnce(t, source.series)
		if k.emitted <= build.packs {
			t.Fatalf("no pack was emitted before a split: %d emitted, %d kept", k.emitted, build.packs)
		}
	}
}

func TestOtherFailuresDoNotSplit(t *testing.T) {
	for name, message := range map[string]string{
		"duration":    "timeout exceeded during query execution: 30 seconds; increase -search.maxQueryDuration",
		"concurrency": "couldn't start executing the request in 10 seconds, since -search.maxConcurrentRequests=2 concurrent requests are executed",
		"memory":      "not enough memory for processing x; total available memory for concurrent requests: 1 bytes",
		"other":       "cannot fetch data",
	} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{series: namedSeries("a", "b"), samples: 10}
			source.refuse = func(path string, _ int) (int, string) {
				if path == "query" {
					return http.StatusServiceUnavailable, message
				}
				return 0, ""
			}
			var k keptSeries
			_, err := k.build(source.config(1000))
			if err == nil || errors.Is(err, pack.ErrTooLarge) || len(source.exports) != 1 || source.index != 0 || len(k.kept) != 0 {
				t.Fatalf("%d exports, %d index requests: %v", len(source.exports), source.index, err)
			}
		})
	}
}

func TestSeriesOutsideItsGroupFailsTheWindow(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c", "d"), samples: 10}
	source.export = func(matching []map[string]string) []map[string]string {
		if len(matching) < 3 {
			return append(slices.Clone(matching), source.series[0], source.series[3])
		}
		return matching
	}
	var k keptSeries
	_, err := k.build(source.config(40 - 1))
	if !errors.Is(err, ErrVerificationMismatch) || !strings.Contains(err.Error(), "outside the selected group") {
		t.Fatalf("err=%v", err)
	}
}

func TestGroupFallsBackAlone(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c", "d"), samples: 10}
	source.scales = func(labels map[string]string) bool { return labels["__name__"] == "b" }
	var k keptSeries
	build, err := k.build(source.config(20))
	if err != nil {
		t.Fatal(err)
	}
	k.requireEachOnce(t, source.series)
	if !build.fallback || build.normalized || build.groups != 2 || build.samples != 40 {
		t.Fatalf("%+v", build)
	}
	again := 0
	for i, export := range source.exports[1:] {
		if slices.EqualFunc(export, source.exports[i], func(a, b map[string]string) bool { return maps.Equal(a, b) }) {
			again++
		}
	}
	if again != 1 {
		t.Fatalf("%d groups were exported again, want one: %v", again, source.exports)
	}
}

func TestSeriesThatCannotBeSplitFailTheWindow(t *testing.T) {
	for name, series := range map[string][]map[string]string{
		"one series":        namedSeries("a"),
		"replacement runes": {{"__name__": "x", "l": "\ufffda"}, {"__name__": "x", "l": "\ufffdb"}},
	} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{series: series, samples: 10}
			var k keptSeries
			_, err := k.build(source.config(10*len(series) - 1))
			if err == nil || len(source.exports) != 1 || len(k.kept) != 0 {
				t.Fatalf("%d exports: %v", len(source.exports), err)
			}
		})
	}
}

// The groups of a failed attempt are kept, its packs are not.
func TestFailedAttemptKeepsItsGroups(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c", "d", "e", "f"), samples: 10}
	fail := true
	source.refuse = func(path string, _ int) (int, string) {
		if fail && path == "query" && len(source.exports) > 5 {
			return http.StatusServiceUnavailable, "down"
		}
		return 0, ""
	}
	cfg := source.config(10)
	var k keptSeries
	if _, err := k.build(cfg); err == nil || len(k.kept) == 0 {
		t.Fatalf("kept %d series: %v", len(k.kept), err)
	}
	fail, source.index = false, 0
	before := len(source.exports)
	build, err := k.build(cfg)
	if err != nil {
		t.Fatal(err)
	}
	k.requireEachOnce(t, source.series)
	if split := len(source.exports) - before - build.groups; split != source.index || split >= 5 {
		t.Fatalf("%d exports failed and %d index requests in the retry", split, source.index)
	}
}

func manyNames(n int) []map[string]string {
	var names []string
	for i := range n {
		names = append(names, fmt.Sprintf("m%04d", i))
	}
	return namedSeries(names...)
}

// These limits fail the window. The next attempt starts with one group, unless
// a single group needs too many packs.
func TestWindowWithTooManyGroupsOrPacksFails(t *testing.T) {
	root := &seriesgroup.Node{Label: "__name__", Prefixes: []string{"m0"}}
	groups, err := root.Groups()
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		series, maxSamples, kept int
		message                  string
	}{
		"groups": {maxWindowGroups + 1, 1, 0, "groups of series"},
		// The series of the first group fill all packs of the window.
		"packs": {maxWindowGroups + 1, 100000, maxWindowGroups, "with groups of series left"},
		// The second group needs more packs than are left.
		"packs of the last group": {maxWindowGroups + 1, 100000, maxWindowGroups - 1, "pack count limit"},
	} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{series: manyNames(tc.series), samples: 1}
			cfg := source.config(tc.maxSamples)
			if tc.kept > 0 {
				cfg.PackLimits.MaxBlocks = 1
			}
			for i, labels := range source.series {
				if tc.kept == 0 || i < tc.kept {
					labels["__name__"] = "m0" + labels["__name__"]
				} else {
					labels["__name__"] = "z" + labels["__name__"]
				}
			}
			cfg.Groups.set("0:0\x00hot", groups)
			var k keptSeries
			_, err := k.build(cfg)
			if err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("err=%v", err)
			}
			if tc.kept > 0 && len(k.kept) != tc.kept {
				t.Fatalf("kept %d series", len(k.kept))
			}
			if tc.kept == maxWindowGroups-1 {
				return
			}
			if again := cfg.Groups.get("0:0\x00hot"); len(again) != 1 || len(again[0]) != 0 {
				t.Fatalf("the next attempt starts with %d groups", len(again))
			}
		})
	}
}

// Every split has two parts at least, each with a value, whatever the values
// are, and it follows the rules of a tree.
func TestDivideRandomValues(t *testing.T) {
	alphabet := []string{"a", "b", "_", "é", "日", "\\", "|", ".", "\x01", "\ufffd", "\x00", "z", "zz", "abcdefgh", `\x01`, `\x0`}
	rng := rand.New(rand.NewPCG(7, 9))
	split := 0
	for range 20000 {
		seen := map[string]bool{}
		var values []weighted
		for range 1 + rng.IntN(12) {
			var name strings.Builder
			for range 1 + rng.IntN(4) {
				name.WriteString(alphabet[rng.IntN(len(alphabet))])
			}
			if !seen[name.String()] {
				seen[name.String()] = true
				values = append(values, weighted{name.String(), 1 + rng.Int64N(int64(1)<<rng.IntN(18))})
			}
		}
		total := sumOf(values)
		if rng.IntN(3) == 0 {
			total += rng.Int64N(20000)
		}
		node := divide("l", values, total)
		if node == nil {
			// No prefix without the characters that a selector cannot have
			// tells two values apart.
			prefixes := map[string]bool{}
			for _, v := range values {
				end := 0
				for i, r := range v.Name {
					if !seriesgroup.ValidPrefix(v.Name[:i+utf8.RuneLen(r)]) {
						break
					}
					end = i + utf8.RuneLen(r)
				}
				prefixes[v.Name[:end]] = true
			}
			if len(prefixes) > 1 {
				t.Fatalf("values %+v were not divided", values)
			}
			continue
		}
		split++
		groups, err := node.Groups()
		if err != nil {
			t.Fatalf("values %+v: %v", values, err)
		}
		if total > sumOf(values) {
			values = append(values, weighted{"", total - sumOf(values)})
		}
		used := 0
		for _, g := range groups {
			if slices.ContainsFunc(values, func(v weighted) bool { return g.Matches(map[string]string{"l": v.Name}) }) {
				used++
			}
		}
		if len(groups) < 2 || used != len(groups) {
			t.Fatalf("values %+v: %d groups, %d with a value: %v", values, len(groups), used, groups)
		}
	}
	if split < 10000 {
		t.Fatalf("only %d splits", split)
	}
}

// Many names are divided at once into parts of the target size.
func TestDivideManyNames(t *testing.T) {
	var values []weighted
	for i := range 1000 {
		values = append(values, weighted{fmt.Sprintf("%s_metric_%03d_total", []string{"cpu", "node", "go", "http"}[i%4], i), 1000})
	}
	node := divide("__name__", values, 1_000_000)
	groups, err := node.Groups()
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) < 100 || len(groups) > 200 {
		t.Fatalf("%d groups", len(groups))
	}
	for _, g := range groups {
		var n int64
		for _, v := range values {
			if g.Matches(map[string]string{"__name__": v.Name}) {
				n += v.Count
			}
		}
		if n == 0 || n > targetGroupSeries || len(g.Selector()) > 4096 {
			t.Fatalf("a group of %d series with a selector of %d bytes", n, len(g.Selector()))
		}
	}
}

// The archiver publishes the packs of every group, and not those that a group
// uploaded before it was split. A failure names the property for `make
// test-mutation`.
func TestArchiverPublishesEveryGroup(t *testing.T) {
	const property = "\n=== VERIFICATION FAILURE (series groups) ===\nproperty: S-GROUP-2 EverySeriesPublishedOnce\n"
	source := &groupSource{series: namedSeries("a", "b", "c", "d", "e"), samples: 10}
	source.refuse = func(path string, matching int) (int, string) {
		if path == "query" && matching > 1 {
			return http.StatusUnprocessableEntity, "the number of matching timeseries exceeds 1"
		}
		return 0, ""
	}
	cfg := baseConfig("http://source.invalid")
	cfg.HTTPClient = &http.Client{Transport: source}
	cfg.Window, cfg.CoverageStart, cfg.MaxSamples = time.Hour, groupStart, 20
	now := time.UnixMilli(groupEnd).Add(cfg.Age)
	a, _ := newSQLiteArchiver(t, cfg)
	result, err := a.RunPass(context.Background(), now)
	if err != nil || result.CommittedWindows != 1 || result.Samples != 50 || result.StoredSamples != 50 || result.SeriesGroups != 5 {
		t.Fatalf("%s%+v %v", property, result, err)
	}
	plan, err := a.Catalog.Select(context.Background(), catalog.Selection{Tenant: cfg.Tenants[0], Start: groupStart, End: groupEnd})
	if err != nil || len(plan.Windows) != 1 || len(plan.Windows[0].Packs) != 5 {
		t.Fatalf("%s%+v %v", property, plan, err)
	}
	seen := map[string]int{}
	for _, ref := range plan.Windows[0].Packs {
		data, err := a.Store.Get(context.Background(), ref.IndexKey)
		if err != nil {
			t.Fatal(err)
		}
		idx, err := pack.ParseIndex(data, cfg.PackLimits)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range idx.Series {
			seen[s.Labels["__name__"]]++
		}
	}
	if !maps.Equal(seen, map[string]int{"a": 1, "b": 1, "c": 1, "d": 1, "e": 1}) {
		t.Fatalf("%spublished series %v", property, seen)
	}
}
