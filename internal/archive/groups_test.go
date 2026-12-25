package archive

import (
	"bytes"
	"cmp"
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
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

const (
	groupStart = int64(1_699_920_000_000) // 2023-11-14 00:00 UTC
	groupEnd   = groupStart + 3_600_000
)

// groupsProperty names the property in a failure for `make test-mutation`.
const groupsProperty = "\n=== VERIFICATION FAILURE (series groups) ===\nproperty: S-GROUP-2 EverySeriesPublishedOnce\n"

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
	// replicas is how often each block is exported: once at least.
	replicas int
	// wrongValue and wrongCount make an answer to a selector with this many
	// series wrong in one of the ways that the checks must find.
	wrongValue, wrongCount func(matching int) bool
	// onDay tells whether a series is in the index of a day. The default
	// index has all series, and only for the day of the window.
	onDay func(date string, labels map[string]string) bool
	// maxSeries is the most series that one list can have. Like the source, a
	// list by absent labels alone is also refused for all that it looks at.
	maxSeries int
	// silent series are in the index and have no samples.
	silent func(labels map[string]string) bool
	// stale series have stale markers alone.
	stale func(labels map[string]string) bool
	// refuse answers a request with an error of the source.
	refuse  func(path string, matching int) (status int, message string)
	exports [][]map[string]string
	index   int

	// matched has the answers of matching for matchedSeries: the windows of a
	// test repeat their selectors.
	matched       map[string][]map[string]string
	matchedSeries []map[string]string
}

func (s *groupSource) matching(selector string) []map[string]string {
	if len(s.series) != len(s.matchedSeries) || len(s.series) > 0 && &s.series[0] != &s.matchedSeries[0] {
		s.matched, s.matchedSeries = map[string][]map[string]string{}, s.series
	}
	out, ok := s.matched[selector]
	if !ok {
		out = s.evaluate(selector)
		if s.matched != nil {
			s.matched[selector] = slices.Clip(out)
		}
	}
	return out
}

// evaluate answers a selector as the source does: a missing label is empty,
// and a regular expression is anchored.
func (s *groupSource) evaluate(selector string) []map[string]string {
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
				// The source takes __graphite__ for a query of paths.
				matches := labels[f.Label] == f.Value && f.Label != "__graphite__"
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
		value := int64(1)
		if s.wrongValue != nil && s.wrongValue(len(matching)) {
			value = 2
		}
		return respond(http.StatusOK, "VictoriaMetrics/native", s.native(matching, value))
	case "status/tsdb":
		s.index++
		if q.Get("deny_partial_response") != "1" {
			return nil, errors.New("the index request accepts a partial answer")
		}
		if s.onDay != nil {
			matching = slices.DeleteFunc(slices.Clone(matching), func(labels map[string]string) bool { return !s.onDay(q.Get("date"), labels) })
		} else if q.Get("date") != "2023-11-14" {
			return nil, fmt.Errorf("unexpected date %q", q.Get("date"))
		}
		return respond(http.StatusOK, "application/json", indexStatistics(matching, q.Get("focusLabel")))
	case "query":
		return respond(http.StatusOK, "application/json", s.answer(function, matching))
	case "series":
		absent := !regexp.MustCompile(`="[^"]`).MatchString(selector)
		if s.maxSeries > 0 && (len(matching) > s.maxSeries || absent && len(s.series) > 50*s.maxSeries) {
			return respond(http.StatusUnprocessableEntity, "application/json", fmt.Appendf(nil, "the number of matching timeseries exceeds %d", s.maxSeries))
		}
		if q.Get("start")+" "+q.Get("end") != window(groupStart) && q.Get("start")+" "+q.Get("end") != window(groupEnd) && s.onDay == nil || q.Get("deny_partial_response") != "1" {
			return nil, fmt.Errorf("unexpected list %v", q)
		}
		return respond(http.StatusOK, "application/json", listAnswer(matching))
	}
	if label, ok := strings.CutPrefix(path, "label/"); ok {
		values := map[string]bool{}
		label = strings.TrimSuffix(label, "/values")
		if escaped, ok := strings.CutPrefix(label, "U__"); ok {
			label = strings.ReplaceAll(escaped, "__", "_")
		}
		for _, labels := range matching {
			values[labels[label]] = true
		}
		delete(values, "")
		return respond(http.StatusOK, "application/json", listAnswer(slices.Sorted(maps.Keys(values))))
	}
	return nil, fmt.Errorf("unexpected request %q", path)
}

// window is the time range of a list of the hour from start.
func window(start int64) string { return seconds(start) + " " + seconds(start+3_600_000-1) }

func listAnswer(data any) []byte {
	body, _ := json.Marshal(map[string]any{"status": "success", "isPartial": false, "data": data})
	return body
}

func (s *groupSource) native(series []map[string]string, value int64) []byte {
	body := encoding.MarshalInt64(nil, groupStart)
	body = encoding.MarshalInt64(body, groupEnd-1)
	for _, labels := range series {
		name := pack.MetricName(pack.Tenant{}, labels).MarshalNoAccountIDProjectID(nil)
		blocks := []int16{0}
		if s.scales != nil && s.scales(labels) {
			blocks = []int16{0, 40}
		}
		step := len(blocks)
		for range s.replicas - 1 {
			blocks = append(blocks, blocks[:step]...)
		}
		for b, scale := range blocks {
			var ts, values []int64
			for i := b % step; i < s.samples; i += step {
				ts, values = append(ts, groupStart+int64(i)*1000), append(values, value)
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
		if s.silent != nil && s.silent(labels) {
			continue
		}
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
		case "stale_samples_over_time":
			if s.stale != nil && s.stale(labels) {
				result = append(result, map[string]any{"metric": metric, "value": []any{0, fmt.Sprint(s.samples)}})
			}
		case "count_over_time":
			if s.stale != nil && s.stale(labels) {
				continue
			}
			n := s.samples
			if s.wrongCount != nil && s.wrongCount(len(series)) {
				n++
			}
			result = append(result, map[string]any{"metric": metric, "value": []any{0, fmt.Sprint(n)}})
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
// metric name is in no name and not in the total. Each list has the 1,000
// entries with the highest counts, and those that come first in the index
// among equal ones.
func indexStatistics(series []map[string]string, focus string) []byte {
	names, values, withLabel, byLabel := map[string]int{}, map[string]int{}, map[string]int{}, map[string]map[string]bool{}
	// The source counts series without a name under the empty one.
	total := len(series)
	for _, labels := range series {
		names[labels["__name__"]]++
		if labels[focus] != "" {
			values[labels[focus]]++
		}
		for k, v := range labels {
			if byLabel[k] == nil {
				byLabel[k] = map[string]bool{}
			}
			byLabel[k][v] = true
			if v != "" {
				withLabel[k]++
			}
		}
	}
	// The empty name counts as a value.
	if names[""] > 0 {
		if byLabel["__name__"] == nil {
			byLabel["__name__"] = map[string]bool{}
		}
		byLabel["__name__"][""] = true
	}
	entries := func(counts map[string]int) []weighted {
		out := []weighted{}
		for name, n := range counts {
			out = append(out, weighted{name, int64(n)})
		}
		slices.SortFunc(out, func(a, b weighted) int {
			return cmp.Or(cmp.Compare(b.Count, a.Count), strings.Compare(a.Name, b.Name))
		})
		return out[:min(indexTopN, len(out))]
	}
	labelValues := map[string]int{}
	for k, v := range byLabel {
		labelValues[k] = len(v)
	}
	body, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{
		"totalSeries": total, "seriesCountByMetricName": entries(names), "seriesCountByLabelName": entries(withLabel),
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
		begin: func(bool) { k.staged = map[string]int{} },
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
		t.Fatalf("%skept %v, want each of %d series once", groupsProperty, k.kept, len(want))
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
		"not enough memory for processing x; total available memory for concurrent requests: 1 bytes; requested memory: 2 bytes; possible solutions are: ...",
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
		"memory":      "not enough memory for processing x; total available memory for concurrent requests: 2 bytes; requested memory: 2 bytes; possible solutions are: ...",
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

// The source returns 1,000 values of a list. The others can all have the prefix
// that the returned values share, so each split must divide the returned ones.
func TestSplitOfMoreValuesThanTheSourceLists(t *testing.T) {
	const n, limit = 3000, 1500
	for name, labels := range map[string]func(i int) map[string]string{
		"label": func(i int) map[string]string {
			return map[string]string{"__name__": "x", "instance": fmt.Sprintf("10.0.%d.%d:9100", i/250, i%250), "job": "node"}
		},
		"label of some series": func(i int) map[string]string {
			out := map[string]string{"__name__": "x", "id": fmt.Sprintf("pod-%05d", i)}
			if i%2 == 0 {
				out["pod"] = out["id"]
				delete(out, "id")
			}
			return out
		},
		"metric name": func(i int) map[string]string { return map[string]string{"__name__": fmt.Sprintf("app_metric_%05d", i)} },
	} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{samples: 1}
			for i := range n {
				source.series = append(source.series, labels(i))
			}
			var k keptSeries
			build, err := k.build(source.config(limit))
			if err != nil {
				t.Fatalf("%d exports: %.300v", len(source.exports), err)
			}
			k.requireEachOnce(t, source.series)
			if build.groups > 8 || len(source.exports) > 2*build.groups {
				t.Fatalf("%d exports for %d groups", len(source.exports), build.groups)
			}
			for i, export := range source.exports[1:] {
				if len(export) == n {
					t.Fatalf("export %d has all series again", i+1)
				}
			}
		})
	}
}

// Every limit that fewer series can stay within divides the window, for each
// form of the packs.
func TestEveryLimitOfTheSizeSplits(t *testing.T) {
	for name, tc := range map[string]struct {
		set      func(*Config)
		scales   bool
		replicas int
	}{
		"samples":                      {set: func(c *Config) { c.MaxSamples = 20 }},
		"rows read":                    {set: func(c *Config) { c.PackLimits.MaxReadRows = 40 }},
		"bytes read":                   {set: func(c *Config) { c.PackLimits.MaxInputBytes, c.PackLimits.MaxReadBytes = 300, 300 }},
		"bytes inside the window":      {set: func(c *Config) { c.PackLimits.MaxInputBytes = 5000 }, replicas: 40},
		"exported form, samples":       {set: func(c *Config) { c.Normalization, c.MaxSamples = NormalizeOff, 40 }},
		"exported form, bytes":         {set: func(c *Config) { c.Normalization, c.PackLimits.MaxInputBytes = NormalizeOff, 300 }},
		"limits of the exported form":  {set: func(c *Config) { c.MaxSamples = 60 }, scales: true},
		"count response of the source": {set: func(c *Config) { c.HTTPClient.Transport = longCounts{c.HTTPClient.Transport.(*groupSource)} }},
	} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{series: namedSeries("a", "b", "c", "d", "e", "f"), samples: 10, replicas: max(2, tc.replicas)}
			source.scales = func(map[string]string) bool { return tc.scales }
			cfg := source.config(1000)
			tc.set(&cfg)
			var k keptSeries
			build, err := k.build(cfg)
			if err != nil {
				t.Fatal(err)
			}
			k.requireEachOnce(t, source.series)
			if build.groups < 2 {
				t.Fatalf("the window was not divided: %+v", build)
			}
			// The statistics are those of all groups together.
			records := source.replicas * len(source.series)
			if tc.scales {
				records *= 2
			}
			if build.samples != 60 || build.stats.PhysicalSamples != 60*source.replicas || build.stats.Records != records || build.stats.NativeInputBytes < int64(len(source.native(source.series, 1))) {
				t.Fatalf("%+v after %d exports", build, len(source.exports))
			}
		})
	}
	if !errors.Is(errRawResponseTooLarge, pack.ErrTooLarge) {
		t.Fatal("a raw response that is too large does not divide the window")
	}
}

// longCounts pads the count of more than two series above the size limit.
type longCounts struct{ *groupSource }

func (s longCounts) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := s.groupSource.RoundTrip(r)
	if query := r.URL.Query().Get("query"); err == nil && strings.HasPrefix(query, "count_over_time") && len(s.matching(rollupArgument.FindStringSubmatch(query)[2])) > 2 {
		resp.Body = io.NopCloser(io.MultiReader(resp.Body, strings.NewReader(strings.Repeat(" ", 16<<20))))
	}
	return resp, err
}

// The checks against the source run for each group of a divided window. A
// failure names the property for `make test-mutation`.
func TestEachGroupIsVerified(t *testing.T) {
	divided := func(matching int) bool { return matching <= 2 }
	for name, set := range map[string]func(*groupSource){
		"value": func(s *groupSource) { s.wrongValue = divided },
		"count": func(s *groupSource) { s.wrongCount = divided },
		"missing series": func(s *groupSource) {
			s.export = func(matching []map[string]string) []map[string]string {
				if divided(len(matching)) {
					return matching[1:]
				}
				return matching
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{series: namedSeries("a", "b", "c", "d"), samples: 10}
			set(source)
			var k keptSeries
			if _, err := k.build(source.config(20)); !errors.Is(err, ErrVerificationMismatch) || len(k.kept) != 0 {
				t.Fatalf("%skept %d series: %v", groupsProperty, len(k.kept), err)
			}
		})
	}
}

func TestFailedIndexRequestFailsTheWindow(t *testing.T) {
	for name, tc := range map[string]struct {
		status int
		body   string
	}{
		"refused": {http.StatusServiceUnavailable, "down"},
		"error":   {http.StatusOK, `{"status":"error","data":{"totalSeries":2,"seriesCountByMetricName":[{"name":"a","value":1},{"name":"b","value":1}]}}`},
		"cut":     {http.StatusOK, `{"status":"success","data":{"totalSeries":2`},
	} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{series: namedSeries("a", "b"), samples: 10}
			source.refuse = func(path string, _ int) (int, string) {
				if path == "status/tsdb" {
					return tc.status, tc.body
				}
				return 0, ""
			}
			var k keptSeries
			if _, err := k.build(source.config(10)); err == nil || len(source.exports) != 1 || len(k.kept) != 0 {
				t.Fatalf("%d exports: %v", len(source.exports), err)
			}
		})
	}
}

// The index has the series of one day, and a window can touch several.
func TestSplitUsesEachDayOfTheWindow(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c", "d", "e"), samples: 1}
	var days []string
	source.onDay = func(date string, labels map[string]string) bool {
		if !slices.Contains(days, date) {
			days = append(days, date)
		}
		return date == "2023-11-16" || labels["__name__"] == "a"
	}
	cfg := source.config(1)
	split := func(end int64) ([]seriesgroup.Group, error) {
		return splitGroup(context.Background(), cfg, Source{ID: "hot", URL: "http://source.invalid"}, pack.Tenant{}, nil, groupStart+1, end)
	}
	const day = int64(24 * time.Hour / time.Millisecond)
	if _, err := split(groupStart + 2*day); !errors.Is(err, errNoSplit) || !slices.Equal(days, []string{"2023-11-14", "2023-11-15"}) {
		t.Fatalf("asked for %v: %v", days, err)
	}
	if groups, err := split(groupStart + 2*day + 1); err != nil || len(groups) < 2 {
		t.Fatalf("asked for %v: %v %v", days, groups, err)
	}
}

// Series that differ only in having a label are divided by it, also after
// other labels with one value.
func TestSplitByALabelThatSomeSeriesHave(t *testing.T) {
	source := &groupSource{samples: 10}
	for i := range 2 {
		labels := map[string]string{"__name__": "x"}
		for j := range maxSplitLabels + 1 {
			labels[fmt.Sprintf("a%02d", j)] = "same"
		}
		if i == 1 {
			labels["zone"] = "z"
		}
		source.series = append(source.series, labels)
	}
	var k keptSeries
	if _, err := k.build(source.config(10)); err != nil {
		t.Fatal(err)
	}
	k.requireEachOnce(t, source.series)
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

// These limits fail the window. The next attempt starts with one group if no
// verified groups can be merged.
func TestWindowWithTooManyExportsOrPacksFails(t *testing.T) {
	const packs = catalog.MaxPacksPerWindow
	root := &seriesgroup.Node{Label: "__name__", Prefixes: []string{"m0"}}
	groups, err := root.Groups()
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		series, maxSamples, kept int
		message                  string
	}{
		"one series in each group": {packs + 1, 1, 0, "with groups of series left"},
		// The series of the first group fill all packs of the window.
		"packs": {packs + 1, 1600, packs, "with groups of series left"},
		// The second group needs more packs than are left.
		"packs of the last group": {packs + 1, 1600, packs - 1, "pack count limit"},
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
			cfg.Groups.set(hotStream, planOf(groups...))
			var k keptSeries
			_, err := k.build(cfg)
			if !errors.Is(err, pack.ErrPackLimit) || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("err=%v", err)
			}
			if tc.kept > 0 && len(k.kept) != tc.kept {
				t.Fatalf("kept %d series", len(k.kept))
			}
			if again := cfg.Groups.get(hotStream, Source{}).groups; len(again) != 1 || len(again[0].Group) != 0 {
				t.Fatalf("the next attempt starts with %d groups", len(again))
			}
		})
	}
	// Empty groups have no packs, so the exports are bounded as well.
	source := &groupSource{series: namedSeries("a", "b"), samples: 1}
	cfg := source.config(1)
	many := make([]plannedGroup, maxWindowExports+1)
	for i := range many {
		many[i] = plannedGroup{Group: groups[0], known: true}
	}
	cfg.Groups.set(hotStream, groupPlan{groups: many, refused: map[string]int{}})
	var k keptSeries
	if _, err := k.build(cfg); !errors.Is(err, errTooManyExports) || len(source.exports) != maxWindowExports {
		t.Fatalf("%d exports: %v", len(source.exports), err)
	}
	// The groups are kept: the next attempt does not repeat the exports of
	// groups that had to be split.
	if n := len(cfg.Groups.get(hotStream, Source{}).groups); n != len(many) {
		t.Fatalf("the next attempt starts with %d groups", n)
	}
}

// hotStream is the key of the stream that keptSeries builds.
const hotStream = "0:0\x00hot"

func planOf(groups ...seriesgroup.Group) groupPlan {
	plan := groupPlan{refused: map[string]int{}}
	for _, g := range groups {
		plan.groups = append(plan.groups, plannedGroup{Group: g})
	}
	return plan
}

// indexSource counts every series copies times in its index, as many replicas
// do, so that a split makes far smaller parts than necessary.
type indexSource struct {
	*groupSource
	copies int64
}

func (s indexSource) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := s.groupSource.RoundTrip(r)
	if err != nil || !strings.HasSuffix(r.URL.Path, "/status/tsdb") {
		return resp, err
	}
	var v struct {
		Status string      `json:"status"`
		Data   indexCounts `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		return nil, err
	}
	v.Data.TotalSeries *= s.copies
	for _, list := range [][]weighted{v.Data.SeriesByName, v.Data.SeriesByLabel, v.Data.SeriesByValue} {
		for i := range list {
			list[i].Count *= s.copies
		}
	}
	body, _ := json.Marshal(v)
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return resp, nil
}

// letterNames returns names with varied prefixes.
func letterNames(n int) []map[string]string {
	var names []string
	for i := range n {
		names = append(names, fmt.Sprintf("%c%c_%d", 'a'+i%26, 'a'+i/26%26, i))
	}
	return namedSeries(names...)
}

// A first split that is far too fine is repaired in the same window: the groups
// that are left are merged when the first ones prove small. The next window
// starts with fewer groups again, and the one after it with the same.
func TestSmallGroupsAreMerged(t *testing.T) {
	source := &groupSource{series: letterNames(600), samples: 1}
	cfg := source.config(300)
	cfg.HTTPClient.Transport = indexSource{source, targetGroupSeries}
	var k keptSeries
	var groups []int
	for range 4 {
		source.exports = nil
		build, err := k.build(cfg)
		if err != nil {
			t.Fatalf("%s%v", groupsProperty, err)
		}
		k.requireEachOnce(t, source.series)
		groups = append(groups, build.groups)
		if len(groups) > 1 && len(source.exports) != build.groups {
			t.Fatalf("%d exports for %d groups in window %d", len(source.exports), build.groups, len(groups))
		}
	}
	if groups[0] > 150 || groups[1] > 8 || groups[1] < 2 || groups[2] != groups[1] || groups[3] != groups[2] {
		t.Fatalf("groups of the windows: %v, for 600 series of which 300 fit into one export", groups)
	}
}

// The limits of the source are not known, so a merged group can exceed one. It
// is not tried again in the next windows.
func TestRefusedGroupIsNotMergedAgain(t *testing.T) {
	source := &groupSource{series: letterNames(40), samples: 1}
	source.refuse = func(path string, matching int) (int, string) {
		if path == "export/native" && matching > 10 {
			return http.StatusUnprocessableEntity, "the number of matching timeseries exceeds 10"
		}
		return 0, ""
	}
	requests := 0
	cfg := source.config(100000)
	cfg.HTTPClient.Transport = rawTransport(func(r *http.Request) (*http.Response, error) {
		if strings.HasSuffix(r.URL.Path, "/export/native") {
			requests++
		}
		return source.RoundTrip(r)
	})
	var k keptSeries
	failed := []int{}
	for range refusedWindows + 6 {
		requests = 0
		build, err := k.build(cfg)
		if err != nil {
			t.Fatal(err)
		}
		k.requireEachOnce(t, source.series)
		failed = append(failed, requests-build.groups)
	}
	total := 0
	for _, n := range failed[4 : refusedWindows-1] {
		total += n
	}
	if total != 0 {
		t.Fatalf("failed exports of the windows: %v", failed)
	}
}

// A window that reached the pack limit with small groups succeeds later.
func TestPackLimitMergesSmallGroups(t *testing.T) {
	source := &groupSource{series: letterNames(2 * catalog.MaxPacksPerWindow), samples: 1}
	cfg := source.config(400)
	// Each group has one or two series and a known size, so it is not merged
	// before it is verified again.
	var names []weighted
	for _, labels := range source.series {
		names = append(names, weighted{labels["__name__"], targetGroupSeries})
	}
	total := int64(len(names)) * targetGroupSeries
	groups, err := divide(seriesgroup.NameLabel, names, total, total, targetGroupSeries).Groups()
	if err != nil {
		t.Fatal(err)
	}
	plan := planOf(groups...)
	for i := range plan.groups {
		plan.groups[i].known = true
	}
	cfg.Groups.set(hotStream, plan)
	var k keptSeries
	if _, err := k.build(cfg); !errors.Is(err, pack.ErrPackLimit) {
		t.Fatal(err)
	}
	if n := len(cfg.Groups.get(hotStream, Source{}).groups); n >= len(groups)-catalog.MaxPacksPerWindow/2 || n < len(groups)-catalog.MaxPacksPerWindow {
		t.Fatalf("%d of %d groups are left for the next attempt", n, len(groups))
	}
	attempts := 1
	for ; attempts < 5; attempts++ {
		if _, err = k.build(cfg); err == nil {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	k.requireEachOnce(t, source.series)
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
		// Some series have a value that the source does not list, and some
		// do not have the label.
		labelled := sumOf(values)
		if rng.IntN(3) == 0 {
			labelled += rng.Int64N(20000)
		}
		total := labelled
		if rng.IntN(3) == 0 {
			total += rng.Int64N(20000)
		}
		node := divide("l", values, labelled, total, targetGroupSeries)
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
			if total > labelled {
				prefixes[""] = true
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
		if total > labelled {
			values = append(values, weighted{"", total - labelled})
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
	node := divide("__name__", values, 1_000_000, 1_000_000, targetGroupSeries)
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
	for name, tc := range map[string]struct{ maxSeries, packs int }{
		"a pack for each group": {1, 5},
		"shared packs":          {2, 3},
		"one shared pack":       {10000, 1},
	} {
		t.Run(name, func(t *testing.T) { testArchiverPublishesEveryGroup(t, tc.maxSeries, tc.packs) })
	}
}

func testArchiverPublishesEveryGroup(t *testing.T, maxSeries, packs int) {
	t.Helper()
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
	cfg.PackLimits.MaxSeries = maxSeries
	now := time.UnixMilli(groupEnd).Add(cfg.Age)
	a, _ := newSQLiteArchiver(t, cfg)
	result, err := a.RunPass(context.Background(), now)
	if err != nil || result.CommittedWindows != 1 || result.Samples != 50 || result.StoredSamples != 50 || result.SeriesGroups != 5 {
		t.Fatalf("%s%+v %v", groupsProperty, result, err)
	}
	plan, err := a.Catalog.Select(context.Background(), catalog.Selection{Tenant: cfg.Tenants[0], Start: groupStart, End: groupEnd})
	if err != nil || len(plan.Windows) != 1 || len(plan.Windows[0].Packs) != packs {
		t.Fatalf("%s%+v %v", groupsProperty, plan, err)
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
		t.Fatalf("%spublished series %v", groupsProperty, seen)
	}
}

// archiveGroups archives the window of source in groups of two series.
func archiveGroups(t *testing.T, source *groupSource) (*Archiver, Config) {
	t.Helper()
	cfg := baseConfig("http://source.invalid")
	cfg.HTTPClient = &http.Client{Transport: source}
	cfg.Window, cfg.CoverageStart, cfg.MaxSamples = time.Hour, groupStart, 2*source.samples
	a, _ := newSQLiteArchiver(t, cfg)
	return a, cfg
}

// The groups of a window are the first groups of the next one.
func TestArchiverKeepsTheGroupsOfAStream(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c", "d"), samples: 10}
	down := true
	source.refuse = func(path string, matching int) (int, string) {
		if down && path == "query" && len(source.exports) == 3 {
			return http.StatusServiceUnavailable, "down"
		}
		return 0, ""
	}
	a, cfg := archiveGroups(t, source)
	now := time.UnixMilli(groupEnd).Add(cfg.Age)
	if _, err := a.RunPass(context.Background(), now); err == nil || source.index != 1 {
		t.Fatalf("%d index requests: %v", source.index, err)
	}
	down, source.exports = false, nil
	result, err := a.RunPass(context.Background(), now.Add(time.Minute))
	if err != nil || result.SeriesGroups != 2 || len(source.exports) != 2 || source.index != 1 {
		t.Fatalf("%+v after %d exports and %d index requests: %v", result, len(source.exports), source.index, err)
	}
}

// An attempt at a divided window leaves a pack for each verified group, so an
// attempt that keeps failing is repeated less and less often.
func TestFailingDividedWindowIsRetriedLessOften(t *testing.T) {
	for name, tc := range map[string]struct {
		series int
		want   []time.Duration
	}{
		"divided": {4, []time.Duration{30, 60, 120, 240, 480, 960, 1920, 3600, 3600}},
		"whole":   {2, []time.Duration{30, 30, 30}},
	} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{series: namedSeries([]string{"a", "b", "c", "d"}[:tc.series]...), samples: 10}
			down := true
			// The last series of the window cannot be verified.
			source.wrongCount = func(int) bool { return down && len(source.exports) >= tc.series/2 }
			a, cfg := archiveGroups(t, source)
			now := time.UnixMilli(groupEnd).Add(cfg.Age)
			attempt := func() bool {
				source.exports = nil
				if _, err := a.RunPass(context.Background(), now); (err != nil) != (len(source.exports) > 0 && down) {
					t.Fatal(err)
				}
				return len(source.exports) > 0
			}
			if !attempt() {
				t.Fatal("no first attempt")
			}
			for i, delay := range tc.want {
				now = now.Add(delay*time.Second - time.Second)
				if attempt() {
					t.Fatalf("attempt %d came before %d s", i+2, delay)
				}
				if now = now.Add(2 * time.Second); !attempt() {
					t.Fatalf("no attempt %d after %d s", i+2, delay)
				}
			}
			down = false
			now = now.Add(time.Hour + time.Second)
			if !attempt() || len(a.costlyFailures) != 0 {
				t.Fatalf("a commit did not reset the delay: %v", a.costlyFailures)
			}
		})
	}
}

// A manual backfill adds the late samples of every group, and bounds the rows
// of all groups together. The rows of a group that is split do not count.
func TestBackfillOfADividedWindow(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c", "d", "e"), samples: 10}
	a, cfg := archiveGroups(t, source)
	now := time.UnixMilli(groupEnd).Add(cfg.Age)
	if _, err := a.RunPass(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	source.samples = 12
	cfg.MaxSamples = 1000
	// At first the source refuses the export of the whole window, and then
	// its verification, when the rows of the window are already counted.
	refused := "export/native"
	source.refuse = func(path string, matching int) (int, string) {
		if path == refused && matching > 2 {
			return http.StatusUnprocessableEntity, "the number of matching timeseries exceeds 2"
		}
		return 0, ""
	}
	b := &Backfiller{Store: a.Store, Catalog: a.Catalog, Config: cfg, Tenant: "7:3", SourceID: "hot-a", Start: groupStart, End: groupEnd, now: func() time.Time { return now }}
	b.MaxSamples = 5*10 + 5*12 - 1
	if result, err := b.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "sample limit") {
		t.Fatalf("%+v %v", result, err)
	}
	b.MaxSamples++
	refused = "query"
	result, err := b.Run(context.Background())
	if err != nil || result.AddedSamples != 5*2 || result.AddedSeries != 0 {
		t.Fatalf("%+v %v", result, err)
	}
	rows, _ := coldRows(t, a, groupStart, groupEnd)
	total := 0
	for _, samples := range rows {
		total += len(samples)
	}
	if total != 5*12 {
		t.Fatalf("Cold has %d samples: %v", total, rows)
	}
}

func TestPreflightOfADividedWindow(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c", "d"), samples: 10}
	cfg := baseConfig("http://source.invalid")
	cfg.HTTPClient = &http.Client{Transport: source}
	cfg.CoverageStart, cfg.StartMS, cfg.EndMS, cfg.MaxSamples = groupStart, groupStart, groupEnd, 20
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := Preflight(ctx, cfg, time.UnixMilli(groupEnd).Add(cfg.Age))
	if err != nil || !out.Verified || out.SeriesGroups != 2 || len(out.Packs) != 1 || out.UniqueSeries != 4 || out.VerifiedSamples != 40 || out.PhysicalSamples != 40 {
		t.Fatalf("%+v %v", out, err)
	}
	// The raw response of the largest group counts, and not their sum.
	one := *source
	one.series = source.series[:2]
	cfg.HTTPClient = &http.Client{Transport: &one}
	whole, err := Preflight(ctx, cfg, time.UnixMilli(groupEnd).Add(cfg.Age))
	if err != nil || whole.SeriesGroups != 1 || whole.RawResponseBytes != out.RawResponseBytes {
		t.Fatalf("%d and %d bytes: %v", whole.RawResponseBytes, out.RawResponseBytes, err)
	}
}

// The listed values stand for all values: the parts have the target size if the
// others are spread like them.
func TestDivideScalesTheListedValues(t *testing.T) {
	var values []weighted
	for i := range indexTopN {
		values = append(values, weighted{fmt.Sprintf("pod-%05d", i), 1})
	}
	for _, total := range []int64{1_000_000, 2_000_000} {
		groups, err := divide("pod", values, 1_000_000, total, targetGroupSeries).Groups()
		if err != nil {
			t.Fatal(err)
		}
		if len(groups) < 100 || len(groups) > 250 {
			t.Fatalf("%d groups of %d series", len(groups), total)
		}
	}
}

// The label with the most values divides one metric, or the next one if its
// values have no prefix that a selector can use.
func TestSplitChoosesALabel(t *testing.T) {
	for id, want := range map[string]string{"host-%d": "id", "\ufffd%d": "zone"} {
		source := &groupSource{samples: 1}
		for i := range 8 {
			source.series = append(source.series, map[string]string{"__name__": "x", "id": fmt.Sprintf(id, i), "zone": fmt.Sprint(i % 2)})
		}
		groups, err := splitGroup(context.Background(), source.config(1), Source{ID: "hot", URL: "http://source.invalid"}, pack.Tenant{}, nil, groupStart, groupEnd)
		if err != nil || len(groups) < 2 {
			t.Fatalf("%v %v", groups, err)
		}
		if !strings.HasPrefix(groups[0].Selector(), `__name__!="",`+want) {
			t.Errorf("divided by %s, want label %s", groups[0].Selector(), want)
		}
	}
}

// Parts of a group do not need fewer packs, so the pack limit never splits,
// also if the exported form would exceed another limit.
func TestPackLimitDoesNotSplit(t *testing.T) {
	source := &groupSource{series: manyNames(catalog.MaxPacksPerWindow + 1), samples: 1, replicas: 2}
	cfg := source.config(catalog.MaxPacksPerWindow + 1)
	cfg.PackLimits.MaxBlocks = 1
	var k keptSeries
	if _, err := k.build(cfg); !errors.Is(err, pack.ErrPackLimit) || len(source.exports) != 1 || source.index != 0 {
		t.Fatalf("%d exports and %d index requests: %v", len(source.exports), source.index, err)
	}
}

// Each limit that the archiver knows can decide the load of a group.
func TestGroupLoad(t *testing.T) {
	cfg := Config{MaxSamples: 1000}
	cfg.PackLimits.MaxInputBytes, cfg.PackLimits.MaxReadBytes, cfg.PackLimits.MaxReadRows = 10000, 100000, 50000
	normalized := func(set func(*windowBuild)) windowBuild {
		b := windowBuild{normalized: true}
		set(&b)
		return b
	}
	exported := func(set func(*windowBuild)) windowBuild {
		b := windowBuild{}
		set(&b)
		return b
	}
	for name, tc := range map[string]struct {
		build windowBuild
		want  float64
	}{
		"empty":             {normalized(func(*windowBuild) {}), 0},
		"samples":           {normalized(func(b *windowBuild) { b.samples = 500 }), 0.5},
		"count response":    {normalized(func(b *windowBuild) { b.countBytes = maxCountBytes / 2 }), 0.5},
		"retained bytes":    {normalized(func(b *windowBuild) { b.stats.RetainedBytes = 5000 }), 0.5},
		"raw response":      {normalized(func(b *windowBuild) { b.rawBytes = maxOracleBytes / 2 }), 0.5},
		"rows read":         {normalized(func(b *windowBuild) { b.stats.PhysicalSamples = 25000 }), 0.5},
		"bytes read":        {normalized(func(b *windowBuild) { b.stats.NativeInputBytes = 50000 }), 0.5},
		"fallback":          {exported(func(b *windowBuild) { b.fallback = true }), 1},
		"off, rows":         {exported(func(b *windowBuild) { b.stats.PhysicalSamples = 500 }), 0.5},
		"off, bytes":        {exported(func(b *windowBuild) { b.stats.NativeInputBytes = 5000 }), 0.5},
		"off, raw response": {exported(func(b *windowBuild) { b.countBytes = maxCountBytes / 100; b.samples = 1 }), 0.01},
	} {
		if got, err := groupLoad(cfg, tc.build); err != nil || got < tc.want*0.999 || got > tc.want*1.001 {
			t.Errorf("%s: load %v, want %v: %v", name, got, tc.want, err)
		}
	}
	// Without normalization the size of the raw response is an estimate.
	big := Config{MaxSamples: 10_000_000}
	if got, err := groupLoad(big, windowBuild{samples: maxOracleBytes / 76}); err != nil || got < 0.499 || got > 0.501 {
		t.Errorf("load %v of a raw response of half its limit: %v", got, err)
	}
}

// The sizes that the load uses are close to the real ones.
func TestGroupStatisticsFollowTheSize(t *testing.T) {
	source := &groupSource{series: letterNames(200), samples: 50}
	var k keptSeries
	build, err := k.build(source.config(100000))
	if err != nil {
		t.Fatal(err)
	}
	counts := int64(len(source.answer("count_over_time", source.series)))
	if build.countBytes < counts*8/10 || build.countBytes > counts*2 {
		t.Errorf("estimated %d bytes for a count response of %d", build.countBytes, counts)
	}
	export := int64(len(source.native(source.series, 1)))
	if build.stats.RetainedBytes < export*8/10 || build.stats.RetainedBytes > export*10 {
		t.Errorf("%d retained bytes for an export of %d", build.stats.RetainedBytes, export)
	}
}

// A failure that does not depend on a known limit can still come from the size
// of a merged group. The next attempt has the parts again, and not every merged
// group fails once.
func TestMergedGroupThatFailsIsTakenApart(t *testing.T) {
	for name, limit := range map[string]int{"guessed group": 4, "verified groups": 20} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{series: letterNames(300), samples: 1}
			cfg := source.config(150)
			cfg.HTTPClient.Transport = indexSource{source, targetGroupSeries}
			source.refuse = func(path string, matching int) (int, string) {
				if path == "query" && matching > limit {
					return http.StatusServiceUnavailable, "timeout exceeded during query execution: 30 seconds; increase -search.maxQueryDuration"
				}
				return 0, ""
			}
			failed := 0
			for range 2 * refusedWindows {
				var k keptSeries
				if _, err := k.build(cfg); err != nil {
					failed++
					continue
				}
				k.requireEachOnce(t, source.series)
			}
			if failed == 0 || failed > 2 {
				t.Fatalf("%d attempts failed", failed)
			}
		})
	}
}

// One series that cannot be normalized does not take others with it.
func TestMergedGroupDoesNotFallBack(t *testing.T) {
	source := &groupSource{series: letterNames(600), samples: 10}
	source.scales = func(labels map[string]string) bool { return strings.HasSuffix(labels["__name__"], "_597") }
	cfg := source.config(3000)
	cfg.HTTPClient.Transport = indexSource{source, targetGroupSeries}
	for window := range 4 {
		source.exports = nil
		var k keptSeries
		if _, err := k.build(cfg); err != nil {
			t.Fatal(err)
		}
		k.requireEachOnce(t, source.series)
		again := 0
		for i, export := range source.exports[1:] {
			if slices.EqualFunc(export, source.exports[i], func(a, b map[string]string) bool { return maps.Equal(a, b) }) {
				again += len(export)
			}
		}
		if again != 1 {
			t.Fatalf("%d series were exported in their exported form in window %d", again, window)
		}
	}
}

// A limit of the source that the loads do not show is learned from the first
// merged group that exceeds it. Larger groups are tried again later, and less
// and less often.
func TestSourceLimitIsLearned(t *testing.T) {
	source := &groupSource{series: letterNames(160), samples: 1}
	limit := 8
	source.refuse = func(path string, matching int) (int, string) {
		if path == "query" && matching > limit {
			return http.StatusUnprocessableEntity, "the number of matching timeseries exceeds 8"
		}
		return 0, ""
	}
	cfg := source.config(100000)
	cfg.HTTPClient.Transport = indexSource{source, targetGroupSeries}
	var failed, groups []int
	run := func(windows int) {
		for range windows {
			source.exports = nil
			var k keptSeries
			build, err := k.build(cfg)
			if err != nil {
				t.Fatal(err)
			}
			k.requireEachOnce(t, source.series)
			failed, groups = append(failed, len(source.exports)-build.groups), append(groups, build.groups)
		}
	}
	const windows = 7 * refusedWindows
	run(windows)
	quiet, total := 0, 0
	for _, n := range failed[1:] {
		total += n
		if n == 0 {
			quiet++
		}
	}
	if total > 24 || quiet < windows-12 || groups[windows-1] > 60 {
		t.Fatalf("failed exports %v for %v groups", failed, groups)
	}
	if late := failed[4*refusedWindows:]; slices.Max(late) > 3 {
		t.Fatalf("failed exports of the later windows: %v", late)
	}
	// A limit that is gone is noticed.
	limit = 1000
	run(3 * maxPatience / refusedWindows)
	if n := groups[len(groups)-1]; n > groups[windows-1]/2 {
		t.Fatalf("still %d groups after %d without the limit, before it %d", n, 3*maxPatience/refusedWindows, groups[windows-1])
	}
}

// Whatever the series, limits and failures are, a complete build has every
// series once, and the groups for the next attempt are the leaves of a tree in
// its order.
func TestRandomWindowsHaveEverySeriesOnce(t *testing.T) {
	complete, failures := 0, 0
	for seed := range uint64(60) {
		rng := rand.New(rand.NewPCG(seed, 77))
		randomSeries := func() []map[string]string {
			alphabet := []string{"a", "b", "_", ".", "|", "\\", "é", "\x01", "\ufffd", "zz"}
			seen := map[string]bool{}
			var series []map[string]string
			for range 5 + rng.IntN(100) {
				labels := map[string]string{"__name__": ""}
				for _, label := range []string{"__name__", "l", "job"} {
					for range rng.IntN(4) {
						labels[label] += alphabet[rng.IntN(len(alphabet))]
					}
				}
				key, _ := json.Marshal(labels)
				if len(labels) > 1 && !seen[string(key)] {
					seen[string(key)] = true
					series = append(series, labels)
				}
			}
			return series
		}
		source := &groupSource{series: randomSeries(), samples: 2 + rng.IntN(3), replicas: 1 + rng.IntN(2)}
		if rng.IntN(4) == 0 {
			source.scales = func(labels map[string]string) bool { return strings.HasPrefix(labels["l"], "b") }
		}
		sourceLimit, down := 1000, 0
		if rng.IntN(2) == 0 {
			sourceLimit = 5 + rng.IntN(40)
		}
		source.refuse = func(path string, matching int) (int, string) {
			if down > 0 && rng.IntN(down) == 0 {
				return http.StatusServiceUnavailable, "down"
			}
			if path == "query" && matching > sourceLimit {
				return http.StatusUnprocessableEntity, "the number of matching timeseries exceeds 1"
			}
			return 0, ""
		}
		cfg := source.config(source.samples * (10 + rng.IntN(60)))
		if rng.IntN(3) == 0 {
			cfg.Normalization = NormalizeOff
		}
		cfg.HTTPClient.Transport = indexSource{source, []int64{1, 100, targetGroupSeries}[rng.IntN(3)]}
		for range 10 {
			down = rng.IntN(2) * (5 + rng.IntN(100))
			if rng.IntN(3) == 0 {
				source.series = randomSeries()
			}
			var k keptSeries
			if _, err := k.build(cfg); err != nil {
				failures++
			} else {
				complete++
				k.requireEachOnce(t, source.series)
			}
			plan := cfg.Groups.get(hotStream, Source{})
			var tree []seriesgroup.Group
			for _, g := range plan.groups {
				group := g.Group
				for len(tree) > 0 {
					node, ok := seriesgroup.Merge(tree[len(tree)-1], group)
					if !ok {
						break
					}
					group, tree = node, tree[:len(tree)-1]
				}
				tree = append(tree, group)
			}
			if len(tree) != 1 || len(tree[0]) != 0 {
				t.Fatalf("seed %d: the next groups are not the leaves of a tree: %v", seed, tree)
			}
		}
	}
	if complete < 200 || failures < 50 {
		t.Fatalf("%d builds were complete and %d failed", complete, failures)
	}
}

// What an attempt learns decides which groups the next one starts with.
func TestPlanAfterAnAttempt(t *testing.T) {
	var names []weighted
	for _, labels := range letterNames(64) {
		names = append(names, weighted{labels["__name__"], targetGroupSeries})
	}
	total := int64(len(names)) * targetGroupSeries
	leaves, err := divide(seriesgroup.NameLabel, names, total, total, targetGroupSeries).Groups()
	if err != nil {
		t.Fatal(err)
	}
	if len(leaves) < 32 {
		t.Fatalf("%d groups", len(leaves))
	}
	verified := func(load float64) []plannedGroup {
		var done []plannedGroup
		for _, g := range leaves {
			done = append(done, plannedGroup{Group: g, load: load, known: true})
		}
		return done
	}
	newWindow := func() *windowGroups {
		return &windowGroups{plan: groupPlan{refused: map[string]int{}}, maxGuess: maxMergedUnverified}
	}

	t.Run("room for growth", func(t *testing.T) {
		// Two groups of 0.4 leave too little room, unless the packs ran out.
		w := newWindow()
		w.done = verified(0.4)
		if n := len(w.next(nil, false).groups); n != len(leaves) {
			t.Errorf("%d of %d groups after a complete build", n, len(leaves))
		}
		for _, limit := range []error{pack.ErrPackLimit, errTooManyExports} {
			w = newWindow()
			w.done = verified(0.4)
			if n := len(w.next(limit, false).groups); n >= len(leaves) || n < len(leaves)/2 {
				t.Errorf("%d of %d groups after %v", n, len(leaves), limit)
			}
		}
	})

	t.Run("a refusal ends", func(t *testing.T) {
		w := newWindow()
		w.plan.refused["a"], w.plan.refused["b"] = 1, refusedWindows
		w.completed()
		if _, ok := w.plan.refused["a"]; ok || w.plan.refused["b"] != refusedWindows-1 {
			t.Errorf("refused: %v", w.plan.refused)
		}
	})

	t.Run("guesses", func(t *testing.T) {
		w := newWindow()
		w.plan.groups = planOf(leaves...).groups
		w.done = []plannedGroup{{load: 0.001, known: true}}
		w.mergeUnverified()
		merged := len(w.plan.groups[0].parts)
		if merged < 4 || merged > maxMergedUnverified {
			t.Fatalf("%d groups were merged", merged)
		}
		w.unmerge(pack.ErrTooLarge)
		if len(w.plan.groups) != len(leaves) {
			t.Fatalf("%d of %d groups after a wrong guess", len(w.plan.groups), len(leaves))
		}
		w.mergeUnverified()
		if n := len(w.plan.groups[0].parts); n < 2 || n > merged/2 {
			t.Errorf("%d groups were merged after a wrong guess of %d", n, merged)
		}
		// Never fewer than two, or no guess would be tried again.
		for range 5 {
			w.mergeUnverified()
			if len(w.plan.groups[0].parts) == 0 {
				break
			}
			w.unmerge(pack.ErrTooLarge)
		}
		if w.maxGuess != 2 {
			t.Errorf("at most %d groups can be merged", w.maxGuess)
		}
	})

	t.Run("no guess after another failure", func(t *testing.T) {
		w := newWindow()
		w.plan.groups = planOf(leaves...).groups
		w.done = []plannedGroup{{load: 0.001, known: true}}
		w.mergeUnverified()
		w.done = nil
		// Another failure than one of this group says nothing about it.
		other := *w
		other.plan.groups = slices.Clone(w.plan.groups)
		other.plan.refused = map[string]int{}
		if plan := other.next(errors.New("upload"), false); len(plan.groups) == len(leaves) || plan.noGuess || len(plan.refused) != 0 {
			t.Fatalf("%d of %d groups after a failed upload", len(plan.groups), len(leaves))
		}
		w.exporting = true
		w.plan = w.next(errors.New("timeout"), false)
		if len(w.plan.groups) != len(leaves) || !w.plan.noGuess {
			t.Fatalf("%d of %d groups", len(w.plan.groups), len(leaves))
		}
		w.plan.maxLoad = 0
		w.done = []plannedGroup{{load: 0.001, known: true}}
		w.mergeUnverified()
		if len(w.plan.groups) != len(leaves) {
			t.Error("the next attempt guessed again")
		}
		w.completed()
		w.mergeUnverified()
		if len(w.plan.groups) == len(leaves) {
			t.Error("no guess after a complete build")
		}
	})
}

// Small packs of the groups share a pack in the order of the metric names. The
// joined packs have every series of a complete window once, whatever fails and
// is split, and the count of the packs is that of the window.
func TestGroupsSharePacks(t *testing.T) {
	fewer := 0
	for seed := range uint64(60) {
		rng := rand.New(rand.NewPCG(seed, 78))
		source := &groupSource{series: letterNames(20 + rng.IntN(100)), samples: 2, replicas: 1}
		if rng.IntN(3) == 0 {
			odd := fmt.Sprintf("_%d", rng.IntN(10))
			source.scales = func(labels map[string]string) bool { return strings.HasSuffix(labels["__name__"], odd) }
		}
		limit := 1 + rng.IntN(20)
		source.refuse = func(path string, matching int) (int, string) {
			if path == "query" && matching > limit {
				return http.StatusUnprocessableEntity, "the number of matching timeseries exceeds 1"
			}
			return 0, ""
		}
		cfg := source.config(100000)
		cfg.PackLimits.MaxSeries = 1 + rng.IntN(30)
		var k keptSeries
		memory := &MemoryStats{}
		next, keeps := k.sink(), 0
		emitted, begin, emit, keepPacks := 0, next.begin, next.emit, next.keep
		next.begin = func(whole bool) { emitted = 0; begin(whole) }
		next.emit = func(idx *pack.Index, data []byte) error { emitted++; return emit(idx, data) }
		next.keep = func() error { keeps += emitted; emitted = 0; return keepPacks() }
		joiner := &packJoiner{next: next, limits: cfg.PackLimits, memory: memory}
		last := 0
		joined := joiner.sink()
		keep := joined.keep
		joined.keep = func() error {
			err := keep()
			if n := joiner.packs(); n < last {
				t.Fatalf("%d packs after %d", n, last)
			}
			last = joiner.packs()
			return err
		}
		build, err := buildVerifiedPacks(context.Background(), cfg, Source{ID: "hot", URL: "http://source.invalid"}, pack.Tenant{}, groupStart, groupEnd, joined)
		if err != nil {
			t.Fatal(err)
		}
		if err := joiner.finish(); err != nil {
			t.Fatal(err)
		}
		k.requireEachOnce(t, source.series)
		if memory.Snapshot().PackBytes != 0 || memory.Snapshot().PackPeakBytes == 0 {
			t.Fatalf("seed %d: %+v", seed, memory.Snapshot())
		}
		if keeps != last || joiner.packs() != last || last > build.packs || build.series != len(source.series) {
			t.Fatalf("seed %d: %d packs of %d, %d series", seed, last, build.packs, build.series)
		}
		if last < build.packs {
			fewer++
		}
	}
	if fewer < 30 {
		t.Fatalf("packs were shared in %d windows", fewer)
	}
}

type failingPut struct {
	objectstore.BlobStore
	n, at int
}

func (f *failingPut) Put(ctx context.Context, key string, data []byte) error {
	if f.n++; f.n == f.at {
		return errors.New("injected PUT failure")
	}
	return f.BlobStore.Put(ctx, key, data)
}

// A joined pack is uploaded after its groups were verified, by a later group or
// at the end. No window is published without it.
func TestFailedPutOfASharedPack(t *testing.T) {
	const puts = 6 // Three packs with two objects each.
	for at := 1; at <= puts+1; at++ {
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
		cfg.PackLimits.MaxSeries, cfg.Groups = 2, &GroupHints{}
		// The splits come first, so that only the packs of the window are left.
		groups, err := (&seriesgroup.Node{Label: "__name__", Prefixes: []string{"a"}, Without: &seriesgroup.Node{Label: "__name__", Prefixes: []string{"b"}, Without: &seriesgroup.Node{Label: "__name__", Prefixes: []string{"c"}, Without: &seriesgroup.Node{Label: "__name__", Prefixes: []string{"d"}}}}}).Groups()
		if err != nil {
			t.Fatal(err)
		}
		cfg.Groups.set(cfg.Tenants[0]+"\x00"+cfg.Sources[0].ID, planOf(groups...))
		a, _ := newSQLiteArchiver(t, cfg)
		failing := &failingPut{BlobStore: a.Store, at: at}
		a.Store = failing
		result, err := a.RunPass(context.Background(), time.UnixMilli(groupEnd).Add(cfg.Age))
		published := result != nil && result.CommittedWindows == 1
		if at > puts {
			if !published || err != nil || failing.n != puts {
				t.Fatalf("%d PUTs, published %v: %v", failing.n, published, err)
			}
		} else if published {
			t.Errorf("%sPUT %d failed, but the window was published", groupsProperty, at)
		}
	}
}

// The limit of a window counts its packs, and not its groups.
func TestMoreGroupsThanPacks(t *testing.T) {
	source := &groupSource{series: letterNames(catalog.MaxPacksPerWindow + 100), samples: 1}
	cfg := source.config(1)
	var names []weighted
	for _, labels := range source.series {
		names = append(names, weighted{labels["__name__"], targetGroupSeries})
	}
	total := int64(len(names)) * targetGroupSeries
	groups, err := divide(seriesgroup.NameLabel, names, total, total, targetGroupSeries).Groups()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Groups.set(hotStream, planOf(groups...))
	var k keptSeries
	joiner := &packJoiner{next: k.sink(), limits: cfg.PackLimits}
	build, err := buildVerifiedPacks(context.Background(), cfg, Source{ID: "hot", URL: "http://source.invalid"}, pack.Tenant{}, groupStart, groupEnd, joiner.sink())
	if err != nil || joiner.finish() != nil {
		t.Fatal(err)
	}
	if build.groups <= catalog.MaxPacksPerWindow || joiner.packs() != 1 {
		t.Fatalf("%d groups in %d packs", build.groups, joiner.packs())
	}
	k.requireEachOnce(t, source.series)
}

// The report of a window that fails has the packs that were built until then.
func TestPreflightOfAFailedDividedWindow(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c", "d"), samples: 10}
	source.wrongCount = func(matching int) bool { return matching == 2 && len(source.exports) == 3 }
	cfg := baseConfig("http://source.invalid")
	cfg.HTTPClient = &http.Client{Transport: source}
	cfg.CoverageStart, cfg.StartMS, cfg.EndMS, cfg.MaxSamples = groupStart, groupStart, groupEnd, 20
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := Preflight(ctx, cfg, time.UnixMilli(groupEnd).Add(cfg.Age))
	if err == nil || out.Verified || len(out.Packs) != 2 || out.Packs[0].Series != 2 || out.Packs[1].Series != 2 {
		t.Fatalf("%+v %v", out, err)
	}
}

// A pack that cannot be uploaded says nothing about the groups that are left.
func TestFailedUploadDoesNotRefuseTheNextGroup(t *testing.T) {
	groups, err := (&seriesgroup.Node{Label: "__name__", Prefixes: []string{"a", "b"},
		With:    &seriesgroup.Node{Label: "__name__", Prefixes: []string{"a"}},
		Without: &seriesgroup.Node{Label: "__name__", Prefixes: []string{"c"}}}).Groups()
	if err != nil {
		t.Fatal(err)
	}
	w := windowGroups{plan: planOf(groups...)}
	for i := range w.plan.groups {
		w.plan.groups[i].load, w.plan.groups[i].known = 0.25, true
	}
	w.plan.groups = w.mergeKnown(w.plan.groups, 0.5)
	if len(w.plan.groups) != 2 {
		t.Fatalf("%d groups", len(w.plan.groups))
	}
	source := &groupSource{series: namedSeries("a", "b", "c", "d"), samples: 10}
	cfg := source.config(100000)
	cfg.Groups.set(hotStream, w.plan)
	sink := (&keptSeries{}).sink()
	sink.keep = func() error { return errors.New("upload") }
	if _, err := buildVerifiedPacks(context.Background(), cfg, Source{ID: "hot", URL: "http://source.invalid"}, pack.Tenant{}, groupStart, groupEnd, sink); err == nil {
		t.Fatal("no error")
	}
	if plan := cfg.Groups.get(hotStream, Source{}); len(plan.refused) != 0 || plan.maxLoad != 0 || plan.noGuess {
		t.Fatalf("%+v", plan)
	}
}
