package archive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
)

// auditedWindow archives the series of source and returns the audit of them.
func auditedWindow(t *testing.T, source *groupSource) *Auditor {
	t.Helper()
	a, cfg := archiveGroups(t, source)
	return auditOf(t, a, cfg, cfg.Sources[0].ID)
}

func auditOf(t *testing.T, a *Archiver, cfg Config, sourceID string) *Auditor {
	t.Helper()
	now := time.UnixMilli(groupEnd).Add(cfg.Age)
	if result, err := a.RunPass(context.Background(), now); err != nil {
		t.Fatalf("%+v: %v", result, err)
	}
	return &Auditor{
		Store: a.Store, Catalog: a.Catalog, Config: cfg, Tenant: cfg.Tenants[0], SourceID: sourceID,
		Start: groupStart, End: groupEnd, Now: func() time.Time { return now }, retryDelay: time.Microsecond,
	}
}

func auditSeries() []map[string]string {
	return append(namedSeries("a", "b", "c", "d"),
		map[string]string{"job": "nameless"},
		map[string]string{"__name__": "odd \"name\"", "label with spaces": "x\\\"\n,}", "日本": "語"})
}

func TestAuditFindsNoDifference(t *testing.T) {
	result, err := auditedWindow(t, &groupSource{series: auditSeries(), samples: 10}).Run(context.Background())
	if err != nil || !result.Complete || result.MissingSeries != 0 || len(result.Windows) != 1 {
		t.Fatalf("%+v: %v", result, err)
	}
	w := result.Windows[0]
	if !w.Complete || w.Metrics != 5 || w.PublishedSeries != 6 || w.ListedSeries != 6 || w.NoSamples != 0 {
		t.Fatalf("%+v", w)
	}
}

func TestAuditFindsMissingSeries(t *testing.T) {
	missing := []map[string]string{
		{"__name__": "a", "job": "b"},
		{"__name__": "new", "job": "a", "odd \"label\"": "x\\\"\n,}"},
		{"job": "other"},
		// Its selector also matches the published series with more labels.
		{"__name__": "a"},
	}
	source := &groupSource{series: auditSeries(), samples: 10}
	audit := auditedWindow(t, source)
	source.series = append(slices.Clone(source.series), missing...)
	result, err := audit.Run(context.Background())
	if !errors.Is(err, ErrSeriesMissing) || !result.Complete || result.MissingSeries != len(missing) || result.Error == "" {
		t.Fatalf("%+v: %v", result, err)
	}
	for _, labels := range missing {
		if !slices.ContainsFunc(result.Windows[0].Examples, func(m MissingSeries) bool {
			return maps.Equal(m.Labels, labels) && m.Samples == source.samples
		}) {
			t.Errorf("%v is not in %+v", labels, result.Windows[0].Examples)
		}
	}
}

// The index of the source has the series of a whole day.
func TestAuditIgnoresSeriesWithoutSamples(t *testing.T) {
	source := &groupSource{series: auditSeries(), samples: 10}
	audit := auditedWindow(t, source)
	for i := range 2*auditBatchSeries + 1 {
		source.series = append(source.series, map[string]string{"__name__": "idle", "n": fmt.Sprint(i)})
	}
	source.silent = func(labels map[string]string) bool { return labels["__name__"] == "idle" }
	result, err := audit.Run(context.Background())
	if err != nil || result.Windows[0].NoSamples != 2*auditBatchSeries+1 {
		t.Fatalf("%+v: %v", result, err)
	}
}

func incomplete(t *testing.T, result *AuditResult, err error, problem string) {
	t.Helper()
	if !errors.Is(err, ErrAuditIncomplete) || result.Complete || result.Windows[0].Complete || !strings.Contains(strings.Join(result.Windows[0].Problems, "\n"), problem) {
		t.Fatalf("%+v: %v, want problem %q", result, err, problem)
	}
}

// A metric with more series than the source lists at once is divided by the
// values of its labels. The series without the label are not lost.
func TestAuditDividesLargeMetrics(t *testing.T) {
	source := &groupSource{samples: 10}
	for i := range 40 {
		source.series = append(source.series, map[string]string{"__name__": "big", "host": fmt.Sprint(i / 8), "cpu": fmt.Sprint(i % 8), "U__x": fmt.Sprint(i), "__graphite__": "a.b"})
	}
	source.series = append(source.series, map[string]string{"__name__": "big", "host": "0"})
	audit := auditedWindow(t, source)
	extra := map[string]string{"__name__": "big", "device": "x", "U__x": "y"}
	source.series = append(slices.Clone(source.series), extra)
	for _, source.maxSeries = range []int{6, 1} {
		result, err := audit.Run(context.Background())
		if !errors.Is(err, ErrSeriesMissing) || !result.Complete || result.MissingSeries != 1 || result.Windows[0].ListedSeries != 42 || !maps.Equal(result.Windows[0].Examples[0].Labels, extra) {
			t.Fatalf("limit %d: %+v: %v", source.maxSeries, result, err)
		}
	}
	source.refuse = func(path string, matching int) (int, string) {
		if path == "series" && matching > 0 {
			return http.StatusUnprocessableEntity, "the number of matching timeseries exceeds 0"
		}
		return 0, ""
	}
	result, err := audit.Run(context.Background())
	incomplete(t, result, err, "do not divide them")
	if errors.Is(err, ErrSeriesMissing) {
		t.Fatal(err)
	}
}

// The source decodes a label name of this form in the path of a request.
func TestAuditDividesByAnEscapedLabel(t *testing.T) {
	source := &groupSource{samples: 10, maxSeries: 2}
	for i := range 5 {
		source.series = append(source.series, map[string]string{"__name__": "big", "U__a_b__c": fmt.Sprint(i)})
	}
	if result, err := auditedWindow(t, source).Run(context.Background()); err != nil || result.Windows[0].ListedSeries != 5 {
		t.Fatalf("%+v: %v", result, err)
	}
}

// The labels that divide a metric are chosen for few requests.
func TestDivisors(t *testing.T) {
	filters := []labelFilter{{"__name__", "big"}, {"used", "x"}}
	for name, tc := range map[string]struct {
		total  int64
		values []weighted
		with   []weighted
		want   []string
	}{
		"enough parts":     {300_000, []weighted{{"id", 90_000}, {"dc", 3}, {"host", 100}, {"rack", 20}}, nil, []string{"rack", "host", "id", "dc"}},
		"unusable labels":  {300_000, []weighted{{"id", 300_000}, {"used", 5}, {"__graphite__", 50}, {"a b", 50}, {"host", 100}}, nil, []string{"host"}},
		"one value":        {10, []weighted{{"everywhere", 1}, {"some", 1}}, []weighted{{"everywhere", 10}, {"some", 9}}, []string{"some"}},
		"no metric name":   {0, []weighted{{"job", 1}}, []weighted{{"job", 5}}, []string{"job"}},
		"nothing divides":  {10, nil, nil, nil},
		"too few in total": {300_000, []weighted{{"dc", 3}, {"az", 9}}, nil, []string{"az", "dc"}},
	} {
		t.Run(name, func(t *testing.T) {
			var got []string
			for _, l := range divisors(&indexCounts{TotalSeries: tc.total, ValuesByLabel: tc.values, SeriesByLabel: tc.with}, filters) {
				got = append(got, l.Name)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("%v, want %v", got, tc.want)
			}
		})
	}
}

// The source looks at all series of a day to find those without a name, and
// refuses that for many.
func TestAuditOfManySeriesFindsNamelessOnes(t *testing.T) {
	source := &groupSource{samples: 10, maxSeries: 2}
	for i := range 101 {
		source.series = append(source.series, map[string]string{"__name__": fmt.Sprint("m", i), "job": "a"})
	}
	audit := auditedWindow(t, source)
	if result, err := audit.Run(context.Background()); err != nil {
		t.Fatalf("%+v: %v", result, err)
	}
	source.series = append(slices.Clone(source.series), map[string]string{"job": "a"}, map[string]string{"job": "b"}, map[string]string{"zone": "c"})
	result, err := audit.Run(context.Background())
	if !errors.Is(err, ErrSeriesMissing) || !result.Complete || result.MissingSeries != 3 {
		t.Fatalf("%+v: %v", result, err)
	}
}

// The source has another meaning for one label, and JSON has no form for bytes
// that are not UTF-8.
func TestAuditOfSeriesThatCannotBeSelected(t *testing.T) {
	source := &groupSource{series: auditSeries(), samples: 10}
	audit := auditedWindow(t, source)
	archived := source.series
	source.series = append(slices.Clone(archived),
		map[string]string{"__name__": "a", "__graphite__": "x.y"},
		map[string]string{"__name__": "a", "host": "v\xff"},
		map[string]string{"__name__": "a", "bad\xff": "v"},
		map[string]string{"__name__": "a", "long": strings.Repeat("\x01", 5000), "more": strings.Repeat("\"", 5000)})
	result, err := audit.Run(context.Background())
	if !errors.Is(err, ErrSeriesMissing) || !result.Complete || result.MissingSeries != 4 {
		t.Fatalf("%+v: %v", result, err)
	}
	source.series = append(slices.Clone(archived), map[string]string{"__name__": "bad\xffname"})
	result, err = audit.Run(context.Background())
	incomplete(t, result, err, "not valid UTF-8")
}

// A few series are counted by their own labels, and many with their metric. A
// selector of few labels also selects the series with more, and then the
// answer can be too large.
func TestAuditCountsWithinTheLimitsOfTheSource(t *testing.T) {
	source := &groupSource{series: auditSeries(), samples: 10}
	for i := range 20 {
		source.series = append(source.series, map[string]string{"__name__": "wide", "n": fmt.Sprint(i)})
	}
	audit := auditedWindow(t, source)
	archived := source.series
	source.series = append(slices.Clone(archived), map[string]string{"__name__": "wide"})
	queries, limit := 0, 10
	source.refuse = func(path string, matching int) (int, string) {
		if path != "query" {
			return 0, ""
		}
		if queries++; matching > limit {
			return http.StatusUnprocessableEntity, "the number of matching timeseries exceeds 10"
		}
		return 0, ""
	}
	result, err := audit.Run(context.Background())
	if !errors.Is(err, ErrSeriesMissing) || !result.Complete || result.MissingSeries != 1 {
		t.Fatalf("%+v: %v", result, err)
	}
	limit = 0
	result, err = audit.Run(context.Background())
	incomplete(t, result, err, "cannot be counted")

	source.series = slices.Clone(archived)
	for i := range 10 * auditBatchSeries {
		source.series = append(source.series, map[string]string{"__name__": "wide", "new": fmt.Sprint(i)})
	}
	for _, tc := range []struct{ limit, queries int }{{1000, 2}, {auditBatchSeries, 2*10 + 1}} {
		limit, queries = tc.limit, 0
		result, err := audit.Run(context.Background())
		if !errors.Is(err, ErrSeriesMissing) || !result.Complete || result.MissingSeries != 10*auditBatchSeries || len(result.Windows[0].Examples) != maxAuditExamples || queries != tc.queries {
			t.Fatalf("%d queries: %+v: %v", queries, result, err)
		}
	}
}

// Stale markers are archived samples too.
func TestAuditCountsStaleMarkers(t *testing.T) {
	source := &groupSource{series: auditSeries(), samples: 10}
	audit := auditedWindow(t, source)
	source.series = append(slices.Clone(source.series), map[string]string{"__name__": "a", "job": "stale"})
	source.stale = func(labels map[string]string) bool { return labels["job"] == "stale" }
	result, err := audit.Run(context.Background())
	if !errors.Is(err, ErrSeriesMissing) || result.MissingSeries != 1 {
		t.Fatalf("%+v: %v", result, err)
	}
}

// A large metric can start on a later day of a compacted window.
func TestAuditDividesByEveryDay(t *testing.T) {
	source := &groupSource{maxSeries: 2, onDay: func(date string, _ map[string]string) bool { return date == "2023-11-15" }}
	for i := range 5 {
		source.series = append(source.series, map[string]string{"__name__": "late", "n": fmt.Sprint(i)})
	}
	w := &windowAudit{cfg: source.config(math.MaxInt), source: Source{ID: "hot", URL: "http://source.invalid"}, start: groupStart, end: groupStart + 48*3_600_000, problems: map[string]bool{}}
	if err := w.auditSeries(context.Background(), []labelFilter{{"__name__", "late"}}); err != nil || w.report.ProblemCount != 0 || w.report.ListedSeries != 5 {
		t.Fatalf("%+v: %v", w.report, err)
	}
}

// A setting for new packs does not change what published ones can have.
func TestAuditReadsPacksOfOtherLimits(t *testing.T) {
	audit := auditedWindow(t, &groupSource{series: auditSeries(), samples: 10})
	audit.Config.PackLimits.MaxBlocks = 1
	if result, err := audit.Run(context.Background()); err != nil {
		t.Fatalf("%+v: %v", result, err)
	}
}

// One failed answer does not end an audit, and an outage does.
func TestAuditRepeatsFailedRequests(t *testing.T) {
	source := &groupSource{series: auditSeries(), samples: 10}
	audit := auditedWindow(t, source)
	failures := 0
	source.refuse = func(path string, _ int) (int, string) {
		if path == "series" && failures > 0 {
			failures--
			return http.StatusServiceUnavailable, "down"
		}
		return 0, ""
	}
	failures = auditAttempts - 1
	if result, err := audit.Run(context.Background()); err != nil {
		t.Fatalf("%+v: %v", result, err)
	}
	failures = auditAttempts
	if result, err := audit.Run(context.Background()); err == nil || result.Complete || len(result.Windows) != 1 || result.Windows[0].Complete || result.Error == "" {
		t.Fatalf("%+v: %v", result, err)
	}
}

// Another process can replace a window during its audit, and then the series
// that it added are not missing.
func TestAuditFollowsAReplacedWindow(t *testing.T) {
	source := &groupSource{series: auditSeries(), samples: 10}
	audit := auditedWindow(t, source)
	repository := &replacedWindows{Repository: audit.Catalog}
	audit.Catalog = repository
	for _, tc := range []struct {
		replaced int
		ok       bool
	}{{0, true}, {1, true}, {auditAttempts, false}} {
		repository.selects, repository.replaced = 0, tc.replaced
		if result, err := audit.Run(context.Background()); (err == nil) != tc.ok || result.Complete != tc.ok || len(result.Windows) != 1 {
			t.Fatalf("replaced %d times: %+v: %v", tc.replaced, result, err)
		}
	}
}

// replacedWindows gives a window with other packs at each read, until it has been
// replaced often enough. The first read is that of the whole range.
type replacedWindows struct {
	catalog.Repository
	selects, replaced int
}

func (r *replacedWindows) Select(ctx context.Context, q catalog.Selection) (catalog.QueryPlan, error) {
	plan, err := r.Repository.Select(ctx, q)
	r.selects++
	if attempt := r.selects - 1; err == nil && attempt <= r.replaced && attempt%2 == 1 {
		plan.Windows[0].Packs = nil
	}
	return plan, err
}

func TestAuditOfSeveralWindows(t *testing.T) {
	source := &groupSource{series: auditSeries(), samples: 10}
	audit := auditedWindow(t, source)
	// The second window was published without its series.
	ctx := context.Background()
	status, err := audit.Catalog.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	next := catalog.Publication{Tenant: audit.Tenant, SourceID: audit.SourceID, Start: groupEnd, End: groupEnd + 3_600_000}
	if _, err := audit.Catalog.PublishWindow(ctx, status.Generation, next); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(next.End).Add(audit.Config.Age)
	audit.End, audit.Now = next.End, func() time.Time { return now }
	result, err := audit.Run(ctx)
	if !errors.Is(err, ErrSeriesMissing) || !result.Complete || len(result.Windows) != 2 || result.Windows[0].Missing != 0 || result.Windows[1].Missing != len(source.series) || result.MissingSeries != len(source.series) {
		t.Fatalf("%+v: %v", result, err)
	}
}

func TestAuditChecksTheIndexes(t *testing.T) {
	audit := auditedWindow(t, &groupSource{series: auditSeries(), samples: 10})
	for name, change := range map[string]func(*catalog.Window){
		"size":     func(w *catalog.Window) { w.Packs[0].IndexBytes++ },
		"checksum": func(w *catalog.Window) { w.Packs[0].IndexSHA256 = w.Packs[0].DataSHA256 },
		"data":     func(w *catalog.Window) { w.Packs[0].DataSHA256 = w.Packs[0].IndexSHA256 },
	} {
		a := *audit
		a.Catalog = changedWindow{audit.Catalog, change}
		if result, err := a.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "index ") || result.Complete {
			t.Fatalf("%s: %+v: %v", name, result, err)
		}
	}
}

type changedWindow struct {
	catalog.Repository
	change func(*catalog.Window)
}

func (r changedWindow) Select(ctx context.Context, q catalog.Selection) (catalog.QueryPlan, error) {
	plan, err := r.Repository.Select(ctx, q)
	if err == nil {
		r.change(&plan.Windows[0])
	}
	return plan, err
}

// Lists that leave out published series or are not whole prove nothing.
func TestAuditRefusesIncompleteLists(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*groupSource, *Auditor)
		want   string
	}{
		"metric": {func(s *groupSource, _ *Auditor) { s.series = s.series[1:] }, "deleted"},
		"series": {func(s *groupSource, _ *Auditor) {
			s.series = append(slices.Clone(s.series[1:]), map[string]string{"__name__": "a", "job": "b"})
		}, "does not list 1 series"},
		"partial answer": {func(s *groupSource, a *Auditor) {
			a.Config.HTTPClient = &http.Client{Transport: partialLists{s}}
		}, "partial"},
		"many metrics": {func(_ *groupSource, a *Auditor) {
			a.Config.HTTPClient = &http.Client{Transport: longList{a.Config.HTTPClient.Transport.(*groupSource)}}
		}, "-search.maxTagValues"},
		"names cut by the source": {func(_ *groupSource, a *Auditor) {
			a.Config.HTTPClient = &http.Client{Transport: cutNames{a.Config.HTTPClient.Transport.(*groupSource)}}
		}, "-search.maxTagValues"},
		"window that expires during the audit": {func(_ *groupSource, a *Auditor) {
			calls, now := 0, a.Now
			a.Now = func() time.Time {
				if calls++; calls > 2 {
					return time.UnixMilli(groupStart).Add(a.Config.Retention)
				}
				return now()
			}
		}, "expired"},
		"expired window": {func(_ *groupSource, a *Auditor) {
			now := time.UnixMilli(groupStart).Add(a.Config.Retention)
			a.Now = func() time.Time { return now }
		}, "expired"},
		"cut window": {func(_ *groupSource, a *Auditor) { a.End-- }, "window aligned"},
		"later window": {func(_ *groupSource, a *Auditor) {
			a.Start, a.End = groupEnd, groupEnd+3_600_000
			now := a.Now().Add(time.Hour)
			a.Now = func() time.Time { return now }
		}, "no window is published"},
		"unknown source": {func(_ *groupSource, a *Auditor) { a.SourceID = "other" }, "configured tenant and source"},
	} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{series: auditSeries(), samples: 10}
			audit := auditedWindow(t, source)
			tc.change(source, audit)
			result, err := audit.Run(context.Background())
			if err == nil || !strings.Contains(err.Error(), tc.want) || result.Complete {
				t.Fatalf("%+v: %v", result, err)
			}
		})
	}
}

// cutNames has no list with the first metric name, like a source with a lower
// limit. Its statistics still count the name.
type cutNames struct{ source *groupSource }

func (c cutNames) RoundTrip(r *http.Request) (*http.Response, error) {
	if !strings.HasSuffix(r.URL.Path, "/values") {
		return c.source.RoundTrip(r)
	}
	names := groupSource{series: c.source.series[1:]}
	return names.RoundTrip(r)
}

// longList has as many metric names as the source lists by default.
type longList struct{ source *groupSource }

func (l longList) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := l.source.RoundTrip(r)
	if err == nil && strings.HasSuffix(r.URL.Path, "/values") {
		resp.Body = io.NopCloser(bytes.NewReader(listAnswer(slices.Repeat([]string{"a", "b"}, auditListLimit/2))))
	}
	return resp, err
}

// partialLists marks the lists of the source as partial.
type partialLists struct{ source *groupSource }

func (p partialLists) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := p.source.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body = io.NopCloser(bytes.NewReader(bytes.Replace(body, []byte(`"isPartial":false`), []byte(`"isPartial":true`), 1)))
	return resp, err
}
