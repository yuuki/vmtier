package archive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/pack"
)

// auditedWindow archives the series of source and returns the audit of them.
func auditedWindow(t *testing.T, source *groupSource) *Auditor {
	t.Helper()
	a, cfg := archiveGroups(t, source)
	now := time.UnixMilli(groupEnd).Add(cfg.Age)
	if result, err := a.RunPass(context.Background(), now); err != nil {
		t.Fatalf("%+v: %v", result, err)
	}
	return &Auditor{
		Store: a.Store, Catalog: a.Catalog, Config: cfg, Tenant: cfg.Tenants[0], SourceID: cfg.Sources[0].ID,
		Start: groupStart, End: groupEnd, Now: func() time.Time { return now },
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

// A metric with more series than the source lists at once is divided by the
// values of its labels. The series without the label are not lost.
func TestAuditDividesLargeMetrics(t *testing.T) {
	source := &groupSource{samples: 10}
	for i := range 40 {
		source.series = append(source.series, map[string]string{"__name__": "big", "host": fmt.Sprint(i / 8), "cpu": fmt.Sprint(i % 8)})
	}
	source.series = append(source.series, map[string]string{"__name__": "big", "host": "0"})
	audit := auditedWindow(t, source)
	extra := map[string]string{"__name__": "big", "device": "x"}
	source.series = append(slices.Clone(source.series), extra)
	refuse := func(limit int) func(string, int) (int, string) {
		return func(path string, matching int) (int, string) {
			if path == "series" && matching > limit {
				return http.StatusUnprocessableEntity, fmt.Sprintf("the number of matching timeseries exceeds %d", limit)
			}
			return 0, ""
		}
	}
	for _, limit := range []int{6, 1} {
		source.refuse = refuse(limit)
		result, err := audit.Run(context.Background())
		if !errors.Is(err, ErrSeriesMissing) || !result.Complete || result.MissingSeries != 1 || result.Windows[0].ListedSeries != 42 || !maps.Equal(result.Windows[0].Examples[0].Labels, extra) {
			t.Fatalf("limit %d: %+v: %v", limit, result, err)
		}
	}
	source.refuse = refuse(0)
	if result, err := audit.Run(context.Background()); !errors.Is(err, pack.ErrTooLarge) || errors.Is(err, ErrSeriesMissing) || result.Complete || result.Windows[0].Complete {
		t.Fatalf("%+v: %v", result, err)
	}
}

// Lists that leave out published series or are not whole prove nothing.
func TestAuditRefusesIncompleteLists(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*groupSource, *Auditor)
		want   string
	}{
		"metric": {func(s *groupSource, _ *Auditor) { s.series = s.series[1:] }, "does not list 1 metric names"},
		"series": {func(s *groupSource, _ *Auditor) {
			s.series = append(slices.Clone(s.series[1:]), map[string]string{"__name__": "a", "job": "b"})
		}, "does not list 1 series"},
		"partial answer": {func(s *groupSource, a *Auditor) {
			a.Config.HTTPClient = &http.Client{Transport: partialLists{s}}
		}, "partial"},
		"many metrics": {func(s *groupSource, _ *Auditor) {
			for i := range auditListLimit {
				s.series = append(s.series, map[string]string{"__name__": fmt.Sprint("m", i)})
			}
		}, "-search.maxTagValues"},
		"expired window": {func(_ *groupSource, a *Auditor) {
			now := time.UnixMilli(groupStart).Add(a.Config.Retention)
			a.Now = func() time.Time { return now }
		}, "expired"},
		"cut window": {func(_ *groupSource, a *Auditor) { a.End-- }, "window aligned"},
		"later window": {func(_ *groupSource, a *Auditor) {
			a.Start, a.End = groupEnd, groupEnd+3_600_000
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
