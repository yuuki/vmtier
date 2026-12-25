package archive

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/VictoriaMetrics/metricsql"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

const (
	// maxAuditListBytes bounds one list of names, values or series.
	maxAuditListBytes = 256 << 20
	// auditListLimit is the number of label values that the source lists by
	// default (-search.maxTagValues). It cuts longer lists without a sign.
	auditListLimit = 100_000
	// maxAuditSplits bounds the labels that divide one metric.
	maxAuditSplits = 3
	// auditBatchSeries and auditBatchBytes bound one count query. The source
	// accepts queries of 16 KiB by default (-search.maxQueryLen).
	auditBatchSeries = 50
	auditBatchBytes  = 8 << 10
	// maxAuditExamples bounds the missing series that a window reports.
	maxAuditExamples = 20
	// maxAuditExtra bounds the series that wait for their sample counts, apart
	// from those of one list.
	maxAuditExtra = 10_000
)

// ErrSeriesMissing reports series with samples in the source that the published
// window does not have.
var ErrSeriesMissing = errors.New("the source has series that the published windows do not have")

// AuditResult is the report of one audit.
type AuditResult struct {
	Tenant        string        `json:"tenant"`
	Source        string        `json:"source"`
	StartMS       int64         `json:"start_ms"`
	EndMS         int64         `json:"end_ms"`
	Complete      bool          `json:"complete"`
	MissingSeries int           `json:"missing_series"`
	Windows       []AuditWindow `json:"windows"`
	Error         string        `json:"error,omitempty"`
}

// AuditWindow compares the series of one published window.
type AuditWindow struct {
	StartMS int64 `json:"start_ms"`
	EndMS   int64 `json:"end_ms"`
	// Complete is whether all series were compared.
	Complete bool `json:"complete"`
	Metrics  int  `json:"metrics"`
	// PublishedSeries is the number of series in the indexes of the window.
	PublishedSeries int `json:"published_series"`
	// ListedSeries is the number of series that the source lists for the UTC
	// days of the window, and NoSamples those of them that have no sample in it.
	ListedSeries int `json:"listed_series"`
	NoSamples    int `json:"listed_without_samples"`
	// Missing has samples in the source and is not published.
	Missing  int             `json:"missing_series"`
	Examples []MissingSeries `json:"missing_examples,omitempty"`
}

// MissingSeries is one series that a published window does not have.
type MissingSeries struct {
	Labels  map[string]string `json:"labels"`
	Samples int               `json:"samples"`
}

// Auditor compares the series of published windows with those that the source
// lists by itself (ADR 0039). The archiver selects the series of a window by
// predicates on their labels and checks them with the same predicates, so a
// series that the source left out of all of them would not be noticed. The
// audit asks for each metric name instead. It only reads.
type Auditor struct {
	Store            objectstore.BlobStore
	Catalog          catalog.Repository
	Config           Config
	Tenant, SourceID string
	// Start and End are bounds of published windows.
	Start, End int64
	Now        func() time.Time
}

// Run audits every published window of the range. It returns an error if series
// are missing, and also if the lists of the source cannot be complete. The
// report has what was found until then.
func (a *Auditor) Run(ctx context.Context) (*AuditResult, error) {
	out := &AuditResult{Tenant: a.Tenant, Source: a.SourceID, StartMS: a.Start, EndMS: a.End, Windows: []AuditWindow{}}
	err := a.run(ctx, out)
	out.Complete = err == nil
	if out.MissingSeries > 0 {
		err = errors.Join(fmt.Errorf("%w: %d", ErrSeriesMissing, out.MissingSeries), err)
	}
	if err != nil {
		out.Error = err.Error()
	}
	return out, err
}

func (a *Auditor) run(ctx context.Context, out *AuditResult) error {
	cfg := a.Config
	cfg.StartMS, cfg.EndMS = a.Start, a.End
	if err := cfg.validateConfig(); err != nil {
		return err
	}
	if a.Now == nil {
		a.Now = time.Now
	}
	i := slices.IndexFunc(cfg.Sources, func(s Source) bool { return s.ID == a.SourceID })
	if i < 0 || !slices.Contains(cfg.Tenants, a.Tenant) {
		return errors.New("audit requires a configured tenant and source")
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = sourceClient()
	}
	// The counts of the audit are not those of a bounded export.
	cfg.MaxSamples = math.MaxInt
	tenant, err := pack.ParseTenant(a.Tenant)
	if err != nil {
		return err
	}
	for start := a.Start; start < a.End; {
		w, err := a.window(ctx, start)
		if err != nil {
			return err
		}
		audit := windowAudit{cfg: cfg, source: cfg.Sources[i], tenant: tenant, start: w.Start, end: w.End, store: a.Store}
		// The source must have the whole window before and after the audit.
		if err := cfg.validateTime(w.Start, w.End, a.Now()); err != nil {
			return fmt.Errorf("window [%d,%d): %w", w.Start, w.End, err)
		}
		report, err := audit.run(ctx, w)
		if err == nil {
			err = cfg.validateTime(w.Start, w.End, a.Now())
		}
		report.Complete = err == nil
		out.Windows = append(out.Windows, report)
		out.MissingSeries += report.Missing
		if err != nil {
			return fmt.Errorf("window [%d,%d): %w", w.Start, w.End, err)
		}
		start = w.End
	}
	return nil
}

// window returns the published window that starts at start.
func (a *Auditor) window(ctx context.Context, start int64) (catalog.Window, error) {
	readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	plan, err := a.Catalog.Select(readCtx, catalog.Selection{Tenant: a.Tenant, SourceID: a.SourceID, Start: start, End: start + 1})
	if err != nil {
		return catalog.Window{}, err
	}
	if len(plan.Windows) != 1 {
		return catalog.Window{}, fmt.Errorf("no window is published at %d", start)
	}
	w := plan.Windows[0]
	if w.Start != start || w.End > a.End {
		return catalog.Window{}, fmt.Errorf("the range [%d,%d) must have the bounds of published windows; one is [%d,%d)", a.Start, a.End, w.Start, w.End)
	}
	return w, nil
}

// seriesID identifies a series by its labels.
type seriesID [16]byte

func seriesIDOf(labels map[string]string) seriesID {
	key, _ := json.Marshal(oracleLabels(labels))
	return seriesIDOfKey(string(key))
}

// seriesIDOfKey takes the encoded labels that queryCounts returns.
func seriesIDOfKey(key string) seriesID {
	sum := sha256.Sum256([]byte(key))
	return seriesID(sum[:16])
}

type windowAudit struct {
	cfg        Config
	source     Source
	tenant     pack.Tenant
	store      objectstore.BlobStore
	start, end int64

	// published has the series of the indexes, and whether the source listed
	// them.
	published map[seriesID]bool
	// extra has the series that the source listed and the window does not have.
	// They have samples on a day of the window, but perhaps not in the window.
	extra  []map[string]string
	report AuditWindow
}

func (w *windowAudit) run(ctx context.Context, window catalog.Window) (AuditWindow, error) {
	w.report = AuditWindow{StartMS: w.start, EndMS: w.end}
	names, err := w.readIndexes(ctx, window)
	if err != nil {
		return w.report, err
	}
	listed, err := w.labelValues(ctx, seriesgroup.NameLabel, "")
	if err != nil {
		return w.report, fmt.Errorf("metric names of the source: %w", err)
	}
	if len(listed) >= auditListLimit {
		return w.report, fmt.Errorf("the source listed %d metric names, and by default it leaves out those above %d (-search.maxTagValues): the audit would not be complete", len(listed), auditListLimit)
	}
	w.report.Metrics = len(listed)
	for _, name := range listed {
		delete(names, name)
	}
	delete(names, "")
	if len(names) > 0 {
		return w.report, fmt.Errorf("the source does not list %d metric names that the window has, so its list is not complete", len(names))
	}
	// Series without a name are in no list of names.
	for _, name := range append(listed, "") {
		if err := w.auditSeries(ctx, []labelFilter{{seriesgroup.NameLabel, name}}); err != nil {
			return w.report, fmt.Errorf("series of metric %q: %w", name, err)
		}
		if len(w.extra) >= maxAuditExtra {
			if err := w.confirm(ctx); err != nil {
				return w.report, err
			}
		}
	}
	if err := w.confirm(ctx); err != nil {
		return w.report, err
	}
	unlisted := 0
	for _, seen := range w.published {
		if !seen {
			unlisted++
		}
	}
	if unlisted > 0 {
		return w.report, fmt.Errorf("the source does not list %d series that the window has, so its lists are not complete, or the series were deleted", unlisted)
	}
	return w.report, nil
}

// readIndexes collects the series of the window, and returns their names.
func (w *windowAudit) readIndexes(ctx context.Context, window catalog.Window) (map[string]bool, error) {
	w.published = map[seriesID]bool{}
	names := map[string]bool{}
	for _, ref := range window.Packs {
		data, err := objectstore.GetAtMost(ctx, w.store, ref.IndexKey, ref.IndexBytes)
		if err != nil {
			return nil, err
		}
		if int64(len(data)) != ref.IndexBytes || pack.Sum(data) != ref.IndexSHA256 {
			return nil, fmt.Errorf("index %s: size or checksum mismatch", ref.IndexKey)
		}
		idx, err := pack.ParseIndex(data, w.cfg.PackLimits)
		if err != nil {
			return nil, fmt.Errorf("index %s: %w", ref.IndexKey, err)
		}
		if idx.Tenant != w.tenant || idx.Start != w.start || idx.End != w.end || idx.SHA256 != ref.DataSHA256 {
			return nil, fmt.Errorf("index %s disagrees with the catalog", ref.IndexKey)
		}
		for _, s := range idx.Series {
			w.published[seriesIDOf(s.Labels)] = false
			names[s.Labels[seriesgroup.NameLabel]] = true
		}
	}
	w.report.PublishedSeries = len(w.published)
	return names, nil
}

// labelFilter selects the series with one value of a label. An empty value
// selects those without the label.
type labelFilter struct{ label, value string }

func selectorOf(filters []labelFilter) string {
	var selector []byte
	for i, f := range filters {
		if i > 0 {
			selector = append(selector, ',')
		}
		selector = (&metricsql.LabelFilter{Label: f.label, Value: f.value}).AppendString(selector)
	}
	return string(selector)
}

// auditSeries lists the series that filters select, and compares them with the
// window. If the source refuses that many series, it divides them by the values
// of one more label.
func (w *windowAudit) auditSeries(ctx context.Context, filters []labelFilter) error {
	err := w.listSeries(ctx, filters)
	if !errors.Is(err, pack.ErrTooLarge) || len(filters) > maxAuditSplits {
		return err
	}
	label, labelErr := w.divisor(ctx, filters)
	if labelErr != nil {
		return errors.Join(err, labelErr)
	}
	values, valuesErr := w.labelValues(ctx, label, selectorOf(filters))
	if valuesErr != nil {
		return errors.Join(err, valuesErr)
	}
	if len(values) >= auditListLimit {
		return fmt.Errorf("the source listed %d values of label %q, and can have left out others: %w", len(values), label, err)
	}
	for _, value := range append(values, "") {
		if err := w.auditSeries(ctx, append(slices.Clip(filters), labelFilter{label, value})); err != nil {
			return err
		}
	}
	return nil
}

// divisor returns the label with the most values among the selected series.
func (w *windowAudit) divisor(ctx context.Context, filters []labelFilter) (string, error) {
	q := w.listQuery(selectorOf(filters))
	q.Del("start")
	q.Del("end")
	q.Set("date", time.UnixMilli(w.start).UTC().Format(time.DateOnly))
	q.Set("topN", strconv.Itoa(indexTopN))
	var counts indexCounts
	if err := w.get(ctx, "status/tsdb", q, &counts); err != nil {
		return "", err
	}
	labels := slices.DeleteFunc(counts.ValuesByLabel, func(l weighted) bool {
		// One value divides the series if some do not have the label.
		return l.Count < 2 && counts.withLabel(l.Name) >= counts.TotalSeries || !seriesgroup.CanDivideBy(l.Name) || slices.ContainsFunc(filters, func(f labelFilter) bool { return f.label == l.Name })
	})
	if len(labels) == 0 {
		return "", errNoSplit
	}
	return slices.MaxFunc(labels, func(a, b weighted) int {
		return cmp.Or(cmp.Compare(a.Count, b.Count), strings.Compare(b.Name, a.Name))
	}).Name, nil
}

func (w *windowAudit) listQuery(selector string) url.Values {
	q := url.Values{"start": {seconds(w.start)}, "end": {seconds(w.end - 1)}, "deny_partial_response": {"1"}, "nocache": {"1"}}
	if selector != "" {
		q.Set("match[]", "{"+selector+"}")
	}
	return q
}

func (w *windowAudit) labelValues(ctx context.Context, label, selector string) ([]string, error) {
	var values []string
	err := w.get(ctx, "label/"+url.PathEscape(label)+"/values", w.listQuery(selector), &values)
	return slices.DeleteFunc(values, func(v string) bool { return v == "" }), err
}

func (w *windowAudit) listSeries(ctx context.Context, filters []labelFilter) error {
	var series []map[string]string
	if err := w.get(ctx, "series", w.listQuery(selectorOf(filters)), &series); err != nil {
		return err
	}
	for _, labels := range series {
		w.report.ListedSeries++
		id := seriesIDOf(labels)
		if _, ok := w.published[id]; ok {
			w.published[id] = true
			continue
		}
		w.extra = append(w.extra, labels)
	}
	return nil
}

// get decodes the data of one complete answer of the source.
func (w *windowAudit) get(ctx context.Context, path string, q url.Values, data any) error {
	resp, err := request(ctx, w.cfg, endpoint(w.source, w.tenant, path, q))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body := &io.LimitedReader{R: resp.Body, N: maxAuditListBytes + 1}
	v := struct {
		Status    string        `json:"status"`
		IsPartial completeCount `json:"isPartial"`
		Data      any           `json:"data"`
	}{Data: data}
	err = json.NewDecoder(body).Decode(&v)
	if body.N <= 0 {
		return pack.TooLarge("the source listed more than the audit accepts in one answer")
	}
	if err != nil {
		return fmt.Errorf("incomplete list of the source: %w", err)
	}
	if v.Status != "success" {
		return errors.New("the source did not return a complete list")
	}
	return nil
}

// confirm counts the samples of the listed series that the window does not have.
func (w *windowAudit) confirm(ctx context.Context) error {
	for len(w.extra) > 0 {
		var selectors []string
		n, size := 0, 0
		for n < min(len(w.extra), auditBatchSeries) {
			selector := selectorOf(seriesFilters(w.extra[n]))
			if n > 0 && size+len(selector) > auditBatchBytes {
				break
			}
			selectors = append(selectors, selector)
			size += len(selector)
			n++
		}
		counts := map[seriesID]int{}
		// The first function leaves out stale markers, which are also archived.
		for _, mode := range []string{"count_over_time", "stale_samples_over_time"} {
			got, err := queryCountsOf(ctx, w.cfg, w.source, w.tenant, strings.Join(selectors, " or "), w.start, w.end, mode)
			if err != nil {
				return fmt.Errorf("sample counts of unpublished series: %w", err)
			}
			for key, samples := range got {
				counts[seriesIDOfKey(key)] += samples
			}
		}
		for _, labels := range w.extra[:n] {
			samples := counts[seriesIDOf(labels)]
			if samples == 0 {
				w.report.NoSamples++
				continue
			}
			w.report.Missing++
			if len(w.report.Examples) < maxAuditExamples {
				maps.DeleteFunc(labels, func(_, value string) bool { return value == "" })
				w.report.Examples = append(w.report.Examples, MissingSeries{Labels: labels, Samples: samples})
			}
		}
		w.extra = w.extra[n:]
	}
	return nil
}

// seriesFilters selects a series, and possibly others with more labels. It
// leaves out labels that would make the query too long.
func seriesFilters(labels map[string]string) []labelFilter {
	filters := make([]labelFilter, 0, len(labels))
	for name, value := range labels {
		filters = append(filters, labelFilter{name, value})
	}
	slices.SortFunc(filters, func(a, b labelFilter) int {
		return cmp.Or(cmp.Compare(len(a.value), len(b.value)), strings.Compare(a.label, b.label))
	})
	size := 0
	for i, f := range filters {
		if size += len(f.label) + len(f.value) + 4; size > auditBatchBytes && i > 0 {
			return filters[:i]
		}
	}
	return filters
}
