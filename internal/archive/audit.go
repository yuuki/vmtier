package archive

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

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
	// auditListSeries is the number of series that the source lists in one
	// answer by default (-search.maxSeries). It refuses more. The audit only
	// chooses labels by it.
	auditListSeries = 30_000
	// maxAuditSplits bounds the labels that divide one metric.
	maxAuditSplits = 8
	// auditBatchSeries and auditBatchBytes bound one count query for named
	// series. The source accepts 16 KiB by default (-search.maxQueryLen).
	auditBatchSeries = 50
	auditBatchBytes  = 8 << 10
	// maxAuditExamples bounds the missing series, and maxAuditProblems the
	// problems, that a window reports.
	maxAuditExamples = 20
	maxAuditProblems = 20
	// auditAttempts bounds the attempts at one request, and at a window that
	// another process replaces during its audit.
	auditAttempts = 3
)

// ErrSeriesMissing reports series with samples in the source that the published
// window does not have.
var ErrSeriesMissing = errors.New("the source has series that the published windows do not have")

// ErrAuditIncomplete reports that the audit could not compare every series.
var ErrAuditIncomplete = errors.New("the audit could not compare every series")

// AuditResult is the report of one audit.
type AuditResult struct {
	Tenant        string        `json:"tenant"`
	Source        string        `json:"source"`
	Shards        int           `json:"shards,omitempty"`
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
	// Complete is whether all series were compared. ProblemCount and Problems
	// tell why not.
	Complete     bool     `json:"complete"`
	ProblemCount int      `json:"problem_count,omitempty"`
	Problems     []string `json:"problems,omitempty"`
	Metrics      int      `json:"metrics"`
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
	Labels map[string]string `json:"labels"`
	// Shard is the shard whose conditions the series meets, of a source with
	// shards. A backfill takes its ID.
	Shard   string `json:"shard,omitempty"`
	Samples int    `json:"samples"`
}

// Auditor compares the series of published windows with those that the source
// lists by itself (ADR 0039). The archiver selects the series of a window by
// predicates on their labels and checks them with the same predicates, so a
// series that the source left out of all of them would not be noticed. The
// audit asks for each metric name instead. It only reads.
type Auditor struct {
	Store   objectstore.BlobStore
	Catalog catalog.Repository
	Config  Config
	// SourceID is a source, or a source with shards. The shards are audited
	// together: no metric name tells which of them a series belongs to.
	Tenant, SourceID string
	// Start and End are bounds of published windows.
	Start, End int64
	Now        func() time.Time

	retryDelay time.Duration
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
	audit, err := a.prepare(ctx)
	if len(audit.streams) > 1 {
		out.Shards = len(audit.streams)
	}
	if err != nil {
		return err
	}
	var incomplete error
	for start := a.Start; start < a.End; {
		report, err := a.auditWindow(ctx, audit, start)
		if report.EndMS == 0 {
			return err
		}
		report.Complete = err == nil && report.ProblemCount == 0
		out.Windows = append(out.Windows, report)
		out.MissingSeries += report.Missing
		slog.Info("audited window", "tenant", audit.tenant.String(), "source", a.SourceID, "start_ms", report.StartMS, "end_ms", report.EndMS,
			"published_series", report.PublishedSeries, "missing_series", report.Missing, "complete", report.Complete)
		if err != nil {
			return fmt.Errorf("window [%d,%d): %w", report.StartMS, report.EndMS, err)
		}
		if incomplete == nil && !report.Complete {
			incomplete = fmt.Errorf("%w: window [%d,%d): %s", ErrAuditIncomplete, report.StartMS, report.EndMS, report.Problems[0])
		}
		start = report.EndMS
	}
	return incomplete
}

// prepare checks the configuration and the whole range before any list.
func (a *Auditor) prepare(ctx context.Context) (windowAudit, error) {
	if a.Now == nil {
		a.Now = time.Now
	}
	if a.retryDelay == 0 {
		a.retryDelay = time.Second
	}
	cfg := a.Config
	cfg.StartMS, cfg.EndMS = a.Start, a.End
	if err := cfg.validateConfig(); err != nil {
		return windowAudit{}, err
	}
	tenant, err := pack.ParseTenant(a.Tenant)
	if err != nil {
		return windowAudit{}, err
	}
	streams, err := auditStreams(cfg, a.SourceID)
	if err != nil {
		return windowAudit{}, err
	}
	if len(streams) == 0 || !slices.Contains(cfg.Tenants, tenant.String()) {
		return windowAudit{}, errors.New("audit requires a configured tenant and source")
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = sourceClient()
	}
	// The counts of the audit are not those of a bounded export.
	cfg.MaxSamples = math.MaxInt
	audit := windowAudit{cfg: cfg, source: Source{ID: a.SourceID, URL: streams[0].URL}, streams: streams, tenant: tenant, store: a.Store, retryDelay: a.retryDelay}
	if err := cfg.validateTime(a.Start, a.End, a.Now()); err != nil {
		return audit, err
	}
	for start := a.Start; start < a.End; {
		_, end, err := a.windows(ctx, audit, start)
		if err != nil {
			return audit, err
		}
		start = end
	}
	return audit, nil
}

// auditStreams returns the streams that hold the series of a source: the source
// itself, or all its shards.
func auditStreams(cfg Config, id string) ([]Source, error) {
	ids := map[string]bool{id: true}
	for _, sharded := range cfg.ShardedSources {
		shards, err := sharded.Shards()
		if err != nil {
			return nil, err
		}
		for _, shard := range shards {
			if shard.ID == id {
				return nil, fmt.Errorf("%s is one shard; audit all shards of source %s together", id, sharded.ID)
			}
			if sharded.ID == id {
				ids[shard.ID] = true
			}
		}
	}
	return slices.DeleteFunc(slices.Clone(cfg.Sources), func(s Source) bool { return !ids[s.ID] }), nil
}

// auditWindow audits the published window that starts at start, of all shards. A
// backfill or a compaction can replace it meanwhile, and then the audit of it
// starts again.
func (a *Auditor) auditWindow(ctx context.Context, audit windowAudit, start int64) (AuditWindow, error) {
	windows, end, err := a.windows(ctx, audit, start)
	if err != nil {
		return AuditWindow{}, err
	}
	for attempt := 1; ; attempt++ {
		run := audit
		run.start, run.end = start, end
		if err = audit.cfg.validateTime(start, end, a.Now()); err != nil {
			return AuditWindow{StartMS: start, EndMS: end}, err
		}
		runErr := run.run(ctx, windows)
		// The source must have had the whole window until now.
		if err = audit.cfg.validateTime(start, end, a.Now()); err != nil || ctx.Err() != nil {
			return run.report, errors.Join(runErr, err)
		}
		after, afterEnd, err := a.windows(ctx, audit, start)
		if err != nil {
			return run.report, errors.Join(runErr, err)
		}
		if slices.EqualFunc(after, windows, sameWindow) {
			return run.report, runErr
		}
		if attempt == auditAttempts {
			return run.report, errors.Join(runErr, errors.New("the window was replaced during each attempt to audit it"))
		}
		windows, end = after, afterEnd
	}
}

func sameWindow(a, b catalog.Window) bool {
	return a.Start == b.Start && a.End == b.End && slices.EqualFunc(a.Packs, b.Packs, func(a, b catalog.PackRef) bool { return a.IndexKey == b.IndexKey })
}

// windows returns the published window of each stream that holds start, and the
// end of the shortest of them. A compaction can merge the windows of one shard
// and not those of another, so the audit goes from bound to bound, and a longer
// window is part of several steps.
func (a *Auditor) windows(ctx context.Context, audit windowAudit, start int64) ([]catalog.Window, int64, error) {
	windows := make([]catalog.Window, len(audit.streams))
	end, bound := int64(math.MaxInt64), start != a.Start
	for i, stream := range audit.streams {
		w, err := a.window(ctx, audit.tenant, stream.ID, start)
		if err != nil {
			return nil, 0, fmt.Errorf("source %s: %w", stream.ID, err)
		}
		windows[i], end, bound = w, min(end, w.End), bound || w.Start == start
	}
	if !bound || end > a.End {
		return nil, 0, fmt.Errorf("the range [%d,%d) must have the bounds of published windows, which a compaction can change; one is [%d,%d)", a.Start, a.End, windows[0].Start, end)
	}
	return windows, end, nil
}

// window returns the published window of a stream that holds start.
func (a *Auditor) window(ctx context.Context, tenant pack.Tenant, sourceID string, start int64) (catalog.Window, error) {
	readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	plan, err := a.Catalog.Select(readCtx, catalog.Selection{Tenant: tenant.String(), SourceID: sourceID, Start: start, End: start + 1})
	if err != nil {
		return catalog.Window{}, err
	}
	if len(plan.Windows) != 1 || start < plan.Windows[0].Start || start >= plan.Windows[0].End {
		return catalog.Window{}, fmt.Errorf("no window is published at %d", start)
	}
	return plan.Windows[0], nil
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
	cfg    Config
	source Source
	// streams are the shards of the source, or the source alone.
	streams    []Source
	tenant     pack.Tenant
	store      objectstore.BlobStore
	retryDelay time.Duration
	start, end int64

	// published has the series of the indexes, with the position of their
	// metric in names, or listedSeries once the source listed them. Series of a
	// window that is longer than the audited range have listedSeries at once:
	// the source need not list them for this range.
	published map[seriesID]int32
	names     []string
	// problems has the metrics that were not compared completely.
	problems map[string]bool
	report   AuditWindow
}

const listedSeries = -1

func (w *windowAudit) run(ctx context.Context, windows []catalog.Window) error {
	w.report = AuditWindow{StartMS: w.start, EndMS: w.end}
	w.problems = map[string]bool{}
	w.published = map[seriesID]int32{}
	names := map[string]int32{}
	for i, window := range windows {
		if err := w.readIndexes(ctx, w.streams[i], window, names); err != nil {
			return err
		}
	}
	w.report.PublishedSeries = len(w.published)
	return w.compareAll(ctx)
}

// compareAll lists every series of the source, and compares them.
func (w *windowAudit) compareAll(ctx context.Context) error {
	names, expected, err := w.metricNames(ctx)
	if err != nil {
		return fmt.Errorf("metric names of the source: %w", err)
	}
	w.report.Metrics = len(names)
	// The names of the window are not needed to find missing series, but show
	// whether the list of the source is complete. Series without a name are in
	// no list of names.
	names = append(append(names, w.names...), "")
	slices.Sort(names)
	for _, name := range slices.Compact(names) {
		if err := w.auditSeries(ctx, []labelFilter{{seriesgroup.NameLabel, name}}); err != nil {
			return fmt.Errorf("series of metric %q: %w", name, err)
		}
		if name == "" && w.report.ListedSeries > 0 {
			expected-- // The statistics count the empty name, which is first here.
		}
	}
	if n := int64(w.report.Metrics); n >= auditListLimit || n < expected {
		w.problem(nil, "the source listed %d metric names and can have left out others: it has at least %d, and lists at most %d by default (-search.maxTagValues)", n, expected, auditListLimit)
	}
	w.checkAllListed()
	return nil
}

// problem records why the series of filters were not all compared.
func (w *windowAudit) problem(filters []labelFilter, format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	if len(filters) > 0 {
		w.problems[filters[0].value] = true
		message = "{" + selectorOf(filters) + "}: " + message
	}
	w.report.ProblemCount++
	if len(w.report.Problems) < maxAuditProblems {
		w.report.Problems = append(w.report.Problems, message)
	}
}

// checkAllListed requires that the source listed every published series: a list
// that lacks one can lack others.
func (w *windowAudit) checkAllListed() {
	unlisted := make([]int, len(w.names))
	for _, name := range w.published {
		if name != listedSeries {
			unlisted[name]++
		}
	}
	for i, n := range unlisted {
		if n > 0 && !w.problems[w.names[i]] {
			w.problem([]labelFilter{{seriesgroup.NameLabel, w.names[i]}}, "the source does not list %d series that the window has: they were deleted, or its lists are not complete", n)
		}
	}
}

// readIndexes collects the series of the window of one stream, and their names
// with the positions in w.names. The window can be longer than the audited range,
// and then only the series with a block in the range count.
func (w *windowAudit) readIndexes(ctx context.Context, stream Source, window catalog.Window, names map[string]int32) error {
	misplaced := 0
	longer := window.Start != w.start || window.End != w.end
	for _, ref := range window.Packs {
		data, err := objectstore.GetAtMost(ctx, w.store, ref.IndexKey, ref.IndexBytes)
		if err != nil {
			return err
		}
		if int64(len(data)) != ref.IndexBytes || pack.Sum(data) != ref.IndexSHA256 {
			return fmt.Errorf("index %s: size or checksum mismatch", ref.IndexKey)
		}
		// The limits of the configuration are for new packs.
		idx, err := pack.ParseIndex(data, pack.Limits{})
		if err != nil {
			return fmt.Errorf("index %s: %w", ref.IndexKey, err)
		}
		if idx.Tenant != w.tenant || idx.Start != window.Start || idx.End != window.End || idx.SHA256 != ref.DataSHA256 {
			return fmt.Errorf("index %s disagrees with the catalog", ref.IndexKey)
		}
		for _, s := range idx.Series {
			if !stream.Shard.Matches(s.Labels) {
				misplaced++
			}
			if longer {
				if slices.ContainsFunc(s.Blocks, func(b pack.BlockRef) bool { return b.MinTimestamp < w.end && b.MaxTimestamp >= w.start }) {
					w.published[seriesIDOf(s.Labels)] = listedSeries
				}
				continue
			}
			name := s.Labels[seriesgroup.NameLabel]
			i, ok := names[name]
			if !ok {
				i = int32(len(w.names))
				names[name], w.names = i, append(w.names, name)
			}
			w.published[seriesIDOf(s.Labels)] = i
		}
	}
	if misplaced > 0 {
		w.problem(nil, "%d series in the shard %s do not meet its conditions, and can be in another shard too", misplaced, stream.ID)
	}
	return nil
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

// metricNames lists the metrics of the source, and returns how many names its
// statistics count at least.
func (w *windowAudit) metricNames(ctx context.Context) ([]string, int64, error) {
	counts, err := w.indexCounts(ctx, "")
	if err != nil {
		return nil, 0, err
	}
	expected := int64(0)
	for _, l := range counts.ValuesByLabel {
		if l.Name == seriesgroup.NameLabel {
			expected = l.Count
		}
	}
	names, _, err := w.labelValues(ctx, seriesgroup.NameLabel, "", expected)
	return names, expected, err
}

// auditSeries lists the series that filters select, and compares them with the
// window. If the source refuses that many series, it divides them by the values
// of one more label. It returns only errors that end the audit.
func (w *windowAudit) auditSeries(ctx context.Context, filters []labelFilter) error {
	var series []map[string]string
	err := w.get(ctx, "series", w.listQuery(selectorOf(filters)), &series)
	if errors.Is(err, pack.ErrTooLarge) {
		return w.divide(ctx, filters)
	}
	if err != nil {
		return err
	}
	if len(series) == 0 && filters[len(filters)-1].value != "" {
		// JSON has no way to give a value that is not valid UTF-8, and then
		// this selector is for another one.
		w.problem(filters, "the source has no series with this value, although it lists the value or the window has it: the series were deleted, its lists are not complete, or the value is not valid UTF-8")
		return nil
	}
	return w.compare(ctx, filters, series)
}

// divide audits the series of filters in parts, one for each value of a label
// and one for the series without it.
func (w *windowAudit) divide(ctx context.Context, filters []labelFilter) error {
	selector := selectorOf(filters)
	counts, err := w.indexCounts(ctx, selector)
	if errors.Is(err, pack.ErrTooLarge) {
		w.problem(filters, "the source refuses to list so many series at once, and to count them")
		return nil
	}
	if err != nil {
		return err
	}
	if len(counts.SeriesByLabel) == 0 && filters[len(filters)-1].value == "" {
		// The source refuses a selector of absent labels for the number of
		// series that it has to look at, also if it selects none.
		return nil
	}
	if len(filters) <= maxAuditSplits {
		for _, label := range divisors(counts, filters) {
			values, whole, err := w.labelValues(ctx, label.Name, selector, label.Count)
			if err != nil && !errors.Is(err, pack.ErrTooLarge) {
				return err
			}
			if err != nil || !whole {
				continue
			}
			for _, value := range append(values, "") {
				if err := w.auditSeries(ctx, append(slices.Clip(filters), labelFilter{label.Name, value})); err != nil {
					return err
				}
			}
			return nil
		}
	}
	w.problem(filters, "the source refuses to list so many series at once (-search.maxSeries), and the values of their labels do not divide them")
	return nil
}

// divisors returns the labels that can divide the series of filters, the best
// first: the one with the fewest values that makes parts of half the size that
// the source lists by default, if the parts are equal. A label with a value for
// each series would need a request for each.
func divisors(counts *indexCounts, filters []labelFilter) []weighted {
	// The source refuses a selector of absent labels for the number of series that
	// it looks at, so there any value makes a part that it can list.
	absent := !slices.ContainsFunc(filters, func(f labelFilter) bool { return f.value != "" })
	labels := slices.DeleteFunc(slices.Clone(counts.ValuesByLabel), func(l weighted) bool {
		// One value divides the series if some do not have the label.
		same := !absent && l.Count < 2 && counts.TotalSeries > 0 && counts.withLabel(l.Name) >= counts.TotalSeries
		return l.Count < 1 || same || l.Count >= auditListLimit ||
			!seriesgroup.CanDivideBy(l.Name) ||
			slices.ContainsFunc(filters, func(f labelFilter) bool { return f.label == l.Name })
	})
	parts := max(2, 2*counts.TotalSeries/auditListSeries)
	slices.SortFunc(labels, func(a, b weighted) int {
		if enough := a.Count >= parts; enough != (b.Count >= parts) {
			if enough {
				return -1
			}
			return 1
		}
		order := cmp.Compare(a.Count, b.Count)
		if a.Count < parts {
			order = -order
		}
		return cmp.Or(order, strings.Compare(a.Name, b.Name))
	})
	return labels
}

// indexCounts returns the statistics of the series of a selector: for each
// number, the highest of the UTC days of the window.
func (w *windowAudit) indexCounts(ctx context.Context, selector string) (*indexCounts, error) {
	out := &indexCounts{}
	for day := time.UnixMilli(w.start).UTC().Truncate(24 * time.Hour); day.UnixMilli() < w.end; day = day.AddDate(0, 0, 1) {
		var counts *indexCounts
		if err := w.retry(ctx, func() (err error) {
			counts, err = queryIndexOf(ctx, w.cfg, w.source, w.tenant, selector, day, "")
			return err
		}); err != nil {
			return nil, err
		}
		out.TotalSeries = max(out.TotalSeries, counts.TotalSeries)
		out.SeriesByLabel = highest(out.SeriesByLabel, counts.SeriesByLabel)
		out.ValuesByLabel = highest(out.ValuesByLabel, counts.ValuesByLabel)
	}
	return out, nil
}

func highest(a, b []weighted) []weighted {
	counts := map[string]int64{}
	for _, l := range append(slices.Clip(a), b...) {
		counts[l.Name] = max(counts[l.Name], l.Count)
	}
	out := make([]weighted, 0, len(counts))
	for name, n := range counts {
		out = append(out, weighted{name, n})
	}
	return out
}

func (w *windowAudit) listQuery(selector string) url.Values {
	q := url.Values{"start": {seconds(w.start)}, "end": {seconds(w.end - 1)}, "deny_partial_response": {"1"}, "nocache": {"1"}}
	if selector != "" {
		q.Set("match[]", "{"+selector+"}")
	}
	return q
}

// labelValues lists the values of a label, and reports whether the list can be
// whole. The source cuts a long list without a sign. The statistics of its
// index count at least expected values on one day.
func (w *windowAudit) labelValues(ctx context.Context, label, selector string, expected int64) ([]string, bool, error) {
	path := label
	if strings.HasPrefix(label, "U__") {
		// The source decodes such a name.
		path = "U__" + strings.ReplaceAll(label, "_", "__")
	}
	var values []string
	err := w.get(ctx, "label/"+path+"/values", w.listQuery(selector), &values)
	values = slices.DeleteFunc(values, func(v string) bool { return v == "" })
	return values, len(values) < auditListLimit && int64(len(values)) >= expected, err
}

// get decodes the data of one complete answer of the source.
func (w *windowAudit) get(ctx context.Context, path string, q url.Values, data any) error {
	return w.retry(ctx, func() error {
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
	})
}

// retry repeats a request that failed for another reason than its size.
func (w *windowAudit) retry(ctx context.Context, attempt func() error) error {
	for n := 1; ; n++ {
		err := attempt()
		if err == nil || n == auditAttempts || errors.Is(err, pack.ErrTooLarge) || errors.Is(err, errDuplicateSeries) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(w.retryDelay << (2 * n)):
		}
	}
}

// compare looks for the listed series of filters in the window.
func (w *windowAudit) compare(ctx context.Context, filters []labelFilter, series []map[string]string) error {
	w.report.ListedSeries += len(series)
	labelNames := map[string]bool{}
	var extra []map[string]string
	for _, labels := range series {
		for name := range labels {
			labelNames[name] = true
		}
		id := seriesIDOf(labels)
		if _, ok := w.published[id]; ok {
			w.published[id] = listedSeries
			continue
		}
		extra = append(extra, labels)
	}
	if len(extra) > auditBatchSeries {
		// The answer has all series of the list, but is one instead of many. If
		// it fails, the smaller ones can still succeed.
		if counts, err := w.counts(ctx, selectorOf(filters)); err == nil {
			w.settle(extra, counts)
			return nil
		}
	}
	return w.confirm(ctx, filters, extra, slices.Sorted(maps.Keys(labelNames)))
}

// confirm counts the samples of listed series that the window does not have.
// They have samples on a day of the window, but perhaps not in the window.
func (w *windowAudit) confirm(ctx context.Context, filters []labelFilter, extra []map[string]string, labelNames []string) error {
	for len(extra) > 0 {
		var selectors []string
		size := 0
		for _, labels := range extra[:min(len(extra), auditBatchSeries)] {
			selector := selectorOf(seriesFilters(filters, labels, nil))
			if size += len(selector); size > auditBatchBytes && len(selectors) > 0 {
				break
			}
			selectors = append(selectors, selector)
		}
		batch := extra[:len(selectors)]
		extra = extra[len(selectors):]
		counts, err := w.counts(ctx, strings.Join(selectors, " or "))
		if err == nil {
			w.settle(batch, counts)
			continue
		}
		if !notCountable(err) {
			return err
		}
		// A series with few labels also selects those with more.
		for _, labels := range batch {
			counts, err := w.counts(ctx, selectorOf(seriesFilters(filters, labels, labelNames)))
			if notCountable(err) {
				w.problem(seriesFilters(filters, labels, nil), "the samples of this unpublished series cannot be counted: %v", err)
				continue
			}
			if err != nil {
				return err
			}
			w.settle([]map[string]string{labels}, counts)
		}
	}
	return nil
}

// notCountable reports whether a count query cannot succeed for its series.
func notCountable(err error) bool {
	return errors.Is(err, pack.ErrTooLarge) || errors.Is(err, errDuplicateSeries)
}

// counts returns the number of samples in the window for each series of a
// selector. The first function leaves out stale markers, which are also
// archived.
func (w *windowAudit) counts(ctx context.Context, selector string) (map[seriesID]int, error) {
	counts := map[seriesID]int{}
	for _, mode := range []string{"count_over_time", "stale_samples_over_time"} {
		var got map[string]int
		if err := w.retry(ctx, func() (err error) {
			got, err = queryCountsOf(ctx, w.cfg, w.source, w.tenant, selector, w.start, w.end, mode)
			return err
		}); err != nil {
			return nil, fmt.Errorf("sample counts of unpublished series: %w", err)
		}
		for key, samples := range got {
			counts[seriesIDOfKey(key)] += samples
		}
	}
	return counts, nil
}

// settle reports the series that have samples in the window.
func (w *windowAudit) settle(series []map[string]string, counts map[seriesID]int) {
	for _, labels := range series {
		samples := counts[seriesIDOf(labels)]
		if samples == 0 {
			w.report.NoSamples++
			continue
		}
		w.report.Missing++
		if len(w.report.Examples) < maxAuditExamples {
			maps.DeleteFunc(labels, func(_, value string) bool { return value == "" })
			w.report.Examples = append(w.report.Examples, MissingSeries{Labels: labels, Shard: w.shardOf(labels), Samples: samples})
		}
	}
}

// shardOf returns the ID of the shard of a series, or nothing without shards.
func (w *windowAudit) shardOf(labels map[string]string) string {
	for _, stream := range w.streams {
		if len(stream.Shard) > 0 && stream.Shard.Matches(labels) {
			return stream.ID
		}
	}
	return ""
}

// seriesFilters selects a series of filters, and possibly others: it leaves out
// what the source would not match and what would make the query too long. Labels
// of absent that the series does not have make the selection smaller.
func seriesFilters(filters []labelFilter, labels map[string]string, absent []string) []labelFilter {
	var more []labelFilter
	add := func(name, value string) {
		// The source takes __graphite__ for a query, and U+FFFD can stand for
		// bytes that are not valid UTF-8.
		if name != "__graphite__" && !strings.ContainsRune(name+value, utf8.RuneError) &&
			!slices.ContainsFunc(filters, func(f labelFilter) bool { return f.label == name }) {
			more = append(more, labelFilter{name, value})
		}
	}
	for name, value := range labels {
		add(name, value)
	}
	for _, name := range absent {
		if _, ok := labels[name]; !ok {
			add(name, "")
		}
	}
	slices.SortFunc(more, func(a, b labelFilter) int {
		return cmp.Or(cmp.Compare(len(a.value), len(b.value)), strings.Compare(a.label, b.label))
	})
	out := slices.Clip(filters)
	size := len(selectorOf(out))
	for _, f := range more {
		if size += len(selectorOf([]labelFilter{f})) + 1; size > auditBatchBytes {
			break
		}
		out = append(out, f)
	}
	return out
}
