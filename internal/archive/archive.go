// Package archive publishes verified age-selected windows from a fixed Hot-only
// source set. It never deletes Hot samples or changes VictoriaMetrics retention.
package archive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

type Source struct {
	ID  string `json:"id"`
	URL string `json:"url"`
	// Shard has the conditions of the series that a shard of the URL has, and
	// Fingerprint identifies it. Both are empty for a source without shards.
	Shard       seriesgroup.Group `json:"-"`
	Fingerprint string            `json:"-"`
}

// ContractFingerprint identifies the source in the contract of a catalog.
func (s Source) ContractFingerprint() string {
	if len(s.Shard) > 0 {
		return s.Fingerprint
	}
	return pack.Sum([]byte(strings.TrimRight(s.URL, "/")))
}

// Normalization selects what the archiver stores of an exported window
// (ADR 0021).
type Normalization int

const (
	// NormalizeLossless, the default, stores only the samples that a query of
	// the window can return: exported blocks are clipped to the window and
	// deduplicated with the pinned VictoriaMetrics 1 ms semantics. A window
	// whose normalized form cannot be built is archived as with NormalizeOff.
	NormalizeLossless Normalization = iota
	// NormalizeOff stores the exported native blocks unchanged, including
	// replica copies and rows outside the window.
	NormalizeOff
)

type Config struct {
	Tenants []string
	Sources []Source
	// ShardedSources has the declarations whose shards are in Sources.
	ShardedSources                                 []catalog.ShardedSource
	StartMS, EndMS                                 int64
	CoverageStart                                  int64
	Age, Retention, Lateness, SafetyMargin, Window time.Duration
	LatenessEnforced                               bool
	HTTPClient                                     *http.Client
	PackLimits                                     pack.Limits
	// MaxSamples bounds the samples that the verifier holds, independently
	// from the compressed pack size: the deduplicated samples of a normalized
	// window, or the exported rows of a window with NormalizeOff.
	MaxSamples int
	// Normalization selects the stored form of a window. It changes neither
	// the verification against the source nor the publication protocol.
	Normalization Normalization
	// IndexEncoding selects the encoding of the index of each new pack
	// (ADR 0022). A pack whose index the binary encoding cannot store keeps
	// the JSON encoding. Readers accept both encodings in one catalog.
	IndexEncoding pack.IndexEncoding
	// Groups optionally keeps the groups of series of each stream between
	// windows. An Archiver without one uses its own.
	Groups *GroupHints
	// Memory optionally observes retained components during SQLite archiving.
	Memory *MemoryStats
	// Hook is for failure-injection tests. It is never enabled by the CLI.
	Hook func(stage string) error
}

type Result struct {
	CommittedWindows int    `json:"committed_windows"`
	Entries          int    `json:"entries"`
	Samples          uint64 `json:"samples"`
	Bytes            int64  `json:"bytes"`
	// SourceSamples counts the exported physical rows of the committed
	// windows, and StoredSamples the rows of their published blocks.
	SourceSamples uint64 `json:"source_samples"`
	StoredSamples uint64 `json:"stored_samples"`
	// NormalizedWindows counts the committed windows whose blocks are
	// normalized. NormalizationFallbacks counts the attempts, committed or
	// not, that fell back to the exported blocks.
	NormalizedWindows      int `json:"normalized_windows"`
	NormalizationFallbacks int `json:"normalization_fallbacks"`
	// SeriesGroups counts the groups of series that the committed windows
	// were built from: one for a window within the limits (ADR 0039).
	SeriesGroups int `json:"series_groups"`
	// exports counts the exports of the attempt at one window.
	exports int
}

// Validate checks the declared operational contract. LatenessEnforced is an
// operator assertion, not an ingress filter: direct Hot writes remain outside
// this process's control. The supported deduplication interval is exactly 1ms.
func (c Config) Validate(now time.Time) error {
	if e := c.validateConfig(); e != nil {
		return e
	}
	return c.validateTime(c.StartMS, c.EndMS, now)
}
func (c Config) validateTime(start, end int64, now time.Time) error {
	if end > now.UnixMilli()-c.Age.Milliseconds() {
		return errors.New("requested end contains samples younger than archive age H")
	}
	if start <= now.UnixMilli()-c.Retention.Milliseconds()+c.SafetyMargin.Milliseconds() {
		return errors.New("archive start is expired or inside the Hot retention safety margin; completeness cannot be established")
	}
	return nil
}
func (c Config) validateConfig() error {
	if err := c.validatePolicy(); err != nil {
		return err
	}
	if err := c.validateRange(); err != nil {
		return err
	}
	if len(c.Tenants) == 0 || len(c.Tenants) > 100 || len(c.Sources) == 0 || len(c.Sources) > catalog.MaxSources {
		return fmt.Errorf("require 1..100 fixed tenants and 1..%d source endpoints", catalog.MaxSources)
	}
	if err := c.validateTenants(); err != nil {
		return err
	}
	if err := c.validateSources(); err != nil {
		return err
	}
	if c.MaxSamples < 0 || c.MaxSamples > 10000000 {
		return errors.New("max samples must be 0 (default) or 1..10000000")
	}
	if c.Normalization != NormalizeLossless && c.Normalization != NormalizeOff {
		return errors.New("unknown archive normalization")
	}
	if c.IndexEncoding != pack.IndexEncodingJSON && c.IndexEncoding != pack.IndexEncodingBinary {
		return errors.New("unknown archive index encoding")
	}
	return nil
}

func (c Config) validatePolicy() error {
	if !c.LatenessEnforced {
		return errors.New("bounded lateness must be enforced at every write/backfill entry point; explicit acknowledgement required")
	}
	if c.Age <= 0 || c.Lateness < 0 || c.Age <= c.Lateness || c.SafetyMargin <= 0 || c.Retention <= c.Age || c.Retention-c.Age <= c.SafetyMargin || c.Window < time.Millisecond {
		return errors.New("require H > L >= 0, safety > 0, R > H+safety and window >= 1ms")
	}
	for _, d := range []time.Duration{c.Age, c.Retention, c.Lateness, c.SafetyMargin, c.Window} {
		if d%time.Millisecond != 0 {
			return errors.New("durations must be whole milliseconds")
		}
	}
	return nil
}

// validateRange checks window alignment; caller validates c.Window >= 1ms first.
func (c Config) validateRange() error {
	if c.StartMS < 0 || c.StartMS >= c.EndMS {
		return errors.New("require nonnegative start_ms < end_ms")
	}
	w := c.Window.Milliseconds()
	if c.CoverageStart <= 0 || c.CoverageStart%w != 0 || c.StartMS < c.CoverageStart || c.StartMS%w != 0 || c.EndMS%w != 0 {
		return errors.New("coverage origin and archive range must be positive UTC window aligned; start must not precede origin")
	}
	return nil
}

func (c Config) validateTenants() error {
	seen := make(map[string]bool, len(c.Tenants))
	for _, s := range c.Tenants {
		t, e := pack.ParseTenant(s)
		if e != nil {
			return e
		}
		if seen[t.String()] {
			return errors.New("duplicate tenant")
		}
		seen[t.String()] = true
	}
	return nil
}

func (c Config) validateSources() error {
	seen := make(map[string]bool, len(c.Sources))
	// Only the shards of one source share a URL.
	urls := make(map[string]bool, len(c.Sources))
	sharded := make(map[string]bool)
	for _, s := range c.Sources {
		if s.ID == "" || len(s.ID) > 128 || strings.ContainsAny(s.ID, "/\\\x00") || seen[s.ID] {
			return errors.New("source IDs must be unique nonempty safe strings")
		}
		seen[s.ID] = true
		u, e := url.Parse(s.URL)
		if e != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("source URL must be HTTP(S) without credentials, query or fragment")
		}
		normalized := strings.TrimRight(s.URL, "/")
		if urls[normalized] && (len(s.Shard) == 0 || !sharded[normalized]) {
			return errors.New("duplicate source endpoint")
		}
		urls[normalized], sharded[normalized] = true, len(s.Shard) > 0
		if len(s.Shard) > 0 && s.Fingerprint == "" {
			return errors.New("a shard of a source requires its fingerprint")
		}
	}
	return nil
}

func hook(c Config, stage string) error {
	if c.Hook != nil {
		return c.Hook(stage)
	}
	return nil
}

func archiveContract(c Config) catalog.Contract {
	contract := catalog.Contract{CoverageStart: c.CoverageStart, WindowMS: c.Window.Milliseconds(), DedupMS: 1, AgeMS: c.Age.Milliseconds(), LatenessMS: c.Lateness.Milliseconds()}
	for _, s := range c.Tenants {
		t, _ := pack.ParseTenant(s)
		contract.Tenants = append(contract.Tenants, t.String())
	}
	for _, s := range c.Sources {
		contract.Sources = append(contract.Sources, catalog.Source{ID: s.ID, Fingerprint: s.ContractFingerprint()})
	}
	contract.ShardedSources = slices.Clone(c.ShardedSources)
	sort.Strings(contract.Tenants)
	sort.Slice(contract.Sources, func(i, j int) bool { return contract.Sources[i].ID < contract.Sources[j].ID })
	return contract
}

func endpoint(source Source, t pack.Tenant, path string, q url.Values) string {
	return strings.TrimRight(source.URL, "/") + "/select/" + t.String() + "/prometheus/api/v1/" + path + "?" + q.Encode()
}
func seconds(ms int64) string {
	return strconv.FormatInt(ms/1000, 10) + "." + fmt.Sprintf("%03d", ms%1000)
}

// sourceClient is the one default client of a process, so that every pass
// reuses its connections to the sources.
var sourceClient = sync.OnceValue(newSourceClient)

// newSourceClient builds the default client of the export and verification
// requests. A source is a fixed vmselect base URL: the client follows no
// redirect and uses no environment proxy, so neither a source's answer nor
// HTTP_PROXY can send these requests to another host. A redirect answer fails
// the request like every other status that is not 200.
func newSourceClient() *http.Client {
	client := &http.Client{
		Timeout: 2 * time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	if transport, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = transport.Clone()
		transport.Proxy = nil
		// Each worker of the archiver has one request at a time.
		transport.MaxIdleConnsPerHost = 16
		client.Transport = transport
	}
	return client
}

func request(ctx context.Context, c Config, address string) (*http.Response, error) {
	req, e := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if e != nil {
		return nil, e
	}
	req.Header.Set("Accept-Encoding", "identity")
	client := c.HTTPClient
	if _, bounded := ctx.Deadline(); bounded && client.Timeout > 0 {
		// The deadline of the attempt covers the export and its checks. The
		// timeout of the client is only for a caller without a deadline: it
		// would end an export that service.archive_timeout still allows.
		unlimited := *client
		unlimited.Timeout = 0
		client = &unlimited
	}
	resp, e := client.Do(req)
	if e != nil {
		return nil, e
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		if message, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10)); err == nil && exceedsSourceSize(message) {
			return nil, pack.TooLarge(fmt.Sprintf("source HTTP status %d: the request exceeds a size limit of the source", resp.StatusCode))
		}
		return nil, fmt.Errorf("source HTTP status %d", resp.StatusCode)
	}
	return resp, nil
}

// sourceSizeLimit finds the errors of the pinned VM for a request that selects
// too many series or samples. Fewer series can stay within these limits. It
// leaves out limits of the duration or of the concurrent load, because they
// say nothing about the size.
var sourceSizeLimit = regexp.MustCompile(`the number of matching timeseries exceeds [0-9]+|` +
	`cannot select more than -search\.maxSamplesPerQuery=|` +
	`the response contains more than -search\.maxResponseSeries=|` +
	`according to -search\.maxMemoryPerQuery=`)

// sourceMemoryLimit finds the refusal of a query for the memory that all
// concurrent queries of the source share.
var sourceMemoryLimit = regexp.MustCompile(`total available memory for concurrent requests: ([0-9]+) bytes; requested memory: ([0-9]+) bytes`)

// exceedsSourceSize reports whether the source refused a request for its size.
// A query that needs more than all shared memory fails also without any load;
// one that needs less can succeed later.
func exceedsSourceSize(message []byte) bool {
	if sourceSizeLimit.Match(message) {
		return true
	}
	m := sourceMemoryLimit.FindSubmatch(message)
	if m == nil {
		return false
	}
	available, err1 := strconv.ParseUint(string(m[1]), 10, 64)
	requested, err2 := strconv.ParseUint(string(m[2]), 10, 64)
	return err1 == nil && err2 == nil && requested > available
}

// oracleLabels gives the labels of a query response the form of
// pack.nativeLabels: a series without a metric name has an empty one.
func oracleLabels(labels map[string]string) map[string]string {
	if _, ok := labels["__name__"]; !ok {
		if labels == nil {
			labels = map[string]string{}
		}
		labels["__name__"] = ""
	}
	return labels
}

func openNativeExport(ctx context.Context, c Config, s Source, t pack.Tenant, g seriesgroup.Group, start, end int64) (*http.Response, error) {
	q := url.Values{"match[]": {"{" + g.Selector() + "}"}, "start": {seconds(start)}, "end": {seconds(end - 1)}, "deny_partial_response": {"1"}, "nocache": {"1"}}
	resp, err := request(ctx, c, endpoint(s, t, "export/native", q))
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "VictoriaMetrics/native") {
		resp.Body.Close()
		return nil, errors.New("unexpected native export content type")
	}
	return resp, nil
}

type count struct{ normal, stale int }

type sample struct {
	timestamp int64
	value     float64
}

func loadBlockRows(idx *pack.Index, si, bi int, data []byte, start, end int64) ([]int64, []float64, bool, error) {
	mb, err := pack.LoadBlock(idx, si, bi, data)
	if err != nil || mb == nil {
		return nil, nil, false, err
	}
	if err := mb.Block.UnmarshalData(); err != nil {
		return nil, nil, false, err
	}
	ts, vs := mb.Block.AppendRowsWithTimeRangeFilter(nil, nil, storage.TimeRange{MinTimestamp: start, MaxTimestamp: end - 1})
	return ts, vs, true, nil
}

func appendSamples(rows []sample, ts []int64, vs []float64) ([]sample, error) {
	for i, timestamp := range ts {
		if math.IsNaN(vs[i]) && !decimal.IsStaleNaN(vs[i]) {
			return nil, errors.New("ordinary NaN is unsupported by the pinned VM native decimal codec")
		}
		rows = append(rows, sample{timestamp, vs[i]})
	}
	return rows, nil
}

func deduplicateSeries(rows []sample) []sample {
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].timestamp < rows[j].timestamp })
	ts, vs := make([]int64, len(rows)), make([]float64, len(rows))
	for i, r := range rows {
		ts[i], vs[i] = r.timestamp, r.value
	}
	ts, vs = storage.DeduplicateSamples(ts, vs, 1)
	rows = rows[:len(ts)]
	for i := range rows {
		rows[i] = sample{ts[i], vs[i]}
	}
	return rows
}

func countsOf(samples map[string][]sample) map[string]count {
	out := map[string]count{}
	for key, rows := range samples {
		n := count{}
		for _, r := range rows {
			if decimal.IsStaleNaN(r.value) {
				n.stale++
			} else {
				n.normal++
			}
		}
		out[key] = n
	}
	return out
}

// rawTimestamp parses the fixed decimal seconds emitted by the pinned VM
// quicktemplate writer. It avoids float multiplication rounding timestamps.
func rawTimestamp(b []byte) (int64, error) {
	p := strings.Split(string(b), ".")
	if len(p) > 2 || len(p[0]) == 0 {
		return 0, errors.New("invalid raw timestamp")
	}
	whole, e := strconv.ParseInt(p[0], 10, 64)
	if e != nil || whole < 0 || whole > math.MaxInt64/1000 {
		return 0, errors.New("raw timestamp out of range")
	}
	var frac int64
	if len(p) == 2 {
		f := strings.TrimRight(p[1], "0")
		if len(f) > 3 {
			return 0, errors.New("raw timestamp has sub-millisecond precision")
		}
		if f != "" {
			frac, e = strconv.ParseInt(f+strings.Repeat("0", 3-len(f)), 10, 64)
			if e != nil {
				return 0, e
			}
		}
	}
	if whole*1000 > math.MaxInt64-frac {
		return 0, errors.New("raw timestamp overflow")
	}
	return whole*1000 + frac, nil
}

// verifyRaw uses QueryHandler's selector-with-range fast path. It returns the
// exact deduplicated raw series as a single matrix JSON document whose closing
// footer is emitted only after every worker succeeded. Native framing alone has
// no equivalent end marker. The comparison is exact (no numeric tolerance).
func verifyRaw(ctx context.Context, c Config, s Source, t pack.Tenant, g seriesgroup.Group, start, end int64, want map[string][]sample) error {
	expr := fmt.Sprintf(`{%s}[%dms]`, g.Selector(), end-start)
	q := url.Values{"query": {expr}, "time": {seconds(end - 1)}, "deny_partial_response": {"1"}, "nocache": {"1"}}
	resp, e := request(ctx, c, endpoint(s, t, "query", q))
	if e != nil {
		return e
	}
	defer resp.Body.Close()
	return verifyRawResponse(resp.Body, maxOracleBytes, c.MaxSamples, start, end, want)
}

func verifyCounts(ctx context.Context, c Config, s Source, t pack.Tenant, g seriesgroup.Group, start, end int64, want map[string]count) error {
	for _, mode := range []string{"count_over_time", "stale_samples_over_time"} {
		got, err := queryCounts(ctx, c, s, t, g, start, end, mode)
		if err != nil {
			return err
		}
		if err := compareCounts(mode, want, got); err != nil {
			return err
		}
	}
	return nil
}

// Reject a partial count immediately. Decoding into a bool would let a
// later occurrence of isPartial (including a case alias) mask an earlier true.
type completeCount struct{}

func (*completeCount) UnmarshalJSON(data []byte) error {
	if string(data) != "false" {
		return errors.New("partial or invalid count verification response")
	}
	return nil
}

// countResponse is the instant vector returned by a verification count query.
type countResponse struct {
	Status    string        `json:"status"`
	IsPartial completeCount `json:"isPartial"`
	Warnings  []string      `json:"warnings"`
	Data      struct {
		ResultType string        `json:"resultType"`
		Result     []countSeries `json:"result"`
	} `json:"data"`
}

type countSeries struct {
	Metric map[string]string `json:"metric"`
	Value  []json.RawMessage `json:"value"`
}

// maxCountBytes bounds the response of one count query.
const maxCountBytes = 16 << 20

// queryCounts returns the per-series counts that a complete source reports for
// mode over [start,end), keyed by encoded labels.
func queryCounts(ctx context.Context, c Config, s Source, t pack.Tenant, g seriesgroup.Group, start, end int64, mode string) (map[string]int, error) {
	return queryCountsOf(ctx, c, s, t, g.Selector(), start, end, mode)
}

var errDuplicateSeries = errors.New("duplicate verification series")

// queryCountsOf is queryCounts for the series of a selector.
func queryCountsOf(ctx context.Context, c Config, s Source, t pack.Tenant, selector string, start, end int64, mode string) (map[string]int, error) {
	expr := fmt.Sprintf(`%s({%s}[%dms]) keep_metric_names`, mode, selector, end-start)
	q := url.Values{"query": {expr}, "time": {seconds(end - 1)}, "deny_partial_response": {"1"}, "nocache": {"1"}}
	resp, e := request(ctx, c, endpoint(s, t, "query", q))
	if e != nil {
		return nil, e
	}
	b, e := io.ReadAll(io.LimitReader(resp.Body, maxCountBytes+1))
	resp.Body.Close()
	if e != nil {
		return nil, e
	}
	if len(b) > maxCountBytes {
		return nil, pack.TooLarge("verification response too large")
	}
	var v countResponse
	if e = json.Unmarshal(b, &v); e != nil {
		return nil, fmt.Errorf("incomplete verification JSON: %w", e)
	}
	if v.Status != "success" || len(v.Warnings) > 0 || v.Data.ResultType != "vector" {
		return nil, errors.New("verification query did not return complete success vector")
	}
	got := map[string]int{}
	for _, r := range v.Data.Result {
		n, e := r.count(c.MaxSamples)
		if e != nil {
			return nil, e
		}
		key, _ := json.Marshal(oracleLabels(r.Metric))
		if _, ok := got[string(key)]; ok {
			return nil, errDuplicateSeries
		}
		got[string(key)] = n
	}
	return got, nil
}

// count decodes the sample count of a vector element, a whole number between
// zero and maxSamples.
func (r countSeries) count(maxSamples int) (int, error) {
	if len(r.Value) != 2 {
		return 0, errors.New("invalid verification sample")
	}
	var value string
	if e := json.Unmarshal(r.Value[1], &value); e != nil {
		return 0, e
	}
	n, e := strconv.ParseFloat(value, 64)
	if e != nil || n < 0 || n > float64(maxSamples) || n != float64(int(n)) {
		return 0, errors.New("invalid verification count")
	}
	return int(n), nil
}

// compareCounts requires the oracle counts of mode to equal the native counts
// of every series, and the oracle to report no other series with samples.
func compareCounts(mode string, want map[string]count, got map[string]int) error {
	for key, n := range want {
		expected := n.normal
		if mode == "stale_samples_over_time" {
			expected = n.stale
		}
		if got[key] != expected {
			return mismatchf("source completeness mismatch for %s: native=%d oracle=%d", mode, expected, got[key])
		}
		delete(got, key)
	}
	for _, n := range got {
		if n != 0 {
			return mismatchf("source completeness mismatch: oracle includes series absent from native %s", mode)
		}
	}
	return nil
}
