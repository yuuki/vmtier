package gateway

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/querytracer"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage/metricnamestats"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage/metricsmetadata"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/vmselectapi"
	"github.com/yuuki/vmtier/internal/querylimit"
)

// Backend returns exclusively committed blocks for the requested tenant and
// query range. It must enforce bounded reads before allocating its result and
// honor ctx. Blocks must be independently owned (no shared mutable cache data).
// Any absent/corrupt object or unavailable catalog must be returned as an error.
type Backend interface {
	Search(context.Context, *storage.SearchQuery) ([]storage.MetricBlock, error)
}

type Limits struct {
	MaxLabelNames      int
	MaxLabelValues     int
	MaxSeries          int
	MaxBlocks          int
	MaxResponseBytes   int64
	MaxRequestDuration time.Duration
	// QueryWorkBytes is reserved before backend work, separately from cache/archive memory.
	QueryWorkBytes   int64
	QueryMemoryBytes int64
}

// API implements the upstream public vmselectapi.API without a patched VM.
// Search is fully validated before the RPC server sends its success prefix.
type API struct {
	ctx      context.Context
	backend  Backend
	limits   Limits
	Requests atomic.Uint64
	Errors   atomic.Uint64
	Blocks   atomic.Uint64
	memory   queryMemory
	refusals sync.Map
	// rpcs and unsupported count the calls of each RPC (rpcstats.go).
	rpcs        [len(RPCs)]rpcStats
	unsupported [len(UnsupportedRPCs)]atomic.Uint64
}

var _ vmselectapi.API = (*API)(nil)

func New(backend Backend, limits Limits) *API {
	return NewWithContext(context.Background(), backend, limits)
}

// NewWithContext ties admitted work and held results to the service lifetime.
func NewWithContext(ctx context.Context, backend Backend, limits Limits) *API {
	if ctx == nil {
		ctx = context.Background()
	}
	if limits.MaxLabelNames <= 0 {
		limits.MaxLabelNames = 10000
	}
	if limits.MaxLabelValues <= 0 {
		limits.MaxLabelValues = 100000
	}
	if limits.MaxSeries <= 0 {
		limits.MaxSeries = 100000
	}
	if limits.MaxBlocks <= 0 {
		limits.MaxBlocks = 100000
	}
	if limits.MaxResponseBytes <= 0 {
		limits.MaxResponseBytes = 128 << 20
	}
	if limits.MaxRequestDuration <= 0 {
		limits.MaxRequestDuration = 30 * time.Second
	}
	if limits.QueryWorkBytes <= 0 {
		limits.QueryWorkBytes = 128 << 20
	}
	if limits.QueryMemoryBytes <= 0 {
		limits.QueryMemoryBytes = 256 << 20
	}
	a := &API{ctx: ctx, backend: backend, limits: limits, memory: queryMemory{limit: limits.QueryMemoryBytes}}
	a.initRPCStats()
	return a
}

// Tenant returns the only tenant allowed by the read protocol. Multi-tenant
// frontend requests are split by stock vmselect into single-tenant RPCs.
func Tenant(sq *storage.SearchQuery) (uint32, uint32, error) {
	if sq == nil {
		return 0, 0, fmt.Errorf("nil search query")
	}
	if sq.IsMultiTenant || len(sq.TenantTokens) > 1 {
		return 0, 0, fmt.Errorf("multi-tenant storage RPC is unsupported")
	}
	if len(sq.TenantTokens) == 1 {
		return sq.TenantTokens[0].AccountID, sq.TenantTokens[0].ProjectID, nil
	}
	return sq.AccountID, sq.ProjectID, nil
}

func (a *API) search(requestCtx context.Context, sq *storage.SearchQuery) (blocks []storage.MetricBlock, lease *queryLease, err error) {
	var reserved *queryLease
	a.Requests.Add(1)
	defer func() {
		if err != nil {
			a.Errors.Add(1)
			if reserved != nil {
				reserved.close()
				lease = nil
			}
			if reason := querylimit.Reason(err); reason != "" {
				counter, _ := a.refusals.LoadOrStore(reason, new(atomic.Uint64))
				counter.(*atomic.Uint64).Add(1)
			}
		}
	}()
	account, project, err := Tenant(sq)
	if err != nil {
		return nil, nil, err
	}
	if sq.MinTimestamp > sq.MaxTimestamp {
		return nil, nil, fmt.Errorf("invalid query interval")
	}
	ctx, cancel := a.deriveSearchContext(requestCtx)
	lease, err = a.memory.reserve(ctx, cancel, a.limits.QueryWorkBytes)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	reserved = lease
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	matcher, err := CompileMatcher(sq.TagFilterss)
	if err != nil {
		return nil, nil, err
	}
	if a.backend == nil {
		return nil, nil, fmt.Errorf("Cold backend is unavailable")
	}
	blocks, err = a.backend.Search(ctx, sq)
	if err != nil {
		return nil, nil, fmt.Errorf("Cold search: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	result, err := a.filterBlocks(ctx, sq, account, project, matcher, blocks)
	if err != nil {
		return nil, nil, err
	}
	a.Blocks.Add(uint64(len(result)))
	return result, lease, nil
}

// deriveSearchContext bounds admitted work and held results by both the RPC
// and service lifetime. The caller keeps the returned cancel until the lease
// releases its memory.
func (a *API) deriveSearchContext(requestCtx context.Context) (context.Context, context.CancelFunc) {
	dl := time.Now().Add(a.limits.MaxRequestDuration)
	if serviceDeadline, ok := a.ctx.Deadline(); ok && serviceDeadline.Before(dl) {
		dl = serviceDeadline
	}
	ctx, cancelRequest := context.WithDeadline(requestCtx, dl)
	stopService := context.AfterFunc(a.ctx, cancelRequest)
	cancel := func() {
		stopService()
		cancelRequest()
	}
	if a.ctx.Err() != nil {
		cancelRequest()
	}
	return ctx, cancel
}

func (a *API) filterBlocks(ctx context.Context, sq *storage.SearchQuery, account, project uint32, matcher *Matcher, blocks []storage.MetricBlock) ([]storage.MetricBlock, error) {
	if len(blocks) > a.limits.MaxBlocks {
		return nil, querylimit.Errorf(querylimit.Blocks, "Cold block limit exceeded")
	}
	filter := a.newBlockFilter(sq, account, project, matcher)
	result := blocks[:0]
	for i := range blocks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		keep, err := filter.keep(&blocks[i])
		if err != nil {
			return nil, err
		}
		if keep {
			result = append(result, blocks[i])
		}
	}
	return result, nil
}

// blockFilter selects the backend blocks that answer one search, bounding the
// distinct series and response bytes that it keeps.
type blockFilter struct {
	sq               *storage.SearchQuery
	account, project uint32
	matcher          *Matcher
	maxSeries        int
	maxBytes         int64
	names            map[string]struct{}
	byteCount        int64
	ts               []int64
	vs               []float64
}

func (a *API) newBlockFilter(sq *storage.SearchQuery, account, project uint32, matcher *Matcher) *blockFilter {
	maxSeries := a.limits.MaxSeries
	if sq.MaxMetrics > 0 && sq.MaxMetrics < maxSeries {
		maxSeries = sq.MaxMetrics
	}
	return &blockFilter{sq: sq, account: account, project: project, matcher: matcher, maxSeries: maxSeries, maxBytes: a.limits.MaxResponseBytes, names: make(map[string]struct{})}
}

// keep validates a backend block and reports whether it matches the query and
// has rows in its time range.
func (f *blockFilter) keep(mb *storage.MetricBlock) (bool, error) {
	var mn storage.MetricName
	if err := mn.Unmarshal(mb.MetricName); err != nil {
		return false, fmt.Errorf("invalid Cold metric name: %w", err)
	}
	if mn.AccountID != f.account || mn.ProjectID != f.project {
		return false, fmt.Errorf("Cold tenant mismatch")
	}
	if !f.matcher.Match(&mn) {
		return false, nil
	}
	if mb.Block.RowsCount() <= 0 {
		return false, fmt.Errorf("invalid empty Cold block")
	}
	if err := mb.Block.UnmarshalData(); err != nil {
		return false, fmt.Errorf("invalid Cold block: %w", err)
	}
	f.ts, f.vs = mb.Block.AppendRowsWithTimeRangeFilter(f.ts[:0], f.vs[:0], f.sq.GetTimeRange())
	if len(f.ts) == 0 {
		return false, nil
	}
	// Preserve the pinned VM's native tag order. vmselect groups blocks by
	// these exact bytes; lexical sorting would split a Hot/Cold series
	// because VM prioritizes job-like and instance-like tags.
	f.names[string(mb.MetricName)] = struct{}{}
	if len(f.names) > f.maxSeries {
		return false, querylimit.Errorf(querylimit.Series, "Cold series limit exceeded")
	}
	h, t, v := mb.Block.MarshalData(0, 0)
	f.byteCount += int64(len(mb.MetricName) + len(h) + len(t) + len(v) + 32)
	if f.byteCount > f.maxBytes {
		return false, querylimit.Errorf(querylimit.ResponseBytes, "Cold response byte limit exceeded")
	}
	return true, nil
}

func (a *API) InitSearch(ctx context.Context, _ *querytracer.Tracer, sq *storage.SearchQuery) (vmselectapi.BlockIterator, error) {
	end := a.begin(rpcSearch)
	blocks, lease, err := a.search(ctx, sq)
	if err != nil {
		end(err)
		return nil, err
	}
	it := &iterator{blocks: blocks, lease: lease, end: end}
	it.stop = context.AfterFunc(lease.ctx, func() { it.close(lease.ctx.Err()) })
	return it, nil
}

type iterator struct {
	mu     sync.Mutex
	blocks []storage.MetricBlock
	next   int
	lease  *queryLease
	stop   func() bool
	err    error
	// end records the end of the search call when the iterator closes.
	end func(error)
}

func (it *iterator) NextBlock(ctx context.Context, dst []byte) ([]byte, bool) {
	it.mu.Lock()
	defer it.mu.Unlock()
	if it.err != nil || it.lease == nil {
		return dst, false
	}
	if err := ctx.Err(); err != nil {
		it.err = err
		it.lease.cancel()
		return dst, false
	}
	if err := it.lease.ctx.Err(); err != nil {
		it.err = err
		return dst, false
	}
	if it.next == len(it.blocks) {
		return dst, false
	}
	dst = it.blocks[it.next].Marshal(dst)
	it.next++
	return dst, true
}

func (it *iterator) close(err error) {
	it.mu.Lock()
	defer it.mu.Unlock()
	if it.lease == nil {
		return
	}
	it.blocks = nil
	it.next = 0
	if it.err == nil {
		if err == nil {
			err = it.lease.ctx.Err()
		}
		it.err = err
	}
	it.lease.close()
	it.lease = nil
	if it.end != nil {
		it.end(it.err)
		it.end = nil
	}
}
func (it *iterator) MustClose() {
	if it.stop != nil {
		it.stop()
	}
	it.close(nil)
}
func (it *iterator) Error() error {
	it.mu.Lock()
	defer it.mu.Unlock()
	return it.err
}

func (a *API) metricNames(ctx context.Context, sq *storage.SearchQuery) ([]string, *queryLease, error) {
	blocks, lease, err := a.search(ctx, sq)
	if err != nil {
		return nil, nil, err
	}
	names := make(map[string]struct{})
	for i := range blocks {
		if err := lease.ctx.Err(); err != nil {
			lease.close()
			return nil, nil, err
		}
		names[string(blocks[i].MetricName)] = struct{}{}
	}
	return sortedKeys(names), lease, nil
}

func (a *API) SearchMetricNames(ctx context.Context, _ *querytracer.Tracer, sq *storage.SearchQuery) (out []string, err error) {
	end := a.begin(rpcSearchMetricNames)
	defer func() { end(err) }()
	names, lease, err := a.metricNames(ctx, sq)
	if err != nil {
		return nil, err
	}
	defer lease.close()
	if err := lease.ctx.Err(); err != nil {
		return nil, err
	}
	return names, nil
}

func (a *API) LabelNames(ctx context.Context, _ *querytracer.Tracer, sq *storage.SearchQuery, max int) (out []string, err error) {
	end := a.begin(rpcLabelNames)
	defer func() { end(err) }()
	names, lease, err := a.metricNames(ctx, sq)
	if err != nil {
		return nil, err
	}
	defer lease.close()
	labels := make(map[string]struct{})
	for _, raw := range names {
		if err := lease.ctx.Err(); err != nil {
			return nil, err
		}
		var mn storage.MetricName
		if err := mn.UnmarshalString(raw); err != nil {
			return nil, err
		}
		if len(mn.MetricGroup) > 0 {
			labels["__name__"] = struct{}{}
		}
		for _, tag := range mn.Tags {
			if len(tag.Value) > 0 {
				labels[string(tag.Key)] = struct{}{}
			}
		}
	}
	if max <= 0 || max > a.limits.MaxLabelNames {
		max = a.limits.MaxLabelNames
	}
	result := limitKeys(labels, max)
	if err := lease.ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func (a *API) LabelValues(ctx context.Context, _ *querytracer.Tracer, sq *storage.SearchQuery, label string, max int) (out []string, err error) {
	end := a.begin(rpcLabelValues)
	defer func() { end(err) }()
	names, lease, err := a.metricNames(ctx, sq)
	if err != nil {
		return nil, err
	}
	defer lease.close()
	values := make(map[string]struct{})
	for _, raw := range names {
		if err := lease.ctx.Err(); err != nil {
			return nil, err
		}
		var mn storage.MetricName
		if err := mn.UnmarshalString(raw); err != nil {
			return nil, err
		}
		var value []byte
		if label == "" || label == "__name__" {
			value = mn.MetricGroup
		} else {
			value = mn.GetTagValue(label)
		}
		if len(value) > 0 {
			values[string(value)] = struct{}{}
		}
	}
	if max <= 0 || max > a.limits.MaxLabelValues {
		max = a.limits.MaxLabelValues
	}
	result := limitKeys(values, max)
	if err := lease.ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func sortedKeys(set map[string]struct{}) []string {
	result := make([]string, 0, len(set))
	for key := range set {
		result = append(result, key)
	}
	sort.Strings(result)
	return result
}
func limitKeys(set map[string]struct{}, max int) []string {
	result := sortedKeys(set)
	if max > 0 && len(result) > max {
		result = result[:max]
	}
	return result
}

func unsupported(operation string) error {
	return fmt.Errorf("vmtier read-only gateway: unsupported RPC %s", operation)
}
func (a *API) TagValueSuffixes(_ context.Context, _ *querytracer.Tracer, _, _ uint32, _ storage.TimeRange, _, _ string, _ byte, _ int) ([]string, error) {
	return nil, a.refuse(unsupportedTagValueSuffixes)
}
func (a *API) SeriesCount(_ context.Context, _ *querytracer.Tracer, _, _ uint32) (uint64, error) {
	return 0, a.refuse(unsupportedSeriesCount)
}
func (a *API) TSDBStatus(_ context.Context, _ *querytracer.Tracer, _ *storage.SearchQuery, _ string, _ int) (*storage.TSDBStatus, error) {
	return nil, a.refuse(unsupportedTSDBStatus)
}
func (a *API) DeleteSeries(_ context.Context, _ *querytracer.Tracer, _ *storage.SearchQuery) (int, error) {
	return 0, a.refuse(unsupportedDeleteSeries)
}
func (a *API) RegisterMetricNames(_ context.Context, _ *querytracer.Tracer, _ []storage.MetricRow) error {
	return a.refuse(unsupportedRegisterMetricNames)
}
func (a *API) Tenants(_ context.Context, _ *querytracer.Tracer, _ storage.TimeRange) ([]string, error) {
	return nil, a.refuse(unsupportedTenants)
}
func (a *API) GetMetricNamesUsageStats(_ context.Context, _ *querytracer.Tracer, _ *storage.TenantToken, _, _ int, _ string) (metricnamestats.StatsResult, error) {
	return metricnamestats.StatsResult{}, a.refuse(unsupportedMetricNamesUsageStats)
}
func (a *API) ResetMetricNamesUsageStats(_ context.Context, _ *querytracer.Tracer) error {
	return a.refuse(unsupportedResetMetricNamesUsageStats)
}

func (a *API) GetMetadataRecords(_ context.Context, _ *querytracer.Tracer, _ *storage.TenantToken, _ int, _ string) ([]*metricsmetadata.Row, error) {
	return nil, a.refuse(unsupportedSearchMetadata)
}
