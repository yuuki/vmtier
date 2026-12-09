package pack

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
)

// ErrNotNormalizable reports that a window was read completely, but its
// normalized form could not be built: a sample has no lossless encoding, or
// the normalized blocks do not fit the pack bounds. The caller can archive the
// same window with BuildPacks, which keeps the exported blocks unchanged.
var ErrNotNormalizable = errors.New("native window cannot be normalized within pack bounds")

// errOrdinaryNaN reports a decimal pair that decodes to a NaN other than the
// stale marker, such as zero with a scale beyond the float64 range.
var errOrdinaryNaN = errors.New("ordinary NaN is unsupported by the pinned VM native decimal codec")

// decimalSampleBytes is the memory of one decoded DecimalSample.
const decimalSampleBytes = 24

// retainedBlockOverhead and retainedSeriesOverhead estimate the slice
// headers and the map entry that a retained block and a series need besides
// their bytes.
const (
	retainedBlockOverhead  = 32
	retainedSeriesOverhead = 256
)

// BuildNormalizedPacks consumes one native export like BuildPacks, but stores
// only the samples that a query of the window can return (ADR 0021). It clips
// every exported block to the half-open window [start, end), deduplicates each
// series with the pinned VictoriaMetrics 1 ms deduplicator, and encodes the
// result into bounded format-v1 blocks whose every sample is verified through
// the pinned portable decoder. An emitted block therefore holds no row outside
// the window and no two rows with the same timestamp.
//
// The input bounds are those of BuildPacks: maxSamples counts physical rows
// before clipping and deduplication, and MaxInputBytes applies to the whole
// stream. A native export does not group the blocks of a series, so the
// encoded blocks that have a row inside the window are retained until the
// stream ends: at most MaxInputBytes. The rows of one series at a time are
// then decoded, at 24 bytes for each row inside the window. observe, when it
// is not nil, receives the sum of both as it changes.
// Emitted packs are not proof of successful completion, as for BuildPacks.
func BuildNormalizedPacks(r io.Reader, tenant Tenant, start, end int64, limits Limits, maxPacks, maxSamples int, observe func(retainedBytes int64), emit func(*Index, []byte) error) (stats BuildStats, err error) {
	l, err := limits.normalized()
	if err != nil {
		return stats, err
	}
	if start >= end || maxPacks < 1 || maxPacks > 1024 || maxSamples < 1 || maxSamples > 10000000 || emit == nil {
		return stats, errors.New("invalid rotating pack coverage, callback, or window bounds")
	}
	if observe == nil {
		observe = func(int64) {}
	}
	lr := &io.LimitedReader{R: r, N: l.MaxInputBytes + 1}
	defer func() { stats.NativeInputBytes = l.MaxInputBytes + 1 - lr.N }()
	if err := readNativeHeader(lr, start, end); err != nil {
		return stats, err
	}
	w := &normalizedWindow{start: start, end: end, maxSamples: maxSamples, stats: &stats, observe: observe, series: map[string]*normalizedSeries{}, byName: map[string]*normalizedSeries{}}
	defer observe(0)
	for {
		name, payload, err := readNativeRecord(lr, l)
		if err == io.EOF { //nolint:errorlint // readNativeRecord returns a bare io.EOF only at a record boundary; anything wrapped is truncation.
			break
		}
		if err != nil {
			return stats, err
		}
		if err := w.add(name, payload); err != nil {
			return stats, err
		}
	}
	if lr.N <= 0 {
		return stats, errors.New("native export exceeds input limit")
	}
	return stats, w.emitPacks(tenant, l, maxPacks, emit)
}

// normalizedWindow retains the exported blocks of one window until its native
// export ends.
type normalizedWindow struct {
	start, end   int64
	maxSamples   int
	physicalRows int
	stats        *BuildStats
	observe      func(int64)
	series       map[string]*normalizedSeries
	// byName finds the series of a native metric name that was seen before,
	// without parsing the name again.
	byName   map[string]*normalizedSeries
	retained int64
}

type normalizedSeries struct {
	labels map[string]string
	name   []byte
	// payloads holds the exported blocks that have a row inside the window,
	// and rows counts their rows inside the window.
	payloads [][]byte
	rows     int
}

// bounds returns the half-open index range of the timestamps inside the
// window.
func (w *normalizedWindow) bounds(ts []int64) (lo, hi int) {
	lo = sort.Search(len(ts), func(i int) bool { return ts[i] >= w.start })
	hi = lo + sort.Search(len(ts)-lo, func(i int) bool { return ts[lo+i] >= w.end })
	return lo, hi
}

// add validates one native record, counts its physical rows and retains its
// block when a row lies inside the window.
func (w *normalizedWindow) add(name, payload []byte) error {
	pb, err := decodePortable(payload)
	if err != nil {
		return fmt.Errorf("portable block: %w", err)
	}
	if len(pb.ts) > w.maxSamples-w.physicalRows {
		return errors.New("archive physical sample verification limit exceeded")
	}
	w.physicalRows += len(pb.ts)
	w.stats.PhysicalSamples = w.physicalRows
	w.stats.Records++
	s := w.byName[string(name)]
	if s == nil {
		labels, err := nativeLabels(name)
		if err != nil {
			return err
		}
		canonical, _ := json.Marshal(labels)
		key := string(canonical)
		if s = w.series[key]; s != nil {
			return errors.New("inconsistent native name ordering for identical labels")
		}
		s = &normalizedSeries{labels: labels, name: name}
		w.series[key], w.byName[string(name)] = s, s
		w.retained += int64(len(key)+2*len(name)) + retainedSeriesOverhead
	}
	lo, hi := w.bounds(pb.ts)
	if lo == hi {
		return nil
	}
	s.payloads = append(s.payloads, payload)
	s.rows += hi - lo
	w.retained += int64(cap(payload)) + retainedBlockOverhead
	w.observe(w.retained)
	return nil
}

// samples decodes the retained blocks of a series again and returns their
// rows inside the window, in the order of the export.
func (w *normalizedWindow) samples(s *normalizedSeries) ([]DecimalSample, error) {
	out := make([]DecimalSample, 0, s.rows)
	for _, payload := range s.payloads {
		pb, err := decodePortable(payload)
		if err != nil {
			return nil, fmt.Errorf("portable block: %w", err)
		}
		lo, hi := w.bounds(pb.ts)
		for i := lo; i < hi; i++ {
			out = append(out, DecimalSample{Timestamp: pb.ts[i], Value: pb.values[i], Scale: pb.scale})
		}
	}
	return out, nil
}

// emitPacks deduplicates and encodes each series in the order of its
// canonical labels, releasing the retained blocks of a series as soon as its
// normalized blocks are placed.
func (w *normalizedWindow) emitPacks(tenant Tenant, l Limits, maxPacks int, emit func(*Index, []byte) error) error {
	keys := make([]string, 0, len(w.series))
	for key := range w.series {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var emitErr error
	rot := &packRotation{tenant: tenant, start: w.start, end: w.end, limits: l, maxPacks: maxPacks, stats: w.stats}
	rot.emit = func(idx *Index, data []byte) error {
		emitErr = emit(idx, data)
		return emitErr
	}
	rot.builder = rot.newBuilder()
	// An error of the caller's callback is the caller's own, and no form can
	// store an ordinary NaN; every other error after a complete read belongs
	// to the normalized form.
	fail := func(err error) error {
		if emitErr != nil {
			return emitErr
		}
		if errors.Is(err, errOrdinaryNaN) {
			return err
		}
		return fmt.Errorf("%w: %w", ErrNotNormalizable, err)
	}
	for _, key := range keys {
		s := w.series[key]
		if len(s.payloads) == 0 {
			// Every exported row of the series lies outside the window.
			continue
		}
		decoded := int64(s.rows) * decimalSampleBytes
		w.observe(w.retained + decoded)
		samples, err := w.samples(s)
		if err != nil {
			return fail(err)
		}
		samples, err = DeduplicateDecimalSamples(samples)
		if err != nil {
			return fail(err)
		}
		blocks, err := encodeCompactedBlocks(samples, l.MaxBlockBytes)
		if err != nil {
			return fail(fmt.Errorf("encode normalized series: %w", err))
		}
		for _, blk := range blocks {
			if err := rot.place(key, s.labels, s.name, blk.payload, blk.ref); err != nil {
				return fail(err)
			}
			w.stats.StoredSamples += blk.ref.Rows
			w.stats.StoredBlocks++
		}
		for _, payload := range s.payloads {
			w.retained -= int64(cap(payload)) + retainedBlockOverhead
		}
		s.payloads = nil
		w.observe(w.retained)
	}
	if err := rot.flush(); err != nil {
		return fail(err)
	}
	return nil
}

// DeduplicateDecimalSamples orders rows by timestamp and applies the pinned
// VictoriaMetrics deduplicator with the 1 ms interval of the catalog contract.
// Each surviving sample keeps the exact native (Value, Scale) pair of a source
// row whose float64 value the deduplicator selected. It reorders rows.
//
// The 1 ms deduplicator keeps one sample for each timestamp: the greatest
// value that is not a stale marker, or a stale marker when every row of that
// timestamp is one. That choice does not depend on the order or on the
// grouping of the rows, so deduplicating a subset first does not change what a
// later deduplication of the whole set returns.
func DeduplicateDecimalSamples(rows []DecimalSample) ([]DecimalSample, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	byTimestamp := func(a, b DecimalSample) int { return cmp.Compare(a.Timestamp, b.Timestamp) }
	if !slices.IsSortedFunc(rows, byTimestamp) {
		slices.SortStableFunc(rows, byTimestamp)
	}
	ts := make([]int64, len(rows))
	vs := make([]float64, len(rows))
	unique := true
	for i, r := range rows {
		ts[i] = r.Timestamp
		vs[i] = r.Float64()
		if math.IsNaN(vs[i]) && !decimal.IsStaleNaN(vs[i]) {
			return nil, errOrdinaryNaN
		}
		unique = unique && (i == 0 || ts[i-1] != ts[i])
	}
	if unique {
		// With the 1 ms interval the deduplicator changes nothing when no
		// two rows share a timestamp.
		return rows, nil
	}
	dts, dvs := storage.DeduplicateSamples(ts, vs, 1)
	out := make([]DecimalSample, 0, len(dts))
	src := 0
	for i := range dts {
		for src < len(rows) && rows[src].Timestamp < dts[i] {
			src++
		}
		matched := false
		for j := src; j < len(rows) && rows[j].Timestamp == dts[i]; j++ {
			if sameCompactedValue(rows[j].Float64(), dvs[i]) {
				out = append(out, rows[j])
				matched = true
				break
			}
		}
		if !matched {
			return nil, errors.New("deduplicated sample did not match any source decimal sample")
		}
	}
	return out, nil
}
