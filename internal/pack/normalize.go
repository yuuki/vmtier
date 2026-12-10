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

// ErrNotNormalizable reports that a window was read completely, but that its
// normalized form was not built: a sample has no lossless encoding, a series
// would need more blocks than its export has, or the normalized blocks do not
// fit the pack bounds. The builder decides this before it emits a pack. The
// caller can archive the same window with BuildPacks, which keeps the
// exported blocks unchanged.
var ErrNotNormalizable = errors.New("native window is not stored in normalized form")

// errOrdinaryNaN reports a decimal pair that decodes to a NaN other than the
// stale marker, such as zero with a scale beyond the float64 range.
var errOrdinaryNaN = errors.New("ordinary NaN is unsupported by the pinned VM native decimal codec")

// normalizerRowBytes is the memory that one row inside the window needs while
// its series is deduplicated: a decoded DecimalSample of 24 bytes, and the
// timestamp and float64 value of 16 bytes that the pinned deduplicator reads
// when two rows share a timestamp.
const normalizerRowBytes = 40

// retainedBlockOverhead, normalizedBlockOverhead and retainedSeriesOverhead
// estimate what a retained exported block, a retained normalized block with
// its reference, and a series need besides their bytes.
const (
	retainedBlockOverhead   = 32
	normalizedBlockOverhead = 192
	retainedSeriesOverhead  = 256
)

// BuildNormalizedPacks consumes one native export like BuildPacks, but stores
// only the samples that a query of the window can return (ADR 0021). It clips
// every exported block to the half-open window [start, end), deduplicates each
// series with the pinned VictoriaMetrics 1 ms deduplicator, and encodes the
// result into bounded format-v1 blocks whose every sample is verified through
// the pinned portable decoder. An emitted block therefore holds no row outside
// the window and no two rows with the same timestamp.
//
// The builder emits the first pack only after it has normalized every series
// and has found that all blocks fit the pack bounds. A window for which it
// returns ErrNotNormalizable has therefore emitted nothing. A series must not
// need more normalized blocks than it has exported blocks with a row inside
// the window, so that the normalized form of a series never has more rows or
// more blocks than its exported form.
//
// The input bounds are those of BuildPacks: maxSamples counts physical rows
// before clipping and deduplication, and MaxInputBytes applies to the whole
// stream. A native export does not group the blocks of a series, so the
// encoded blocks that have a row inside the window are retained until the
// stream ends: at most MaxInputBytes. Each series is then decoded alone, at
// 40 bytes for each of its rows inside the window, and its exported blocks
// are replaced by its normalized blocks, which are retained until they are
// placed: at most MaxInputBytes as well. observe, when it is not nil, receives
// the sum as it changes.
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
	w := &normalizedWindow{tenant: tenant, start: start, end: end, limits: l, maxPacks: maxPacks, maxSamples: maxSamples, stats: &stats, observe: observe, series: map[string]*normalizedSeries{}, byName: map[string]*normalizedSeries{}}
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
	keys := make([]string, 0, len(w.series))
	for key := range w.series {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if err := w.normalize(keys); err != nil {
		return stats, fmt.Errorf("%w: %w", ErrNotNormalizable, err)
	}
	if err := w.place(keys, true, nil); err != nil {
		return stats, fmt.Errorf("%w: %w", ErrNotNormalizable, err)
	}
	return stats, w.place(keys, false, emit)
}

// normalizedWindow retains the exported blocks of one window until its native
// export ends, and then the normalized blocks until they are placed.
type normalizedWindow struct {
	tenant       Tenant
	start, end   int64
	limits       Limits
	maxPacks     int
	maxSamples   int
	physicalRows int
	stats        *BuildStats
	observe      func(int64)
	series       map[string]*normalizedSeries
	// byName finds the series of a native metric name that was seen before,
	// without parsing the name again.
	byName map[string]*normalizedSeries
	// retained estimates the memory of the series and of their exported and
	// normalized blocks. normalizedBytes is the part of the normalized blocks.
	retained, normalizedBytes int64
}

type normalizedSeries struct {
	labels map[string]string
	name   []byte
	// payloads holds the exported blocks that have a row inside the window,
	// and rows counts their rows inside the window.
	payloads [][]byte
	rows     int
	// blocks holds the normalized blocks, which replace payloads.
	blocks []encodedPortableBlock
}

// bounds returns the half-open index range of the timestamps inside the
// window.
func (w *normalizedWindow) bounds(ts []int64) (lo, hi int) {
	lo = sort.Search(len(ts), func(i int) bool { return ts[i] >= w.start })
	hi = lo + sort.Search(len(ts)-lo, func(i int) bool { return ts[lo+i] >= w.end })
	return lo, hi
}

// add validates one native record, counts its physical rows and retains its
// block when a row lies inside the window. Like BuildPacks, it keeps nothing
// of a record that has no row inside the window.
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
		// BuildPacks checks the name of every record, so the same exports
		// fail in both forms.
		labels, err := nativeLabels(name)
		if err != nil {
			return err
		}
		lo, hi := w.bounds(pb.ts)
		if lo == hi {
			return nil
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

// normalize replaces the exported blocks of each series by its normalized
// blocks, one series at a time. It emits nothing.
func (w *normalizedWindow) normalize(keys []string) error {
	for _, key := range keys {
		s := w.series[key]
		w.observe(w.retained + int64(s.rows)*normalizerRowBytes)
		samples, err := w.samples(s)
		if err != nil {
			return err
		}
		if samples, err = DeduplicateDecimalSamples(samples); err != nil {
			return err
		}
		blocks, err := encodeLosslessBlocks(samples, w.limits.MaxBlockBytes, len(s.payloads))
		if errors.Is(err, errBlockBudget) {
			return fmt.Errorf("a series needs more normalized blocks than its %d exported blocks", len(s.payloads))
		}
		if err != nil {
			return fmt.Errorf("encode normalized series: %w", err)
		}
		for _, payload := range s.payloads {
			w.retained -= int64(cap(payload)) + retainedBlockOverhead
		}
		s.payloads, s.blocks = nil, blocks
		for _, blk := range blocks {
			w.normalizedBytes += int64(cap(blk.payload)) + normalizedBlockOverhead
			w.retained += int64(cap(blk.payload)) + normalizedBlockOverhead
		}
		if w.normalizedBytes > w.limits.MaxInputBytes {
			return errors.New("normalized blocks exceed the input limit")
		}
		w.observe(w.retained)
	}
	return nil
}

// place puts the normalized blocks of each series into packs, in the order of
// the canonical labels. A dry placement only reports whether the blocks fit
// the pack bounds; the other one emits the packs and releases the blocks of a
// series as soon as they are placed.
func (w *normalizedWindow) place(keys []string, dry bool, emit func(*Index, []byte) error) error {
	var emitErr error
	rot := &packRotation{tenant: w.tenant, start: w.start, end: w.end, limits: w.limits, maxPacks: w.maxPacks, stats: w.stats, dry: dry}
	rot.emit = func(idx *Index, data []byte) error {
		emitErr = emit(idx, data)
		return emitErr
	}
	rot.builder = rot.newBuilder()
	// An error of the caller's callback is the caller's own. The dry placement
	// has shown that the blocks fit, so that no other error is expected here;
	// if one occurs, it belongs to the normalized form.
	fail := func(err error) error {
		if emitErr != nil || dry {
			return err
		}
		return fmt.Errorf("%w: %w", ErrNotNormalizable, err)
	}
	for _, key := range keys {
		s := w.series[key]
		for _, blk := range s.blocks {
			if err := rot.place(key, s.labels, s.name, blk.payload, blk.ref); err != nil {
				return fail(err)
			}
			if !dry {
				w.stats.StoredSamples += blk.ref.Rows
				w.stats.StoredBlocks++
			}
		}
		if dry {
			continue
		}
		for _, blk := range s.blocks {
			w.retained -= int64(cap(blk.payload)) + normalizedBlockOverhead
		}
		s.blocks = nil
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
// row whose float64 value has the bits that the deduplicator returned. It
// reorders rows and returns a prefix of their storage.
//
// The 1 ms deduplicator keeps one sample for each timestamp: the greatest
// value that is not a stale marker, or a stale marker when every row of that
// timestamp is one. That choice does not depend on the order or on the
// grouping of the rows, so deduplicating a subset first does not change what a
// later deduplication of the whole set returns. The one exception is a
// timestamp whose greatest values are both zeros of different sign: the
// deduplicator keeps the last of them, in stock VictoriaMetrics as here.
func DeduplicateDecimalSamples(rows []DecimalSample) ([]DecimalSample, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	byTimestamp := func(a, b DecimalSample) int { return cmp.Compare(a.Timestamp, b.Timestamp) }
	if !slices.IsSortedFunc(rows, byTimestamp) {
		slices.SortStableFunc(rows, byTimestamp)
	}
	if uniqueTimestamps(rows) {
		// With the 1 ms interval the deduplicator changes nothing when no
		// two rows share a timestamp.
		for _, r := range rows {
			if isOrdinaryNaN(r.Float64()) {
				return nil, errOrdinaryNaN
			}
		}
		return rows, nil
	}
	ts := make([]int64, len(rows))
	vs := make([]float64, len(rows))
	for i, r := range rows {
		ts[i] = r.Timestamp
		vs[i] = r.Float64()
		if isOrdinaryNaN(vs[i]) {
			return nil, errOrdinaryNaN
		}
	}
	// The deduplicator writes its result over ts and vs, so compare against
	// the rows. A survivor is written at or before the first row of its
	// timestamp, which keeps every row that is still to be read.
	dts, dvs := storage.DeduplicateSamples(ts, vs, 1)
	out := rows[:0]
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

// uniqueTimestamps reports whether no two neighbours of the ordered rows share
// a timestamp.
func uniqueTimestamps(rows []DecimalSample) bool {
	for i := 1; i < len(rows); i++ {
		if rows[i-1].Timestamp == rows[i].Timestamp {
			return false
		}
	}
	return true
}

func isOrdinaryNaN(f float64) bool {
	return math.IsNaN(f) && !decimal.IsStaleNaN(f)
}
