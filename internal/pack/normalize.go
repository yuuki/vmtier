package pack

import (
	"bytes"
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

var (
	errReadLimit       = TooLarge("native export exceeds the input limit of bytes read")
	errNormalizedBytes = TooLarge("normalized blocks exceed the input limit")
)

func notNormalizable(err error) error {
	return fmt.Errorf("%w: %w", ErrNotNormalizable, err)
}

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

// NormalizerObserver receives the progress of BuildNormalizedPacks. Either
// function can be nil.
type NormalizerObserver struct {
	// Retained receives the estimate of the retained memory as it changes.
	Retained func(bytes int64)
	// Series receives the labels and the deduplicated samples of each series
	// before the first pack is emitted. It must not keep the samples. Its
	// error ends the build and is returned.
	Series func(labels map[string]string, samples []DecimalSample) error
}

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
// more blocks than its exported form. Only a MaxBlockRows below the default adds
// blocks: at most one for each full block of that size.
//
// The bounds apply to what is retained and not to what is read. VictoriaMetrics
// exports whole blocks, so most rows of an export can lie outside the window.
// A native export does not group the blocks of a series, so the encoded rows
// inside the window are retained until the stream ends: at most MaxInputBytes
// with the names of their series. Each series is then decoded alone, at 40
// bytes for each of its rows inside the window, of which it can have
// maxSamples, and its exported blocks are replaced by its normalized blocks,
// which are retained until they are placed: at most MaxInputBytes as well.
// maxSamples also bounds the deduplicated samples of the window. MaxReadBytes
// and MaxReadRows bound the whole stream. An exceeded bound is an ordinary
// error and not ErrNotNormalizable, except for the normalized blocks.
// Emitted packs are not proof of successful completion, as for BuildPacks.
func BuildNormalizedPacks(r io.Reader, tenant Tenant, start, end int64, limits Limits, maxPacks, maxSamples int, observer NormalizerObserver, emit func(*Index, []byte) error) (stats BuildStats, err error) {
	l, err := limits.normalized()
	if err != nil {
		return stats, err
	}
	if start >= end || maxPacks < 1 || maxPacks > 1024 || maxSamples < 1 || maxSamples > 10000000 || emit == nil {
		return stats, errors.New("invalid rotating pack coverage, callback, or window bounds")
	}
	if observer.Retained == nil {
		observer.Retained = func(int64) {}
	}
	lr := &io.LimitedReader{R: r, N: l.MaxReadBytes + 1}
	defer func() { stats.NativeInputBytes = l.MaxReadBytes + 1 - lr.N }()
	if err := readNativeHeader(lr, start, end); err != nil {
		return stats, err
	}
	w := &normalizedWindow{tenant: tenant, start: start, end: end, limits: l, maxPacks: maxPacks, maxSamples: maxSamples, stats: &stats, observe: observer.Retained, inspect: observer.Series, series: map[string]*normalizedSeries{}, byName: map[string]*normalizedSeries{}}
	defer observer.Retained(0)
	if err := w.read(lr); err != nil {
		return stats, err
	}
	if w.tooManySeries {
		return stats, notNormalizable(errNormalizedBytes)
	}
	keys := make([]string, 0, len(w.series))
	for key := range w.series {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	err = w.normalize(keys)
	stats.RetainedBytes = max(w.nativeBytes, w.normalizedBytes, int64(len(keys))*normalizedBlockOverhead)
	if err != nil {
		return stats, err
	}
	if err := w.place(keys, true, nil); err != nil {
		return stats, notNormalizable(err)
	}
	return stats, w.place(keys, false, emit)
}

// normalizedWindow retains the exported blocks of one window until its native
// export ends, and then the normalized blocks until they are placed.
type normalizedWindow struct {
	tenant     Tenant
	start, end int64
	limits     Limits
	maxPacks   int
	maxSamples int
	stats      *BuildStats
	observe    func(int64)
	inspect    func(map[string]string, []DecimalSample) error
	series     map[string]*normalizedSeries
	// byName finds the series of a native metric name that was seen before,
	// without parsing the name again.
	byName map[string]*normalizedSeries
	// tooManySeries reports that the normalized blocks cannot fit the input
	// limit, because each series needs one. The rest of the export is then
	// only counted, and nothing is retained.
	tooManySeries bool
	// nativeBytes counts the retained encoded input, and samples the
	// deduplicated samples.
	nativeBytes int64
	samples     int
	// retained estimates the memory of the series and of their exported and
	// normalized blocks. normalizedBytes is the part of the normalized blocks.
	retained, normalizedBytes int64
}

type normalizedSeries struct {
	labels map[string]string
	name   []byte
	// payloads holds the exported blocks that have a row inside the window,
	// clipped to it, and rows counts their rows inside the window.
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

// read adds every record of the export. lr ends one byte after the limit of
// the bytes read.
func (w *normalizedWindow) read(lr *io.LimitedReader) error {
	for {
		name, payload, err := readNativeRecord(lr, w.limits)
		if err != nil && lr.N <= 0 {
			// The limit usually ends the stream inside a record.
			return errReadLimit
		}
		if err == io.EOF { //nolint:errorlint // readNativeRecord returns a bare io.EOF only at a record boundary; anything wrapped is truncation.
			return nil
		}
		if err != nil {
			return err
		}
		if err := w.add(name, payload); err != nil {
			return err
		}
	}
}

// add validates one native record, counts its physical rows and retains its
// rows inside the window, still encoded. Like BuildPacks, it keeps nothing of
// a record that has no row inside the window.
func (w *normalizedWindow) add(name, payload []byte) error {
	pb, err := decodePortable(payload)
	if err != nil {
		return fmt.Errorf("portable block: %w", err)
	}
	if int64(len(pb.ts)) > w.limits.MaxReadRows-int64(w.stats.PhysicalSamples) {
		return TooLarge("native export exceeds the limit of physical samples read")
	}
	w.stats.PhysicalSamples += len(pb.ts)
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
		if lo == hi || w.tooManySeries {
			return nil
		}
		if int64(len(w.series)+1)*normalizedBlockOverhead > w.limits.MaxInputBytes {
			w.tooManySeries = true
			w.series, w.byName, w.retained = nil, nil, 0
			w.observe(0)
			return nil
		}
		canonical, _ := json.Marshal(labels)
		key := string(canonical)
		if s = w.series[key]; s != nil {
			return errors.New("inconsistent native name ordering for identical labels")
		}
		s = &normalizedSeries{labels: labels, name: name}
		w.series[key], w.byName[string(name)] = s, s
		w.nativeBytes += int64(len(name))
		w.retained += int64(len(key)+2*len(name)) + retainedSeriesOverhead
	}
	lo, hi := w.bounds(pb.ts)
	if lo == hi {
		return nil
	}
	if hi-lo > w.maxSamples-s.rows {
		return errors.New("one series exceeds the archive sample limit of a window before deduplication")
	}
	payload = clipBlock(pb, lo, hi, payload)
	if w.nativeBytes += int64(len(payload)); w.nativeBytes > w.limits.MaxInputBytes {
		return TooLarge("native rows inside the window exceed the input limit")
	}
	s.payloads = append(s.payloads, payload)
	s.rows += hi - lo
	w.retained += int64(cap(payload)) + retainedBlockOverhead
	w.observe(w.retained)
	return nil
}

// clipBlock returns a block that holds the rows [lo, hi) of pb, whose encoding
// is payload: the same decimal pairs in the same order. It returns payload
// itself when nothing is clipped, when the clipped block would not be smaller,
// or when the pinned decoder does not return its rows unchanged; the rows
// outside the window are then dropped when the series is decoded.
func clipBlock(pb *portable, lo, hi int, payload []byte) []byte {
	if lo == 0 && hi == len(pb.ts) {
		return payload
	}
	var b storage.Block
	b.Init(&storage.TSID{}, pb.ts[lo:hi], pb.values[lo:hi], pb.scale, 64)
	clipped := b.MarshalPortable(nil)
	if len(clipped) >= len(payload) {
		return payload
	}
	got, err := decodePortable(clipped)
	if err != nil || got.scale != pb.scale || !slices.Equal(got.ts, pb.ts[lo:hi]) || !slices.Equal(got.values, pb.values[lo:hi]) {
		return payload
	}
	return bytes.Clone(clipped)
}

// decode decodes the retained blocks of a series again and returns their
// rows inside the window, in the order of the export.
func (w *normalizedWindow) decode(s *normalizedSeries) ([]DecimalSample, error) {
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
// blocks, one series at a time. It emits nothing. After a series that is not
// normalizable it still counts and inspects the others, so that a sample limit
// or the inspection ends the window whatever the order of the series.
func (w *normalizedWindow) normalize(keys []string) error {
	var failure error
	for _, key := range keys {
		s := w.series[key]
		w.observe(w.retained + int64(s.rows)*normalizerRowBytes)
		samples, err := w.decode(s)
		if err == nil {
			samples, err = DeduplicateDecimalSamples(samples)
		}
		if err != nil {
			if failure == nil {
				failure = notNormalizable(err)
			}
			w.release(s)
			continue
		}
		if len(samples) > w.maxSamples-w.samples {
			return TooLarge("archive window exceeds the limit of deduplicated samples")
		}
		w.samples += len(samples)
		if w.inspect != nil {
			if err := w.inspect(s.labels, samples); err != nil {
				return err
			}
		}
		if failure == nil {
			failure = w.encode(s, samples)
		}
		w.release(s)
		w.observe(w.retained)
	}
	return failure
}

// encode builds the normalized blocks of a series from its samples.
func (w *normalizedWindow) encode(s *normalizedSeries, samples []DecimalSample) error {
	budget := normalizedBlockBudget(len(s.payloads), len(samples), w.limits.MaxBlockRows)
	blocks, err := encodeLosslessBlocks(samples, w.limits, budget)
	if errors.Is(err, errBlockBudget) {
		return notNormalizable(fmt.Errorf("a series needs more normalized blocks than its %d exported blocks and %d full blocks", len(s.payloads), budget-len(s.payloads)))
	}
	if err != nil {
		return notNormalizable(fmt.Errorf("encode normalized series: %w", err))
	}
	s.blocks = blocks
	for _, blk := range blocks {
		w.normalizedBytes += int64(cap(blk.payload)) + normalizedBlockOverhead
		w.retained += int64(cap(blk.payload)) + normalizedBlockOverhead
	}
	if w.normalizedBytes > w.limits.MaxInputBytes {
		return notNormalizable(errNormalizedBytes)
	}
	return nil
}

// normalizedBlockBudget returns the most normalized blocks of a series. With blocks
// of the default size it is the number of exported blocks. A lower limit of rows
// divides each of these blocks again: the parts that have the limit are at most
// samples/rows, and each block has at most one other part. So a series that is
// normalizable with the default is normalizable with every limit.
func normalizedBlockBudget(exported, samples, rows int) int {
	if rows >= defaultBlockRows {
		return exported
	}
	return exported + samples/rows
}

// release drops the exported blocks of a series.
func (w *normalizedWindow) release(s *normalizedSeries) {
	for _, payload := range s.payloads {
		w.retained -= int64(cap(payload)) + retainedBlockOverhead
	}
	s.payloads = nil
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
		return notNormalizable(err)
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
