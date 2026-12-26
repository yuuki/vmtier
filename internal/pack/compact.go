package pack

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
)

const (
	// defaultBlockRows matches stock VictoriaMetrics' default block row count
	// and stays below the pinned portable decoder bound (maxRows = 16384).
	defaultBlockRows = 8192
	// MinBlockRows is the least value of Limits.MaxBlockRows. The index needs 64
	// bytes for each block, so that smaller blocks would cost more than they save.
	MinBlockRows = 128
)

// DecimalSample is one clipped sample in VictoriaMetrics' native decimal
// representation (Value * 10^Scale, or a decimal special sentinel such as
// StaleNaN or Inf). Carrying the original (Value, Scale) avoids lossy
// decimal -> float64 -> decimal re-approximation during compaction.
type DecimalSample struct {
	Timestamp int64
	Value     int64
	Scale     int16
}

// Float64 converts the sample to the exact float64 value that stock
// VictoriaMetrics serves for this portable block row.
func (s DecimalSample) Float64() float64 {
	return decimal.ToFloat(s.Value, s.Scale)
}

// DecimalSampleFromFloat converts a float64 (including decimal.StaleNaN and
// Inf) into VM's decimal representation. Tests and synthetic fixtures use it;
// production compaction extracts DecimalSample directly from source blocks.
func DecimalSampleFromFloat(ts int64, f float64) DecimalSample {
	v, scale := decimal.FromFloat(f)
	return DecimalSample{Timestamp: ts, Value: v, Scale: scale}
}

// CompactedSeries holds one series' clipped, deduplicated samples for a
// compacted logical span [start, end). Samples must have non-decreasing
// timestamps inside [start, end).
type CompactedSeries struct {
	Labels     map[string]string
	NativeName []byte
	Samples    []DecimalSample
}

// ExtractBlockSamples verifies a single pack block and returns its rows
// clipped to [idx.Start, idx.End) in VM's native decimal representation.
func ExtractBlockSamples(idx *Index, seriesIndex, blockIndex int, data []byte) ([]DecimalSample, error) {
	_, b, err := selectBlockRef(idx, seriesIndex, blockIndex)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != b.Length || b.Length > 1<<20 || Sum(data) != b.SHA256 {
		return nil, errors.New("block length or checksum mismatch")
	}
	pb, err := decodePortable(data)
	if err != nil {
		return nil, err
	}
	if len(pb.ts) != b.Rows || pb.ts[0] != b.MinTimestamp || pb.ts[len(pb.ts)-1] != b.MaxTimestamp {
		return nil, errors.New("block directory disagrees with payload")
	}
	lo := sort.Search(len(pb.ts), func(i int) bool { return pb.ts[i] >= idx.Start })
	hi := sort.Search(len(pb.ts), func(i int) bool { return pb.ts[i] >= idx.End })
	if lo == hi {
		return nil, nil
	}
	out := make([]DecimalSample, hi-lo)
	for i := lo; i < hi; i++ {
		out[i-lo] = DecimalSample{Timestamp: pb.ts[i], Value: pb.values[i], Scale: pb.scale}
	}
	return out, nil
}

// BuildCompactedPacks encodes clipped, deduplicated series for [start, end)
// into one or more format-v1 packs, rotating within limits and maxPacks.
// Every emitted block is round-trip verified through the pinned portable
// decoder so scale calibration or block-size limits never alter a sample.
// An empty series slice emits no packs.
func BuildCompactedPacks(tenant Tenant, start, end int64, series []CompactedSeries, limits Limits, maxPacks int, emit func(*Index, []byte) error) (BuildStats, error) {
	var stats BuildStats
	l, err := limits.normalized()
	if err != nil {
		return stats, err
	}
	if start >= end || maxPacks < 1 || maxPacks > 1024 || emit == nil {
		return stats, errors.New("invalid compacted pack coverage, callback, or pack bounds")
	}
	ordered, err := prepareCompactedSeries(tenant, start, end, series, l)
	if err != nil {
		return stats, err
	}
	if len(ordered) == 0 {
		return stats, nil
	}
	rot := &packRotation{
		tenant:   tenant,
		start:    start,
		end:      end,
		limits:   l,
		maxPacks: maxPacks,
		emit:     emit,
		stats:    &stats,
	}
	rot.builder = rot.newBuilder()
	for _, item := range ordered {
		blocks, err := encodeCompactedBlocks(item.series.Samples, l)
		if err != nil {
			return stats, fmt.Errorf("encode compacted series: %w", err)
		}
		for _, blk := range blocks {
			stats.PhysicalSamples += blk.ref.Rows
			stats.Records++
			stats.NativeInputBytes += blk.ref.Length
			if err := rot.place(item.key, item.series.Labels, item.series.NativeName, blk.payload, blk.ref); err != nil {
				return stats, err
			}
			stats.StoredSamples += blk.ref.Rows
			stats.StoredBlocks++
		}
	}
	if err := rot.flush(); err != nil {
		return stats, err
	}
	return stats, nil
}

type preparedCompactedSeries struct {
	key    string
	series CompactedSeries
}

func prepareCompactedSeries(tenant Tenant, start, end int64, series []CompactedSeries, l Limits) ([]preparedCompactedSeries, error) {
	seen := make(map[string][]byte, len(series))
	out := make([]preparedCompactedSeries, 0, len(series))
	for _, s := range series {
		if len(s.Samples) == 0 {
			continue
		}
		lb, err := validateSeries(Series{Labels: s.Labels, NativeName: s.NativeName}, tenant, l)
		if err != nil {
			return nil, err
		}
		key := string(lb)
		if prev, dup := seen[key]; dup {
			if !bytes.Equal(prev, s.NativeName) {
				return nil, errors.New("inconsistent native name ordering for identical labels")
			}
			return nil, errors.New("duplicate compacted series entry")
		}
		seen[key] = s.NativeName
		if err := validateCompactedSamples(start, end, s.Samples); err != nil {
			return nil, err
		}
		out = append(out, preparedCompactedSeries{key: key, series: s})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].key < out[j].key })
	return out, nil
}

func validateCompactedSamples(start, end int64, samples []DecimalSample) error {
	for i, s := range samples {
		if s.Timestamp < start || s.Timestamp >= end {
			return errors.New("compacted sample timestamp outside target span")
		}
		if i > 0 && s.Timestamp < samples[i-1].Timestamp {
			return errors.New("compacted sample timestamps are not ordered")
		}
		f := s.Float64()
		if math.IsNaN(f) && !decimal.IsStaleNaN(f) {
			return errOrdinaryNaN
		}
	}
	return nil
}

type encodedPortableBlock struct {
	payload []byte
	ref     BlockRef
}

// errBlockBudget reports that a series needs more blocks than its caller
// allows.
var errBlockBudget = errors.New("series needs more lossless blocks than allowed")

// encodeCompactedBlocks encodes one series' ordered samples into portable
// blocks within the limits of l, in which every decoded sample matches bit-for-bit.
func encodeCompactedBlocks(samples []DecimalSample, l Limits) ([]encodedPortableBlock, error) {
	return encodeLosslessBlocks(samples, l, 0)
}

// encodeLosslessBlocks gives each block the longest run of samples that one
// VM decimal scale, MaxBlockRows and MaxBlockBytes can hold without loss, so that a
// series is split only where its samples or these limits force a split. With maxBlocks above zero it
// returns errBlockBudget instead of a result of more blocks.
func encodeLosslessBlocks(samples []DecimalSample, l Limits, maxBlocks int) ([]encodedPortableBlock, error) {
	var out []encodedPortableBlock
	for len(samples) > 0 {
		if maxBlocks > 0 && len(out) >= maxBlocks {
			return nil, errBlockBudget
		}
		n := min(len(samples), l.MaxBlockRows)
		payload, ok, err := tryEncodePortableBlock(samples[:n], l.MaxBlockBytes)
		if err != nil {
			return nil, err
		}
		if !ok {
			if payload, n, err = longestLosslessPrefix(samples[:n], l.MaxBlockBytes); err != nil {
				return nil, err
			}
		}
		ref := BlockRef{
			Length:       int64(len(payload)),
			MinTimestamp: samples[0].Timestamp,
			MaxTimestamp: samples[n-1].Timestamp,
			Rows:         n,
			SHA256:       Sum(payload),
		}
		out = append(out, encodedPortableBlock{payload: payload, ref: ref})
		samples = samples[n:]
	}
	return out, nil
}

// longestLosslessPrefix encodes a prefix of samples, which do not fit one
// block as a whole. It doubles the prefix until one fails and then searches
// between the last success and that failure, so its cost follows the length
// of the block that it returns. The prefix is the longest one when every
// prefix of a prefix that fits also fits; in any case its encoding is
// verified.
func longestLosslessPrefix(samples []DecimalSample, maxBlockBytes int64) ([]byte, int, error) {
	var best []byte
	good, bad := 0, len(samples)
	try := func(n int) (bool, error) {
		payload, ok, err := tryEncodePortableBlock(samples[:n], maxBlockBytes)
		if err != nil {
			return false, err
		}
		if ok {
			best, good = payload, n
		} else {
			bad = n
		}
		return ok, nil
	}
	for n := 1; n < bad; n *= 2 {
		ok, err := try(n)
		if err != nil {
			return nil, 0, err
		}
		if !ok {
			break
		}
	}
	for bad-good > 1 {
		if _, err := try(good + (bad-good)/2); err != nil {
			return nil, 0, err
		}
	}
	if good == 0 {
		return nil, 0, errors.New("single sample cannot be encoded losslessly within block limits")
	}
	return best, good, nil
}

// tryEncodePortableBlock calibrates samples onto a single VM decimal scale,
// marshals them as one portable block, and verifies through decodePortable
// that every timestamp and float64 value round-trips bit-for-bit within
// maxBlockBytes. It returns ok=false when splitting the chunk can resolve a
// size or decimal-scale mismatch.
func tryEncodePortableBlock(samples []DecimalSample, maxBlockBytes int64) ([]byte, bool, error) {
	ts := make([]int64, len(samples))
	vals := make([]int64, len(samples))
	scale := samples[0].Scale
	sameScale := true
	for i, s := range samples {
		ts[i] = s.Timestamp
		vals[i] = s.Value
		if s.Scale != scale {
			sameScale = false
		}
	}
	if !sameScale {
		var ok bool
		scale, ok = calibrateLosslessScale(samples, vals)
		if !ok {
			return nil, false, nil
		}
	}
	var b storage.Block
	b.Init(&storage.TSID{}, ts, vals, scale, 64)
	payload := b.MarshalPortable(nil)
	if int64(len(payload)) > maxBlockBytes {
		return nil, false, nil
	}
	pb, err := decodePortable(payload)
	if err != nil {
		return nil, false, fmt.Errorf("round-trip decode portable block: %w", err)
	}
	if len(pb.ts) != len(samples) {
		return nil, false, nil
	}
	decoded := decimal.AppendDecimalToFloat(nil, pb.values, pb.scale)
	for i, s := range samples {
		if pb.ts[i] != s.Timestamp || !sameCompactedValue(decoded[i], s.Float64()) {
			return nil, false, nil
		}
	}
	return payload, true, nil
}

func sameCompactedValue(a, b float64) bool {
	if math.IsNaN(a) || math.IsNaN(b) {
		return decimal.IsStaleNaN(a) && decimal.IsStaleNaN(b)
	}
	return math.Float64bits(a) == math.Float64bits(b)
}

// maxLosslessDecimal stays safely below VictoriaMetrics' special int64
// sentinels (StaleNaN, +/-Inf, NaN live near math.MaxInt64 / math.MinInt64).
const maxLosslessDecimal int64 = math.MaxInt64 - 1024

var decimalPow10 = [...]int64{
	1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
}

// calibrateLosslessScale aligns all finite non-zero samples onto one common
// decimal scale in O(N) time. It returns ok=false when no common int64 scale
// exists without overflowing or losing precision, allowing the caller to split.
func calibrateLosslessScale(samples []DecimalSample, dst []int64) (int16, bool) {
	normV := make([]int64, len(samples))
	normE := make([]int16, len(samples))
	finite := make([]bool, len(samples))
	var minScale int16
	hasFinite := false
	for i, s := range samples {
		f := s.Float64()
		if s.Value == 0 || math.IsNaN(f) || math.IsInf(f, 0) {
			dst[i] = s.Value
			continue
		}
		v, e := s.Value, s.Scale
		for v%10 == 0 && e < math.MaxInt16 {
			v /= 10
			e++
		}
		normV[i], normE[i], finite[i] = v, e, true
		if !hasFinite || e < minScale {
			minScale = e
			hasFinite = true
		}
	}
	if !hasFinite {
		return samples[0].Scale, true
	}
	for i := range samples {
		if !finite[i] {
			continue
		}
		diff := int(normE[i]) - int(minScale)
		if diff < 0 || diff >= len(decimalPow10) {
			return 0, false
		}
		mult := decimalPow10[diff]
		v := normV[i]
		if v > maxLosslessDecimal/mult || v < -maxLosslessDecimal/mult {
			return 0, false
		}
		dst[i] = v * mult
	}
	return minScale, true
}

// CanonicalSeriesKey returns the canonical JSON encoding of labels used to
// identify a series dictionary entry across packs.
func CanonicalSeriesKey(labels map[string]string) ([]byte, error) {
	return json.Marshal(labels)
}
