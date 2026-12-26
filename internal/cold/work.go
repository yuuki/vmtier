package cold

import (
	"sync/atomic"
	"time"
)

// WorkSnapshot separates logical reader work from process memory. Totals count
// charged bytes across completed searches (including failed searches); peaks
// are per-search high-water marks, not concurrent heap measurements.
type WorkSnapshot struct {
	ReadBytes, DecodedBytes, ResultEstimateBytes uint64
	IndexEstimatePeakBytes, PeakBytes            uint64
}

type workCounters struct {
	read, decoded, result, indexPeak, peak atomic.Uint64
}

type queryWork struct {
	// ahead is the size of the indexes that are read ahead of their turn, and gaps
	// the bytes between the blocks of the range that is held.
	ahead, gaps, read, decoded, result, index, indexPeak, peak int64
}

func (w *queryWork) used() int64 { return w.ahead + w.gaps + w.read + w.decoded + w.result + w.index }

func (w *queryWork) observe() {
	w.peak = max(w.peak, w.used())
	w.indexPeak = max(w.indexPeak, w.index)
}

func storePeak(dst *atomic.Uint64, n uint64) {
	for old := dst.Load(); old < n; old = dst.Load() {
		if dst.CompareAndSwap(old, n) {
			return
		}
	}
}

func (r *Reader) recordWork(w *queryWork) {
	r.work.read.Add(uint64(w.read))
	r.work.decoded.Add(uint64(w.decoded))
	r.work.result.Add(uint64(w.result))
	storePeak(&r.work.indexPeak, uint64(w.indexPeak))
	storePeak(&r.work.peak, uint64(w.peak))
}

// IndexReads returns how many pack directories searches have read in the JSON
// and in the binary encoding, including reads that the cache answered.
func (r *Reader) IndexReads() (json, binary uint64) {
	return r.indexReads[0].Load(), r.indexReads[1].Load()
}

// IndexDecodeTime returns the time that searches have spent to decode pack
// directories of each encoding and to select series from them. It excludes
// object reads.
func (r *Reader) IndexDecodeTime() (json, binary time.Duration) {
	return time.Duration(r.indexNanos[0].Load()), time.Duration(r.indexNanos[1].Load())
}

func (r *Reader) WorkStats() WorkSnapshot {
	return WorkSnapshot{r.work.read.Load(), r.work.decoded.Load(), r.work.result.Load(), r.work.indexPeak.Load(), r.work.peak.Load()}
}
