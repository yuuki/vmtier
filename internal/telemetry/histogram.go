// Package telemetry holds the Prometheus histograms of vmtier. It writes
// sample lines only; cmd/vmtier adds the HELP and TYPE lines.
package telemetry

import (
	"fmt"
	"io"
	"math"
	"strconv"
	"sync/atomic"
	"time"
)

// QueryBuckets are the upper bounds in seconds of the query durations.
var QueryBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

// ArchiveBuckets are the upper bounds in seconds of archive and window durations.
var ArchiveBuckets = []float64{0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800, 3600}

// Histogram counts observations in fixed buckets. Its methods are safe for
// concurrent use, and a nil histogram ignores observations.
type Histogram struct {
	bounds []float64
	counts []atomic.Uint64 // counts[i] for bounds[i]; the last for +Inf
	sum    atomic.Uint64   // float64 bits
}

// NewHistogram returns a histogram with the given increasing upper bounds.
func NewHistogram(bounds []float64) *Histogram {
	previous := math.Inf(-1)
	for _, bound := range bounds {
		if math.IsNaN(bound) || math.IsInf(bound, 0) || bound <= previous {
			panic("telemetry: histogram bounds must be finite and increasing")
		}
		previous = bound
	}
	return &Histogram{bounds: bounds, counts: make([]atomic.Uint64, len(bounds)+1)}
}

// Observe adds one observation of v. A NaN or negative v counts as zero.
func (h *Histogram) Observe(v float64) {
	if h == nil {
		return
	}
	if math.IsNaN(v) || v < 0 {
		v = 0
	}
	i := 0
	for i < len(h.bounds) && v > h.bounds[i] {
		i++
	}
	h.counts[i].Add(1)
	for {
		old := h.sum.Load()
		if h.sum.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+v)) {
			return
		}
	}
}

// ObserveSince adds the time since start in seconds.
func (h *Histogram) ObserveSince(start time.Time) { h.Observe(time.Since(start).Seconds()) }

// Write writes the cumulative buckets, the sum and the count of the histogram
// called name. labels is empty or a list such as `rpc="search"`. A nil
// histogram writes nothing.
func (h *Histogram) Write(w io.Writer, name, labels string) {
	if h == nil {
		return
	}
	sep := ""
	if labels != "" {
		sep = ","
	}
	var total uint64
	for i := range h.counts {
		total += h.counts[i].Load()
		le := "+Inf"
		if i < len(h.bounds) {
			le = strconv.FormatFloat(h.bounds[i], 'g', -1, 64)
		}
		fmt.Fprintf(w, "%s_bucket{%s%sle=%q} %d\n", name, labels, sep, le, total)
	}
	braces := ""
	if labels != "" {
		braces = "{" + labels + "}"
	}
	fmt.Fprintf(w, "%s_sum%s %s\n%s_count%s %d\n", name, braces, strconv.FormatFloat(math.Float64frombits(h.sum.Load()), 'g', -1, 64), name, braces, total)
}
