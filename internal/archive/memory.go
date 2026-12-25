package archive

import "sync/atomic"

// MemoryStats observes explicitly retained archive components. These values
// exclude codec/JSON scratch, allocator/GC overhead and SQLite; they are not RSS.
// A service owns one instance. Each worker of a pass counts in an instance of its
// own (worker), which adds what it retains to that of the service, so that a peak
// is the largest sum at one time and not the sum of the peaks.
type MemoryStats struct {
	parent *MemoryStats
	// packs has the pack under construction and those that wait for others or
	// for their group.
	verifier, packs, normalizer memoryGauge
	// pack and waiting are the two parts of packs that this instance added. Only
	// its one user reads and writes them.
	pack, waiting int64
}

type memoryGauge struct{ now, peak atomic.Int64 }

func (g *memoryGauge) add(delta int64) {
	n := g.now.Add(delta)
	for old := g.peak.Load(); old < n; old = g.peak.Load() {
		if g.peak.CompareAndSwap(old, n) {
			return
		}
	}
}

// worker returns the statistics of one worker of the pass.
func (m *MemoryStats) worker() *MemoryStats {
	if m == nil {
		return nil
	}
	return &MemoryStats{parent: m}
}

type MemorySnapshot struct {
	VerifierBytes, VerifierPeakBytes, PackBytes, PackPeakBytes int64
	// NormalizerBytes counts the encoded blocks and names that normalization
	// retains until a native export ends, and the rows that it has decoded.
	NormalizerBytes, NormalizerPeakBytes int64
}

func (m *MemoryStats) Snapshot() MemorySnapshot {
	if m == nil {
		return MemorySnapshot{}
	}
	return MemorySnapshot{m.verifier.now.Load(), m.verifier.peak.Load(), m.packs.now.Load(), m.packs.peak.Load(), m.normalizer.now.Load(), m.normalizer.peak.Load()}
}

func (m *MemoryStats) setVerifier(n int64) {
	if m != nil {
		delta := n - m.verifier.now.Load()
		for s := m; s != nil; s = s.parent {
			s.verifier.add(delta)
		}
	}
}

func (m *MemoryStats) setPack(n int64) {
	if m != nil {
		delta := n - m.pack
		m.pack = n
		m.addPacks(delta)
	}
}

func (m *MemoryStats) setWaiting(n int64) {
	if m != nil {
		delta := n - m.waiting
		m.waiting = n
		m.addPacks(delta)
	}
}

func (m *MemoryStats) addPacks(delta int64) {
	for s := m; s != nil; s = s.parent {
		s.packs.add(delta)
	}
}

func (m *MemoryStats) setNormalizer(n int64) {
	if m != nil {
		delta := n - m.normalizer.now.Load()
		for s := m; s != nil; s = s.parent {
			s.normalizer.add(delta)
		}
	}
}
