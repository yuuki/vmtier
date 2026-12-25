package pack

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

func joinInput(t *testing.T, start, end int64, names ...string) builtPack {
	t.Helper()
	var records []nativeRecord
	for i, name := range names {
		records = append(records, floatRecord(name, []int64{start, start + 1}, float64(i), 2))
	}
	var packs []builtPack
	if _, err := BuildNormalizedPacks(bytes.NewReader(nativeExport(start, end, records...)), Tenant{}, start, end, Limits{}, 1, 1000, NormalizerObserver{}, collectPacks(&packs)); err != nil || len(packs) != 1 {
		t.Fatalf("%d packs: %v", len(packs), err)
	}
	return packs[0]
}

func TestJoinerKeepsEveryBlock(t *testing.T) {
	const start, end = int64(1000), int64(2000)
	inputs := []builtPack{joinInput(t, start, end, "a", "b"), joinInput(t, start, end, "b2"), joinInput(t, start, end, "c", "d")}
	want, _ := queryView(t, inputs, false)
	var j Joiner
	for _, p := range inputs {
		if ok, err := j.Add(p.idx, bytes.Clone(p.data), Limits{}); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	idx, data, err := j.Finish(Limits{})
	if err != nil || len(idx.Series) != 5 || !j.Empty() {
		t.Fatalf("%+v %v", idx, err)
	}
	got, _ := queryView(t, []builtPack{{idx, data}}, false)
	if len(got) != 5 || !sameView(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if inputs[1].idx.Series[0].Blocks[0].Offset != 0 {
		t.Error("the index of an input changed")
	}
	if _, _, err := j.Finish(Limits{}); err == nil {
		t.Error("an empty joiner has a pack")
	}
}

func TestJoinerRefusals(t *testing.T) {
	const start, end = int64(1000), int64(2000)
	a, b := joinInput(t, start, end, "a", "b"), joinInput(t, start, end, "c", "d")
	encoded, err := MarshalIndex(a.idx, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	// The names count twice in the memory budget, but once in the index.
	memory := joinInput(t, start, end, strings.Repeat("m", 5000), strings.Repeat("n", 5000))
	for name, tc := range map[string]struct {
		first, second builtPack
		limits        Limits
	}{
		"series":                {a, b, Limits{MaxSeries: 3}},
		"blocks":                {a, b, Limits{MaxBlocks: 3}},
		"bytes":                 {a, b, Limits{MaxPackBytes: a.idx.Size + b.idx.Size - 1, MaxBlockBytes: a.idx.Size}},
		"index bytes":           {a, b, Limits{MaxIndexBytes: int64(len(encoded)) * 3 / 2}},
		"index memory":          {memory, b, Limits{MaxIndexBytes: memoryBudget(memory.idx) + memoryBudget(b.idx) - 1}},
		"rows before the start": {a, withBlocks(b, func(r *BlockRef) { r.MinTimestamp = start - 1 }), Limits{}},
		"rows after the end":    {a, withBlocks(b, func(r *BlockRef) { r.MaxTimestamp = end }), Limits{}},
		"rows outside at first": {withBlocks(a, func(r *BlockRef) { r.MaxTimestamp = end }), b, Limits{}},
	} {
		t.Run(name, func(t *testing.T) {
			var j Joiner
			if ok, err := j.Add(tc.first.idx, bytes.Clone(tc.first.data), tc.limits); !ok || err != nil {
				t.Fatal(ok, err)
			}
			if ok, err := j.Add(tc.second.idx, tc.second.data, tc.limits); ok || err != nil {
				t.Fatal(ok, err)
			}
			idx, data, err := j.Finish(tc.limits)
			if err != nil || !bytes.Equal(data, tc.first.data) || len(idx.Series) != len(tc.first.idx.Series) {
				t.Fatalf("the first pack changed: %v", err)
			}
		})
	}
}

// withBlocks returns the pack with other blocks in its index.
func withBlocks(p builtPack, change func(*BlockRef)) builtPack {
	idx := *p.idx
	idx.Series = slices.Clone(idx.Series)
	for i := range idx.Series {
		idx.Series[i].Blocks = slices.Clone(idx.Series[i].Blocks)
		for k := range idx.Series[i].Blocks {
			change(&idx.Series[i].Blocks[k])
		}
	}
	return builtPack{&idx, p.data}
}

// memoryBudget is the budget that ValidateIndex compares with MaxIndexBytes.
func memoryBudget(idx *Index) int64 {
	var n int64
	for _, s := range idx.Series {
		labels, _ := json.Marshal(s.Labels)
		n += int64(len(labels)+2*len(s.NativeName)) + 256*int64(len(s.Blocks))
	}
	return n
}

func TestJoinerErrors(t *testing.T) {
	const start, end = int64(1000), int64(2000)
	a, b := joinInput(t, start, end, "a", "b"), joinInput(t, start, end, "c", "d")
	tenant := *b.idx
	tenant.Tenant.ProjectID = 1
	window := joinInput(t, start, end+1, "e")
	for name, second := range map[string]builtPack{
		"tenant":     {&tenant, b.data},
		"window":     window,
		"incomplete": {b.idx, b.data[:len(b.data)-1]},
	} {
		var j Joiner
		if ok, err := j.Add(a.idx, bytes.Clone(a.data), Limits{}); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if ok, err := j.Add(second.idx, second.data, Limits{}); ok || err == nil {
			t.Errorf("%s: added %v, %v", name, ok, err)
		}
	}
	// Finish finds a block that changed while the pack waited.
	var j Joiner
	data := bytes.Clone(a.data)
	if _, err := j.Add(a.idx, data, Limits{}); err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if _, _, err := j.Finish(Limits{}); err == nil {
		t.Error("a changed block was not found")
	}
	// It also checks the index again.
	broken := withBlocks(a, func(*BlockRef) {})
	if _, err := j.Add(broken.idx, bytes.Clone(a.data), Limits{}); err != nil {
		t.Fatal(err)
	}
	broken.idx.Series[1].Labels = broken.idx.Series[0].Labels
	if _, _, err := j.Finish(Limits{}); err == nil {
		t.Error("an index with a series twice was not found")
	}
}

// The limits hold for all packs together, and not only for the last two.
func TestJoinerAddsUp(t *testing.T) {
	const start, end = int64(1000), int64(2000)
	input := func(name string) builtPack { return joinInput(t, start, end, name) }
	long := func(c string) string { return strings.Repeat(c, 5000) }
	for name, tc := range map[string]struct {
		names  []string
		limits Limits
	}{
		"blocks":       {[]string{"a", "b", "c", "d"}, Limits{MaxBlocks: 3}},
		"index memory": {[]string{long("a"), long("b"), long("c"), long("d")}, Limits{MaxIndexBytes: 4*memoryBudget(input(long("a")).idx) - 1}},
	} {
		var j Joiner
		for i, series := range tc.names {
			p := input(series)
			if ok, err := j.Add(p.idx, p.data, tc.limits); ok != (i < 3) || err != nil {
				t.Errorf("%s: pack %d: %v %v", name, i, ok, err)
			}
		}
		if idx, _, err := j.Finish(tc.limits); err != nil || len(idx.Series) != 3 {
			t.Errorf("%s: %v", name, err)
		}
	}
}
