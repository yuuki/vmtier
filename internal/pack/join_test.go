package pack

import (
	"bytes"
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
	outside := func(p builtPack) builtPack {
		idx := *p.idx
		idx.Start++
		return builtPack{&idx, p.data}
	}
	for name, tc := range map[string]struct {
		first, second builtPack
		limits        Limits
	}{
		"series":                {a, b, Limits{MaxSeries: 3}},
		"blocks":                {a, b, Limits{MaxBlocks: 3}},
		"bytes":                 {a, b, Limits{MaxPackBytes: a.idx.Size + b.idx.Size - 1, MaxBlockBytes: a.idx.Size}},
		"index bytes":           {a, b, Limits{MaxIndexBytes: int64(len(encoded)) * 3 / 2}},
		"order of names":        {b, a, Limits{}},
		"rows outside":          {outside(a), outside(b), Limits{}},
		"rows outside at first": {outside(a), b, Limits{}},
	} {
		t.Run(name, func(t *testing.T) {
			if name == "rows outside at first" {
				// Both have the window of the first.
				idx := *b.idx
				idx.Start++
				idx.Series = append([]Series(nil), idx.Series...)
				for i := range idx.Series {
					idx.Series[i].Blocks = append([]BlockRef(nil), idx.Series[i].Blocks...)
					idx.Series[i].Blocks[0].MinTimestamp++
				}
				tc.second = builtPack{&idx, b.data}
			}
			var j Joiner
			if ok, err := j.Add(tc.first.idx, bytes.Clone(tc.first.data), tc.limits); !ok || err != nil {
				t.Fatal(ok, err)
			}
			if ok, err := j.Add(tc.second.idx, tc.second.data, tc.limits); ok || err != nil {
				t.Fatal(ok, err)
			}
			idx, data, err := j.Finish(tc.limits)
			if err != nil || !bytes.Equal(data, tc.first.data) || len(idx.Series) != 2 {
				t.Fatalf("the first pack changed: %v", err)
			}
		})
	}
	other := joinInput(t, start, end+1, "e")
	var j Joiner
	if _, err := j.Add(a.idx, a.data, Limits{}); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Add(other.idx, other.data, Limits{}); err == nil {
		t.Error("packs of two windows were joined")
	}
}
