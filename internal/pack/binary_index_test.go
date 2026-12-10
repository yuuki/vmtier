package pack

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"reflect"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// binaryFixture builds one pack for the window [0,100) with series that
// share and omit labels, including a label with an empty value.
func binaryFixture(t testing.TB) (*Index, []byte) {
	t.Helper()
	ts := []int64{10, 50}
	records := []nativeRecord{
		{labels: map[string]string{"__name__": "up", "job": "api", "instance": "a:1"}, ts: ts, values: []float64{1, 1}},
		{labels: map[string]string{"__name__": "up", "job": "api", "instance": "b:1"}, ts: ts, values: []float64{1, 0}},
		{labels: map[string]string{"__name__": "up", "job": "db"}, ts: ts, values: []float64{0, 1}},
		{labels: map[string]string{"__name__": "http_requests_total", "job": "api", "code": "200", "empty": ""}, ts: ts, values: []float64{5, 9}},
		{labels: map[string]string{"__name__": "http_requests_total", "job": "api", "code": "500"}, ts: ts, values: []float64{1, 2}},
		{labels: map[string]string{"__name__": "http_requests_total", "job": "api", "code": "500"}, ts: []int64{60, 70}, values: []float64{3, 4}},
		{labels: map[string]string{"__name__": "", "job": "unnamed"}, ts: ts, values: []float64{7, 7}},
	}
	idx, data, err := Build(bytes.NewReader(nativeExport(0, 100, records...)), Tenant{3, 4}, 0, 100, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	return idx, data
}

// resealBinaryIndex recomputes the section and header checksums of a binary
// index whose section bytes were changed, so that a test reaches the decoders
// behind the checksums.
func resealBinaryIndex(data []byte) {
	headerLen := int(binary.LittleEndian.Uint32(data[8:]))
	table := headerLen - sha256.Size - binarySections*binarySectionEntry
	for i := 0; i < binarySections; i++ {
		e := data[table+i*binarySectionEntry:]
		offset, length := binary.LittleEndian.Uint64(e), binary.LittleEndian.Uint64(e[8:])
		sum := sha256.Sum256(data[offset : offset+length])
		copy(e[16:], sum[:])
	}
	sum := sha256.Sum256(data[:headerLen-sha256.Size])
	copy(data[headerLen-sha256.Size:], sum[:])
}

// exactSeries returns the series of idx whose labels satisfy every predicate
// of at least one group, as a scan of the JSON index selects them.
func exactSeries(idx *Index, groups [][]LabelPredicate) []int {
	var out []int
	for i, s := range idx.Series {
		matched := len(groups) == 0
		for _, group := range groups {
			ok := true
			for _, p := range group {
				value, present := s.Labels[p.Name]
				if p.Match != nil {
					ok = ok && present && p.Match(value)
				} else {
					ok = ok && present && value == p.Value
				}
			}
			matched = matched || ok
		}
		if matched {
			out = append(out, i)
		}
	}
	return out
}

func matchRegexp(expr string) func(string) bool {
	re := regexp.MustCompile("^(?:" + expr + ")$")
	return re.MatchString
}

func TestBinaryIndexRoundTripAndSelection(t *testing.T) {
	idx, _ := binaryFixture(t)
	encoded, err := MarshalBinaryIndex(idx, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if !IsBinaryIndex(encoded) {
		t.Fatal("binary index is not recognized")
	}
	jsonIndex, err := MarshalIndex(idx, Limits{})
	if err != nil || IsBinaryIndex(jsonIndex) {
		t.Fatalf("JSON index recognized as binary: %v", err)
	}
	parsed, err := ParseIndex(encoded, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(idx, parsed) {
		t.Fatalf("binary round trip differs:\n%+v\n%+v", idx, parsed)
	}
	again, err := MarshalBinaryIndex(parsed, Limits{})
	if err != nil || !bytes.Equal(again, encoded) {
		t.Fatalf("binary encoding is not deterministic: %v", err)
	}
	view, err := OpenIndexView(encoded, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	header := *idx
	header.Series = nil
	if got := view.Header(); !reflect.DeepEqual(got, header) || view.SeriesCount() != len(idx.Series) {
		t.Fatalf("header differs: %+v", got)
	}
	for i, want := range idx.Series {
		got, err := view.Series(i)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("series %d differs: %v\n%+v\n%+v", i, err, got, want)
		}
	}
	if _, err := view.Series(len(idx.Series)); err == nil {
		t.Fatal("series beyond the directory was returned")
	}
	for name, groups := range map[string][][]LabelPredicate{
		"all":                 nil,
		"empty group":         {{{Name: "job", Value: "db"}}, {}},
		"metric":              {{{Name: "__name__", Value: "up"}}},
		"conjunction":         {{{Name: "__name__", Value: "up"}, {Name: "job", Value: "api"}}},
		"disjunction":         {{{Name: "job", Value: "db"}}, {{Name: "code", Value: "500"}}},
		"regexp":              {{{Name: "instance", Match: matchRegexp("a.*")}}},
		"regexp and equality": {{{Name: "__name__", Match: matchRegexp("http_.*")}, {Name: "code", Value: "200"}}},
		"any value":           {{{Name: "code", Match: func(v string) bool { return v != "" }}}},
		"absent label":        {{{Name: "zone", Value: "x"}}},
		"absent value":        {{{Name: "job", Value: "none"}}},
		"value of another":    {{{Name: "job", Value: "200"}}},
		"empty intersection":  {{{Name: "job", Value: "db"}, {Name: "code", Value: "500"}}},
	} {
		got, err := view.Candidates(groups)
		want := exactSeries(idx, groups)
		if err != nil || !reflect.DeepEqual(got, want) && (len(got) != 0 || len(want) != 0) {
			t.Fatalf("%s: candidates %v, want %v (%v)", name, got, want, err)
		}
	}
}

func TestBinaryIndexEmptyDirectory(t *testing.T) {
	idx := &Index{Version: FormatVersion, VMVersion: VMVersion, VMRevision: VMRevision, Start: 0, End: 100, SHA256: Sum(nil), Series: []Series{}}
	encoded, err := MarshalBinaryIndex(idx, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseIndex(encoded, Limits{})
	if err != nil || !reflect.DeepEqual(idx, parsed) {
		t.Fatalf("empty directory differs: %v %+v", err, parsed)
	}
	view, err := OpenIndexView(encoded, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := view.Candidates([][]LabelPredicate{{{Name: "job", Value: "x"}}}); err != nil || len(got) != 0 {
		t.Fatalf("candidates of an empty directory: %v %v", got, err)
	}
}

// selectionProbes are predicate groups that reach every lookup of a view.
func selectionProbes() [][][]LabelPredicate {
	present := func(v string) bool { return v != "" }
	return [][][]LabelPredicate{
		nil,
		{{{Name: "__name__", Value: "up"}, {Name: "job", Match: present}}},
		{{{Name: "__name__", Match: present}}},
		{{{Name: "job", Value: "api"}}, {{Name: "code", Match: matchRegexp("5..")}}},
		{{{Name: "instance", Match: present}, {Name: "job", Match: present}}},
	}
}

// requireViewAgrees asserts that the selective reader of data returns the
// directory and exactly the selection of the completely decoded index.
func requireViewAgrees(t *testing.T, data []byte, parsed *Index) {
	t.Helper()
	view, err := OpenIndexView(data, Limits{})
	if err != nil {
		t.Fatalf("accepted index cannot be opened: %v", err)
	}
	for i, want := range parsed.Series {
		got, err := view.Series(i)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("series %d differs: %v\n%+v\n%+v", i, err, got, want)
		}
	}
	for _, groups := range selectionProbes() {
		got, err := view.Candidates(groups)
		want := exactSeries(parsed, groups)
		if err != nil || !reflect.DeepEqual(got, want) && (len(got) != 0 || len(want) != 0) {
			t.Fatalf("candidates %v, want %v (%v)", got, want, err)
		}
	}
}

// exerciseView runs every lookup of a view that may hold arbitrary section
// bytes. Errors are expected; the lookups must not panic.
func exerciseView(view *IndexView) {
	for _, groups := range selectionProbes() {
		_, _ = view.Candidates(groups)
	}
	for s := 0; s < view.SeriesCount(); s++ {
		_, _ = view.Series(s)
	}
}

// A changed byte of a binary index is rejected by the complete decoder. With
// recomputed checksums the bytes can be the encoding of another index: the
// complete decoder then accepts them only if the selective reader returns
// exactly that index. The selective reader never panics.
func TestBinaryIndexRejectsEveryChangedByte(t *testing.T) {
	idx, _ := binaryFixture(t)
	encoded, err := MarshalBinaryIndex(idx, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	requireViewAgrees(t, encoded, idx)
	headerLen := int(binary.LittleEndian.Uint32(encoded[8:]))
	accepted := 0
	for i := range encoded {
		for _, flip := range []byte{0x01, 0x41, 0x80, 0xff} {
			changed := append([]byte(nil), encoded...)
			changed[i] ^= flip
			if _, err := ParseIndex(changed, Limits{}); err == nil {
				t.Fatalf("changed byte %d was accepted", i)
			}
			if view, err := OpenIndexView(changed, Limits{}); err == nil {
				if i < headerLen {
					t.Fatalf("changed header byte %d was opened", i)
				}
				exerciseView(view)
			}
			if i < headerLen {
				continue
			}
			resealBinaryIndex(changed)
			if view, err := OpenIndexView(changed, Limits{}); err == nil {
				exerciseView(view)
			}
			if parsed, err := ParseIndex(changed, Limits{}); err == nil {
				accepted++
				requireViewAgrees(t, changed, parsed)
			}
		}
	}
	if accepted == 0 {
		t.Fatal("no resealed change produced another valid index")
	}
	for _, n := range []int{0, 7, 8, 11, 12, headerLen - 1, headerLen, len(encoded) - 1} {
		if _, err := ParseIndex(encoded[:n], Limits{}); err == nil {
			t.Fatalf("index truncated to %d bytes was accepted", n)
		}
		if _, err := OpenIndexView(encoded[:n], Limits{}); err == nil {
			t.Fatalf("index truncated to %d bytes was opened", n)
		}
	}
	if _, err := ParseIndex(append(append([]byte(nil), encoded...), 0), Limits{}); err == nil {
		t.Fatal("index with a trailing byte was accepted")
	}
}

func TestBinaryIndexLimitsAndFallback(t *testing.T) {
	idx, _ := binaryFixture(t)
	encoded, err := MarshalBinaryIndex(idx, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenIndexView(encoded, Limits{MaxSeries: len(idx.Series) - 1}); err == nil || !strings.Contains(err.Error(), "series limit") {
		t.Fatalf("series limit not applied: %v", err)
	}
	if _, err := OpenIndexView(encoded, Limits{MaxIndexBytes: int64(len(encoded)) - 1}); err == nil {
		t.Fatal("index byte limit not applied")
	}
	jsonIndex, err := MarshalIndex(idx, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	data, encoding, err := EncodeIndex(idx, Limits{}, IndexEncodingBinary)
	if err != nil || encoding != IndexEncodingBinary || !bytes.Equal(data, encoded) {
		t.Fatalf("binary encoding not used: %v %v", encoding, err)
	}
	data, encoding, err = EncodeIndex(idx, Limits{}, IndexEncodingJSON)
	if err != nil || encoding != IndexEncodingJSON || !bytes.Equal(data, jsonIndex) {
		t.Fatalf("JSON encoding not used: %v %v", encoding, err)
	}
	// An index that fits the byte limit only as JSON keeps the JSON encoding.
	one, _, err := Build(bytes.NewReader(nativeExport(0, 100, floatRecord("x", []int64{1}, 1))), Tenant{}, 0, 100, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	small, err := MarshalIndex(one, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	tight := Limits{MaxIndexBytes: int64(len(small))}
	if _, err := MarshalBinaryIndex(one, tight); !errors.Is(err, ErrBinaryIndexUnsupported) {
		t.Fatalf("oversized binary encoding: %v", err)
	}
	data, encoding, err = EncodeIndex(one, tight, IndexEncodingBinary)
	if err != nil || encoding != IndexEncodingJSON || !bytes.Equal(data, small) {
		t.Fatalf("fallback to JSON failed: %v %v", encoding, err)
	}
	if _, _, err := EncodeIndex(idx, Limits{}, IndexEncoding(9)); err == nil {
		t.Fatal("unknown encoding accepted")
	}
	invalid := *idx
	invalid.End = invalid.Start
	if _, _, err := EncodeIndex(&invalid, Limits{}, IndexEncodingBinary); err == nil || errors.Is(err, ErrBinaryIndexUnsupported) {
		t.Fatalf("invalid index must not fall back: %v", err)
	}
}

// A series entry cannot make the decoder allocate for more tags than the
// entry and the name limit can hold.
func TestBinaryIndexBoundsTagAllocation(t *testing.T) {
	limits, err := Limits{}.normalized()
	if err != nil {
		t.Fatal(err)
	}
	const padding = 8 << 20
	entry := binary.AppendUvarint([]byte{0}, padding) // group symbol 0, then the tag count
	entry = append(entry, make([]byte, padding)...)
	offsets := binary.LittleEndian.AppendUint32(make([]byte, 4), uint32(len(entry)))
	view := &IndexView{
		limits: limits, series: 1, symbols: 1,
		symOffsets: []byte{0, 0, 0, 0, 1, 0, 0, 0}, symData: []byte("m"),
		serOffsets: offsets, serData: entry,
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, err := view.Series(0); err == nil {
		t.Fatal("series with an impossible tag count decoded")
	}
	runtime.ReadMemStats(&after)
	if grown := after.TotalAlloc - before.TotalAlloc; grown > 1<<20 {
		t.Fatalf("decoder allocated %d bytes for a refused entry", grown)
	}
}

// The complete decoder compares the postings with the series without the
// encoder, and the encoder decodes its own output before it returns it.
func TestBinaryIndexVerifiesPostings(t *testing.T) {
	idx, _ := binaryFixture(t)
	data, err := MarshalBinaryIndex(idx, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	limits, _ := Limits{}.normalized()
	view, err := openIndexView(data, limits, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := view.verifyPostings(idx); err != nil {
		t.Fatalf("postings of the encoder refused: %v", err)
	}
	// Every change of a byte of the postings section is a different set of
	// label pairs or not an encoding at all.
	start := len(data) - len(view.postTable) - len(view.postData)
	for at := start; at < len(data); at++ {
		for _, flip := range []byte{0x01, 0x80, 0xff} {
			changed := append([]byte(nil), data...)
			changed[at] ^= flip
			broken, err := openIndexView(changed, limits, false)
			if err != nil {
				continue
			}
			if err := broken.verifyPostings(idx); err == nil {
				t.Fatalf("byte %d changed by %#x: postings accepted", at, flip)
			}
		}
	}
	// A series that the postings do not list at all.
	other := *idx
	other.Series = append([]Series(nil), idx.Series...)
	other.Series[0].Labels = map[string]string{"__name__": "up", "job": "api", "instance": "a:1", "extra": "x"}
	if err := view.verifyPostings(&other); err == nil {
		t.Fatal("a label pair without a posting was accepted")
	}
	if sameIndex(idx, &other) {
		t.Fatal("different indexes compare equal")
	}
}
