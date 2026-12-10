package pack

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"unicode/utf8"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
)

// The binary index encoding (ADR 0022) stores the same directory as the JSON
// index of pack format v1, with a symbol table, label postings and
// fixed-size block records:
//
//	[0:8]     magic "VMTIDX\x00\x01"; the last byte is the encoding version
//	[8:12]    header length H
//	[12:H-32] header fields and four section entries (offset, length, SHA-256)
//	[H-32:H]  SHA-256 of [0:H-32]
//	[H:]      sections symbols, series, blocks, postings, contiguous to the end
//
// All integers are little-endian. An index has exactly one binary encoding:
// ParseIndex accepts only bytes that MarshalBinaryIndex produces.
const (
	binaryIndexMagic    = "VMTIDX\x00\x01"
	binaryIndexPrefix   = 12
	maxBinaryHeader     = 4096
	binarySections      = 4
	binarySectionEntry  = 48
	binaryBlockRecord   = 64
	binaryPostingRecord = 12
	metricNameLabel     = "__name__"
)

const (
	sectionSymbols = iota
	sectionSeries
	sectionBlocks
	sectionPostings
)

// IndexEncoding selects the stored encoding of a pack index. Both encodings
// describe pack format v1; a reader recognizes the encoding from the bytes.
type IndexEncoding int

const (
	// IndexEncodingJSON is the original encoding.
	IndexEncodingJSON IndexEncoding = iota
	// IndexEncodingBinary is the selective encoding with label postings.
	IndexEncodingBinary
)

// ErrBinaryIndexUnsupported reports an index that is valid but that the
// binary encoding cannot store: a native metric name that is not in the
// pinned canonical form, or an encoded size above the index byte limit.
var ErrBinaryIndexUnsupported = errors.New("pack index cannot use the binary encoding")

// IsBinaryIndex reports whether data starts as a binary index. A JSON index
// starts with an opening brace and never matches.
func IsBinaryIndex(data []byte) bool {
	return len(data) >= len(binaryIndexMagic) && string(data[:len(binaryIndexMagic)]) == binaryIndexMagic
}

// EncodeIndex encodes idx with the requested encoding. An index that the
// binary encoding cannot store is encoded as JSON; the returned encoding is
// the one of the returned bytes.
func EncodeIndex(idx *Index, limits Limits, encoding IndexEncoding) ([]byte, IndexEncoding, error) {
	if encoding == IndexEncodingBinary {
		data, err := MarshalBinaryIndex(idx, limits)
		if err == nil {
			return data, IndexEncodingBinary, nil
		}
		if !errors.Is(err, ErrBinaryIndexUnsupported) {
			return nil, 0, err
		}
	} else if encoding != IndexEncodingJSON {
		return nil, 0, errors.New("unknown pack index encoding")
	}
	data, err := MarshalIndex(idx, limits)
	return data, IndexEncodingJSON, err
}

// MarshalBinaryIndex validates idx and returns its binary encoding.
func MarshalBinaryIndex(idx *Index, limits Limits) ([]byte, error) {
	l, err := limits.normalized()
	if err != nil {
		return nil, err
	}
	if err := ValidateIndex(idx, l); err != nil {
		return nil, err
	}
	data, err := encodeBinaryIndex(idx, l)
	if err != nil {
		return nil, err
	}
	// A search trusts the postings of a published index. Decode the bytes
	// again, as a reader of the catalog would, before anything stores them.
	decoded, err := parseBinaryIndex(data, l)
	if err != nil {
		return nil, fmt.Errorf("binary index self-check: %w", err)
	}
	if !sameIndex(decoded, idx) {
		return nil, errors.New("binary index self-check: decoded index differs")
	}
	return data, nil
}

type binaryTag struct{ key, value string }

type binarySeries struct {
	group string
	tags  []binaryTag
}

// binaryNames decodes the native name of every series and requires that the
// pinned encoder reproduces its bytes from the decoded labels.
func binaryNames(idx *Index) ([]binarySeries, error) {
	out := make([]binarySeries, len(idx.Series))
	var mn storage.MetricName
	var scratch []byte
	for i, s := range idx.Series {
		if err := mn.UnmarshalNoAccountIDProjectID(s.NativeName); err != nil {
			return nil, fmt.Errorf("native series name: %w", err)
		}
		scratch = mn.MarshalNoAccountIDProjectID(scratch[:0])
		if !bytes.Equal(scratch, s.NativeName) {
			return nil, fmt.Errorf("%w: native metric name is not canonical", ErrBinaryIndexUnsupported)
		}
		out[i].group = string(mn.MetricGroup)
		out[i].tags = make([]binaryTag, len(mn.Tags))
		for j, tag := range mn.Tags {
			out[i].tags[j] = binaryTag{string(tag.Key), string(tag.Value)}
		}
	}
	return out, nil
}

type postingKey struct{ name, value uint32 }

// binarySymbols returns the symbols of the names and the number of each.
func binarySymbols(names []binarySeries) ([]string, map[string]uint32) {
	// Symbols are the distinct label names and values in ascending byte
	// order, so that a symbol number orders like its string.
	set := map[string]struct{}{}
	if len(names) > 0 {
		set[metricNameLabel] = struct{}{}
	}
	for _, s := range names {
		set[s.group] = struct{}{}
		for _, tag := range s.tags {
			set[tag.key] = struct{}{}
			set[tag.value] = struct{}{}
		}
	}
	symbols := make([]string, 0, len(set))
	for s := range set {
		symbols = append(symbols, s)
	}
	sort.Strings(symbols)
	ids := make(map[string]uint32, len(symbols))
	for i, s := range symbols {
		ids[s] = uint32(i)
	}
	return symbols, ids
}

func encodeSymbolSection(symbols []string) []byte {
	symOffsets := make([]byte, 0, (len(symbols)+1)*4)
	var symData []byte
	symOffsets = binary.LittleEndian.AppendUint32(symOffsets, 0)
	for _, s := range symbols {
		symData = append(symData, s...)
		symOffsets = binary.LittleEndian.AppendUint32(symOffsets, uint32(len(symData)))
	}
	return append(symOffsets, symData...)
}

// encodeSeriesSections returns the series section, the block section, the
// posting list of every label pair and the number of blocks.
func encodeSeriesSections(idx *Index, names []binarySeries, ids map[string]uint32) (series, blocks []byte, postings map[postingKey][]uint32, blockCount int, err error) {
	postings = map[postingKey][]uint32{}
	serOffsets := make([]byte, 0, (len(names)+1)*4)
	var serData []byte
	serOffsets = binary.LittleEndian.AppendUint32(serOffsets, 0)
	for i, s := range names {
		nameID := ids[metricNameLabel]
		postings[postingKey{nameID, ids[s.group]}] = append(postings[postingKey{nameID, ids[s.group]}], uint32(i))
		serData = binary.AppendUvarint(serData, uint64(ids[s.group]))
		serData = binary.AppendUvarint(serData, uint64(len(s.tags)))
		for _, tag := range s.tags {
			k := postingKey{ids[tag.key], ids[tag.value]}
			postings[k] = append(postings[k], uint32(i))
			serData = binary.AppendUvarint(serData, uint64(k.name))
			serData = binary.AppendUvarint(serData, uint64(k.value))
		}
		refs := idx.Series[i].Blocks
		serData = binary.AppendUvarint(serData, uint64(blockCount))
		serData = binary.AppendUvarint(serData, uint64(len(refs)))
		blockCount += len(refs)
		serOffsets = binary.LittleEndian.AppendUint32(serOffsets, uint32(len(serData)))
		for _, b := range refs {
			blocks = binary.LittleEndian.AppendUint64(blocks, uint64(b.Offset))
			blocks = binary.LittleEndian.AppendUint32(blocks, uint32(b.Length))
			blocks = binary.LittleEndian.AppendUint32(blocks, uint32(b.Rows))
			blocks = binary.LittleEndian.AppendUint64(blocks, uint64(b.MinTimestamp))
			blocks = binary.LittleEndian.AppendUint64(blocks, uint64(b.MaxTimestamp))
			sum, err := hex.DecodeString(b.SHA256)
			if err != nil || len(sum) != sha256.Size {
				return nil, nil, nil, 0, errors.New("invalid block checksum")
			}
			blocks = append(blocks, sum...)
		}
	}
	return append(serOffsets, serData...), blocks, postings, blockCount, nil
}

// encodePostingSection returns the postings section and its number of lists.
func encodePostingSection(postings map[postingKey][]uint32) ([]byte, int) {
	keys := make([]postingKey, 0, len(postings))
	for k := range postings {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].name != keys[j].name {
			return keys[i].name < keys[j].name
		}
		return keys[i].value < keys[j].value
	})
	postTable := make([]byte, 0, len(keys)*binaryPostingRecord)
	var postData []byte
	for _, k := range keys {
		list := postings[k]
		postData = binary.AppendUvarint(postData, uint64(len(list)))
		previous := uint32(0)
		for j, id := range list {
			if j == 0 {
				postData = binary.AppendUvarint(postData, uint64(id))
			} else {
				postData = binary.AppendUvarint(postData, uint64(id-previous))
			}
			previous = id
		}
		postTable = binary.LittleEndian.AppendUint32(postTable, k.name)
		postTable = binary.LittleEndian.AppendUint32(postTable, k.value)
		postTable = binary.LittleEndian.AppendUint32(postTable, uint32(len(postData)))
	}
	return append(postTable, postData...), len(keys)
}

func encodeBinaryIndex(idx *Index, l Limits) ([]byte, error) {
	names, err := binaryNames(idx)
	if err != nil {
		return nil, err
	}
	symbols, ids := binarySymbols(names)
	var sections [binarySections][]byte
	sections[sectionSymbols] = encodeSymbolSection(symbols)
	var postings map[postingKey][]uint32
	var blockCount int
	sections[sectionSeries], sections[sectionBlocks], postings, blockCount, err = encodeSeriesSections(idx, names, ids)
	if err != nil {
		return nil, err
	}
	var lists int
	sections[sectionPostings], lists = encodePostingSection(postings)
	return sealBinaryIndex(idx, [4]int{len(names), blockCount, len(symbols), lists}, sections, l)
}

// sealBinaryIndex writes the header, with the checksum of every section and
// of the header itself, in front of the sections.
func sealBinaryIndex(idx *Index, counts [4]int, sections [binarySections][]byte, l Limits) ([]byte, error) {
	dataSum, err := hex.DecodeString(idx.SHA256)
	if err != nil || len(dataSum) != sha256.Size {
		return nil, errors.New("invalid pack checksum")
	}
	head := make([]byte, 0, 512)
	head = append(head, binaryIndexMagic...)
	head = binary.LittleEndian.AppendUint32(head, 0) // header length, set below
	head = binary.LittleEndian.AppendUint32(head, uint32(idx.Version))
	for _, s := range []string{idx.VMVersion, idx.VMRevision} {
		head = binary.LittleEndian.AppendUint16(head, uint16(len(s)))
		head = append(head, s...)
	}
	head = binary.LittleEndian.AppendUint32(head, idx.Tenant.AccountID)
	head = binary.LittleEndian.AppendUint32(head, idx.Tenant.ProjectID)
	head = binary.LittleEndian.AppendUint64(head, uint64(idx.Start))
	head = binary.LittleEndian.AppendUint64(head, uint64(idx.End))
	head = binary.LittleEndian.AppendUint64(head, uint64(idx.Size))
	head = append(head, dataSum...)
	for _, n := range counts {
		head = binary.LittleEndian.AppendUint32(head, uint32(n))
	}
	headerLen := len(head) + binarySections*binarySectionEntry + sha256.Size
	total := int64(headerLen)
	for _, section := range sections {
		total += int64(len(section))
	}
	if total > l.MaxIndexBytes {
		return nil, fmt.Errorf("%w: encoded index exceeds byte limit", ErrBinaryIndexUnsupported)
	}
	binary.LittleEndian.PutUint32(head[len(binaryIndexMagic):], uint32(headerLen))
	offset := uint64(headerLen)
	for _, section := range sections {
		head = binary.LittleEndian.AppendUint64(head, offset)
		head = binary.LittleEndian.AppendUint64(head, uint64(len(section)))
		sum := sha256.Sum256(section)
		head = append(head, sum[:]...)
		offset += uint64(len(section))
	}
	headSum := sha256.Sum256(head)
	out := make([]byte, 0, total)
	out = append(out, head...)
	out = append(out, headSum[:]...)
	for _, section := range sections {
		out = append(out, section...)
	}
	return out, nil
}

// IndexView reads a binary index in place, without decoding every series.
// It holds the bytes that it was opened with; the caller must not change them.
type IndexView struct {
	head                                 Index
	limits                               Limits
	series, blockCount, symbols, entries int
	symOffsets, symData                  []byte
	serOffsets, serData                  []byte
	blocks                               []byte
	postTable, postData                  []byte
}

// OpenIndexView validates the header and the section layout of a binary
// index. It does not hash the sections: the caller must have verified the
// checksum of the whole object, as the Cold reader does against the catalog.
// Every later access is bounds-checked and returns an error for content that
// MarshalBinaryIndex cannot have produced.
func OpenIndexView(data []byte, limits Limits) (*IndexView, error) {
	l, err := limits.normalized()
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > l.MaxIndexBytes {
		return nil, errors.New("index exceeds byte limit")
	}
	return openIndexView(data, l, false)
}

type byteReader struct {
	b   []byte
	err bool
}

func (r *byteReader) take(n int) []byte {
	if r.err || n < 0 || n > len(r.b) {
		r.err = true
		return nil
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}

func (r *byteReader) u16() uint16 {
	if b := r.take(2); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}

func (r *byteReader) u32() uint32 {
	if b := r.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func (r *byteReader) u64() uint64 {
	if b := r.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

func (r *byteReader) uvarint() uint64 {
	if r.err {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	// Only the shortest encoding of a number is accepted.
	if n <= 0 || (n > 1 && r.b[n-1] == 0) {
		r.err = true
		return 0
	}
	r.b = r.b[n:]
	return v
}

// readBinaryHeader verifies the header checksum and returns the header
// fields, the four counts and the bytes of every section.
func readBinaryHeader(data []byte, verifySections bool) (head Index, counts [4]uint32, sections [binarySections][]byte, err error) {
	fail := func(msg string) (Index, [4]uint32, [binarySections][]byte, error) {
		return Index{}, counts, sections, errors.New(msg)
	}
	if !IsBinaryIndex(data) || len(data) < binaryIndexPrefix {
		return fail("not a binary pack index")
	}
	headerLen := int(binary.LittleEndian.Uint32(data[len(binaryIndexMagic):]))
	if headerLen < binaryIndexPrefix+sha256.Size || headerLen > maxBinaryHeader || headerLen > len(data) {
		return fail("invalid binary index header length")
	}
	body := data[:headerLen-sha256.Size]
	if sum := sha256.Sum256(body); !bytes.Equal(sum[:], data[headerLen-sha256.Size:headerLen]) {
		return fail("binary index header checksum mismatch")
	}
	r := &byteReader{b: body[binaryIndexPrefix:]}
	head.Version = int(r.u32())
	head.VMVersion = string(r.take(int(r.u16())))
	head.VMRevision = string(r.take(int(r.u16())))
	head.Tenant = Tenant{r.u32(), r.u32()}
	head.Start, head.End = int64(r.u64()), int64(r.u64())
	head.Size = int64(r.u64())
	head.SHA256 = hex.EncodeToString(r.take(sha256.Size))
	counts = [4]uint32{r.u32(), r.u32(), r.u32(), r.u32()}
	next := uint64(headerLen)
	for i := range sections {
		offset, length, sum := r.u64(), r.u64(), r.take(sha256.Size)
		if r.err || offset != next || length > uint64(len(data))-offset {
			return fail("invalid binary index section layout")
		}
		sections[i] = data[offset : offset+length]
		next = offset + length
		if verifySections {
			if got := sha256.Sum256(sections[i]); !bytes.Equal(got[:], sum) {
				return fail("binary index section checksum mismatch")
			}
		}
	}
	if r.err || len(r.b) != 0 || next != uint64(len(data)) {
		return fail("invalid binary index header or trailing data")
	}
	return head, counts, sections, nil
}

func openIndexView(data []byte, l Limits, verifySections bool) (*IndexView, error) {
	head, counts, sections, err := readBinaryHeader(data, verifySections)
	if err != nil {
		return nil, err
	}
	v := &IndexView{head: head, limits: l}
	if err := validateIndexHeader(&v.head, l); err != nil {
		return nil, err
	}
	if uint64(counts[0]) > uint64(l.MaxSeries) {
		return nil, errors.New("index exceeds series limit")
	}
	if int64(counts[1]) > int64(l.MaxBlocks) || uint64(counts[2]) > uint64(len(data)) || uint64(counts[3]) > uint64(len(data)) {
		return nil, errors.New("binary index counts exceed limits")
	}
	v.series, v.blockCount, v.symbols, v.entries = int(counts[0]), int(counts[1]), int(counts[2]), int(counts[3])
	var ok bool
	if v.symOffsets, v.symData, ok = splitOffsets(sections[sectionSymbols], v.symbols); !ok {
		return nil, errors.New("invalid binary index symbol section")
	}
	if v.serOffsets, v.serData, ok = splitOffsets(sections[sectionSeries], v.series); !ok {
		return nil, errors.New("invalid binary index series section")
	}
	v.blocks = sections[sectionBlocks]
	if len(v.blocks) != v.blockCount*binaryBlockRecord {
		return nil, errors.New("invalid binary index block section")
	}
	table := v.entries * binaryPostingRecord
	if table > len(sections[sectionPostings]) {
		return nil, errors.New("invalid binary index postings section")
	}
	v.postTable, v.postData = sections[sectionPostings][:table], sections[sectionPostings][table:]
	if end, err := v.postingEnd(v.entries - 1); err != nil || end != len(v.postData) {
		return nil, errors.New("invalid binary index postings section")
	}
	return v, nil
}

// splitOffsets splits a section into its table of count+1 end offsets and
// the bytes that the offsets address. The offsets must start at zero and end
// at the length of those bytes.
func splitOffsets(section []byte, count int) (offsets, data []byte, ok bool) {
	table := (count + 1) * 4
	if table > len(section) {
		return nil, nil, false
	}
	offsets, data = section[:table], section[table:]
	if binary.LittleEndian.Uint32(offsets) != 0 || uint64(binary.LittleEndian.Uint32(offsets[count*4:])) != uint64(len(data)) {
		return nil, nil, false
	}
	return offsets, data, true
}

// entry returns the bytes of entry i of a section that splitOffsets split.
func entry(offsets, data []byte, i int) ([]byte, error) {
	start, end := binary.LittleEndian.Uint32(offsets[i*4:]), binary.LittleEndian.Uint32(offsets[i*4+4:])
	if start > end || uint64(end) > uint64(len(data)) {
		return nil, errors.New("binary index offsets are not ascending")
	}
	return data[start:end], nil
}

// Header returns the directory header: every field of the index except the
// series.
func (v *IndexView) Header() Index { return v.head }

// SeriesCount returns the number of series in the index.
func (v *IndexView) SeriesCount() int { return v.series }

func (v *IndexView) symbol(i uint64) ([]byte, error) {
	if i >= uint64(v.symbols) {
		return nil, errors.New("binary index symbol out of range")
	}
	return entry(v.symOffsets, v.symData, int(i))
}

// findSymbol returns the number of the symbol s, or false if the index does
// not contain it.
func (v *IndexView) findSymbol(s string) (uint32, bool, error) {
	var failure error
	i := sort.Search(v.symbols, func(i int) bool {
		b, err := v.symbol(uint64(i))
		if err != nil {
			failure = err
			return true
		}
		return string(b) >= s
	})
	if failure != nil || i == v.symbols {
		return 0, false, failure
	}
	b, err := v.symbol(uint64(i))
	return uint32(i), err == nil && string(b) == s, err
}

func (v *IndexView) postingKey(i int) (name, value uint32) {
	record := v.postTable[i*binaryPostingRecord:]
	return binary.LittleEndian.Uint32(record), binary.LittleEndian.Uint32(record[4:])
}

// postingEnd returns the end offset of posting list i; list -1 ends at zero.
func (v *IndexView) postingEnd(i int) (int, error) {
	if i < 0 {
		return 0, nil
	}
	end := binary.LittleEndian.Uint32(v.postTable[i*binaryPostingRecord+8:])
	if uint64(end) > uint64(len(v.postData)) {
		return 0, errors.New("binary index posting offset out of range")
	}
	return int(end), nil
}

// addPosting sets in bits the series of posting list i.
func (v *IndexView) addPosting(bits []uint64, i int) error {
	return v.eachPosting(i, func(id uint64) error {
		bits[id/64] |= 1 << (id % 64)
		return nil
	})
}

// eachPosting calls visit with every series of posting list i, in ascending
// order.
func (v *IndexView) eachPosting(i int, visit func(id uint64) error) error {
	start, err := v.postingEnd(i - 1)
	if err != nil {
		return err
	}
	end, err := v.postingEnd(i)
	if err != nil || start > end {
		return errors.New("binary index posting offsets are not ascending")
	}
	r := &byteReader{b: v.postData[start:end]}
	count := r.uvarint()
	if count < 1 || count > uint64(v.series) {
		return errors.New("invalid binary index posting list")
	}
	var id uint64
	for j := uint64(0); j < count; j++ {
		delta := r.uvarint()
		if j > 0 && delta == 0 {
			return errors.New("binary index posting list is not ascending")
		}
		id += delta
		if r.err || id >= uint64(v.series) {
			return errors.New("invalid binary index posting list")
		}
		if err := visit(id); err != nil {
			return err
		}
	}
	if len(r.b) != 0 {
		return errors.New("trailing bytes in binary index posting list")
	}
	return nil
}

// LabelPredicate is a condition that only a series with a matching value of
// the label Name can satisfy. A nil Match selects the value Value exactly.
// The predicate must reject the empty value: a filter that a series without
// the label can satisfy cannot narrow a search.
type LabelPredicate struct {
	Name  string
	Value string
	Match func(value string) bool
}

// Candidates returns, in ascending order, the series that can satisfy every
// predicate of at least one group. The result is a superset of the matching
// series: the caller applies its exact matcher to each candidate. No groups,
// or a group without predicates, select every series.
func (v *IndexView) Candidates(groups [][]LabelPredicate) ([]int, error) {
	all := len(groups) == 0
	for _, group := range groups {
		all = all || len(group) == 0
	}
	if all {
		out := make([]int, v.series)
		for i := range out {
			out[i] = i
		}
		return out, nil
	}
	words := (v.series + 63) / 64
	union, group, one := make([]uint64, words), make([]uint64, words), make([]uint64, words)
	for _, predicates := range groups {
		for i, predicate := range predicates {
			clear(one)
			if err := v.addPredicate(one, predicate); err != nil {
				return nil, err
			}
			if i == 0 {
				copy(group, one)
				continue
			}
			for w := range group {
				group[w] &= one[w]
			}
		}
		for w := range union {
			union[w] |= group[w]
		}
	}
	var out []int
	for i := 0; i < v.series; i++ {
		if union[i/64]&(1<<(i%64)) != 0 {
			out = append(out, i)
		}
	}
	return out, nil
}

// addPredicate sets in bits every series with a value of the label that the
// predicate selects.
func (v *IndexView) addPredicate(bits []uint64, p LabelPredicate) error {
	name, found, err := v.findSymbol(p.Name)
	if err != nil || !found {
		return err
	}
	first := sort.Search(v.entries, func(i int) bool {
		n, _ := v.postingKey(i)
		return n >= name
	})
	if p.Match == nil {
		value, found, err := v.findSymbol(p.Value)
		if err != nil || !found {
			return err
		}
		i := first + sort.Search(v.entries-first, func(i int) bool {
			n, val := v.postingKey(first + i)
			return n > name || val >= value
		})
		if i < v.entries {
			if n, val := v.postingKey(i); n == name && val == value {
				return v.addPosting(bits, i)
			}
		}
		return nil
	}
	for i := first; i < v.entries; i++ {
		n, val := v.postingKey(i)
		if n != name {
			break
		}
		b, err := v.symbol(uint64(val))
		if err != nil {
			return err
		}
		if !p.Match(string(b)) {
			continue
		}
		if err := v.addPosting(bits, i); err != nil {
			return err
		}
	}
	return nil
}

// Series decodes and validates series i with its block directory.
func (v *IndexView) Series(i int) (Series, error) {
	s, err := v.decodeSeries(i)
	if err != nil {
		return Series{}, err
	}
	// The native name was built from the decoded tags, so it agrees with the
	// labels unless a key is empty or repeated. The remaining label rules of
	// validateSeries are checked here without encoding the labels as JSON.
	if int64(len(s.NativeName)) > v.limits.MaxMetricNameBytes {
		return Series{}, errors.New("native name exceeds name limit")
	}
	for k, value := range s.Labels {
		if k == "" {
			return Series{}, errors.New("empty label key")
		}
		if !utf8.ValidString(k) || !utf8.ValidString(value) {
			return Series{}, errors.New("series label is not valid UTF-8; pack indexes store labels as JSON")
		}
	}
	if len(s.Blocks) == 0 {
		return Series{}, errors.New("invalid block count")
	}
	for _, b := range s.Blocks {
		if !validBlockRef(b, &v.head, v.limits) {
			return Series{}, errors.New("invalid block directory entry")
		}
	}
	return s, nil
}

func (v *IndexView) decodeSeries(i int) (Series, error) {
	if i < 0 || i >= v.series {
		return Series{}, errors.New("series index out of range")
	}
	raw, err := entry(v.serOffsets, v.serData, i)
	if err != nil {
		return Series{}, err
	}
	r := &byteReader{b: raw}
	group, err := v.symbol(r.uvarint())
	if err != nil {
		return Series{}, err
	}
	tags := r.uvarint()
	// A tag takes at least two bytes here and two bytes of the native name,
	// so that this bound keeps the allocations below proportional to the
	// entry and to the name limit.
	if r.err || tags > uint64(len(r.b))/2 || int64(tags) > v.limits.MaxMetricNameBytes/2 {
		return Series{}, errors.New("invalid binary index series entry")
	}
	mn := storage.MetricName{MetricGroup: group, Tags: make([]storage.Tag, tags)}
	labels := make(map[string]string, tags+1)
	labels[metricNameLabel] = string(group)
	for j := range mn.Tags {
		key, err := v.symbol(r.uvarint())
		if err != nil {
			return Series{}, err
		}
		value, err := v.symbol(r.uvarint())
		if err != nil {
			return Series{}, err
		}
		mn.Tags[j] = storage.Tag{Key: key, Value: value}
		labels[string(key)] = string(value)
	}
	first, count := r.uvarint(), r.uvarint()
	if r.err || len(r.b) != 0 || first > uint64(v.blockCount) || count > uint64(v.blockCount)-first {
		return Series{}, errors.New("invalid binary index series entry")
	}
	if uint64(len(labels)) != tags+1 {
		return Series{}, errors.New("repeated label key in binary index series entry")
	}
	s := Series{Labels: labels, NativeName: mn.MarshalNoAccountIDProjectID(nil), Blocks: make([]BlockRef, count)}
	for j := range s.Blocks {
		record := v.blocks[(int(first)+j)*binaryBlockRecord:]
		s.Blocks[j] = BlockRef{
			Offset:       int64(binary.LittleEndian.Uint64(record)),
			Length:       int64(binary.LittleEndian.Uint32(record[8:])),
			Rows:         int(binary.LittleEndian.Uint32(record[12:])),
			MinTimestamp: int64(binary.LittleEndian.Uint64(record[16:])),
			MaxTimestamp: int64(binary.LittleEndian.Uint64(record[24:])),
			SHA256:       hex.EncodeToString(record[32:binaryBlockRecord]),
		}
	}
	return s, nil
}

// parseBinaryIndex decodes a complete binary index. It verifies the section
// checksums, applies every rule of the JSON index, and requires data to be
// the one encoding of the decoded index, which proves that the symbols and
// postings agree with the series.
func parseBinaryIndex(data []byte, l Limits) (*Index, error) {
	v, err := openIndexView(data, l, true)
	if err != nil {
		return nil, err
	}
	idx := v.head
	idx.Series = make([]Series, v.series)
	for i := range idx.Series {
		if idx.Series[i], err = v.decodeSeries(i); err != nil {
			return nil, err
		}
	}
	if err := ValidateIndex(&idx, l); err != nil {
		return nil, err
	}
	canonical, err := encodeBinaryIndex(&idx, l)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(canonical, data) {
		return nil, errors.New("binary index is not in canonical form")
	}
	if err := v.verifyPostings(&idx); err != nil {
		return nil, err
	}
	return &idx, nil
}

// verifyPostings requires that the posting lists hold exactly the label
// pairs of the series of idx. It does not use the encoder, so that it also
// finds a list that the encoder itself built wrong: such a list would make
// a search miss a series without any error.
func (v *IndexView) verifyPostings(idx *Index) error {
	wrong := errors.New("binary index postings do not match the series")
	pairs := 0
	for i := range idx.Series {
		pairs += len(idx.Series[i].Labels)
	}
	var lastName, lastValue uint32
	for i := 0; i < v.entries; i++ {
		nameID, valueID := v.postingKey(i)
		if i > 0 && (nameID < lastName || (nameID == lastName && valueID <= lastValue)) {
			return wrong
		}
		lastName, lastValue = nameID, valueID
		name, err := v.symbol(uint64(nameID))
		if err != nil {
			return err
		}
		value, err := v.symbol(uint64(valueID))
		if err != nil {
			return err
		}
		// The lists are ascending, so every visit is a distinct pair. With
		// every visit a pair of its series and as many visits as pairs, the
		// lists are exactly the pairs.
		err = v.eachPosting(i, func(id uint64) error {
			got, ok := idx.Series[id].Labels[string(name)]
			if !ok || got != string(value) {
				return wrong
			}
			pairs--
			return nil
		})
		if err != nil {
			return err
		}
	}
	if pairs != 0 {
		return wrong
	}
	return nil
}

// sameIndex reports whether two validated indexes describe the same pack
// with the same series and blocks.
func sameIndex(a, b *Index) bool {
	if a.Version != b.Version || a.VMVersion != b.VMVersion || a.VMRevision != b.VMRevision ||
		a.Tenant != b.Tenant || a.Start != b.Start || a.End != b.End || a.Size != b.Size ||
		a.SHA256 != b.SHA256 || len(a.Series) != len(b.Series) {
		return false
	}
	for i := range a.Series {
		x, y := &a.Series[i], &b.Series[i]
		if !bytes.Equal(x.NativeName, y.NativeName) || !maps.Equal(x.Labels, y.Labels) || !slices.Equal(x.Blocks, y.Blocks) {
			return false
		}
	}
	return true
}
