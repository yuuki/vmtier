package pack

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// Joiner makes one pack of several packs of the same tenant and window that
// have no series in common. It keeps every block as it is. The zero value is
// ready to use.
type Joiner struct {
	idx  *Index
	data []byte
	joinSize
	// closed is set if nothing can follow the pack.
	closed bool
}

// joinSize is what the packs use of the limits besides their series and data.
type joinSize struct {
	blocks int
	// indexBytes bounds the size of the encoded index, and indexMemory is its
	// memory budget as ValidateIndex counts it.
	indexBytes, indexMemory int64
}

// joinedOffsetBytes is the most that the offset of a block can grow by in the
// index when it moves to another place of a pack.
const joinedOffsetBytes = 19

// Empty reports whether the joiner has no pack.
func (j *Joiner) Empty() bool { return j.idx == nil }

// Add adds a pack to those before it, and takes over its index and data. It
// returns false, and changes nothing, if the result could exceed a limit, or if a
// block of either has rows outside the window. The first pack is always added.
func (j *Joiner) Add(idx *Index, data []byte, limits Limits) (bool, error) {
	l, err := limits.normalized()
	if err != nil {
		return false, err
	}
	encoded, err := MarshalIndex(idx, l)
	if err != nil {
		return false, err
	}
	if int64(len(data)) != idx.Size || len(idx.Series) == 0 {
		return false, errors.New("the pack to join is not complete")
	}
	size := joinSize{indexBytes: int64(len(encoded))}
	inside := size.measure(idx)
	if j.Empty() {
		*j = Joiner{idx: idx, data: data, joinSize: size, closed: !inside}
		return true, nil
	}
	if idx.Tenant != j.idx.Tenant || idx.Start != j.idx.Start || idx.End != j.idx.End {
		return false, errors.New("the packs to join have different windows")
	}
	size.blocks += j.blocks
	size.indexBytes += j.indexBytes
	size.indexMemory += j.indexMemory
	if j.closed || !inside || !size.fits(l) || len(j.idx.Series)+len(idx.Series) > l.MaxSeries || idx.Size > l.MaxPackBytes-j.idx.Size {
		return false, nil
	}
	j.append(idx, data)
	j.joinSize = size
	return true, nil
}

// measure adds the series and blocks of a pack. It reports whether all rows are
// inside the window.
func (z *joinSize) measure(idx *Index) (inside bool) {
	inside = true
	for _, s := range idx.Series {
		labels, _ := json.Marshal(s.Labels)
		z.indexMemory += int64(len(labels)+len(s.NativeName)*2) + int64(len(s.Blocks))*256
		z.blocks += len(s.Blocks)
		z.indexBytes += int64(len(s.Blocks)) * joinedOffsetBytes
		for _, b := range s.Blocks {
			inside = inside && b.MinTimestamp >= idx.Start && b.MaxTimestamp < idx.End
		}
	}
	return inside
}

func (z *joinSize) fits(l Limits) bool {
	return z.blocks <= l.MaxBlocks && z.indexBytes <= l.MaxIndexBytes && z.indexMemory <= l.MaxIndexBytes
}

// append puts the blocks of a pack after the others.
func (j *Joiner) append(idx *Index, data []byte) {
	series := slices.Clone(j.idx.Series)
	for _, s := range idx.Series {
		s.Blocks = slices.Clone(s.Blocks)
		for i := range s.Blocks {
			s.Blocks[i].Offset += j.idx.Size
		}
		series = append(series, s)
	}
	joined := *j.idx
	joined.Series, joined.Size = series, j.idx.Size+idx.Size
	j.idx, j.data = &joined, append(j.data, data...)
}

// MemoryBytes estimates what the joiner retains.
func (j *Joiner) MemoryBytes() int64 {
	if j.Empty() {
		return 0
	}
	return int64(cap(j.data)) + IndexMemoryEstimate(j.idx)
}

// Finish returns the pack and empties the joiner. It checks the index and
// every block of the result.
func (j *Joiner) Finish(limits Limits) (*Index, []byte, error) {
	idx, data := j.idx, j.data
	*j = Joiner{}
	if idx == nil {
		return nil, nil, errors.New("no packs to join")
	}
	idx.SHA256 = Sum(data)
	if _, err := MarshalIndex(idx, limits); err != nil {
		return nil, nil, fmt.Errorf("joined pack: %w", err)
	}
	for _, s := range idx.Series {
		for _, b := range s.Blocks {
			if Sum(data[b.Offset:b.Offset+b.Length]) != b.SHA256 {
				return nil, nil, errors.New("joined pack: a block has another checksum")
			}
		}
	}
	return idx, data, nil
}
