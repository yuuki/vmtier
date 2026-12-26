package catalog

import (
	"database/sql/driver"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

// MaxRecordedName bounds the metric names of a recorded range, in bytes.
const MaxRecordedName = 256

// NameRange is the smallest and the largest metric name of the series of a
// pack, in byte order (ADR 0039, item 6). A series without a metric name has the
// empty one. If the range is not recorded, the pack can have any name: this holds
// for the packs of earlier schemas and those with a name above MaxRecordedName.
type NameRange struct {
	Recorded bool   `json:"recorded"`
	Min      string `json:"min"`
	Max      string `json:"max"`
}

// NamesOf returns the range of the metric names of the series of a pack.
func NamesOf(series []pack.Series) NameRange {
	var r NameRange
	for _, s := range series {
		name := s.Labels[seriesgroup.NameLabel]
		if len(name) > MaxRecordedName {
			return NameRange{}
		}
		if !r.Recorded {
			r = NameRange{Recorded: true, Min: name, Max: name}
		}
		r.Min, r.Max = min(r.Min, name), max(r.Max, name)
	}
	return r
}

// Agree reports whether the range is that of the series or is not recorded.
func (r NameRange) Agree(series []pack.Series) bool {
	return !r.Recorded || r == NamesOf(series)
}

func (r NameRange) valid() bool {
	if !r.Recorded {
		return r == NameRange{}
	}
	// The digest covers the names as JSON, which has only valid UTF-8.
	return r.Min <= r.Max && len(r.Min) <= MaxRecordedName && len(r.Max) <= MaxRecordedName && utf8.ValidString(r.Min) && utf8.ValidString(r.Max)
}

// mayHold reports whether the pack can have a series with one of the names, which
// are sorted.
func (r NameRange) mayHold(names []string) bool {
	if !r.Recorded {
		return true
	}
	i, _ := slices.BinarySearch(names, r.Min)
	return i < len(names) && names[i] <= r.Max
}

// queryNames returns the sorted metric names of the series that a query can match,
// and whether they are known: every alternative must list them.
func queryNames(query []seriesgroup.Values) (names []string, known bool) {
	for _, alternative := range query {
		values, ok := alternative[seriesgroup.NameLabel]
		if !ok {
			return nil, false
		}
		names = append(names, values...)
	}
	slices.Sort(names)
	return slices.Compact(names), len(query) > 0
}

// packColumns are the columns of a pack reference, in the order of the values of
// PackRef.columns and PackRef.targets.
const packColumns = `data_key,index_key,data_sha256,index_sha256,data_bytes,index_bytes,min_name,max_name`

func (p PackRef) columns() []any {
	return []any{p.DataKey, p.IndexKey, p.DataSHA256, p.IndexSHA256, p.DataBytes, p.IndexBytes, nameColumn{&p.Names, &p.Names.Min}, nameColumn{&p.Names, &p.Names.Max}}
}

func (p *PackRef) targets() []any {
	return []any{&p.DataKey, &p.IndexKey, &p.DataSHA256, &p.IndexSHA256, &p.DataBytes, &p.IndexBytes, nameColumn{&p.Names, &p.Names.Min}, nameColumn{&p.Names, &p.Names.Max}}
}

// nameColumn stores one end of a range as bytes, because a PostgreSQL TEXT
// refuses some names. NULL means that the range is not recorded; a row with one
// NULL gives an invalid range or one that disagrees with the digest.
type nameColumn struct {
	names *NameRange
	name  *string
}

// Value implements driver.Valuer.
func (c nameColumn) Value() (driver.Value, error) {
	if !c.names.Recorded {
		return nil, nil
	}
	return []byte(*c.name), nil
}

// Scan implements sql.Scanner.
func (c nameColumn) Scan(value any) error {
	switch value := value.(type) {
	case nil:
	case []byte:
		c.names.Recorded, *c.name = true, string(value)
	default:
		return fmt.Errorf("stored metric name has type %T", value)
	}
	return nil
}
