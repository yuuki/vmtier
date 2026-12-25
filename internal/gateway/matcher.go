// Package gateway adapts immutable Cold blocks to the pinned OSS vmselect RPC.
package gateway

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/regexutil"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

// Matcher is a compiled disjunction of conjunctions of label filters.
// The implementation uses the pinned VM regex implementation. Missing labels
// have empty values, including VM's special handling of a literal !~".*".
type Matcher struct{ groups [][]labelMatcher }
type labelMatcher struct {
	key, value  string
	negative    bool
	re          *regexutil.PromRegex
	missingOnly bool
}

// CompileMatcher compiles filters once per query, before scanning an index.
func CompileMatcher(filters [][]storage.TagFilter) (*Matcher, error) {
	m := &Matcher{}
	for _, group := range filters {
		var dst []labelMatcher
		for _, f := range group {
			key := string(f.Key)
			if key == "" {
				key = "__name__"
			}
			if key == "__graphite__" {
				return nil, fmt.Errorf("unsupported Graphite matcher")
			}
			lm := labelMatcher{key: key, value: string(f.Value), negative: f.IsNegative}
			if f.IsRegexp {
				// storage.TagFilters.Add rewrites this exact negative expression
				// into a negative .+ matcher, retaining absent labels.
				if lm.value == ".*" && lm.negative {
					lm.missingOnly = true
				} else {
					var err error
					lm.re, err = regexutil.NewPromRegex(lm.value)
					if err != nil {
						return nil, fmt.Errorf("invalid label regexp: %w", err)
					}
				}
			}
			dst = append(dst, lm)
		}
		m.groups = append(m.groups, dst)
	}
	return m, nil
}

func (f labelMatcher) match(value string) bool {
	if f.missingOnly {
		return value == ""
	}
	matched := value == f.value
	if f.re != nil {
		matched = f.re.MatchString(value)
	}
	if f.negative {
		return !matched
	}
	return matched
}

// MatchLabels applies a compiled query to the canonical label dictionary.
func (m *Matcher) MatchLabels(labels map[string]string) bool {
	return m.match(func(key string) string { return labels[key] })
}

// Match applies a compiled query to a decoded metric name. Tenant checking is
// deliberately separate: a label filter must never act as tenant authorization.
func (m *Matcher) Match(mn *storage.MetricName) bool {
	return m.match(func(key string) string {
		if key == "__name__" {
			return string(mn.MetricGroup)
		}
		return string(mn.GetTagValue(key))
	})
}

func (m *Matcher) match(value func(string) string) bool {
	if len(m.groups) == 0 {
		return true
	}
	for _, group := range m.groups {
		ok := true
		for _, f := range group {
			if !f.match(value(f.key)) {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// Prefilter is a filter of a query that only a series with a non-empty value
// of the label Key can satisfy. A nil Match selects the value Value exactly.
type Prefilter struct {
	Key, Value string
	Match      func(value string) bool
}

// Prefilters returns, for each group of the query, the filters that reject a
// missing label. An index can use them to narrow a search to the series that
// have a selected value of each such label; the caller must still apply the
// matcher to every series that remains. Filters that a missing or empty
// label satisfies (negative matchers, an empty value, a regexp that matches
// the empty string) are left out. A group without prefilters, and a query
// without groups, cannot be narrowed.
func (m *Matcher) Prefilters() [][]Prefilter {
	out := make([][]Prefilter, 0, len(m.groups))
	for _, group := range m.groups {
		filters := []Prefilter{}
		for _, f := range group {
			if f.match("") {
				continue
			}
			if f.re == nil && !f.negative && !f.missingOnly {
				filters = append(filters, Prefilter{Key: f.key, Value: f.value})
			} else {
				filters = append(filters, Prefilter{Key: f.key, Match: f.match})
			}
		}
		out = append(out, filters)
	}
	return out
}

// KnownValues returns, for each group of the query, the values that a label can
// have in a series that the group matches, for each label for which the filters
// list them: an exact value, or a regular expression of a few alternatives. A
// query without groups matches every series, so it has one group without labels.
func (m *Matcher) KnownValues() []seriesgroup.Values {
	if len(m.groups) == 0 {
		return []seriesgroup.Values{{}}
	}
	out := make([]seriesgroup.Values, len(m.groups))
	for i, group := range m.groups {
		out[i] = seriesgroup.Values{}
		for _, f := range group {
			if values, ok := f.values(); ok {
				out[i][f.key] = values
			}
		}
		for _, f := range group {
			if values, ok := out[i][f.key]; ok {
				out[i][f.key] = slices.DeleteFunc(values, func(v string) bool { return !f.match(v) })
			}
		}
	}
	return out
}

// values returns every value that the filter matches, if it lists them.
func (f labelMatcher) values() ([]string, bool) {
	switch {
	case f.missingOnly:
		return []string{""}, true
	case f.negative:
		return nil, false
	case f.re == nil:
		return []string{f.value}, true
	}
	// As in NewPromRegex, whose suffix has no outer anchors. GetOrValuesPromRegex
	// removes them from the text instead, and then lists wrong values for
	// expressions such as `^*` and `\Qa$`.
	prefix, suffix := regexutil.SimplifyPromRegex(f.value)
	values := regexutil.GetOrValuesRegex(suffix)
	for i := range values {
		values[i] = prefix + values[i]
	}
	// A regular expression reads an invalid byte as U+FFFD, so with that
	// character it can match other values than those listed.
	if len(values) == 0 || slices.ContainsFunc(values, func(v string) bool { return strings.ContainsRune(v, utf8.RuneError) }) {
		return nil, false
	}
	return values, true
}
