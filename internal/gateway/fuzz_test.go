package gateway

import (
	"regexp"
	"regexp/syntax"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

// fuzzFilter is one label filter of a fuzzed query.
type fuzzFilter struct {
	key, value         string
	negative, isRegexp bool
}

// expected evaluates f with plain Go semantics: an anchored regexp, missing
// labels as empty values, and VM's rewrite of a negative ".*" matcher into
// "label is absent or empty". ok is false where the reference does not apply.
func (f fuzzFilter) expected(labels map[string]string) (matched, ok bool) {
	key := f.key
	if key == "" {
		key = "__name__"
	}
	value := labels[key]
	switch {
	case f.isRegexp && f.negative && f.value == ".*":
		return value == "", true
	case f.isRegexp:
		// VM's literal fast paths treat '.' as any byte, as its Hot index
		// matcher does; plain Go regexps do not match newlines with '.'.
		// Go regexps also read invalid UTF-8 as U+FFFD, while VM compares
		// literal prefixes byte for byte; packs refuse such labels anyway.
		re, err := regexp.Compile("^(?:" + f.value + ")$")
		if err != nil || strings.Contains(value, "\n") || !utf8.ValidString(value) || hasInnerAssertion(f.value) {
			return false, false
		}
		matched = re.MatchString(value)
	default:
		matched = value == f.value
	}
	return matched != f.negative, true
}

// hasInnerAssertion reports whether expr has a zero-width assertion other than
// a leading '^' or a trailing '$'. VM splits a regexp into a literal prefix and
// a suffix and evaluates assertions against the suffix alone, in stock
// vmstorage (Hot) and in the pinned regexutil.PromRegex (Cold) alike. So `0^`
// matches "0" and `x\b` does not match "x" in both tiers, unlike a plain Go
// regexp; the reference cannot model these expressions.
func hasInnerAssertion(expr string) bool {
	inner := strings.TrimLeft(expr, "^")
	for strings.HasSuffix(inner, "$") && !strings.HasSuffix(inner, `\$`) {
		inner = strings.TrimSuffix(inner, "$")
	}
	re, err := syntax.Parse(inner, syntax.Perl)
	return err != nil || containsAssertion(re)
}

func containsAssertion(re *syntax.Regexp) bool {
	switch re.Op {
	case syntax.OpBeginLine, syntax.OpEndLine, syntax.OpBeginText, syntax.OpEndText,
		syntax.OpWordBoundary, syntax.OpNoWordBoundary:
		return true
	}
	for _, sub := range re.Sub {
		if containsAssertion(sub) {
			return true
		}
	}
	return false
}

// requirePrefiltersSound asserts what a binary pack index relies on to narrow
// a search without losing a series: no prefilter accepts an empty value, and
// a series that the matcher accepts has, in at least one group, a selected
// value of the label of every prefilter.
func requirePrefiltersSound(t *testing.T, m *Matcher, labels map[string]string, matched bool) {
	t.Helper()
	selected := len(m.groups) == 0
	for _, group := range m.Prefilters() {
		all := true
		for _, f := range group {
			if f.Match != nil && f.Match("") || f.Match == nil && f.Value == "" {
				t.Fatalf("prefilter on %q accepts an empty value", f.Key)
			}
			value, present := labels[f.Key]
			if f.Match != nil {
				all = all && present && f.Match(value)
			} else {
				all = all && present && value == f.Value
			}
		}
		selected = selected || all
	}
	if matched && !selected {
		t.Fatalf("prefilters %+v would drop the matching series %q", m.Prefilters(), labels)
	}
}

// requireKnownValuesSound asserts what the selection of shards relies on: a series
// that the matcher accepts has, in at least one group, one of the known values of
// every label.
func requireKnownValuesSound(t *testing.T, m *Matcher, labels map[string]string, matched bool) {
	t.Helper()
	known := m.KnownValues()
	if matched && !slices.ContainsFunc(known, func(group seriesgroup.Values) bool {
		for label, values := range group {
			if !slices.Contains(values, labels[label]) {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("the known values %q leave out the matching series %q", known, labels)
	}
}

// FuzzMatcher checks that the two matching paths of a Cold query agree: the
// reader filters index label dictionaries with MatchLabels before any Range
// GET, and the gateway filters decoded wire metric names with Match. Both must
// also agree with the reference semantics of each filter, and the prefilters
// that narrow a binary index and the known values that select shards must keep every
// series that the matcher accepts.
func FuzzMatcher(f *testing.F) {
	for _, seed := range []struct {
		name, labelKey, labelValue string
		a, b                       fuzzFilter
		or                         bool
	}{
		{"up", "job", "api", fuzzFilter{"job", "api", false, false}, fuzzFilter{"", "up", false, false}, false},
		{"up", "job", "api", fuzzFilter{"job", "a.*", false, true}, fuzzFilter{"job", ".+i", true, true}, true},
		{"up", "job", "", fuzzFilter{"job", ".*", true, true}, fuzzFilter{"instance", "", false, false}, false},
		{"http_requests_total", "code", "500", fuzzFilter{"", "http_.*", false, true}, fuzzFilter{"code", "5..|404", false, true}, false},
		{"x", "env", "prod\nnext", fuzzFilter{"env", ".*prod.*", false, true}, fuzzFilter{"env", "", true, false}, true},
		{"b1", "job", "api", fuzzFilter{"", "a|b[0-9]", false, true}, fuzzFilter{"", "b.*", false, true}, false},
		{"x", "k", "\xff", fuzzFilter{"k", "\ufffd|a", false, true}, fuzzFilter{"", "(?i)X", false, true}, false},
		{"x", "k", "v", fuzzFilter{"__graphite__", "x", false, false}, fuzzFilter{"k", "(", false, true}, false},
	} {
		f.Add(seed.name, seed.labelKey, seed.labelValue, seed.a.key, seed.a.value, seed.a.negative, seed.a.isRegexp, seed.b.key, seed.b.value, seed.b.negative, seed.b.isRegexp, seed.or)
	}
	f.Fuzz(func(t *testing.T, name, labelKey, labelValue, keyA, valueA string, negativeA, regexpA bool, keyB, valueB string, negativeB, regexpB, or bool) {
		if len(valueA) > 256 || len(valueB) > 256 {
			return // keep regexp compilation cheap
		}
		filters := []fuzzFilter{{keyA, valueA, negativeA, regexpA}, {keyB, valueB, negativeB, regexpB}}
		tagFilters := make([]storage.TagFilter, len(filters))
		for i, flt := range filters {
			tagFilters[i] = storage.TagFilter{Key: []byte(flt.key), Value: []byte(flt.value), IsNegative: flt.negative, IsRegexp: flt.isRegexp}
		}
		groups := [][]storage.TagFilter{tagFilters}
		if or {
			groups = [][]storage.TagFilter{tagFilters[:1], tagFilters[1:]}
		}
		m, err := CompileMatcher(groups)
		if err != nil {
			return
		}
		labels := map[string]string{"__name__": name}
		if labelKey != "" && labelKey != "__name__" {
			labels[labelKey] = labelValue
		}
		// The gateway sees the tenant-qualified wire name that LoadBlock builds.
		wire := pack.MetricName(pack.Tenant{AccountID: 1, ProjectID: 2}, labels).Marshal(nil)
		var decoded storage.MetricName
		if err := decoded.Unmarshal(wire); err != nil {
			t.Fatal(err)
		}
		byLabels, byName := m.MatchLabels(labels), m.Match(&decoded)
		if byLabels != byName {
			t.Fatalf("index pre-filter (%v) and wire filter (%v) disagree for %q", byLabels, byName, labels)
		}
		requirePrefiltersSound(t, m, labels, byLabels)
		requireKnownValuesSound(t, m, labels, byLabels)
		a, okA := filters[0].expected(labels)
		b, okB := filters[1].expected(labels)
		if !okA || !okB {
			return
		}
		want := a && b
		if or {
			want = a || b
		}
		if byName != want {
			t.Fatalf("matcher returned %v, reference %v, for %q with %+v (or=%v)", byName, want, labels, filters, or)
		}
	})
}
