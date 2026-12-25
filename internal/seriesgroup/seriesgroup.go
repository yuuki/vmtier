// Package seriesgroup divides the series of a tenant into groups that an
// archiver can export and verify one after the other (ADR 0039, item 3).
//
// The groups are the leaves of a decision tree. Each node asks whether the
// value of one label starts with one of some prefixes, so every series is in
// exactly one leaf. This holds for the source as well if it evaluates the
// selector of a node and its negation as complements, which is an assumption
// about the pinned VictoriaMetrics (A-VM-2) and the reason for the narrow form
// of the predicates.
package seriesgroup

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// NameLabel is the label that holds the metric name.
	NameLabel = "__name__"
	// MaxGroups bounds the leaves of a tree.
	MaxGroups = 4096
	// MaxSelectorBytes bounds the selector of a group. Stock vmselect refuses
	// a query above 16 KiB (-search.maxQueryLen), and the verification puts
	// the selector into a longer expression.
	MaxSelectorBytes = 15 << 10
)

// A label name of this form needs no escape in a selector.
var labelName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// CanDivideBy reports whether a node can divide series by this label.
func CanDivideBy(label string) bool { return labelName.MatchString(label) && label != graphiteLabel }

// ValidPrefix reports whether a node can have this prefix.
func ValidPrefix(p string) bool { return validatePrefix(p) == nil }

// graphiteLabel has another meaning in the selectors of the source.
const graphiteLabel = "__graphite__"

// Node is a node of a decision tree. It divides its series by one label: With
// has the series whose value starts with one of the prefixes, and Without has
// all others, also those that do not have the label. A nil node is a leaf.
// Groups checks a tree, and its groups do not change with the tree afterwards.
//
// The JSON form is part of configurations and catalog contracts.
type Node struct {
	Label string `json:"label"`
	// Prefixes are in ascending order, and none starts with another.
	Prefixes []string `json:"prefixes"`
	With     *Node    `json:"with,omitempty"`
	Without  *Node    `json:"without,omitempty"`
}

// Condition is one predicate of a group.
type Condition struct {
	Label    string
	Prefixes []string
	// Negated selects the series for which the predicate is false.
	Negated bool
}

// Group is one leaf of a tree: the series that satisfy every condition. The
// empty group has every series. Only a group that Groups returned is valid, and
// it must not be modified: Matches and Selector do not check the conditions,
// and groups share them.
type Group []Condition

// Groups returns the leaves of the tree, those of With before those of Without.
// A nil tree has one leaf, the empty group. It fails if a node is not valid, if
// the tree has more than MaxGroups leaves, or if the selector of a leaf exceeds
// MaxSelectorBytes.
func (n *Node) Groups() ([]Group, error) { return n.GroupsWithin(MaxSelectorBytes) }

// GroupsWithin is Groups with a smaller limit for the selector of a leaf.
func (n *Node) GroupsWithin(maxSelectorBytes int) ([]Group, error) {
	var groups []Group
	if err := n.appendGroups(nil, len(Group(nil).Selector()), min(maxSelectorBytes, MaxSelectorBytes), &groups); err != nil {
		return nil, err
	}
	return groups, nil
}

// Divide returns the groups that take the place of g when its leaf becomes the
// tree n: the leaves of n, each with the conditions of g. It fails like Groups.
func (g Group) Divide(n *Node) ([]Group, error) {
	var groups []Group
	if err := n.appendGroups(slices.Clip(g), len(g.Selector()), MaxSelectorBytes, &groups); err != nil {
		return nil, err
	}
	return groups, nil
}

// Merge returns the group of a node if a and b are the groups of its two sides.
// It has exactly the series of both. It reports false for all other groups.
func Merge(a, b Group) (Group, bool) {
	n := len(a) - 1
	if n < 0 || len(b) != len(a) || a[n].Negated == b[n].Negated {
		return nil, false
	}
	for i := range a {
		if a[i].Label != b[i].Label || (i < n && a[i].Negated != b[i].Negated) || !slices.Equal(a[i].Prefixes, b[i].Prefixes) {
			return nil, false
		}
	}
	return slices.Clone(a[:n]), true
}

func (n *Node) appendGroups(path Group, selectorBytes, maxBytes int, out *[]Group) error {
	// Every node has a leaf below it, so this also bounds the depth.
	if selectorBytes > maxBytes {
		return fmt.Errorf("the selector of a series group exceeds %d bytes", maxBytes)
	}
	if n == nil {
		if len(*out) == MaxGroups {
			return fmt.Errorf("a tree has more than %d series groups", MaxGroups)
		}
		*out = append(*out, slices.Clone(path))
		return nil
	}
	if err := n.validate(); err != nil {
		return err
	}
	prefixes := slices.Clone(n.Prefixes)
	for _, child := range []struct {
		node    *Node
		negated bool
	}{{n.With, false}, {n.Without, true}} {
		c := Condition{Label: n.Label, Prefixes: prefixes, Negated: child.negated}
		if err := child.node.appendGroups(append(path, c), selectorBytes+2*len(c.filter()), maxBytes, out); err != nil {
			return err
		}
	}
	return nil
}

func (n *Node) validate() error {
	if !labelName.MatchString(n.Label) {
		return fmt.Errorf("label %q cannot divide series", n.Label)
	}
	if n.Label == graphiteLabel {
		return errors.New("label __graphite__ cannot divide series: the source gives it another meaning")
	}
	if len(n.Prefixes) == 0 {
		return errors.New("a series group needs a prefix")
	}
	for i, p := range n.Prefixes {
		if err := validatePrefix(p); err != nil {
			return err
		}
		if i > 0 && (n.Prefixes[i-1] >= p || strings.HasPrefix(p, n.Prefixes[i-1])) {
			return fmt.Errorf("prefixes %q and %q are not in order or overlap", n.Prefixes[i-1], p)
		}
	}
	return nil
}

func validatePrefix(p string) error {
	// An empty prefix would also match a missing label.
	if p == "" {
		return errors.New("a prefix of a series group is empty")
	}
	// The regular expressions of the source read an invalid byte as
	// U+FFFD, so that character would match values that do not have it.
	if !utf8.ValidString(p) || strings.ContainsRune(p, utf8.RuneError) {
		return fmt.Errorf("prefix %q is not valid UTF-8 or has the replacement character", p)
	}
	// The index of the source escapes these bytes, and its search with
	// several alternatives then also finds values with another of them.
	if strings.ContainsAny(p, "\x00\x01\x02") {
		return fmt.Errorf("prefix %q has a byte that the source escapes", p)
	}
	// It also escapes the text of these escapes in a regular expression,
	// after a quoted backslash as well, and then looks for another text.
	if strings.Contains(p, `\x00`) || strings.Contains(p, `\x01`) || strings.Contains(p, `\x02`) {
		return fmt.Errorf("prefix %q has a text that the source rewrites", p)
	}
	return nil
}

// Matches reports whether a series is in the group. A label that the series
// does not have counts as empty, as in the source.
func (g Group) Matches(labels map[string]string) bool {
	for _, c := range g {
		if hasPrefix(labels[c.Label], c.Prefixes) == c.Negated {
			return false
		}
	}
	return true
}

func hasPrefix(value string, prefixes []string) bool {
	return slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(value, p) })
}

// Values has, for some labels, the values that a series can have if one
// alternative of a query matches it. The value of a missing label is empty. A
// label that is not a key can have any value.
type Values map[string][]string

// MayHold reports for each group of the tree, in the order of Groups, whether it
// can have a series that one of the alternatives matches. A group is left out
// only if every alternative leaves it out (spec/lean/VmtierGroups.lean,
// left_out_holds_no_match). The tree must be valid.
func (n *Node) MayHold(query []Values) []bool {
	held := make([]bool, n.Leaves())
	for _, known := range query {
		n.mark(known, held)
	}
	return held
}

// mark sets held, which has one element for each leaf of the tree, for the
// leaves that can have a series with the known values.
func (n *Node) mark(known Values, held []bool) {
	if n == nil {
		held[0] = true
		return
	}
	with, without := known, known
	if values, ok := known[n.Label]; ok {
		var inside, outside []string
		for _, v := range values {
			if hasPrefix(v, n.Prefixes) {
				inside = append(inside, v)
			} else {
				outside = append(outside, v)
			}
		}
		with, without = known.with(n.Label, inside), known.with(n.Label, outside)
	}
	first := n.With.Leaves()
	if with != nil {
		n.With.mark(with, held[:first])
	}
	if without != nil {
		n.Without.mark(without, held[first:])
	}
}

// with returns the values with those of one label replaced, or nil if there are
// none: no series has them.
func (v Values) with(label string, values []string) Values {
	if len(values) == 0 {
		return nil
	}
	out := maps.Clone(v)
	out[label] = values
	return out
}

// Leaves returns the number of groups of the tree.
func (n *Node) Leaves() int {
	if n == nil {
		return 1
	}
	return n.With.Leaves() + n.Without.Leaves()
}

// Selector returns the filters of the group for a series selector, without the
// braces. The pinned VictoriaMetrics rewrites `__name__!=""` to
// `__name__=~".+"`, which leaves out series that have no metric name, so the
// selector also names them.
func (g Group) Selector() string {
	var filters strings.Builder
	for _, c := range g {
		filters.WriteString(c.filter())
	}
	return NameLabel + `!=""` + filters.String() + ` or ` + NameLabel + `=""` + filters.String()
}

// filter returns the condition as one more filter of a selector.
func (c Condition) filter() string {
	quoted := make([]string, len(c.Prefixes))
	for i, p := range c.Prefixes {
		quoted[i] = regexp.QuoteMeta(p)
	}
	op := "=~"
	if c.Negated {
		op = "!~"
	}
	return "," + c.Label + op + strconv.Quote("("+strings.Join(quoted, "|")+").*")
}
