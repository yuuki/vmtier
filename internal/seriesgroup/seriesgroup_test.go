package seriesgroup

import (
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// pieces build label values and prefixes that are hard for a regular
// expression, for the index of the source and for its label encoding.
var pieces = []string{
	"a", "b", "ab", "abc", "A", "node_", "cpu", "0", ".", ".*", "|", "(", ")", "[a]", "\\", "\\d", "^", "$", "+", "?", "{2}",
	"\n", "\r", "\t", " ", "\"", "'", "`", "/", ":", ",", "\x00", "\x01", "\x02", "\x7f", "é", "日本", "日", "🙂", "\u0301", "K", "ſ",
	`\x00`, `\x01`, `\x02`, `\x0`, `\x001`,
}

var labelNames = []string{NameLabel, "job", "instance", "le", "_x"}

func randomValue(r *rand.Rand, invalid bool) string {
	var b strings.Builder
	for range 1 + r.Intn(4) {
		if invalid && r.Intn(12) == 0 {
			b.WriteString([]string{"\xff", "\xc3", "\xe6\x97", "\ufffd"}[r.Intn(4)])
			continue
		}
		b.WriteString(pieces[r.Intn(len(pieces))])
	}
	return b.String()
}

// refusedText replaces what a prefix cannot have. One pass is enough: the
// replacements do not form such a text again.
var refusedText = strings.NewReplacer("\x00", "a", "\x01", "b", "\x02", "c", `\x00`, "d", `\x01`, "e", `\x02`, "f")

func randomPrefixes(r *rand.Rand, count int) []string {
	all := make([]string, count)
	for i := range all {
		all[i] = refusedText.Replace(randomValue(r, false))
	}
	slices.Sort(all)
	var out []string
	for _, p := range all {
		if len(out) == 0 || !strings.HasPrefix(p, out[len(out)-1]) {
			out = append(out, p)
		}
	}
	return out
}

func randomTree(r *rand.Rand, depth int) *Node {
	if depth == 0 || r.Intn(5) == 0 {
		return nil
	}
	return &Node{Label: labelNames[r.Intn(len(labelNames))], Prefixes: randomPrefixes(r, 1+r.Intn(5)), With: randomTree(r, depth-1), Without: randomTree(r, depth-1)}
}

func randomSeries(r *rand.Rand) map[string]string {
	labels := map[string]string{}
	for _, name := range labelNames {
		if r.Intn(4) != 0 {
			labels[name] = randomValue(r, true)
		}
	}
	return labels
}

func TestEverySeriesIsInExactlyOneGroup(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	largest := 0
	for range 500 {
		groups, err := randomTree(r, 5).Groups()
		if err != nil {
			t.Fatal(err)
		}
		largest = max(largest, len(groups))
		for range 50 {
			labels, in := randomSeries(r), 0
			for _, g := range groups {
				if g.Matches(labels) {
					in++
				}
			}
			if in != 1 {
				t.Fatalf("series %q is in %d of %d groups", labels, in, len(groups))
			}
		}
	}
	if largest < 16 {
		t.Fatalf("the largest tree has only %d groups", largest)
	}
}

// A group that MayHold leaves out has no series with the known values of any
// alternative.
func TestMayHoldKeepsTheGroupOfEverySeries(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	leftOut, kept := 0, 0
	for range 500 {
		tree := randomTree(r, 5)
		groups, err := tree.Groups()
		if err != nil {
			t.Fatal(err)
		}
		if tree.Leaves() != len(groups) {
			t.Fatalf("%d leaves, %d groups", tree.Leaves(), len(groups))
		}
		for range 20 {
			var query []Values
			var matching []map[string]string
			for range 1 + r.Intn(3) {
				known := Values{}
				for _, label := range labelNames {
					for range r.Intn(4) {
						known[label] = append(known[label], []string{"", randomValue(r, true)}[min(r.Intn(4), 1)])
					}
				}
				query = append(query, known)
				for range 10 {
					labels := randomSeries(r)
					for label, values := range known {
						if labels[label] = values[r.Intn(len(values))]; labels[label] == "" {
							delete(labels, label)
						}
					}
					matching = append(matching, labels)
				}
			}
			held := tree.MayHold(query)
			for i, g := range groups {
				if held[i] {
					kept++
					continue
				}
				leftOut++
				for _, labels := range matching {
					if g.Matches(labels) {
						t.Fatalf("query %q leaves out the group of %q", query, labels)
					}
				}
			}
		}
	}
	if leftOut < kept/4 || kept < leftOut/20 {
		t.Fatalf("%d groups left out, %d kept", leftOut, kept)
	}
}

func TestMayHold(t *testing.T) {
	tree := &Node{Label: NameLabel, Prefixes: []string{"a", "b"},
		With:    &Node{Label: NameLabel, Prefixes: []string{"ab"}, Without: &Node{Label: "host", Prefixes: []string{"x"}}},
		Without: &Node{Label: "host", Prefixes: []string{"x"}}}
	for _, c := range []struct {
		query []Values
		want  string
	}{
		{nil, "....."},
		{[]Values{{}}, "#####"},
		{[]Values{nil}, "#####"},
		// Each side goes on with its own values.
		{[]Values{{NameLabel: {"ab", "c"}}}, "#..##"},
		{[]Values{{"job": {"a"}}}, "#####"},
		{[]Values{{NameLabel: {"abc"}}}, "#...."},
		{[]Values{{NameLabel: {"b1"}}}, ".##.."},
		{[]Values{{NameLabel: {"b1"}, "host": {"x1"}}}, ".#..."},
		{[]Values{{NameLabel: {"b1", "ab"}}}, "###.."},
		{[]Values{{NameLabel: {""}}}, "...##"},
		{[]Values{{NameLabel: {"c"}, "host": {""}}}, "....#"},
		{[]Values{{NameLabel: {}}}, "....."},
		{[]Values{{NameLabel: {"ab"}}, {NameLabel: {"c"}, "host": {"x"}}}, "#..#."},
		{[]Values{{NameLabel: {"ab"}}, {"job": {"a"}}}, "#####"},
	} {
		got := ""
		for _, held := range tree.MayHold(c.query) {
			got += map[bool]string{true: "#", false: "."}[held]
		}
		if got != c.want {
			t.Errorf("%q: %s, want %s", c.query, got, c.want)
		}
	}
	if held := (*Node)(nil).MayHold([]Values{{NameLabel: {"a"}}}); !slices.Equal(held, []bool{true}) {
		t.Errorf("a leaf: %v", held)
	}
}

func TestSelector(t *testing.T) {
	all, err := (*Node)(nil).Groups()
	if err != nil || len(all) != 1 || all[0].Selector() != `__name__!="" or __name__=""` {
		t.Fatalf("groups %v: %v", all, err)
	}
	groups, err := (&Node{Label: NameLabel, Prefixes: []string{"a.b", "c\n"}, Without: &Node{Label: "job", Prefixes: []string{`"`}}}).Groups()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`__name__!="",__name__=~"(a\\.b|c\n).*" or __name__="",__name__=~"(a\\.b|c\n).*"`,
		`__name__!="",__name__!~"(a\\.b|c\n).*",job=~"(\").*" or __name__="",__name__!~"(a\\.b|c\n).*",job=~"(\").*"`,
		`__name__!="",__name__!~"(a\\.b|c\n).*",job!~"(\").*" or __name__="",__name__!~"(a\\.b|c\n).*",job!~"(\").*"`,
	}
	for i, g := range groups {
		if g.Selector() != want[i] {
			t.Errorf("group %d: %s\nwant %s", i, g.Selector(), want[i])
		}
	}
	if len(groups) != len(want) {
		t.Fatalf("%d groups", len(groups))
	}
}

func TestInvalidTrees(t *testing.T) {
	for name, node := range map[string]*Node{
		"no label":              {Prefixes: []string{"a"}},
		"label with an escape":  {Label: "a-b", Prefixes: []string{"a"}},
		"label with a filter":   {Label: `a="",b`, Prefixes: []string{"a"}},
		"graphite":              {Label: "__graphite__", Prefixes: []string{"a"}},
		"no prefix":             {Label: "job"},
		"empty prefix":          {Label: "job", Prefixes: []string{""}},
		"invalid UTF-8":         {Label: "job", Prefixes: []string{"\xc3"}},
		"replacement character": {Label: "job", Prefixes: []string{"a\ufffd"}},
		"escaped byte 0":        {Label: "job", Prefixes: []string{"a\x00"}},
		"escaped byte 1":        {Label: "job", Prefixes: []string{"a\x01"}},
		"escaped byte 2":        {Label: "job", Prefixes: []string{"a\x02"}},
		"text of an escape 0":   {Label: "job", Prefixes: []string{`C:\x00`}},
		"text of an escape 1":   {Label: "job", Prefixes: []string{`C:\x01\log`}},
		"text of an escape 2":   {Label: "job", Prefixes: []string{`\\x02`}},
		"label with a dot":      {Label: "service.name", Prefixes: []string{"a"}},
		"label with a colon":    {Label: "a:b", Prefixes: []string{"a"}},
		"not in order":          {Label: "job", Prefixes: []string{"b", "a"}},
		"repeated":              {Label: "job", Prefixes: []string{"a", "a"}},
		"overlap":               {Label: "job", Prefixes: []string{"a", "ab"}},
		"long selector":         {Label: "job", Prefixes: []string{strings.Repeat("a", MaxSelectorBytes/2)}},
	} {
		for _, tree := range []*Node{
			node, {Label: "up", Prefixes: []string{"x"}, Without: node},
			{Label: node.Label, Prefixes: node.Prefixes, With: &Node{Label: "up", Prefixes: []string{"x"}}},
		} {
			if groups, err := tree.Groups(); err == nil {
				t.Errorf("%s: %d groups", name, len(groups))
			}
		}
	}
}

func TestTreeBounds(t *testing.T) {
	tree := func(leaves int) *Node {
		var level []*Node
		for range leaves {
			level = append(level, nil)
		}
		for len(level) > 1 {
			var next []*Node
			for i := 0; i+1 < len(level); i += 2 {
				next = append(next, &Node{Label: "job", Prefixes: []string{"a"}, With: level[i], Without: level[i+1]})
			}
			if len(level)%2 == 1 {
				next = append(next, level[len(level)-1])
			}
			level = next
		}
		return level[0]
	}
	if groups, err := tree(MaxGroups).Groups(); err != nil || len(groups) != MaxGroups {
		t.Fatalf("%d groups: %v", len(groups), err)
	}
	if _, err := tree(MaxGroups + 1).Groups(); err == nil {
		t.Fatal("a tree above the limit is accepted")
	}
	// The check of the length uses the length of the selector itself.
	prefix := strings.Repeat("a", (MaxSelectorBytes-len(Group(nil).Selector())-2*len(`,job=~"().*"`))/2)
	groups, err := (&Node{Label: "job", Prefixes: []string{prefix}}).Groups()
	if err != nil || len(groups[0].Selector()) < MaxSelectorBytes-1 || len(groups[0].Selector()) > MaxSelectorBytes {
		t.Fatalf("selector at the limit: %v", err)
	}
	if _, err := (&Node{Label: "job", Prefixes: []string{prefix + "a"}}).Groups(); err == nil {
		t.Fatal("a selector above the limit is accepted")
	}
}

// The longest expression of the verification fits the default of
// -search.maxQueryLen of stock vmselect.
func TestLongestQueryFitsTheSource(t *testing.T) {
	const maxQueryLen = 16 << 10
	query := `stale_samples_over_time({` + strings.Repeat("a", MaxSelectorBytes) + `}[9223372036854775807ms]) keep_metric_names`
	if len(query) > maxQueryLen {
		t.Fatalf("a query can have %d bytes", len(query))
	}
}

func TestGroupsDoNotChangeWithTheTree(t *testing.T) {
	node := &Node{Label: "job", Prefixes: []string{"a", "b"}}
	groups, err := node.Groups()
	if err != nil {
		t.Fatal(err)
	}
	before := groups[0].Selector()
	node.Prefixes[0] = ""
	if after := groups[0].Selector(); after != before {
		t.Fatalf("the group changed from %s to %s", before, after)
	}
}

// Only the two sides of one node are merged, and the result is their node.
func TestMergeUndoesANode(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for range 300 {
		groups, err := randomTree(rng, 4).Groups()
		if err != nil {
			t.Fatal(err)
		}
		for i, a := range groups {
			for j, b := range groups {
				merged, ok := Merge(a, b)
				siblings := i != j && len(a) == len(b) && len(a) > 0 && a[:len(a)-1].Selector() == b[:len(b)-1].Selector() && a[len(a)-1].Negated != b[len(b)-1].Negated
				if siblings {
					// Two nodes on one path can divide by the same prefixes.
					c, d := a[len(a)-1], b[len(b)-1]
					siblings = c.Label == d.Label && slices.Equal(c.Prefixes, d.Prefixes)
				}
				if ok != siblings || (ok && merged.Selector() != a[:len(a)-1].Selector()) {
					t.Fatalf("merge of %s and %s: %v %v", a.Selector(), b.Selector(), merged, ok)
				}
			}
		}
	}
}
