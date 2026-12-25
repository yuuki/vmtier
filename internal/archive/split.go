package archive

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

const (
	// indexTopN is how many names or values the source is asked for. It
	// returns 1,000 at most by default (-search.maxTSDBStatusTopNSeries).
	indexTopN = 1000
	// maxIndexBytes bounds the answer of the source.
	maxIndexBytes = 16 << 20
	// targetGroupSeries is the size of a part when a much larger group is
	// split. It is a first guess: the limits decide.
	targetGroupSeries = 10000
	// maxSplitLabels bounds the labels that are tried for one metric.
	maxSplitLabels = 10
	// maxSplitPrefixBytes ends the search for the prefixes of one node.
	maxSplitPrefixBytes = 256
)

var errNoSplit = errors.New("no label value divides them")

// weighted is a label value, or a label name, with its series in the index of
// the source. Replicas can count a series several times.
type weighted struct {
	Name  string `json:"name"`
	Count int64  `json:"value"`
}

// indexCounts is the part of the answer of /api/v1/status/tsdb that is used.
type indexCounts struct {
	TotalSeries   int64      `json:"totalSeries"`
	SeriesByName  []weighted `json:"seriesCountByMetricName"`
	SeriesByLabel []weighted `json:"seriesCountByLabelName"`
	SeriesByValue []weighted `json:"seriesCountByFocusLabelValue"`
	ValuesByLabel []weighted `json:"labelValueCountByLabelName"`
}

// withLabel returns how many series have a label. A source with very many
// labels can leave it out; then every series counts as one that has it.
func (c *indexCounts) withLabel(name string) int64 {
	for _, l := range c.SeriesByLabel {
		if l.Name == name {
			return l.Count
		}
	}
	return c.TotalSeries
}

// queryIndex asks the source for the series counts of a group on one UTC day.
// It reads no samples. The counts choose the groups and nothing else: a wrong
// or partial answer can cost time or fail the window, and never loses a series.
func queryIndex(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, group seriesgroup.Group, day time.Time, focusLabel string) (*indexCounts, error) {
	selector := ""
	if len(group) > 0 {
		selector = group.Selector()
	}
	return queryIndexOf(ctx, cfg, source, tenant, selector, day, focusLabel)
}

// queryIndexOf is queryIndex for the series of a selector, or for all.
func queryIndexOf(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, selector string, day time.Time, focusLabel string) (*indexCounts, error) {
	q := url.Values{"date": {day.Format(time.DateOnly)}, "topN": {fmt.Sprint(indexTopN)}, "deny_partial_response": {"1"}, "nocache": {"1"}}
	if selector != "" {
		// Without a selector the source does not collect the matching
		// series first, which it refuses for very many.
		q.Set("match[]", "{"+selector+"}")
	}
	if focusLabel != "" {
		q.Set("focusLabel", focusLabel)
	}
	resp, err := request(ctx, cfg, endpoint(source, tenant, "status/tsdb", q))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxIndexBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxIndexBytes {
		return nil, errors.New("the index statistics of the source are too large")
	}
	var v struct {
		Status string      `json:"status"`
		Data   indexCounts `json:"data"`
	}
	if err := json.Unmarshal(body, &v); err != nil {
		return nil, fmt.Errorf("index statistics of the source: %w", err)
	}
	if v.Status != "success" {
		return nil, errors.New("the source did not return index statistics")
	}
	return &v.Data, nil
}

// splitGroup divides a group by the series counts in the index of the source:
// by metric name, and by another label only if the group has one name. The
// first keeps the names of a pack close together. The index counts the series of
// one day, so the later days of the window follow if the first does not divide
// the group.
func splitGroup(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, group seriesgroup.Group, start, end int64) ([]seriesgroup.Group, error) {
	for day := time.UnixMilli(start).UTC().Truncate(24 * time.Hour); day.UnixMilli() < end; day = day.AddDate(0, 0, 1) {
		parts, err := splitGroupByDay(ctx, cfg, source, tenant, group, day)
		if !errors.Is(err, errNoSplit) {
			return parts, err
		}
	}
	return nil, errNoSplit
}

func splitGroupByDay(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, group seriesgroup.Group, day time.Time) ([]seriesgroup.Group, error) {
	counts, err := queryIndex(ctx, cfg, source, tenant, group, day, "")
	if err != nil {
		return nil, fmt.Errorf("series counts of the source: %w", err)
	}
	node, err := divideCounted(ctx, cfg, source, tenant, group, day, counts, targetGroupSeries)
	if err != nil {
		return nil, err
	}
	return group.Divide(node)
}

// divideCounted returns a tree that divides a group with these counts into parts
// of about target series.
func divideCounted(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, group seriesgroup.Group, day time.Time, counts *indexCounts, target int64) (*seriesgroup.Node, error) {
	if node := divide(seriesgroup.NameLabel, counts.SeriesByName, counts.TotalSeries, counts.TotalSeries, target); node != nil {
		return node, nil
	}
	// More values divide a metric more evenly. A label with one value divides
	// it only if some series do not have the label.
	labels := counts.ValuesByLabel
	slices.SortStableFunc(labels, func(a, b weighted) int {
		return cmp.Or(cmp.Compare(b.Count, a.Count), cmp.Compare(counts.withLabel(a.Name), counts.withLabel(b.Name)), strings.Compare(a.Name, b.Name))
	})
	tried := 0
	for _, label := range labels {
		if label.Name == seriesgroup.NameLabel || !seriesgroup.CanDivideBy(label.Name) {
			continue
		}
		if tried++; tried > maxSplitLabels {
			break
		}
		values, err := queryIndex(ctx, cfg, source, tenant, group, day, label.Name)
		if err != nil {
			return nil, fmt.Errorf("series counts of the source by label: %w", err)
		}
		if node := divide(label.Name, values.SeriesByValue, values.withLabel(label.Name), values.TotalSeries, target); node != nil {
			return node, nil
		}
	}
	return nil, errNoSplit
}

// divide returns a tree that divides series by the values of one label into
// two parts at least, and into parts of about target series if there are
// more. labelled counts the series with the label, and total also those without
// it. It returns nil if no allowed prefix divides the values.
//
// The source leaves values out of a long list, so labelled can exceed the sum
// of the values. Nothing is known about the values that are left out: they can
// all have the prefix of a listed one. They are taken to be spread like the
// listed values, and each part has a listed value, or series without the label.
// So no part has all series again.
func divide(label string, values []weighted, labelled, total, target int64) *seriesgroup.Node {
	values = slices.DeleteFunc(slices.Clone(values), func(v weighted) bool { return v.Name == "" || v.Count <= 0 })
	sum := sumOf(values)
	if sum == 0 {
		return nil
	}
	labelled = max(labelled, sum)
	listed := float64(sum) / float64(labelled)
	if total > labelled {
		without := max(1, int64(float64(total-labelled)*listed))
		values = append(values, weighted{Count: without})
		sum += without
	}
	slices.SortFunc(values, func(a, b weighted) int { return strings.Compare(a.Name, b.Name) })
	return divideSorted(label, values, min(max(1, int64(float64(target)*listed)), sum-1))
}

func sumOf(values []weighted) int64 {
	var sum int64
	for _, v := range values {
		sum += v.Count
	}
	return sum
}

// divideSorted divides ascending values into parts of at most target series
// where the values allow it. It returns nil, a leaf, if nothing is to be done.
func divideSorted(label string, values []weighted, target int64) *seriesgroup.Node {
	if sumOf(values) <= target {
		return nil
	}
	prefixes := halfOf(values)
	if len(prefixes) == 0 {
		return nil
	}
	var with, without []weighted
	for _, v := range values {
		if slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(v.Name, p) }) {
			with = append(with, v)
		} else {
			without = append(without, v)
		}
	}
	return &seriesgroup.Node{
		Label: label, Prefixes: prefixes,
		With: divideSorted(label, with, target), Without: divideSorted(label, without, target),
	}
}

// halfOf returns prefixes that select about half of the series of ascending,
// distinct values, and at least one value but not all. It takes the values in
// order, a common prefix at a time, and looks into a prefix only if it has too
// many series. It returns nil if no allowed prefix does this.
func halfOf(values []weighted) []string {
	total := sumOf(values)
	var (
		prefixes []string
		selected int64
		bytes    int
	)
	prefix := ""
	rest := values
	for {
		var inside []weighted
		next := ""
		for _, child := range childrenOf(rest, prefix) {
			// A limit of 60% keeps the prefixes few and short.
			if weight := sumOf(child.values); (selected+weight)*10 <= total*6 && bytes < maxSplitPrefixBytes {
				prefixes = append(prefixes, child.prefix)
				selected += weight
				bytes += len(child.prefix)
				continue
			}
			if selected*10 < total*4 && bytes < maxSplitPrefixBytes {
				inside, next = child.values, child.prefix
			}
			break
		}
		if next == "" {
			break
		}
		rest, prefix = inside, next
	}
	// The search can end at one value with many series. Its prefix alone may
	// then come closer to a half than the prefixes before it.
	if weight := sumOf(rest); len(rest) < len(values) && (selected == 0 || max(weight, total-weight) < max(selected, total-selected)) {
		return []string{prefix}
	}
	return prefixes
}

type prefixValues struct {
	prefix string
	values []weighted
}

// childrenOf groups ascending values that start with prefix by their next
// character. It leaves out the value that ends there and the characters that a
// selector cannot have; both stay on the side without the prefixes.
func childrenOf(values []weighted, prefix string) []prefixValues {
	var children []prefixValues
	for _, v := range values {
		if v.Name == prefix {
			continue
		}
		_, size := utf8.DecodeRuneInString(v.Name[len(prefix):])
		p := v.Name[:len(prefix)+size]
		if !seriesgroup.ValidPrefix(p) {
			continue
		}
		if n := len(children); n == 0 || children[n-1].prefix != p {
			children = append(children, prefixValues{prefix: p})
		}
		child := &children[len(children)-1]
		child.values = append(child.values, v)
	}
	return children
}
