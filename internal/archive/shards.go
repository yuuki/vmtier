package archive

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

// DefaultShardSeries is the default size of a proposed shard. The 1,024 packs of
// a window hold about 750,000 series if groups share no packs (ADR 0039), so a
// shard of this size can grow to three times of it.
const DefaultShardSeries = 250_000

// maxStatisticsTime bounds one request for index statistics. The source ends
// it after five minutes by default (-search.maxStatusRequestDuration).
const maxStatisticsTime = 10 * time.Minute

// ErrShardTooLarge reports shards with more series than wanted.
var ErrShardTooLarge = errors.New("shards have more series than -max-series")

// ErrUnstableCounts reports that the parts of a source do not add up to it.
var ErrUnstableCounts = errors.New("the series of the shards do not add up to those of the source: a storage node was not reachable, or vmselect skips slow replicas")

// ShardSurvey counts the series of the shards of a source, and proposes a tree
// for a source without shards (ADR 0039). It reads only the index statistics of
// the source, for one UTC day, and no catalog. All tenants of a source have the
// same shards, so each shard must be small enough for every tenant.
type ShardSurvey struct {
	Config   Config
	SourceID string
	URL      string
	// Tree divides the source. Without it the survey proposes one.
	Tree *seriesgroup.Node
	Day  time.Time
	// MaxSeries is the most series of one tenant in a shard.
	MaxSeries int64
	// Replicas is how many storage nodes hold each series: the statistics add
	// up the series of all nodes.
	Replicas int64

	retryDelay time.Duration
	largest    []TenantSeries
	total      map[string]int64
	inShards   map[string]int64
	maxShards  int
}

// ShardReport is the result of a survey.
type ShardReport struct {
	Source            string         `json:"source"`
	Date              string         `json:"date"`
	MaxSeries         int64          `json:"max_series"`
	ReplicationFactor int64          `json:"replication_factor"`
	Tenants           []TenantSeries `json:"tenants"`
	// Proposed is whether the survey made the tree. A source that needs no
	// shards has none.
	Proposed bool              `json:"proposed"`
	Shards   []ShardSeries     `json:"shards"`
	Tree     *seriesgroup.Node `json:"tree,omitempty"`
	Error    string            `json:"error,omitempty"`
}

// TenantSeries is the number of series of a tenant on the day.
type TenantSeries struct {
	Tenant string `json:"tenant"`
	Series int64  `json:"series"`
}

// ShardSeries is a shard with the tenant that has the most series in it.
type ShardSeries struct {
	ID string `json:"id"`
	TenantSeries
}

// Run measures the shards. The report has what was measured until an error: the
// first shards, and the tree as far as it was divided.
func (s *ShardSurvey) Run(ctx context.Context, now time.Time) (*ShardReport, error) {
	out := &ShardReport{Source: s.SourceID, Date: s.Day.Format(time.DateOnly), MaxSeries: s.MaxSeries, ReplicationFactor: s.Replicas, Tenants: []TenantSeries{}, Shards: []ShardSeries{}}
	err := s.run(ctx, now, out)
	if err != nil {
		out.Error = err.Error()
	}
	return out, err
}

func (s *ShardSurvey) run(ctx context.Context, now time.Time, out *ShardReport) error {
	if s.MaxSeries < 1 || s.Replicas < 1 {
		return errors.New("the series of a shard and the replication factor must be positive")
	}
	if s.Day.Add(24*time.Hour).After(now) || s.Day.Before(now.Add(-s.Config.Retention)) {
		return fmt.Errorf("the source does not have the whole day %s: it is not over or older than hot_retention", out.Date)
	}
	if s.Config.HTTPClient == nil {
		s.Config.HTTPClient = sourceClient()
	}
	if s.retryDelay == 0 {
		s.retryDelay = time.Second
	}
	s.largest, s.total, s.inShards = nil, map[string]int64{}, map[string]int64{}
	// The other sources of the configuration count for the limits too.
	others := 0
	for _, other := range s.Config.Sources {
		if other.URL != s.URL {
			others++
		}
	}
	s.maxShards = min(catalog.MaxSources, catalog.MaxStreams/len(s.Config.Tenants)) - others
	if err := s.probeSelector(ctx); err != nil {
		return err
	}
	total := int64(0)
	for _, tenant := range s.Config.Tenants {
		counts, err := s.count(ctx, tenant, nil, "")
		if err != nil {
			return err
		}
		s.total[tenant] = counts.TotalSeries
		n := s.series(counts)
		out.Tenants, total = append(out.Tenants, TenantSeries{tenant, n}), total+n
	}
	if total == 0 {
		return fmt.Errorf("the source has no series on %s", out.Date)
	}
	return s.shards(ctx, out)
}

// shards measures the shards of the configured tree, or of a new one.
func (s *ShardSurvey) shards(ctx context.Context, out *ShardReport) error {
	tree, err := s.Tree, error(nil)
	if tree == nil {
		out.Proposed = true
		tree, err = s.grow(ctx, nil)
	} else {
		err = s.measure(ctx, tree)
	}
	if tree == nil {
		return err
	}
	out.Tree = tree
	for i, largest := range s.largest {
		out.Shards = append(out.Shards, ShardSeries{catalog.ShardID(s.SourceID, i), largest})
	}
	if err != nil {
		return err
	}
	if _, err := (catalog.ShardedSource{ID: s.SourceID, URLFingerprint: pack.Sum([]byte(s.URL)), Tree: tree}).Shards(); err != nil {
		return err
	}
	for tenant, total := range s.total {
		if difference := total - s.inShards[tenant]; max(difference, -difference) > total/100 {
			return fmt.Errorf("%w: tenant %s has %d, and %d in the shards", ErrUnstableCounts, tenant, total, s.inShards[tenant])
		}
	}
	tooLarge := 0
	for _, largest := range s.largest {
		if largest.Series > s.MaxSeries {
			tooLarge++
		}
	}
	if tooLarge > 0 {
		return fmt.Errorf("%w: %d of %d", ErrShardTooLarge, tooLarge, len(s.largest))
	}
	return nil
}

// probeSelector asks for the samples of a group that has no series, with the
// longest selector that the archiver uses. A source with a lower limit
// (-search.maxQueryLen) would refuse a group when a shard has to be divided.
func (s *ShardSurvey) probeSelector(ctx context.Context) error {
	var group seriesgroup.Group
	for prefixes := []string(nil); ; {
		prefixes = append(prefixes, fmt.Sprintf("vmtier_selector_probe_%06d_", len(prefixes)))
		groups, err := (&seriesgroup.Node{Label: seriesgroup.NameLabel, Prefixes: prefixes}).Groups()
		if err != nil {
			break
		}
		group = groups[0]
	}
	tenant, err := pack.ParseTenant(s.Config.Tenants[0])
	if err != nil {
		return err
	}
	if _, err := queryCounts(ctx, s.Config, s.source(), tenant, group, s.Day.UnixMilli(), s.Day.Add(time.Hour).UnixMilli(), "stale_samples_over_time"); err != nil {
		return fmt.Errorf("the source does not answer a query with a selector of %d bytes, which the archiver needs (-search.maxQueryLen must be 16KiB, the default, or more): %w", len(group.Selector()), err)
	}
	return nil
}

func (s *ShardSurvey) source() Source { return Source{ID: s.SourceID, URL: s.URL} }

func (s *ShardSurvey) count(ctx context.Context, tenant string, group seriesgroup.Group, focusLabel string) (*indexCounts, error) {
	id, err := pack.ParseTenant(tenant)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, maxStatisticsTime)
	defer cancel()
	counts, err := queryIndex(ctx, s.Config, s.source(), id, group, s.Day, focusLabel)
	if err != nil {
		return nil, fmt.Errorf("series counts of the source for tenant %s: %w", tenant, err)
	}
	return counts, nil
}

// series returns the number of series without their replicas.
func (s *ShardSurvey) series(counts *indexCounts) int64 {
	return (counts.TotalSeries + s.Replicas - 1) / s.Replicas
}

// part has the counts of one part of the source, and the tenant with the most
// series in it.
type part struct {
	largest TenantSeries
	counts  *indexCounts
	total   map[string]int64
}

// measure counts the series of the shards of a tree.
func (s *ShardSurvey) measure(ctx context.Context, tree *seriesgroup.Node) error {
	groups, err := tree.Groups()
	if err != nil {
		return err
	}
	for _, group := range groups {
		p, err := s.countPart(ctx, group)
		if err == nil {
			err = s.addShard(p)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *ShardSurvey) addShard(p part) error {
	if len(s.largest) >= s.maxShards {
		return fmt.Errorf("the source has more than %d shards: a configuration has at most %d sources and shards, and %d streams of a tenant and a source", s.maxShards, catalog.MaxSources, catalog.MaxStreams)
	}
	s.largest = append(s.largest, p.largest)
	for tenant, n := range p.total {
		s.inShards[tenant] += n
	}
	slog.Info("measured shard", "source", s.SourceID, "shard", len(s.largest)-1, "tenant", p.largest.Tenant, "series", p.largest.Series)
	return nil
}

func (s *ShardSurvey) countPart(ctx context.Context, group seriesgroup.Group) (part, error) {
	p := part{total: map[string]int64{}}
	for _, tenant := range s.Config.Tenants {
		counts, err := s.count(ctx, tenant, group, "")
		if err != nil {
			return p, err
		}
		p.total[tenant] = counts.TotalSeries
		if n := s.series(counts); p.counts == nil || n > p.largest.Series {
			p.largest, p.counts = TenantSeries{tenant, n}, counts
		}
	}
	return p, nil
}

// grow returns the tree that divides a group into shards, or nil if the group
// is one shard. The sizes of parts are estimates, so every part is counted. With
// an error it returns the tree as far as it is known.
func (s *ShardSurvey) grow(ctx context.Context, group seriesgroup.Group) (*seriesgroup.Node, error) {
	p, err := s.countPart(ctx, group)
	if err != nil {
		return nil, err
	}
	if p.largest.Series <= s.MaxSeries {
		return nil, s.addShard(p)
	}
	node, err := s.divide(ctx, group, p)
	if err != nil {
		return nil, fmt.Errorf("a shard with %d series of tenant %s cannot be divided (%s): %w", p.largest.Series, p.largest.Tenant, cmp.Or(describeGroup(group), "all series"), err)
	}
	return node, s.growBelow(ctx, group, node)
}

// growBelow replaces the leaves of a node by the trees that they need.
func (s *ShardSurvey) growBelow(ctx context.Context, group seriesgroup.Group, node *seriesgroup.Node) error {
	parts, err := group.Divide(&seriesgroup.Node{Label: node.Label, Prefixes: node.Prefixes})
	if err != nil {
		return err
	}
	for i, child := range []**seriesgroup.Node{&node.With, &node.Without} {
		if n := len(parts[i].Selector()); n > catalog.MaxShardSelectorBytes {
			return fmt.Errorf("the conditions of a shard need a selector of %d bytes; the limit is %d (%s)", n, catalog.MaxShardSelectorBytes, describeGroup(parts[i]))
		}
		if *child != nil {
			err = s.growBelow(ctx, parts[i], *child)
		} else {
			*child, err = s.grow(ctx, parts[i])
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// divide returns a tree for a part that is too large for a shard: by metric
// name, or by another label if it has one name. The tree of a source is
// permanent, so it prefers a label with few values, which change less, but
// enough of them for parts of equal size. A label is good enough if none of its
// values has more than half of the series of a shard.
func (s *ShardSurvey) divide(ctx context.Context, group seriesgroup.Group, p part) (*seriesgroup.Node, error) {
	target := s.MaxSeries * s.Replicas
	total := p.counts.TotalSeries
	names, err := s.values(ctx, p.largest.Tenant, group, seriesgroup.NameLabel, p.counts.SeriesByName, total)
	if err != nil {
		return nil, err
	}
	if node := divide(seriesgroup.NameLabel, names, sumOf(names), total, target); node != nil {
		return node, nil
	}
	enough := 4 * (total/target + 1)
	labels := slices.DeleteFunc(slices.Clone(p.counts.ValuesByLabel), func(l weighted) bool {
		return l.Name == seriesgroup.NameLabel || !seriesgroup.CanDivideBy(l.Name)
	})
	slices.SortFunc(labels, func(a, b weighted) int {
		if (a.Count >= enough) != (b.Count >= enough) {
			return cmp.Compare(b.Count, a.Count)
		}
		order := cmp.Compare(a.Count, b.Count)
		if a.Count < enough {
			order = -order
		}
		return cmp.Or(order, strings.Compare(a.Name, b.Name))
	})
	var best *seriesgroup.Node
	least := int64(math.MaxInt64)
	for _, label := range labels[:min(len(labels), maxSplitLabels)] {
		counts, err := s.count(ctx, p.largest.Tenant, group, label.Name)
		if err != nil {
			return nil, err
		}
		values, err := s.values(ctx, p.largest.Tenant, group, label.Name, counts.SeriesByValue, counts.withLabel(label.Name))
		if err != nil {
			return nil, err
		}
		node := divide(label.Name, values, sumOf(values), counts.TotalSeries, target)
		if node == nil {
			continue
		}
		most := counts.TotalSeries - sumOf(values)
		for _, v := range values {
			most = max(most, v.Count)
		}
		if most <= target/2 {
			return node, nil
		}
		if most < least {
			best, least = node, most
		}
	}
	if best == nil {
		return nil, errNoSplit
	}
	return best, nil
}

// values returns the values of a label with their series. The statistics count
// only the largest 1,000. Of values of the same size these are the first ones in
// their order, and they say nothing about the others. So a longer list comes
// from the source without counts, and its other values share the other series
// evenly. It returns nothing if the source does not list all values.
func (s *ShardSurvey) values(ctx context.Context, tenant string, group seriesgroup.Group, label string, counted []weighted, labelled int64) ([]weighted, error) {
	known := make(map[string]int64, len(counted))
	for _, v := range counted {
		known[v.Name] = v.Count
	}
	rest := labelled - sumOf(counted)
	values := slices.DeleteFunc(slices.Clone(counted), func(v weighted) bool { return v.Name == "" })
	if rest <= 0 {
		return values, nil
	}
	list, err := s.list(ctx, tenant, group, label)
	if err != nil || list == nil {
		return nil, err
	}
	list = slices.DeleteFunc(list, func(name string) bool { _, ok := known[name]; return ok })
	n := int64(len(list))
	for i, name := range list {
		if count := (int64(i)+1)*rest/n - int64(i)*rest/n; count > 0 {
			values = append(values, weighted{name, count})
		}
	}
	return values, nil
}

// list returns all values of a label, or nothing if the source cuts the list.
// The source does not list the values of very many series, or not in time; the
// list is then that of all series, without the values that the conditions of
// the group rule out.
func (s *ShardSurvey) list(ctx context.Context, tenant string, group seriesgroup.Group, label string) ([]string, error) {
	id, err := pack.ParseTenant(tenant)
	if err != nil {
		return nil, err
	}
	lists := windowAudit{cfg: s.Config, source: s.source(), tenant: id, start: s.Day.UnixMilli(), end: s.Day.Add(24 * time.Hour).UnixMilli(), retryDelay: s.retryDelay}
	if len(group) > 0 {
		values, whole, err := lists.labelValues(ctx, label, group.Selector(), 0)
		if err == nil && whole {
			return values, nil
		}
	}
	values, whole, err := lists.labelValues(ctx, label, "", 0)
	if err != nil {
		return nil, fmt.Errorf("values of label %s: %w", label, err)
	}
	if !whole {
		slog.Warn("the source lists too many values of a label; the survey does not use it", "label", label, "values", len(values))
		return nil, nil
	}
	conditions := slices.DeleteFunc(slices.Clone(group), func(c seriesgroup.Condition) bool { return c.Label != label })
	return slices.DeleteFunc(values, func(v string) bool { return !conditions.Matches(map[string]string{label: v}) }), nil
}

// describeGroup names the conditions of a group for a message.
func describeGroup(group seriesgroup.Group) string {
	var conditions []string
	for _, c := range group {
		verb := "starts with"
		if c.Negated {
			verb = "does not start with"
		}
		conditions = append(conditions, fmt.Sprintf("%s %s %q", c.Label, verb, c.Prefixes))
	}
	return strings.Join(conditions, ", ")
}
