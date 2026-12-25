package archive

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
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

// ErrShardTooLarge reports shards with more series than wanted.
var ErrShardTooLarge = errors.New("shards have more series than -max-series")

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

	largest []TenantSeries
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

// Run measures the shards. The report has what was measured until an error.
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
	if s.Day.After(now) || s.Day.Before(now.Add(-s.Config.Retention)) {
		return fmt.Errorf("the source does not have the whole day %s: it is in the future or older than hot_retention", out.Date)
	}
	if s.Config.HTTPClient == nil {
		s.Config.HTTPClient = sourceClient()
	}
	s.largest = nil
	if err := s.probeSelector(ctx); err != nil {
		return err
	}
	total := int64(0)
	for _, tenant := range s.Config.Tenants {
		counts, err := s.count(ctx, tenant, nil)
		if err != nil {
			return err
		}
		n := s.series(counts)
		out.Tenants, total = append(out.Tenants, TenantSeries{tenant, n}), total+n
	}
	if total == 0 {
		return fmt.Errorf("the source has no series on %s", out.Date)
	}
	tree, err := s.Tree, error(nil)
	if tree == nil {
		out.Proposed = true
		tree, err = s.grow(ctx, nil)
	} else {
		err = s.measure(ctx, tree)
	}
	sharded := catalog.ShardedSource{ID: s.SourceID, URLFingerprint: pack.Sum([]byte(s.URL)), Tree: tree}
	if err != nil || tree == nil {
		return err
	}
	shards, err := sharded.Shards()
	if err != nil {
		return err
	}
	out.Tree = tree
	tooLarge := 0
	for i, shard := range shards {
		out.Shards = append(out.Shards, ShardSeries{shard.ID, s.largest[i]})
		if s.largest[i].Series > s.MaxSeries {
			tooLarge++
		}
	}
	if tooLarge > 0 {
		return fmt.Errorf("%w: %d of %d", ErrShardTooLarge, tooLarge, len(shards))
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
		return fmt.Errorf("the source does not answer a query with a selector of %d bytes (-search.maxQueryLen must be 16KiB, the default, at least): %w", len(group.Selector()), err)
	}
	return nil
}

func (s *ShardSurvey) source() Source { return Source{ID: s.SourceID, URL: s.URL} }

func (s *ShardSurvey) count(ctx context.Context, tenant string, group seriesgroup.Group) (*indexCounts, error) {
	id, err := pack.ParseTenant(tenant)
	if err != nil {
		return nil, err
	}
	counts, err := queryIndex(ctx, s.Config, s.source(), id, group, s.Day, "")
	if err != nil {
		return nil, fmt.Errorf("series counts of the source for tenant %s: %w", tenant, err)
	}
	return counts, nil
}

// series returns the number of series without their replicas.
func (s *ShardSurvey) series(counts *indexCounts) int64 {
	return (counts.TotalSeries + s.Replicas - 1) / s.Replicas
}

// largestTenant is the tenant with the most series in a group.
type largestTenant struct {
	TenantSeries
	counts *indexCounts
}

// measure counts the series of the shards of a tree.
func (s *ShardSurvey) measure(ctx context.Context, tree *seriesgroup.Node) error {
	groups, err := tree.Groups()
	if err != nil {
		return err
	}
	for _, group := range groups {
		largest, err := s.largestOf(ctx, group)
		if err != nil {
			return err
		}
		s.addShard(largest.TenantSeries)
	}
	return nil
}

func (s *ShardSurvey) addShard(largest TenantSeries) {
	s.largest = append(s.largest, largest)
	slog.Info("measured shard", "source", s.SourceID, "shard", len(s.largest)-1, "tenant", largest.Tenant, "series", largest.Series)
}

func (s *ShardSurvey) largestOf(ctx context.Context, group seriesgroup.Group) (largestTenant, error) {
	var largest largestTenant
	for _, tenant := range s.Config.Tenants {
		counts, err := s.count(ctx, tenant, group)
		if err != nil {
			return largest, err
		}
		if n := s.series(counts); largest.counts == nil || n > largest.Series {
			largest = largestTenant{TenantSeries{tenant, n}, counts}
		}
	}
	return largest, nil
}

// grow returns the tree that divides a group into shards, or nil if the group
// is one shard. The statistics leave names and values out of long lists, so
// every part is measured again.
func (s *ShardSurvey) grow(ctx context.Context, group seriesgroup.Group) (*seriesgroup.Node, error) {
	largest, err := s.largestOf(ctx, group)
	if err != nil {
		return nil, err
	}
	if largest.Series <= s.MaxSeries {
		s.addShard(largest.TenantSeries)
		return nil, nil
	}
	if len(s.largest) >= catalog.MaxSources {
		return nil, fmt.Errorf("the source needs more than %d shards of %d series", catalog.MaxSources, s.MaxSeries)
	}
	tenant, err := pack.ParseTenant(largest.Tenant)
	if err != nil {
		return nil, err
	}
	node, err := divideCounted(ctx, s.Config, s.source(), tenant, group, s.Day, largest.counts, s.MaxSeries*s.Replicas)
	if err != nil {
		return nil, fmt.Errorf("a shard with %d series of tenant %s cannot be divided (%s): %w", largest.Series, largest.Tenant, cmp.Or(describeGroup(group), "all series"), err)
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
