package archive

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

// packSink receives the packs of a window. Packs are emitted before their
// group is verified, so the sink holds them apart until keep.
type packSink struct {
	// begin starts an attempt at one group and drops the packs that were
	// emitted since the last keep.
	begin func()
	emit  func(*pack.Index, []byte) error
	// keep adds the emitted packs to the window: their group is verified.
	keep func() error
}

// GroupHints keeps the groups of series that the windows of each stream were
// built from, so that the next window or attempt starts with them. They save
// time only: any groups of a tree give a complete window. The zero value is
// ready to use, and a nil one keeps nothing.
type GroupHints struct {
	mu      sync.Mutex
	streams map[string]groupPlan
}

// groupPlan is what one attempt at a window leaves for the next.
type groupPlan struct {
	groups []plannedGroup
	// refused has the selectors of groups that exceeded a limit, with the
	// number of windows for which no groups are merged into them.
	refused map[string]int
}

// plannedGroup is a group of series and what is known of its size.
type plannedGroup struct {
	seriesgroup.Group
	// load is the share of the limits that the group used when it was
	// verified last. It has a meaning only if known is true.
	load  float64
	known bool
}

// get returns the plan of a stream: at first one group with every series.
func (h *GroupHints) get(stream string) groupPlan {
	if h != nil {
		h.mu.Lock()
		defer h.mu.Unlock()
		if plan := h.streams[stream]; len(plan.groups) > 0 {
			return groupPlan{groups: slices.Clone(plan.groups), refused: maps.Clone(plan.refused)}
		}
	}
	return groupPlan{groups: []plannedGroup{{}}, refused: map[string]int{}}
}

// set replaces the plan of a stream. One without groups makes it start again
// with one group.
func (h *GroupHints) set(stream string, plan groupPlan) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.streams == nil {
		h.streams = map[string]groupPlan{}
	}
	h.streams[stream] = plan
}

const (
	// maxWindowExports bounds the exports of one attempt, also those of the
	// groups that are split.
	maxWindowExports = 4 * catalog.MaxPacksPerWindow
	// maxMergedLoad is the largest load of merged groups. The rest is left for
	// growth, so that the next windows do not exceed a limit again.
	maxMergedLoad = 0.6
	// maxMergedUnverified bounds the groups that are merged on a guess.
	maxMergedUnverified = 16
	// refusedWindows is the number of windows after which a group that
	// exceeded a limit can be tried again.
	refusedWindows = 24
	// recentGroups is the number of groups whose loads give the guess.
	recentGroups = 4
)

var errTooManyExports = fmt.Errorf("the window needs more than %d exports", maxWindowExports)

// buildVerifiedPacks builds and verifies the packs of one window. It exports
// and verifies one group of series after the other (ADR 0039). A group that
// exceeds a limit is split, and its parts take its place; the packs that it
// emitted are not kept. Parts that prove much smaller than the limits are
// merged again: those that are left at once, and the verified ones for the next
// window. Every other failure fails the window. The window is complete only if
// the error is nil: then the sink has kept the packs of every group, and the
// groups have every series once.
func buildVerifiedPacks(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, start, end int64, sink packSink) (windowBuild, error) {
	stream := tenant.String() + "\x00" + source.ID
	w := windowGroups{plan: cfg.Groups.get(stream)}
	total := windowBuild{normalized: cfg.Normalization != NormalizeOff}
	err := w.build(ctx, cfg, source, tenant, start, end, sink, &total)
	cfg.Groups.set(stream, w.next(err))
	return total, err
}

// windowGroups is the work of one attempt at a window.
type windowGroups struct {
	plan groupPlan
	// done has the verified groups. Those of plan.groups are left. Together
	// they are the leaves of a tree in its order.
	done []plannedGroup
}

func (w *windowGroups) build(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, start, end int64, sink packSink, total *windowBuild) error {
	for len(w.plan.groups) > 0 {
		if total.packs >= catalog.MaxPacksPerWindow {
			return fmt.Errorf("%w: %d packs, with groups of series left", pack.ErrPackLimit, total.packs)
		}
		if total.exports >= maxWindowExports {
			return errTooManyExports
		}
		w.mergeUnverified()
		group := w.plan.groups[0].Group
		total.exports++
		build, err := buildGroup(ctx, cfg, source, tenant, group, start, end, catalog.MaxPacksPerWindow-total.packs, sink)
		if err != nil {
			parts, splitErr := splitTooLarge(ctx, cfg, source, tenant, group, start, end, err)
			if splitErr != nil {
				total.add(build)
				return splitErr
			}
			w.split(parts)
			slog.Info("split a group of series that exceeds a limit", "tenant", tenant.String(), "source", source.ID, "start_ms", start, "end_ms", end, "parts", len(parts), "groups", len(w.done)+len(w.plan.groups), "error", err)
			continue
		}
		if err := sink.keep(); err != nil {
			return err
		}
		build.load, err = groupLoad(cfg, build)
		if err != nil {
			return err
		}
		total.add(build)
		w.done = append(w.done, plannedGroup{Group: group, load: build.load, known: true})
		w.plan.groups = w.plan.groups[1:]
	}
	return nil
}

// split puts the parts of the next group in its place.
func (w *windowGroups) split(parts []seriesgroup.Group) {
	w.plan.refused[w.plan.groups[0].Selector()] = refusedWindows
	planned := make([]plannedGroup, 0, len(parts)+len(w.plan.groups)-1)
	for _, part := range parts {
		planned = append(planned, plannedGroup{Group: part})
	}
	w.plan.groups = append(planned, w.plan.groups[1:]...)
}

// mergeUnverified merges the next group with the parts of the same node that
// follow it, if groups of the size of those that were verified last would stay
// within the limits together. A split does not know how many series fit into
// one export, so its parts can be far too small. A wrong guess costs one export.
// Groups whose size is known are left alone: they were merged before.
func (w *windowGroups) mergeUnverified() {
	if len(w.done) == 0 {
		return
	}
	load := 0.0
	for _, g := range w.done[max(0, len(w.done)-recentGroups):] {
		load = max(load, g.load)
	}
	for n := min(maxMergedUnverified, len(w.plan.groups)); n > 1; n-- {
		if load*float64(n) > maxMergedLoad || slices.ContainsFunc(w.plan.groups[:n], func(g plannedGroup) bool { return g.known }) {
			continue
		}
		// Only the parts of one node become one group.
		merged := w.merge(w.plan.groups[:n], func(plannedGroup) bool { return true })
		if len(merged) == 1 {
			w.plan.groups = append(merged, w.plan.groups[n:]...)
			return
		}
	}
}

// next returns the plan for the next attempt or window. The verified groups
// are merged where their loads allow it.
func (w *windowGroups) next(err error) groupPlan {
	done := w.merge(w.done, func(g plannedGroup) bool { return g.load <= maxMergedLoad })
	if errors.Is(err, pack.ErrPackLimit) || errors.Is(err, errTooManyExports) {
		if len(done) == len(w.done) {
			// Only other groups can need fewer packs.
			return groupPlan{}
		}
	}
	if err == nil {
		for selector, windows := range w.plan.refused {
			if windows <= 1 {
				delete(w.plan.refused, selector)
			} else {
				w.plan.refused[selector] = windows - 1
			}
		}
	}
	return groupPlan{groups: append(done, w.plan.groups...), refused: w.plan.refused}
}

// merge merges the two sides of a node as long as allowed permits the result,
// and never into a group that exceeded a limit. The groups are in the order of
// their tree, so the sides of a node without other leaves are neighbors.
func (w *windowGroups) merge(groups []plannedGroup, allowed func(plannedGroup) bool) []plannedGroup {
	var out []plannedGroup
	for _, g := range groups {
		for len(out) > 0 {
			last := out[len(out)-1]
			node, ok := seriesgroup.Merge(last.Group, g.Group)
			merged := plannedGroup{Group: node, load: last.load + g.load, known: last.known && g.known}
			if !ok || w.plan.refused[node.Selector()] > 0 || !allowed(merged) {
				break
			}
			g, out = merged, out[:len(out)-1]
		}
		out = append(out, g)
	}
	return out
}

// groupLoad returns the largest share of a limit that a verified group used. The
// limits of the source are not known. A group in the exported form of a
// normalized window counts as full: merged with others it would take their
// normalized form as well.
func groupLoad(cfg Config, build windowBuild) (float64, error) {
	limits, err := pack.EffectiveLimits(cfg.PackLimits)
	if err != nil {
		return 0, err
	}
	if build.fallback {
		return 1, nil
	}
	share := func(used, limit int64) float64 { return float64(used) / float64(limit) }
	load := max(share(build.countBytes, maxCountBytes), share(int64(build.samples), int64(cfg.MaxSamples)))
	if !build.normalized {
		return max(load, share(int64(build.stats.PhysicalSamples), int64(cfg.MaxSamples)), share(build.stats.NativeInputBytes, limits.MaxInputBytes)), nil
	}
	return max(load,
		share(build.stats.RetainedBytes, limits.MaxInputBytes),
		share(build.rawBytes, maxOracleBytes),
		share(int64(build.stats.PhysicalSamples), limits.MaxReadRows),
		share(build.stats.NativeInputBytes, limits.MaxReadBytes),
	), nil
}

// add adds the result of one group to that of the window.
func (b *windowBuild) add(group windowBuild) {
	b.stats.NativeInputBytes += group.stats.NativeInputBytes
	b.stats.PhysicalSamples += group.stats.PhysicalSamples
	b.stats.Records += group.stats.Records
	b.stats.StoredSamples += group.stats.StoredSamples
	b.stats.StoredBlocks += group.stats.StoredBlocks
	b.samples += group.samples
	b.rawBytes = max(b.rawBytes, group.rawBytes)
	b.normalized = b.normalized && group.normalized
	b.fallback = b.fallback || group.fallback
	b.packs += group.packs
	b.groups++
	b.countBytes = max(b.countBytes, group.countBytes)
	b.load = max(b.load, group.load)
}

// splitTooLarge returns the parts of a group whose build failed with err. It
// returns an error if err is not a limit that depends on the number of series,
// or if the group cannot be split.
func splitTooLarge(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, group seriesgroup.Group, start, end int64, err error) ([]seriesgroup.Group, error) {
	if !errors.Is(err, pack.ErrTooLarge) {
		return nil, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	parts, splitErr := splitGroup(ctx, cfg, source, tenant, group, start, end)
	if splitErr != nil {
		return nil, fmt.Errorf("%w; its series cannot be split: %w", err, splitErr)
	}
	return parts, nil
}
