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
	// emitted since the last keep. whole reports that the group has every
	// series of the window.
	begin func(whole bool)
	emit  func(*pack.Index, []byte) error
	// keep adds the emitted packs to the window: their group is verified.
	keep func() error
	// packs returns how many packs the window has for the kept groups. A nil
	// one counts the emitted packs.
	packs func() int
}

// packJoiner is a sink between the builder and next. It joins small packs of
// verified groups into one, so that a window has fewer objects: a pack has at
// most 10,000 series, and the last one of a group is usually not full. Every
// pack but the last of a group goes to next at once. The last one waits until
// its group is verified, and then for the packs of the groups that follow.
// Between two calls the joiner holds at most two packs.
type packJoiner struct {
	next   packSink
	limits pack.Limits
	memory *MemoryStats
	// joined has the last packs of verified groups.
	joined pack.Joiner
	// held is the last pack of the group that is being built.
	held     *pack.Index
	heldData []byte
	// kept counts the packs of verified groups in next, and emitted those of
	// the group that is being built.
	kept, emitted int
	// whole is set if no other group follows: no pack waits.
	whole bool
}

func (j *packJoiner) sink() packSink {
	return packSink{begin: j.begin, emit: j.emit, keep: j.keep, packs: j.packs}
}

func (j *packJoiner) begin(whole bool) {
	j.held, j.heldData, j.emitted, j.whole = nil, nil, 0, whole
	j.next.begin(whole)
	j.observe()
}

// observe reports the packs that the joiner holds.
func (j *packJoiner) observe() {
	n := j.joined.MemoryBytes()
	if j.held != nil {
		n += int64(cap(j.heldData)) + pack.IndexMemoryEstimate(j.held)
	}
	j.memory.setWaiting(n)
}

func (j *packJoiner) emit(idx *pack.Index, data []byte) error {
	if !j.whole {
		idx, j.held = j.held, idx
		data, j.heldData = j.heldData, data
		j.observe()
	}
	if idx == nil {
		return nil
	}
	if err := j.next.emit(idx, data); err != nil {
		return err
	}
	j.emitted++
	return nil
}

func (j *packJoiner) keep() error {
	defer j.observe()
	if err := j.next.keep(); err != nil {
		return err
	}
	j.kept += j.emitted
	idx, data := j.held, j.heldData
	j.held, j.heldData, j.emitted = nil, nil, 0
	if idx == nil {
		return nil
	}
	added, err := j.joined.Add(idx, data, j.limits)
	if err != nil || added {
		return err
	}
	if err := j.finish(); err != nil {
		return err
	}
	_, err = j.joined.Add(idx, data, j.limits)
	return err
}

// finish passes the joined pack on. The window is complete only after it.
func (j *packJoiner) finish() error {
	if j.joined.Empty() {
		return nil
	}
	idx, data, err := j.joined.Finish(j.limits)
	j.observe()
	if err != nil {
		return err
	}
	j.next.begin(false)
	if err := j.next.emit(idx, data); err != nil {
		return err
	}
	j.kept++
	return j.next.keep()
}

func (j *packJoiner) packs() int {
	if j.joined.Empty() {
		return j.kept
	}
	return j.kept + 1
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
	// refused has the selectors of groups that failed, with the number of
	// complete builds during which no groups are merged into them.
	refused map[string]int
	// maxLoad is the largest load of merged groups if it is not zero. A merged
	// group that failed below maxMergedLoad has shown that the source has a
	// limit that the load does not see. After raiseIn complete builds it is
	// raised, and patience is the raiseIn that follows.
	maxLoad           float64
	raiseIn, patience int
	// noGuess is set after a failed guess, until a build is complete.
	noGuess bool
}

// mergeLimit is the largest load of groups that are merged.
func (p *groupPlan) mergeLimit() float64 {
	if p.maxLoad > 0 {
		return min(p.maxLoad, maxMergedLoad)
	}
	return maxMergedLoad
}

// plannedGroup is a group of series and what is known of its size.
type plannedGroup struct {
	seriesgroup.Group
	// load is the share of the limits that the group used when it was
	// verified last. It has a meaning only if known is true.
	load  float64
	known bool
	// parts has the groups that were merged into this one. They come back if
	// it fails, so a merge never makes a window fail for good. They are
	// forgotten when it is verified.
	parts []plannedGroup
}

func (g plannedGroup) leaves() []plannedGroup {
	if len(g.parts) == 0 {
		return []plannedGroup{g}
	}
	return g.parts
}

// get returns the plan of a stream: at first one group with every series of its
// source, which is a shard or everything.
func (h *GroupHints) get(stream string, source Source) groupPlan {
	if h != nil {
		h.mu.Lock()
		defer h.mu.Unlock()
		if plan := h.streams[stream]; len(plan.groups) > 0 {
			plan.groups, plan.refused = slices.Clone(plan.groups), maps.Clone(plan.refused)
			return plan
		}
	}
	return groupPlan{groups: []plannedGroup{{Group: source.Shard}}, refused: map[string]int{}}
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
	// minMergedLoad keeps a learned limit above zero, so that it can be raised.
	minMergedLoad = 1e-6
	// maxMergedLoadFull applies after an attempt that ran out of packs, when
	// fewer groups are worth more than room for growth.
	maxMergedLoadFull = 0.9
	// refusedWindows is the number of complete builds after which a group that
	// failed can be tried again.
	refusedWindows = 24
	// maxPatience bounds the time between two tries of larger groups.
	maxPatience = 64 * refusedWindows
	// recentGroups is the number of groups whose loads give the guess.
	recentGroups = 4
)

// errMergedNotNormalizable reports that a merged group would need the exported
// form for the sake of one series.
var errMergedNotNormalizable = errors.New("a merged group of series is not normalizable")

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
	w := windowGroups{plan: cfg.Groups.get(stream, source), maxGuess: maxMergedUnverified}
	total := windowBuild{normalized: cfg.Normalization != NormalizeOff}
	err := w.build(ctx, cfg, source, tenant, start, end, sink, &total)
	cfg.Groups.set(stream, w.next(err, ctx.Err() != nil))
	return total, err
}

// windowGroups is the work of one attempt at a window.
type windowGroups struct {
	plan groupPlan
	// done has the verified groups. Those of plan.groups are left. Together
	// they are the leaves of a tree in its order.
	done []plannedGroup
	// maxGuess bounds the groups that are merged on a guess. A wrong guess of n
	// groups sets it to n/2, but not below 2, and each right one raises it by one.
	maxGuess int
	// lowered is set when this attempt has lowered plan.maxLoad.
	lowered bool
	// exporting is set while the next group is exported and verified. Other
	// failures say nothing about it.
	exporting bool
}

func (w *windowGroups) build(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, start, end int64, sink packSink, total *windowBuild) error {
	for len(w.plan.groups) > 0 {
		packs := total.packs
		if sink.packs != nil {
			packs = sink.packs()
		}
		if packs >= catalog.MaxPacksPerWindow {
			return fmt.Errorf("%w: %d packs, with groups of series left", pack.ErrPackLimit, packs)
		}
		if total.exports >= maxWindowExports {
			return errTooManyExports
		}
		w.mergeUnverified()
		group, merged := w.plan.groups[0].Group, len(w.plan.groups[0].parts) > 0
		total.exports++
		w.exporting = true
		build, err := buildGroup(ctx, cfg, source, tenant, group, start, end, catalog.MaxPacksPerWindow-packs, !merged, sink)
		if merged && ctx.Err() == nil && (errors.Is(err, pack.ErrTooLarge) || errors.Is(err, errMergedNotNormalizable)) {
			w.unmerge(err)
			slog.Info("took a merged group of series apart", "tenant", tenant.String(), "source", source.ID, "start_ms", start, "end_ms", end, "groups", len(w.done)+len(w.plan.groups), "error", err)
			continue
		}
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
		w.exporting = false
		build.load, err = groupLoad(cfg, build)
		if err != nil {
			return err
		}
		total.add(build)
		if merged && !w.plan.groups[0].known {
			w.maxGuess = min(w.maxGuess+1, maxMergedUnverified)
		}
		w.done = append(w.done, plannedGroup{Group: group, load: build.load, known: true})
		w.plan.groups = w.plan.groups[1:]
		// This can upload a pack that waited for the group.
		if err := sink.keep(); err != nil {
			return err
		}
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

// unmerge puts the parts of the next group back in its place after it failed.
// If their loads were known, the source has a limit that the loads do not
// show, and other groups that were merged to this size would fail as well.
func (w *windowGroups) unmerge(err error) {
	failed := w.plan.groups[0]
	w.plan.refused[failed.Selector()] = refusedWindows
	switch {
	case !failed.known:
		w.maxGuess = max(2, len(failed.parts)/2)
	case errors.Is(err, pack.ErrTooLarge):
		w.lowerMaxLoad(failed.load * 0.7)
	}
	w.takeApart()
}

// takeApart restores the parts of all groups that are left, and merges those of
// known size again as far as it is still allowed.
func (w *windowGroups) takeApart() {
	var parts []plannedGroup
	for _, g := range w.plan.groups {
		parts = append(parts, g.leaves()...)
	}
	w.plan.groups = w.mergeKnown(parts, w.plan.mergeLimit())
}

func (w *windowGroups) lowerMaxLoad(load float64) {
	w.plan.maxLoad = max(minMergedLoad, min(load, w.plan.mergeLimit()))
	if !w.lowered {
		w.lowered = true
		w.plan.patience = min(max(refusedWindows, 2*w.plan.patience), maxPatience)
	}
	w.plan.raiseIn = w.plan.patience
}

// mergeUnverified merges the next group with the parts of the same node that
// follow it, if groups of the size of those that were verified last would stay
// within the limits together. A split does not know how many series fit into
// one export, so its parts can be far too small. A wrong guess costs an export
// and halves the next guess. Groups whose size is known are left alone: they
// were merged before.
func (w *windowGroups) mergeUnverified() {
	if len(w.done) == 0 || w.plan.noGuess {
		return
	}
	load := 0.0
	for _, g := range w.done[max(0, len(w.done)-recentGroups):] {
		load = max(load, g.load)
	}
	for n := min(w.maxGuess, len(w.plan.groups)); n > 1; n-- {
		if load*float64(n) > w.plan.mergeLimit() || slices.ContainsFunc(w.plan.groups[:n], func(g plannedGroup) bool { return g.known }) {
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
// are merged where their loads allow it. interrupted reports that the attempt
// ended at its deadline or with the process, which says nothing about a group.
func (w *windowGroups) next(err error, interrupted bool) groupPlan {
	switch {
	case err == nil:
		w.completed()
	case errors.Is(err, pack.ErrPackLimit) || errors.Is(err, errTooManyExports):
		done := w.mergeKnown(w.done, max(w.plan.mergeLimit(), maxMergedLoadFull))
		if len(done) == len(w.done) && errors.Is(err, pack.ErrPackLimit) {
			// Only other groups can need fewer packs.
			return groupPlan{}
		}
		w.plan.groups = append(done, w.plan.groups...)
		return w.plan
	case w.exporting && !interrupted && len(w.plan.groups) > 0 && len(w.plan.groups[0].parts) > 0:
		// The parts may not have this error, for example a timeout of one
		// query. No group is larger than a verified one in the next attempt,
		// so that not each of them has to fail once.
		w.plan.refused[w.plan.groups[0].Selector()] = refusedWindows
		w.plan.noGuess = true
		largest := 0.0
		for _, g := range slices.Concat(w.done, w.plan.groups) {
			for _, leaf := range g.leaves() {
				if leaf.known && leaf.load < 1 {
					largest = max(largest, leaf.load)
				}
			}
		}
		w.lowerMaxLoad(largest)
		w.takeApart()
	}
	w.plan.groups = append(w.mergeKnown(w.done, w.plan.mergeLimit()), w.plan.groups...)
	return w.plan
}

// completed counts down to the next try of larger groups.
func (w *windowGroups) completed() {
	w.plan.noGuess = false
	for selector, builds := range w.plan.refused {
		if builds <= 1 {
			delete(w.plan.refused, selector)
		} else {
			w.plan.refused[selector] = builds - 1
		}
	}
	if w.plan.maxLoad == 0 {
		return
	}
	if w.plan.raiseIn--; w.plan.raiseIn <= 0 {
		w.plan.raiseIn = w.plan.patience
		if w.plan.maxLoad *= 1.5; w.plan.maxLoad >= maxMergedLoad {
			w.plan.maxLoad = 0
		}
	}
}

// mergeKnown merges groups of known size up to a load.
func (w *windowGroups) mergeKnown(groups []plannedGroup, limit float64) []plannedGroup {
	return w.merge(groups, func(g plannedGroup) bool { return g.known && g.load <= limit })
}

// merge merges the two sides of a node as long as allowed permits the result,
// and never into a group that failed. The groups are in the order of
// their tree, so the sides of a node without other leaves are neighbors.
func (w *windowGroups) merge(groups []plannedGroup, allowed func(plannedGroup) bool) []plannedGroup {
	var out []plannedGroup
	for _, g := range groups {
		for len(out) > 0 {
			last := out[len(out)-1]
			node, ok := seriesgroup.Merge(last.Group, g.Group)
			merged := plannedGroup{Group: node, load: last.load + g.load, known: last.known && g.known, parts: slices.Concat(last.leaves(), g.leaves())}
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
	// longSampleBytes is a long sample in the raw response.
	const longSampleBytes = 38
	share := func(used, limit int64) float64 { return float64(used) / float64(limit) }
	load := max(share(build.countBytes, maxCountBytes), share(int64(build.samples), int64(cfg.MaxSamples)))
	if !build.normalized {
		return max(load,
			share(int64(build.stats.PhysicalSamples), int64(cfg.MaxSamples)),
			share(build.stats.NativeInputBytes, limits.MaxInputBytes),
			// Only a normalized build measures the raw response.
			share(int64(build.samples)*longSampleBytes+build.countBytes, maxOracleBytes),
		), nil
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
	b.stats.RetainedBytes = max(b.stats.RetainedBytes, group.stats.RetainedBytes)
	b.samples += group.samples
	b.rawBytes = max(b.rawBytes, group.rawBytes)
	b.normalized = b.normalized && group.normalized
	b.fallback = b.fallback || group.fallback
	b.packs += group.packs
	b.series += group.series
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
