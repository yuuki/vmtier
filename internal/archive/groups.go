package archive

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	streams map[string][]seriesgroup.Group
}

// get returns the groups of a stream: at first one group with every series.
func (h *GroupHints) get(stream string) []seriesgroup.Group {
	if h != nil {
		h.mu.Lock()
		defer h.mu.Unlock()
		if groups := h.streams[stream]; len(groups) > 0 {
			return slices.Clone(groups)
		}
	}
	return []seriesgroup.Group{nil}
}

// set replaces the groups of a stream. No groups make it start again with one.
func (h *GroupHints) set(stream string, groups []seriesgroup.Group) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.streams == nil {
		h.streams = map[string][]seriesgroup.Group{}
	}
	h.streams[stream] = slices.Clone(groups)
}

// maxWindowGroups bounds the groups of a window. Each group with series needs
// a pack. A split adds a group at least, so this also bounds the exports that
// fail before a window is complete.
const maxWindowGroups = catalog.MaxPacksPerWindow

var errTooManyGroups = fmt.Errorf("the window needs more than %d groups of series", maxWindowGroups)

// buildVerifiedPacks builds and verifies the packs of one window. It exports
// and verifies one group of series after the other (ADR 0039). A group that
// exceeds a limit is split, and its parts take its place; the packs that it
// emitted are not kept. Every other failure fails the window. The window is
// complete only if the error is nil: then the sink has kept the packs of every
// group, and the groups have every series once.
func buildVerifiedPacks(ctx context.Context, cfg Config, source Source, tenant pack.Tenant, start, end int64, sink packSink) (windowBuild, error) {
	stream := tenant.String() + "\x00" + source.ID
	total := windowBuild{normalized: cfg.Normalization != NormalizeOff}
	todo := cfg.Groups.get(stream)
	var done []seriesgroup.Group
	for len(todo) > 0 {
		group := todo[0]
		total.exports++
		if total.packs >= catalog.MaxPacksPerWindow {
			// Larger groups may need fewer packs.
			cfg.Groups.set(stream, nil)
			return total, fmt.Errorf("archive window exceeds the limit of %d packs with groups of series left", catalog.MaxPacksPerWindow)
		}
		build, err := buildGroup(ctx, cfg, source, tenant, group, start, end, catalog.MaxPacksPerWindow-total.packs, sink)
		if err != nil {
			if errors.Is(err, pack.ErrPackLimit) {
				// As above.
				cfg.Groups.set(stream, nil)
			}
			parts, splitErr := splitTooLarge(ctx, cfg, source, tenant, group, start, end, err)
			if splitErr != nil {
				total.add(build)
				return total, splitErr
			}
			todo = append(parts, todo[1:]...)
			if len(done)+len(todo) > maxWindowGroups {
				cfg.Groups.set(stream, nil)
				return total, fmt.Errorf("%w: %w", errTooManyGroups, err)
			}
			cfg.Groups.set(stream, append(slices.Clone(done), todo...))
			slog.Info("split a group of series that exceeds a limit", "tenant", tenant.String(), "source", source.ID, "start_ms", start, "end_ms", end, "parts", len(parts), "groups", len(done)+len(todo), "error", err)
			continue
		}
		if err := sink.keep(); err != nil {
			return total, err
		}
		total.add(build)
		done, todo = append(done, group), todo[1:]
	}
	return total, nil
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
