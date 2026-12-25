package archive

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
)

// HistoryWindow identifies an explicitly confirmed empty interval.
type HistoryWindow struct {
	Tenant string `json:"tenant"`
	Source string `json:"source"`
	Start  int64  `json:"start_ms"`
}

// errShardedHistory refuses the import of restored history for a source with
// shards (ADR 0039): the shards share one restored URL.
var errShardedHistory = errors.New("history import does not support a source with shards")

// ValidateHistoryRange checks static constraints and age. Restoration
// retention applies to pending windows only, since a committed prefix can
// expire between invocations.
func (c Config) ValidateHistoryRange(now time.Time) error {
	if err := c.validateConfig(); err != nil {
		return err
	}
	if c.EndMS > now.Add(-c.Age).UnixMilli() {
		return errors.New("history end is younger than archive age")
	}
	return nil
}

// ImportGeneration uses the live contract but reads exclusively from the
// selected restore. The caller owns the catalog lock and plan binding.
func (a *Archiver) ImportGeneration(ctx context.Context, restored Config, empty map[HistoryWindow]bool) error {
	live, err := a.passConfig()
	if err != nil {
		return err
	}
	if err = restored.ValidateHistoryRange(time.Now()); err != nil {
		return err
	}
	if restored.Window != live.Window || restored.Age != live.Age || restored.CoverageStart != live.CoverageStart || a.WindowTimeout <= 0 {
		return errors.New("invalid historical timing policy")
	}
	state, err := a.Catalog.Status(ctx)
	if err != nil {
		return err
	}
	if err := checkHistoryContract(state.Contract, live, restored); err != nil {
		return err
	}
	sources := map[string]Source{}
	for _, source := range restored.Sources {
		sources[source.ID] = source
	}
	start := restored.EndMS
	for _, st := range state.Coverage {
		start = min(start, st.End)
		if st.End < restored.StartMS || st.End > restored.EndMS || sources[st.SourceID].ID == "" {
			return errors.New("generation does not match current stream coverage")
		}
	}
	live.Retention = restored.Retention
	// A redirect must not silently change the planned source.
	client := *live.HTTPClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	live.HTTPClient = &client
	generation := state.Generation
	w := live.Window.Milliseconds()
	// Drain the oldest window across all streams before starting the next.
	// After a partial pass some streams may already be ahead.
	for ; start < restored.EndMS; start += w {
		for i := range state.Coverage {
			st := &state.Coverage[i]
			if st.End > start {
				continue
			}
			attempt, cancel := context.WithTimeout(ctx, a.WindowTimeout)
			want := empty[HistoryWindow{st.Tenant, st.SourceID, st.End}]
			next, result, err := a.publishStream(attempt, live, sources[st.SourceID], *st, generation, time.Now, &want)
			cancel()
			if err != nil {
				return fmt.Errorf("history tenant %s source %s start %d: %w", st.Tenant, st.SourceID, st.End, err)
			}
			generation = next
			st.End += w
			slog.Info("history window committed", "tenant", st.Tenant, "source", st.SourceID, "end_ms", st.End, "samples", result.Samples, "generation", next)
		}
	}
	return nil
}

func checkHistoryContract(stored catalog.Contract, live, restored Config) error {
	if !catalog.EqualContract(stored, archiveContract(live)) {
		return errors.New("history catalog contract mismatch")
	}
	if len(live.ShardedSources) > 0 || len(restored.ShardedSources) > 0 {
		return errShardedHistory
	}
	return nil
}
