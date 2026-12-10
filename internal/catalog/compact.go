package catalog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/yuuki/vmtier/internal/pack"
)

// MaxCompactedWindows bounds the number of stored source windows replaced in
// one CompactWindows transaction.
const MaxCompactedWindows = 1024

// Compaction replaces one or more contiguous stored windows in [Start, End) of
// one configured stream with a single compacted span referencing Packs.
// ExpectedDigests must list the stored digests of those source windows in
// chronological order; any concurrent retirement or compaction fails with
// ErrConflict. Coverage bounds do not change, and superseded pack object keys
// move to the object ledger as retired for deferred deletion.
type Compaction struct {
	Tenant          string    `json:"tenant"`
	SourceID        string    `json:"source_id"`
	Start           int64     `json:"start_ms"`
	End             int64     `json:"end_ms"`
	ExpectedDigests []string  `json:"expected_digests"`
	Packs           []PackRef `json:"packs"`
}

// Compactor atomically replaces contiguous published windows with a compacted
// span. Every new pack's keys must already be recorded as pending in the
// object ledger; superseded keys enter the ledger as retired.
type Compactor interface {
	CompactWindows(ctx context.Context, c Compaction) (uint64, error)
}

// Backfill replaces one stored window or compacted span [Start, End) of one
// configured stream with Packs, which hold every sample of the stored window
// and the samples that an administrator added to the source afterwards (ADR
// 0023). ExpectedDigest is the stored digest of that window; a concurrent
// retirement, compaction or backfill fails with ErrConflict. The bounds of the
// window, the coverage and the other windows do not change, and the
// superseded pack object keys move to the object ledger as retired for
// deferred deletion.
type Backfill struct {
	Tenant         string    `json:"tenant"`
	SourceID       string    `json:"source_id"`
	Start          int64     `json:"start_ms"`
	End            int64     `json:"end_ms"`
	ExpectedDigest string    `json:"expected_digest"`
	Packs          []PackRef `json:"packs"`
}

// Backfiller atomically replaces one published window with packs that hold
// its samples and added ones. Every new pack's keys must already be recorded
// as pending in the object ledger; superseded keys enter the ledger as
// retired. The caller must have verified that the new packs hold every sample
// of the replaced window.
type Backfiller interface {
	BackfillWindow(ctx context.Context, b Backfill) (uint64, error)
}

func (b Backfill) compaction() Compaction {
	return Compaction{Tenant: b.Tenant, SourceID: b.SourceID, Start: b.Start, End: b.End, ExpectedDigests: []string{b.ExpectedDigest}, Packs: b.Packs}
}

// PublicationDigest computes the canonical digest of a valid single or
// compacted window publication for contract c.
func PublicationDigest(c Contract, p Publication) (string, error) {
	return validateWindow(c, p)
}

// validateWindow validates a stored or compacted window span whose width is a
// positive whole multiple of c.WindowMS and returns its canonical digest.
func validateWindow(c Contract, p Publication) (string, error) {
	if !contractHasStream(c, p.Tenant, p.SourceID) {
		return "", fmt.Errorf("%w: tenant/source is not configured", ErrInvalidPublication)
	}
	if p.Start < c.CoverageStart || p.Start < 0 || p.End <= p.Start || (p.End-p.Start)%c.WindowMS != 0 || (p.Start-c.CoverageStart)%c.WindowMS != 0 {
		return "", fmt.Errorf("%w: expected aligned contract window span", ErrInvalidPublication)
	}
	if err := validatePublicationPacks(p.Tenant, p.Packs); err != nil {
		return "", err
	}
	p.Packs = append([]PackRef{}, p.Packs...)
	b, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return pack.Sum(b), nil
}

func validateCompaction(c Contract, comp Compaction) (Publication, string, error) {
	if len(comp.ExpectedDigests) == 0 || len(comp.ExpectedDigests) > MaxCompactedWindows {
		return Publication{}, "", fmt.Errorf("%w: invalid number of expected compaction source windows", ErrInvalidPublication)
	}
	for _, d := range comp.ExpectedDigests {
		if !validHash(d) {
			return Publication{}, "", fmt.Errorf("%w: invalid expected compaction digest", ErrInvalidPublication)
		}
	}
	pub := Publication{
		Tenant:   comp.Tenant,
		SourceID: comp.SourceID,
		Start:    comp.Start,
		End:      comp.End,
		Packs:    append([]PackRef{}, comp.Packs...),
	}
	digest, err := validateWindow(c, pub)
	if err != nil {
		return Publication{}, "", err
	}
	return pub, digest, nil
}

type compactedSourceWindow struct {
	id        int64
	start     int64
	end       int64
	packCount int
	digest    string
}

func scanCompactedSourceWindows(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]compactedSourceWindow, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []compactedSourceWindow
	for rows.Next() {
		var w compactedSourceWindow
		if err := rows.Scan(&w.id, &w.start, &w.end, &w.packCount, &w.digest); err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// checkCompactionMatch verifies that existing rows either already represent an
// idempotent replay of comp (replayed=true) or partition [comp.Start, comp.End)
// contiguously with the exact ExpectedDigests and strictly fewer resulting
// windows or packs.
func checkCompactionMatch(existing []compactedSourceWindow, comp Compaction, newDigest string) (bool, error) {
	if len(existing) == 1 && existing[0].start == comp.Start && existing[0].end == comp.End && existing[0].digest == newDigest {
		return true, nil
	}
	if len(existing) != len(comp.ExpectedDigests) {
		return false, ErrConflict
	}
	cursor := comp.Start
	totalOldPacks := 0
	for i, w := range existing {
		if w.start != cursor || w.end <= w.start || w.digest != comp.ExpectedDigests[i] {
			return false, ErrConflict
		}
		cursor = w.end
		totalOldPacks += w.packCount
	}
	if cursor != comp.End {
		return false, ErrConflict
	}
	if len(existing) == 1 && len(comp.Packs) >= totalOldPacks {
		return false, fmt.Errorf("%w: compaction does not reduce windows or packs", ErrInvalidPublication)
	}
	return false, nil
}

// checkBackfillMatch verifies that existing is exactly one stored window with
// the bounds of comp, and either already holds the new packs (replayed=true)
// or still has the expected digest. A window that a compaction merged into a
// wider span, or that retention retired, is a conflict.
func checkBackfillMatch(existing []compactedSourceWindow, comp Compaction, newDigest string) (bool, error) {
	if len(comp.Packs) == 0 {
		// A backfill adds samples, so its result always holds a pack.
		return false, errors.New("backfill replacement holds no packs")
	}
	if len(existing) != 1 || existing[0].start != comp.Start || existing[0].end != comp.End {
		return false, ErrConflict
	}
	if existing[0].digest == newDigest {
		return true, nil
	}
	if existing[0].digest != comp.ExpectedDigests[0] {
		return false, ErrConflict
	}
	return false, nil
}

// replacementMatch decides whether the stored windows of a span allow a
// replacement, and whether they already are its result.
type replacementMatch func(existing []compactedSourceWindow, comp Compaction, newDigest string) (bool, error)
