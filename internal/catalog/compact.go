package catalog

import (
	"context"
	"database/sql"
	"encoding/json"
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
