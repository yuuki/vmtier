package catalog

import (
	"context"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// digestStore holds the stream 1:2/a in every stored form: [1h,2h) with two
// packs, the empty window [2h,3h), and the span [3h,5h) compacted into one pack.
func digestStore(t *testing.T) *SQLite {
	t.Helper()
	ctx := context.Background()
	s := sqliteTestStore(t, hourContract())
	var digests []string
	for i, packs := range []int{2, 0, 1, 1} {
		p := hourPublication("1:2", "a", int64(i)+1, packs)
		recordPublication(t, s, p)
		if _, err := s.PublishWindow(ctx, uint64(i), p); err != nil {
			t.Fatal(err)
		}
		digest, err := PublicationDigest(hourContract(), p)
		if err != nil {
			t.Fatal(err)
		}
		digests = append(digests, digest)
	}
	span := hourPublication("1:2", "a", 9, 1)
	span.Start, span.End = 3*hourMS, 5*hourMS
	recordPublication(t, s, span)
	if _, err := s.CompactWindows(ctx, Compaction{Tenant: span.Tenant, SourceID: span.SourceID, Start: span.Start, End: span.End, ExpectedDigests: digests[2:], Packs: span.Packs}); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestSQLiteSelectAcceptsStoredDigests(t *testing.T) {
	ctx := context.Background()
	s := digestStore(t)
	want, err := s.Select(ctx, Selection{Tenant: "1:2", Start: hourMS, End: 5 * hourMS})
	if err != nil {
		t.Fatal(err)
	}
	if len(want.Windows) != 3 || len(want.Windows[0].Packs) != 2 || len(want.Windows[1].Packs) != 0 || len(want.Windows[2].Packs) != 1 || want.Windows[2].End != 5*hourMS {
		t.Fatalf("plan: %+v", want.Windows)
	}
	root := t.TempDir()
	if err := s.Backup(ctx, filepath.Join(root, "backup")); err != nil {
		t.Fatal(err)
	}
	restored, err := RestoreSQLite(ctx, filepath.Join(root, "backup"), filepath.Join(root, "restored"), "restored")
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	got, err := restored.Select(ctx, Selection{Tenant: "1:2", Start: hourMS, End: 5 * hourMS})
	if err != nil || !reflect.DeepEqual(got.Windows, want.Windows) {
		t.Fatalf("restored plan: %+v %v", got.Windows, err)
	}
}

func TestSQLiteSelectRejectsDigestMismatch(t *testing.T) {
	ctx := context.Background()
	other := strings.Repeat("0", 64)
	for _, tc := range []struct {
		name  string
		start int64 // start hour of the damaged window
		sql   string
	}{
		{"window", 1, `UPDATE windows SET digest='` + other + `' WHERE start_ms=?`},
		{"empty window", 2, `UPDATE windows SET digest='` + other + `' WHERE start_ms=?`},
		{"compacted span", 3, `UPDATE windows SET digest='` + other + `' WHERE start_ms=?`},
		{"malformed digest", 1, `UPDATE windows SET digest='' WHERE start_ms=?`},
		{"pack reference", 1, `UPDATE packs SET data_bytes=data_bytes+1 WHERE ordinal=0 AND window_id=(SELECT id FROM windows WHERE start_ms=?)`},
		// The row still agrees with its packs, so only the digest shows that
		// the window lost one.
		{"lost pack", 1, `DELETE FROM packs WHERE ordinal=1; UPDATE windows SET pack_count=1 WHERE start_ms=?`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := digestStore(t)
			if _, err := s.db.Exec(tc.sql, tc.start*hourMS); err != nil {
				t.Fatal(err)
			}
			damaged := Selection{Tenant: "1:2", Start: tc.start * hourMS, End: (tc.start + 1) * hourMS}
			if plan, err := s.Select(ctx, damaged); err == nil || !strings.Contains(err.Error(), "digest differs") {
				t.Fatalf("selected a damaged window: %+v %v", plan.Windows, err)
			}
			// Only the selected windows are checked.
			for _, start := range []int64{1, 2, 3} {
				if start == tc.start {
					continue
				}
				if _, err := s.Select(ctx, Selection{Tenant: "1:2", Start: start * hourMS, End: (start + 1) * hourMS}); err != nil {
					t.Fatalf("intact window %d: %v", start, err)
				}
			}
		})
	}
}
