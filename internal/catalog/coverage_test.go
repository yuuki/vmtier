package catalog

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/querylimit"
)

var coverageFixtures = map[string]func(*testing.T, Contract) ledgerFixture{"sqlite": sqliteLedgerFixtureFor, "postgres": postgresLedgerFixtureFor}

// coverageContract has two sources of tenant 1:2 and hourly windows from 1h.
func coverageContract() Contract {
	c := hourContract()
	c.Sources = append(c.Sources, Source{ID: "b", Fingerprint: strings.Repeat("b", 64)})
	return c
}

// publishHours publishes the hourly windows [from,to) of source. Windows of
// odd hours hold a pack, the others are published empty.
func publishHours(t testing.TB, f ledgerFixture, source string, from, to int64) {
	t.Helper()
	state, err := f.repo.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	generation := state.Generation
	for hour := from; hour < to; hour++ {
		p := hourPublication("1:2", source, hour, int(hour%2))
		recordPublication(t, f.repo, p)
		if generation, err = f.publish(generation, p); err != nil {
			t.Fatal(err)
		}
	}
}

// compactHours replaces the windows [from,to) of source with one empty span.
func compactHours(t *testing.T, f ledgerFixture, source string, from, to int64) {
	t.Helper()
	compactHoursTo(t, f, source, from, to, nil)
}

func compactHoursTo(t *testing.T, f ledgerFixture, source string, from, to int64, packs []PackRef) {
	t.Helper()
	recordPublication(t, f.repo, Publication{Tenant: "1:2", Packs: packs})
	ctx := context.Background()
	var compactor Compactor
	switch repo := f.repo.(type) {
	case *SQLite:
		compactor = repo
	case *Postgres:
		lease, err := repo.AcquireLease(ctx, "repository-test", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		compactor = repo.Fenced(lease).(Compactor)
	}
	c := Compaction{Tenant: "1:2", SourceID: source, Start: from * hourMS, End: to * hourMS, Packs: packs}
	for hour := from; hour < to; hour++ {
		digest, err := PublicationDigest(coverageContract(), hourPublication("1:2", source, hour, int(hour%2)))
		if err != nil {
			t.Fatal(err)
		}
		c.ExpectedDigests = append(c.ExpectedDigests, digest)
	}
	if _, err := compactor.CompactWindows(ctx, c); err != nil {
		t.Fatal(err)
	}
}

func selectHours(f ledgerFixture, source string, from, to int64) (QueryPlan, error) {
	return f.repo.Select(context.Background(), Selection{Tenant: "1:2", SourceID: source, Start: from * hourMS, End: to * hourMS})
}

func requireGap(t *testing.T, f ledgerFixture, source string, from, to int64) {
	t.Helper()
	plan, err := selectHours(f, source, from, to)
	if err == nil {
		t.Fatalf("source %q [%dh,%dh): missing window became a plan of %d windows", source, from, to, len(plan.Windows))
	}
	if !strings.Contains(err.Error(), "are missing at") {
		t.Fatalf("source %q [%dh,%dh): %v", source, from, to, err)
	}
}

func requireSpans(t *testing.T, f ledgerFixture, source string, from, to int64, want string) {
	t.Helper()
	plan, err := selectHours(f, source, from, to)
	if err != nil {
		t.Fatalf("source %q [%dh,%dh): %v", source, from, to, err)
	}
	var got []string
	for _, w := range plan.Windows {
		got = append(got, fmt.Sprintf("%s%d-%d", w.SourceID, w.Start/hourMS, w.End/hourMS))
	}
	if s := strings.Join(got, " "); s != want {
		t.Fatalf("source %q [%dh,%dh): windows %q, want %q", source, from, to, s, want)
	}
}

// A window row that is lost or shortened while the coverage stays fails every
// selection that needs it, and no other one.
func TestSelectRefusesMissingWindows(t *testing.T) {
	const ofWindow = ` WHERE window_id IN (SELECT id FROM windows WHERE start_ms=%[1]d)`
	remove := map[string][]string{
		"sqlite":   {`DELETE FROM packs` + ofWindow, `DELETE FROM windows WHERE start_ms=%[1]d`},
		"postgres": {`DELETE FROM packs` + ofWindow, `DELETE FROM object_keys` + ofWindow, `DELETE FROM windows WHERE start_ms=%[1]d`},
	}
	shorten := []string{`UPDATE windows SET end_ms=end_ms-1000 WHERE start_ms=%[1]d`}
	for backend, fixture := range coverageFixtures {
		for damage, statements := range map[string][]string{"removed": remove[backend], "shortened": shorten} {
			for position, hour := range map[string]int64{"first": 1, "middle": 3, "last": 5} {
				t.Run(backend+"/"+damage+"/"+position, func(t *testing.T) {
					f := fixture(t, hourContract())
					publishHours(t, f, "a", 1, 6)
					requireSpans(t, f, "", 0, 9, "a1-2 a2-3 a3-4 a4-5 a5-6")
					for _, statement := range statements {
						if err := f.exec(fmt.Sprintf(statement, hour*hourMS)); err != nil {
							t.Fatal(err)
						}
					}
					if damage == "removed" {
						requireGap(t, f, "", 0, 9)
						requireGap(t, f, "a", 1, 6)
						requireGap(t, f, "a", hour, hour+1)
					}
					// The lost end of the window alone.
					last := Selection{Tenant: "1:2", Start: (hour+1)*hourMS - 1, End: (hour + 1) * hourMS}
					if plan, err := f.repo.Select(context.Background(), last); err == nil || !strings.Contains(err.Error(), "are missing at") {
						t.Fatalf("lost range selected: %+v %v", plan, err)
					}
					// Selections that need only other windows still succeed.
					if hour > 1 {
						requireSpans(t, f, "a", hour-1, hour, fmt.Sprintf("a%d-%d", hour-1, hour))
					}
					if hour < 5 {
						requireSpans(t, f, "a", hour+1, hour+2, fmt.Sprintf("a%d-%d", hour+1, hour+2))
					}
				})
			}
		}
	}
}

// The windows of one stream do not hide the missing window of another, and a
// compacted span that ends early is a gap although its row still exists.
func TestSelectRefusesMissingWindowsOfOneStream(t *testing.T) {
	for backend, fixture := range coverageFixtures {
		t.Run(backend, func(t *testing.T) {
			f := fixture(t, coverageContract())
			publishHours(t, f, "a", 1, 5)
			publishHours(t, f, "b", 1, 5)
			compactHours(t, f, "b", 1, 4)
			requireSpans(t, f, "", 1, 5, "a1-2 a2-3 a3-4 a4-5 b1-4 b4-5")
			if err := f.exec(fmt.Sprintf(`UPDATE windows SET end_ms=%d WHERE source_id='b' AND start_ms=%d`, 3*hourMS, hourMS)); err != nil {
				t.Fatal(err)
			}
			requireGap(t, f, "", 1, 5)
			requireGap(t, f, "", 3, 4)
			requireGap(t, f, "b", 2, 5)
			requireSpans(t, f, "a", 1, 5, "a1-2 a2-3 a3-4 a4-5")
			requireSpans(t, f, "", 4, 5, "a4-5 b4-5")
		})
	}
}

// Undamaged catalogs keep every selection: published windows without packs,
// compacted spans, ranges beyond the coverage, streams without a window, a
// retained start that Cold retention advanced and the origin of an added
// stream.
func TestSelectAcceptsCompleteCoverage(t *testing.T) {
	for backend, fixture := range coverageFixtures {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			f := fixture(t, coverageContract())
			requireSpans(t, f, "", 0, 9, "")
			publishHours(t, f, "a", 1, 7)
			// Source b has no window yet: its range is unarchived, not missing.
			requireSpans(t, f, "", 0, 9, "a1-2 a2-3 a3-4 a4-5 a5-6 a6-7")
			publishHours(t, f, "b", 1, 3)
			requireSpans(t, f, "", 2, 3, "a2-3 b2-3")
			requireSpans(t, f, "", 7, 9, "")
			compactHours(t, f, "a", 2, 5)
			requireSpans(t, f, "a", 1, 9, "a1-2 a2-5 a5-6 a6-7")
			requireSpans(t, f, "a", 3, 4, "a2-5")
			requireSpans(t, f, "a", 4, 6, "a2-5 a5-6")

			// Retire the windows that end by 3h: a's compacted span stays whole.
			if _, err := f.repo.RetireWindows(ctx, retentionEnding(f.now(), 3), 10); err != nil {
				t.Fatal(err)
			}
			requireSpans(t, f, "", 0, 9, "a2-5 a5-6 a6-7")
			requireSpans(t, f, "", 1, 2, "")
			// Then the compacted span itself.
			if _, err := f.repo.RetireWindows(ctx, retentionEnding(f.now(), 5), 10); err != nil {
				t.Fatal(err)
			}
			requireSpans(t, f, "", 0, 9, "a5-6 a6-7")
			requireSpans(t, f, "", 3, 4, "")

			next := coverageContract()
			next.Sources = append(next.Sources, Source{ID: "c", Fingerprint: strings.Repeat("c", 64)})
			added, err := f.repo.(StreamAdder).AddStreams(ctx, next)
			if err != nil || len(added) != 1 {
				t.Fatalf("add stream: %+v %v", added, err)
			}
			origin := added[0].Start / hourMS
			requireSpans(t, f, "", 0, origin+9, "a5-6 a6-7")
			publishHours(t, f, "c", origin, origin+1)
			requireSpans(t, f, "", 0, origin+9, fmt.Sprintf("a5-6 a6-7 c%d-%d", origin, origin+1))
			requireSpans(t, f, "c", 0, origin, "")
		})
	}
}

// Every selection returns the windows of each source that overlap it, in the
// order of the contract, with their packs. The names of the sources sort
// differently in most collations of a database.
func TestSelectionsOfManySources(t *testing.T) {
	c := hourContract()
	c.Sources = nil
	for _, id := range []string{"B", "a", "a.0000", "a.0001", "a_1", "b", "Z"} {
		c.Sources = append(c.Sources, Source{ID: id, Fingerprint: pack.Sum([]byte(id))})
	}
	c.Tenants = []string{"1:2", "3:4"}
	order := canonicalContract(c).Sources
	for backend, fixture := range coverageFixtures {
		t.Run(backend, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(7, 7))
			f := fixture(t, c)
			ends := map[string]int64{}
			published := map[string]Publication{}
			generation := uint64(0)
			for range 60 {
				tenant, source := c.Tenants[rng.IntN(2)], order[rng.IntN(len(order)-1)].ID // The last one stays empty.
				ends[tenant+source]++
				hour := ends[tenant+source]
				p := hourPublication(tenant, source, hour, rng.IntN(3))
				recordPublication(t, f.repo, p)
				var err error
				if generation, err = f.publish(generation, p); err != nil {
					t.Fatal(err)
				}
				published[fmt.Sprint(tenant, source, " ", hour)] = p
			}
			for range 200 {
				from := rng.Int64N(14)
				sel := Selection{Tenant: c.Tenants[rng.IntN(2)], Start: from*hourMS + rng.Int64N(2)*1000, End: (from+1+rng.Int64N(6))*hourMS + rng.Int64N(2)}
				if rng.IntN(4) == 0 {
					sel.SourceID = order[rng.IntN(len(order))].ID
				}
				var want []Publication
				packs := 0
				for _, source := range order {
					for hour := int64(1); hour <= ends[sel.Tenant+source.ID] && (sel.SourceID == "" || sel.SourceID == source.ID); hour++ {
						if p := published[fmt.Sprint(sel.Tenant, source.ID, " ", hour)]; p.Start < sel.End && p.End > sel.Start {
							want = append(want, p)
							packs += len(p.Packs)
						}
					}
				}
				plan, err := f.repo.Select(t.Context(), sel)
				if err != nil || len(plan.Windows) != len(want) {
					t.Fatalf("%+v: %d windows, want %d: %v", sel, len(plan.Windows), len(want), err)
				}
				for i, p := range want {
					if got := plan.Windows[i]; got.SourceID != p.SourceID || got.Start != p.Start || !slices.Equal(got.Packs, p.Packs) {
						t.Fatalf("%+v: window %d is %+v, want %+v", sel, i, got, p)
					}
				}
				// Each limit is exact over all sources together.
				if len(want) > 1 {
					sel.MaxWindows = len(want)
					if _, err := f.repo.Select(t.Context(), sel); err != nil {
						t.Fatal(err)
					}
					sel.MaxWindows--
					if plan, err := f.repo.Select(t.Context(), sel); querylimit.Reason(err) != querylimit.CatalogPlan || len(plan.Windows) != 0 {
						t.Fatalf("a window above the limit: %+v %v", plan, err)
					}
					sel.MaxWindows = 0
				}
				if packs > 1 {
					sel.MaxPacks = packs - 1
					if plan, err := f.repo.Select(t.Context(), sel); querylimit.Reason(err) != querylimit.CatalogPlan || len(plan.Windows) != 0 {
						t.Fatalf("a pack above the limit: %+v %v", plan, err)
					}
				}
			}
		})
	}
}

// A stored pack more than its window counts is an error, wherever it is read.
func TestSelectRefusesSurplusPack(t *testing.T) {
	for backend, fixture := range coverageFixtures {
		for _, hour := range []int64{1, 3, 5} {
			t.Run(fmt.Sprint(backend, "/", hour), func(t *testing.T) {
				f := fixture(t, hourContract())
				publishHours(t, f, "a", 1, 6)
				if err := f.exec(fmt.Sprintf(`UPDATE windows SET pack_count=0 WHERE start_ms=%d`, hour*hourMS)); err != nil {
					t.Fatal(err)
				}
				if plan, err := selectHours(f, "", 1, 6); err == nil || !strings.Contains(err.Error(), "invalid stored pack order/count") {
					t.Fatalf("%+v %v", plan, err)
				}
			})
		}
	}
}

// The windows of one tenant do not decide where those of another start.
func TestSelectFindsTheSpansOfEachTenant(t *testing.T) {
	c := coverageContract()
	c.Tenants = append(c.Tenants, "3:4")
	for backend, fixture := range coverageFixtures {
		t.Run(backend, func(t *testing.T) {
			f := fixture(t, c)
			publishHours(t, f, "a", 1, 6)
			publishHours(t, f, "b", 1, 6)
			state, err := f.repo.Status(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			generation := state.Generation
			for hour := int64(1); hour < 6; hour++ {
				if generation, err = f.publish(generation, hourPublication("3:4", "a", hour, 0)); err != nil {
					t.Fatal(err)
				}
			}
			compactHours(t, f, "a", 1, 5)
			requireSpans(t, f, "", 3, 6, "a1-5 a5-6 b3-4 b4-5 b5-6")
		})
	}
}

// PostgreSQL does not read the history once for each stream, also when the
// statistics know only the source that was there before the others.
func TestPostgresPlansOfAddedStreams(t *testing.T) {
	const history = 3000
	ctx, _, db, p := postgresTestStore(t, hourContract())
	for _, statement := range []string{
		`UPDATE coverage SET end_ms=start_ms+3000*3600000::bigint`,
		`INSERT INTO windows(tenant,source_id,start_ms,end_ms,generation,pack_count,digest) SELECT tenant,source_id,start_ms+g*3600000::bigint,start_ms+(g+1)*3600000::bigint,g+1,0,repeat('a',64) FROM coverage, generate_series(0,2999) g`,
		`ANALYZE`,
		`INSERT INTO coverage(tenant,source_id,start_ms,end_ms) SELECT tenant,'s'||g,end_ms,end_ms FROM coverage, generate_series(1,100) g`,
		// Some of the added streams have their first window.
		`UPDATE coverage SET end_ms=end_ms+3600000 WHERE source_id LIKE 's%5'`,
		`INSERT INTO windows(tenant,source_id,start_ms,end_ms,generation,pack_count,digest) SELECT tenant,source_id,start_ms,end_ms,3000+row_number() OVER (),0,repeat('a',64) FROM coverage WHERE source_id LIKE 's%5'`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	sources := []string{"a"}
	for i := range 100 {
		sources = append(sources, fmt.Sprintf("s%d", i+1))
	}
	coverage, windows := p.table("coverage"), p.table("windows")
	for _, hour := range []int64{5, history / 2, history - 1, history, history + 1} {
		requireFewPages(t, db, fmt.Sprintf(postgresWindowQuery, coverage, windows), "1:2", hour*hourMS, (hour+1)*hourMS-1, pq.Array(sources), 4097)
	}
	requireFewPages(t, db, streamTotalsSQL(coverage, windows))
}

func requireFewPages(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) `+query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	pages, plan := -1, ""
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan += line + "\n"
		// The first line has the pages of the whole statement.
		if _, after, ok := strings.Cut(line, "Buffers: shared hit="); ok && pages < 0 {
			if _, err := fmt.Sscan(after, &pages); err != nil {
				t.Fatal(err)
			}
		}
	}
	// About 100 streams, and a few pages for each. The history has more than 50.
	if err := rows.Err(); err != nil || pages < 0 || pages > 1000 {
		t.Fatalf("%v: %d pages %v\n%s", args, pages, err, plan)
	}
}

// BenchmarkSelectOfShards measures plans over a source with 256 shards.
func BenchmarkSelectOfShards(b *testing.B) {
	c := shardedContract(b, balancedTree(0, 256))
	const hours = 8
	c.CoverageStart, c.WindowMS, c.LatenessMS, c.AgeMS = hourMS, hourMS, 1, 2*hourMS
	s, err := CreateSQLite(b.Context(), b.TempDir(), "bench", c, BlobLocator{Type: "s3", Bucket: "test"})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	generation := uint64(0)
	for _, source := range c.Sources {
		for hour := int64(1); hour <= hours; hour++ {
			p := hourPublication("1:2", source.ID, hour, 1)
			recordPublication(b, s, p)
			if generation, err = s.PublishWindow(b.Context(), generation, p); err != nil {
				b.Fatal(err)
			}
		}
	}
	for name, start := range map[string]int64{"windows": hours, "behind-coverage": hours + 1} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				plan, err := s.Select(b.Context(), Selection{Tenant: "1:2", Start: start * hourMS, End: (start + 1) * hourMS})
				if err != nil || (len(plan.Windows) > 0) != (start == hours) {
					b.Fatal(len(plan.Windows), err)
				}
			}
		})
	}
}

// BenchmarkSelect measures plans over a long history.
func BenchmarkSelect(b *testing.B) {
	s, err := CreateSQLite(context.Background(), b.TempDir(), "bench", hourContract(), BlobLocator{Type: "s3", Bucket: "test"})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	f := ledgerFixture{repo: s, publish: func(generation uint64, p Publication) (uint64, error) {
		return s.PublishWindow(context.Background(), generation, p)
	}}
	const last = 4000
	publishHours(b, f, "a", 1, last)
	for _, windows := range []int64{1, 24, 720, 3900} {
		b.Run(fmt.Sprintf("windows=%d", windows), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				plan, err := selectHours(f, "", last-windows, last)
				if err != nil || int64(len(plan.Windows)) != windows {
					b.Fatal(len(plan.Windows), err)
				}
			}
		})
	}
}
