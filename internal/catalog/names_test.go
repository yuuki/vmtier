package catalog

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/querylimit"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

func names(low, high string) NameRange { return NameRange{Recorded: true, Min: low, Max: high} }

// namedPublication is an hourly window with one pack for each range.
func namedPublication(source string, hour int64, ranges ...NameRange) Publication {
	p := hourPublication("1:2", source, hour, len(ranges))
	for i, r := range ranges {
		p.Packs[i].Names = r
	}
	return p
}

func TestNamesOf(t *testing.T) {
	series := func(names ...string) []pack.Series {
		var out []pack.Series
		for _, name := range names {
			labels := map[string]string{"job": "a"}
			if name != "" {
				labels["__name__"] = name
			}
			out = append(out, pack.Series{Labels: labels})
		}
		return out
	}
	long := strings.Repeat("x", MaxRecordedName)
	for _, c := range []struct {
		series []pack.Series
		want   NameRange
	}{
		{nil, NameRange{}},
		{series("b", "a", "c", "b"), names("a", "c")},
		{series("b", ""), names("", "b")},
		{series(""), names("", "")},
		{series("é", "z", "A"), names("A", "é")},
		{series("a", long), names("a", long)},
		{series("a", long+"x"), NameRange{}},
		{series(long+"x", "a"), NameRange{}},
	} {
		got := NamesOf(c.series)
		if got != c.want || !got.valid() || !got.Agree(c.series) {
			t.Errorf("%d series: %+v, want %+v", len(c.series), got, c.want)
		}
	}
	if names("a", "c").Agree(series("a", "b")) || !(NameRange{}).Agree(series("a")) {
		t.Error("the comparison with the series of a pack")
	}
	for _, r := range []NameRange{{Min: "a"}, names("b", "a"), names("a", "\xff"), names("\xff", "\xff\xff"), names("a", long+"x"), names(long+"x", "y")} {
		if r.valid() {
			t.Errorf("%+v is valid", r)
		}
	}
}

func TestQueryNames(t *testing.T) {
	name := func(names ...string) seriesgroup.Values { return seriesgroup.Values{"__name__": names} }
	for _, c := range []struct {
		query []seriesgroup.Values
		names []string
		known bool
	}{
		{nil, nil, false},
		{[]seriesgroup.Values{nil}, nil, false},
		{[]seriesgroup.Values{{"job": {"a"}}}, nil, false},
		{[]seriesgroup.Values{name("a"), {"job": {"a"}}}, nil, false},
		{[]seriesgroup.Values{name("c", "a"), name("b", "c")}, []string{"a", "b", "c"}, true},
		{[]seriesgroup.Values{name()}, nil, true},
	} {
		if got, known := queryNames(c.query); known != c.known || !slices.Equal(got, c.names) {
			t.Errorf("%q: %q %v", c.query, got, known)
		}
	}
}

// A selection for a query leaves out the packs whose names exclude those of the
// query, after it checked the window. Names are bytes in both backends.
func TestSelectLeavesOutPacks(t *testing.T) {
	odd := names("a\x00", "a\xc3\xa9")
	ranges := []NameRange{names("", ""), names("B", "a"), odd, {}, names("b", "c")}
	for backend, fixture := range coverageFixtures {
		t.Run(backend, func(t *testing.T) {
			f := fixture(t, hourContract())
			p := namedPublication("a", 1, ranges...)
			recordPublication(t, f.repo, p)
			if _, err := f.publish(0, p); err != nil {
				t.Fatal(err)
			}
			selected := func(sel Selection) ([]NameRange, error) {
				sel.Tenant, sel.Start, sel.End = "1:2", hourMS, 2*hourMS
				plan, err := f.repo.Select(t.Context(), sel)
				if err != nil {
					return nil, err
				}
				var out []NameRange
				for _, ref := range plan.Windows[0].Packs {
					if !slices.Contains(p.Packs, ref) {
						t.Errorf("pack %+v was not published", ref)
					}
					out = append(out, ref.Names)
				}
				return out, nil
			}
			name := func(names ...string) []seriesgroup.Values { return []seriesgroup.Values{{"__name__": names}} }
			for _, c := range []struct {
				query []seriesgroup.Values
				want  []NameRange
			}{
				{nil, ranges},
				{[]seriesgroup.Values{{"job": {"x"}}}, ranges},
				{name(""), []NameRange{ranges[0], {}}},
				{name("B"), []NameRange{ranges[1], {}}},
				{name("a"), []NameRange{ranges[1], {}}},
				{name("a\x00"), []NameRange{odd, {}}},
				{name("a0"), []NameRange{odd, {}}},
				{name("aé"), []NameRange{odd, {}}},
				{name("aê"), []NameRange{{}}},
				{name("c", "zz"), []NameRange{{}, ranges[4]}},
				{append(name("C"), name("bb")...), []NameRange{ranges[1], {}, ranges[4]}},
				{append(name("C"), seriesgroup.Values{}), ranges},
			} {
				got, err := selected(Selection{Query: c.query})
				if err != nil || !slices.Equal(got, c.want) {
					t.Errorf("%q: %+v %v, want %+v", c.query, got, err, c.want)
				}
			}
			// The pack limit holds for the packs that remain, the byte limit for all.
			if _, err := selected(Selection{Query: name("a"), MaxPacks: 2}); err != nil {
				t.Error(err)
			}
			for _, sel := range []Selection{{Query: name("a"), MaxPacks: 1}, {MaxPacks: 4}, {Query: name("a"), MaxPlanBytes: 128 + 260 + 5*packRowBytes}} {
				if _, err := selected(sel); querylimit.Reason(err) != querylimit.CatalogPlan {
					t.Errorf("%+v: %v", sel, err)
				}
			}
			// Every byte of a pack is charged, its names included.
			charged := int64(128 + 256 + len("1:2") + len("a"))
			for _, ref := range p.Packs {
				charged += packRowBytes + int64(len(ref.DataKey)+len(ref.IndexKey)+len(ref.DataSHA256)+len(ref.IndexSHA256)+len(ref.Names.Min)+len(ref.Names.Max))
			}
			if _, err := selected(Selection{MaxPlanBytes: charged}); err != nil {
				t.Error(err)
			}
			if _, err := selected(Selection{MaxPlanBytes: charged - 1}); querylimit.Reason(err) != querylimit.CatalogPlan {
				t.Errorf("%d of %d bytes: %v", charged-1, charged, err)
			}
			// A changed or lost range is found also where it would leave the pack out.
			for _, change := range []string{`min_name=max_name WHERE ordinal=1`, `min_name=NULL, max_name=NULL WHERE ordinal=4`} {
				if err := f.exec(`UPDATE packs SET ` + change); err != nil {
					t.Fatal(err)
				}
				if _, err := selected(Selection{Query: name("")}); err == nil || !strings.Contains(err.Error(), "digest") {
					t.Errorf("%s: %v", change, err)
				}
			}
			if err := f.exec(`UPDATE packs SET min_name=NULL WHERE ordinal=0`); err == nil {
				t.Error("half of a range was stored")
			}
		})
	}
	// A plan retains only the packs that remain.
	reader := planReader{names: []string{"a"}, namesKnown: true, sel: Selection{MaxPacks: 1}}
	window := Window{Packs: namedPublication("a", 1, names("a", "b"), names("b", "c")).Packs}
	if err := reader.leaveOutPacks(&window); err != nil || len(window.Packs) != 1 || cap(window.Packs) != 1 {
		t.Errorf("%d of %d packs: %v", len(window.Packs), cap(window.Packs), err)
	}
	p := namedPublication("a", 1, names("b", "a"))
	if _, err := validatePublication(hourContract(), p); !errors.Is(err, ErrInvalidPublication) {
		t.Errorf("an invalid range: %v", err)
	}
}

// Backup, restore and import keep the ranges, and a compaction stores those of
// its packs.
func TestNamesSurviveCopiesAndCompaction(t *testing.T) {
	ctx := context.Background()
	s := sqliteTestStore(t, hourContract())
	want := []NameRange{names("", "a\x00"), {}, names("b", "é")}
	p := namedPublication("a", 1, want...)
	recordPublication(t, s, p)
	if _, err := s.PublishWindow(ctx, 0, p); err != nil {
		t.Fatal(err)
	}
	check := func(repo Repository, want []NameRange) {
		t.Helper()
		plan, err := repo.Select(ctx, Selection{Tenant: "1:2", Start: hourMS, End: 2 * hourMS})
		if err != nil {
			t.Fatal(err)
		}
		var got []NameRange
		for _, ref := range plan.Windows[0].Packs {
			got = append(got, ref.Names)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%+v, want %+v", got, want)
		}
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
	check(restored, want)
	t.Run("import", func(t *testing.T) {
		_, dsn, _ := postgresTestDatabase(t)
		imported, err := ImportSQLiteToPostgres(ctx, s, dsn, "imported")
		if err != nil {
			t.Fatal(err)
		}
		defer imported.Close()
		check(imported, want)
	})
	for backend, fixture := range coverageFixtures {
		t.Run(backend, func(t *testing.T) {
			f := fixture(t, coverageContract())
			publishHours(t, f, "a", 1, 3)
			compactHoursTo(t, f, "a", 1, 3, namedPublication("a", 9, want...).Packs)
			check(f.repo, want)
		})
	}
}

// The released schemas before the ranges upgrade to the current shape. Their packs
// have no range and are always read, and their digests stay valid.
func TestUpgradeAddsNameRanges(t *testing.T) {
	ctx := context.Background()
	check := func(t *testing.T, repo Repository, publish func(uint64, Publication) (uint64, error)) {
		t.Helper()
		next := namedPublication("a", 2, names("b", "c"))
		recordPublication(t, repo, next)
		if _, err := publish(1, next); err != nil {
			t.Fatal(err)
		}
		plan, err := repo.Select(ctx, Selection{Tenant: "1:2", Start: hourMS, End: 3 * hourMS, Query: []seriesgroup.Values{{"__name__": {"a"}}}})
		if err != nil || len(plan.Windows) != 2 || len(plan.Windows[0].Packs) != 1 || plan.Windows[0].Packs[0].Names.Recorded || len(plan.Windows[1].Packs) != 0 {
			t.Fatalf("%+v %v", plan, err)
		}
	}
	t.Run("sqlite", func(t *testing.T) {
		root := t.TempDir()
		old := filepath.Join(root, "old")
		createReleasedSQLiteTotals(t, old, "released", hourContract(), sqliteSchema5, 5)
		if db, err := OpenSQLite(ctx, old, "released"); err == nil || !strings.Contains(err.Error(), "catalog upgrade") {
			if db != nil {
				db.Close()
			}
			t.Fatalf("schema 5 opened without an upgrade: %v", err)
		}
		writeReleasedBackup(t, old, filepath.Join(root, "backup"), "released", 5)
		restored, err := RestoreSQLite(ctx, filepath.Join(root, "backup"), filepath.Join(root, "restored"), "restored")
		if err != nil {
			t.Fatal(err)
		}
		defer restored.Close()
		check(t, restored, func(g uint64, p Publication) (uint64, error) { return restored.PublishWindow(ctx, g, p) })
		if _, err := UpgradeSQLite(ctx, old, "released"); err != nil {
			t.Fatal(err)
		}
		fresh := filepath.Join(root, "fresh")
		db, err := CreateSQLite(ctx, fresh, "fresh", hourContract(), BlobLocator{Type: "s3", Bucket: "test"})
		if err != nil {
			t.Fatal(err)
		}
		db.Close()
		if got, want := sqliteShape(t, filepath.Join(old, SQLiteFile)), sqliteShape(t, filepath.Join(fresh, SQLiteFile)); !reflect.DeepEqual(got, want) {
			t.Fatalf("upgraded %v\nfresh %v", got, want)
		}
		if db, err = OpenSQLite(ctx, old, "released"); err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		check(t, db, func(g uint64, p Publication) (uint64, error) { return db.PublishWindow(ctx, g, p) })
	})
	t.Run("postgres", func(t *testing.T) {
		shape := func(create func(ctx context.Context, dsn string, db *sql.DB)) (string, []string) {
			ctx, dsn, db := postgresTestDatabase(t)
			create(ctx, dsn, db)
			return dsn, postgresShape(t, ctx, db)
		}
		dsn, upgraded := shape(func(ctx context.Context, dsn string, db *sql.DB) {
			createReleasedPostgresTotals(t, ctx, db, "released", hourContract(), postgresSchema6, 6)
			if err := UpgradePostgres(ctx, dsn, "released"); err != nil {
				t.Fatal(err)
			}
		})
		_, fresh := shape(func(ctx context.Context, dsn string, _ *sql.DB) {
			p, err := CreatePostgres(ctx, dsn, "fresh", hourContract(), BlobLocator{Type: "s3", Bucket: "test"})
			if err != nil {
				t.Fatal(err)
			}
			p.Close()
		})
		if !reflect.DeepEqual(upgraded, fresh) {
			t.Fatalf("upgraded %q\nfresh %q", upgraded, fresh)
		}
		p, err := OpenPostgres(ctx, dsn, "released")
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		check(t, p, func(g uint64, next Publication) (uint64, error) { return publishPostgresTest(ctx, p, g, next) })
	})
}
