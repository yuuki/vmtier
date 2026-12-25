package catalog

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

func testTree() *seriesgroup.Node {
	return &seriesgroup.Node{Label: "__name__", Prefixes: []string{"a", "b"}, With: &seriesgroup.Node{Label: "host", Prefixes: []string{"x"}}}
}

// shardedContract is contract with one more source, in shards.
func shardedContract(t testing.TB, tree *seriesgroup.Node) Contract {
	t.Helper()
	c := contract()
	s := ShardedSource{ID: "big", URLFingerprint: pack.Sum([]byte("http://big")), Tree: tree}
	shards, err := s.Shards()
	if err != nil {
		t.Fatal(err)
	}
	for _, shard := range shards {
		c.Sources = append(c.Sources, shard.Source)
	}
	c.ShardedSources = []ShardedSource{s}
	return c
}

func TestShardsAreTheLeavesOfTheTree(t *testing.T) {
	s := ShardedSource{ID: "big", URLFingerprint: pack.Sum([]byte("u")), Tree: testTree()}
	shards, err := s.Shards()
	if err != nil || len(shards) != 3 {
		t.Fatalf("%v: %v", shards, err)
	}
	groups, _ := s.Tree.Groups()
	fingerprints := map[string]bool{}
	for i, shard := range shards {
		if shard.ID != fmt.Sprintf("big.%04d", i) || shard.Group.Selector() != groups[i].Selector() {
			t.Errorf("shard %d: %+v", i, shard)
		}
		fingerprints[shard.Fingerprint] = true
	}
	// Any change of the source changes the fingerprint of every shard.
	for name, change := range map[string]func(*ShardedSource){
		"url":    func(s *ShardedSource) { s.URLFingerprint = pack.Sum([]byte("v")) },
		"prefix": func(s *ShardedSource) { s.Tree.With.Prefixes = []string{"y"} },
		"label":  func(s *ShardedSource) { s.Tree.With.Label = "zone" },
		"shape":  func(s *ShardedSource) { s.Tree.With, s.Tree.Without = s.Tree.Without, s.Tree.With },
	} {
		other := ShardedSource{ID: s.ID, URLFingerprint: s.URLFingerprint, Tree: testTree()}
		change(&other)
		changed, err := other.Shards()
		if err != nil {
			t.Fatal(name, err)
		}
		for _, shard := range changed {
			if fingerprints[shard.Fingerprint] {
				t.Errorf("%s: a shard kept its fingerprint", name)
			}
		}
	}
	if len(fingerprints) != 3 {
		t.Fatal("shards share a fingerprint")
	}
}

func TestInvalidShards(t *testing.T) {
	long := &seriesgroup.Node{Label: "__name__", Prefixes: []string{strings.Repeat("p", MaxShardSelectorBytes)}}
	var many *seriesgroup.Node
	for i := range MaxSources {
		many = &seriesgroup.Node{Label: fmt.Sprint("l", i%7), Prefixes: []string{"a"}, With: many, Without: nil}
	}
	for name, s := range map[string]ShardedSource{
		"no tree":  {ID: "s", URLFingerprint: pack.Sum(nil)},
		"id":       {ID: "a/b", URLFingerprint: pack.Sum(nil), Tree: testTree()},
		"url":      {ID: "s", URLFingerprint: "x", Tree: testTree()},
		"tree":     {ID: "s", URLFingerprint: pack.Sum(nil), Tree: &seriesgroup.Node{Label: "a"}},
		"selector": {ID: "s", URLFingerprint: pack.Sum(nil), Tree: long},
		"shards":   {ID: "s", URLFingerprint: pack.Sum(nil), Tree: many},
	} {
		if shards, err := s.Shards(); err == nil {
			t.Errorf("%s: %d shards", name, len(shards))
		}
	}
}

func TestContractWithShards(t *testing.T) {
	valid := shardedContract(t, testTree())
	if err := validateContract(valid); err != nil {
		t.Fatal(err)
	}
	if err := validateContract(contract()); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(contract())
	if strings.Contains(string(encoded), "shard") {
		t.Fatalf("a contract without shards changed: %s", encoded)
	}
	for name, change := range map[string]func(*Contract){
		"missing shard": func(c *Contract) { c.Sources = c.Sources[:len(c.Sources)-1] },
		"another tree": func(c *Contract) {
			c.ShardedSources[0].Tree = &seriesgroup.Node{Label: "host", Prefixes: []string{"x"}}
		},
		"declared twice":   func(c *Contract) { c.ShardedSources = append(c.ShardedSources, c.ShardedSources[0]) },
		"whole source too": func(c *Contract) { c.Sources = append(c.Sources, Source{"whole", c.ShardedSources[0].URLFingerprint}) },
		"another name for the same source": func(c *Contract) {
			s := c.ShardedSources[0]
			s.ID = "again"
			shards, _ := s.Shards()
			for _, shard := range shards {
				c.Sources = append(c.Sources, shard.Source)
			}
			c.ShardedSources = append(c.ShardedSources, s)
		},
	} {
		c := canonicalContract(valid)
		change(&c)
		if validateContract(c) == nil {
			t.Errorf("%s is accepted", name)
		}
	}
	many := contract()
	many.Tenants = nil
	for i := range 100 {
		many.Tenants = append(many.Tenants, fmt.Sprintf("%d:0", i))
	}
	for i := range MaxStreams/100 - len(many.Sources) {
		many.Sources = append(many.Sources, Source{fmt.Sprint("s", i), pack.Sum(fmt.Append(nil, i))})
	}
	if err := validateContract(many); err != nil {
		t.Fatal(err)
	}
	many.Sources = append(many.Sources, Source{"last", pack.Sum(nil)})
	if validateContract(many) == nil {
		t.Error("too many streams are accepted")
	}
}

func TestContractComparisonIncludesShards(t *testing.T) {
	stored := shardedContract(t, testTree())
	other := shardedContract(t, &seriesgroup.Node{Label: "__name__", Prefixes: []string{"a", "b"}, With: &seriesgroup.Node{Label: "host", Prefixes: []string{"y"}}})
	undeclared := shardedContract(t, testTree())
	undeclared.ShardedSources = nil
	part := shardedContract(t, testTree())
	part.Sources = part.Sources[:len(part.Sources)-1]
	for name, tc := range map[string]struct {
		stored, configured Contract
		equal, covers      bool
	}{
		"same":                  {stored, shardedContract(t, testTree()), true, true},
		"another tree":          {stored, other, false, false},
		"stored without shards": {contract(), stored, false, false},
		"added source":          {stored, contract(), false, true},
		"shards not declared":   {undeclared, stored, false, false},
		"undeclared shards":     {stored, undeclared, false, false},
		"some shards":           {stored, part, false, false},
	} {
		if EqualContract(tc.stored, tc.configured) != tc.equal || ContractCovers(tc.stored, tc.configured) != tc.covers {
			t.Errorf("%s: equal %v, covers %v", name, EqualContract(tc.stored, tc.configured), ContractCovers(tc.stored, tc.configured))
		}
	}
	// A contract grows by a source with all of its shards, and never divides
	// or joins an existing source.
	origin := stored.CoverageStart
	if added, err := newStreams(contract(), stored, origin); err != nil || len(added) != 3*len(stored.Tenants) {
		t.Fatalf("%v: %v", added, err)
	}
	for name, next := range map[string]Contract{"another tree": other, "shards not declared": undeclared, "no shards": contract()} {
		if _, err := newStreams(stored, next, origin); err == nil {
			t.Errorf("%s: the contract changed", name)
		}
	}
}

func TestSQLiteKeepsShards(t *testing.T) {
	ctx, path := context.Background(), filepath.Join(t.TempDir(), "catalog")
	want := shardedContract(t, testTree())
	blob := BlobLocator{Type: "local", Path: filepath.Join(t.TempDir(), "blobs")}
	db, err := CreateSQLite(ctx, path, "shards", want, blob)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	if db, err = OpenSQLite(ctx, path, "shards"); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	status, err := db.Status(ctx)
	if err != nil || !EqualContract(status.Contract, want) || len(status.Coverage) != len(want.Tenants)*len(want.Sources) {
		t.Fatalf("%+v: %v", status, err)
	}
	// The coverage of a tenant is that of its last shard.
	shard := want.Sources[len(want.Sources)-1].ID
	p := Publication{Tenant: want.Tenants[0], SourceID: shard, Start: want.CoverageStart, End: want.CoverageStart + want.WindowMS}
	if _, err = db.PublishWindow(ctx, status.Generation, p); err != nil {
		t.Fatal(err)
	}
	plan, err := db.Select(ctx, Selection{Tenant: p.Tenant, Start: p.Start, End: p.End})
	if err != nil || plan.CoverageEnd != want.CoverageStart || len(plan.Windows) != 1 {
		t.Fatalf("%+v: %v", plan, err)
	}
}

// The tree of each source decides about its own shards.
func TestSelectionOfTwoShardedSources(t *testing.T) {
	c := shardedContract(t, testTree())
	second := ShardedSource{ID: "second", URLFingerprint: pack.Sum([]byte("http://second")), Tree: &seriesgroup.Node{Label: "__name__", Prefixes: []string{"c"}}}
	shards, err := second.Shards()
	if err != nil {
		t.Fatal(err)
	}
	for _, shard := range shards {
		c.Sources = append(c.Sources, shard.Source)
	}
	c.ShardedSources = append(c.ShardedSources, second)
	if err := validateContract(c); err != nil {
		t.Fatal(err)
	}
	plain := c.Sources[0].ID
	for name, want := range map[string]string{
		"a1": plain + " big.0000 big.0001 second.0001",
		"c1": plain + " big.0002 second.0000",
		"d1": plain + " big.0002 second.0001",
	} {
		var got []string
		for _, s := range c.selectedSources(Selection{Query: []seriesgroup.Values{{"__name__": {name}}}}) {
			got = append(got, s.ID)
		}
		if strings.Join(got, " ") != want {
			t.Errorf("%s: %v, want %s", name, got, want)
		}
	}
}

// A selection for a query leaves out the shards that cannot have its series: their
// windows are not loaded, counted or missed, but their coverage is reported.
func TestSelectLeavesOutShards(t *testing.T) {
	c := shardedContract(t, testTree()) // big.0000 and .0001 have a* and b*, the first with host x*
	tenant, other := c.Tenants[0], c.Sources[0].ID
	for backend, fixture := range coverageFixtures {
		t.Run(backend, func(t *testing.T) {
			f := fixture(t, c)
			state, err := f.repo.Status(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			generation, end := state.Generation, c.CoverageStart+c.WindowMS
			for _, source := range c.Sources {
				if source.ID == "big.0002" {
					continue
				}
				p := Publication{Tenant: tenant, SourceID: source.ID, Start: c.CoverageStart, End: end, Packs: hourPublication(tenant, source.ID, 1, 2).Packs}
				recordPublication(t, f.repo, p)
				if generation, err = f.publish(generation, p); err != nil {
					t.Fatal(err)
				}
			}
			sources := func(sel Selection) string {
				t.Helper()
				sel.Tenant, sel.Start, sel.End = tenant, c.CoverageStart, end
				plan, err := f.repo.Select(t.Context(), sel)
				if err != nil {
					return err.Error()
				}
				if plan.CoverageEnd != c.CoverageStart {
					t.Errorf("the plan hides the shard that is behind: %+v", plan)
				}
				var ids []string
				for _, w := range plan.Windows {
					if len(w.Packs) != 2 {
						t.Errorf("window of %s has %d packs", w.SourceID, len(w.Packs))
					}
					ids = append(ids, w.SourceID)
				}
				return strings.Join(ids, " ")
			}
			name := func(names ...string) []seriesgroup.Values { return []seriesgroup.Values{{"__name__": names}} }
			all := other + " big.0000 big.0001"
			for _, tc := range []struct {
				sel  Selection
				want string
			}{
				{Selection{}, all},
				{Selection{Query: []seriesgroup.Values{{}}}, all},
				{Selection{Query: name("a1")}, all},
				{Selection{Query: name("c")}, other},
				{Selection{Query: []seriesgroup.Values{{"__name__": {"b"}, "host": {"y"}}}}, other + " big.0001"},
				{Selection{Query: name("b"), SourceID: "big.0001"}, "big.0001"},
				{Selection{Query: name("c"), SourceID: "big.0001"}, ""},
				// The limits hold for what is selected.
				{Selection{Query: name("c"), MaxWindows: 1, MaxPacks: 2}, other},
				{Selection{Query: name("a"), MaxPacks: 5}, "query catalog pack limit exceeded"},
			} {
				if got := sources(tc.sel); got != tc.want {
					t.Errorf("%+v: %q, want %q", tc.sel, got, tc.want)
				}
			}
			// A lost window fails the queries that need its shard, and no others.
			for _, statement := range []string{
				`DELETE FROM packs WHERE window_id IN (SELECT id FROM windows WHERE source_id='big.0001')`,
				`DELETE FROM object_keys WHERE window_id IN (SELECT id FROM windows WHERE source_id='big.0001')`,
				`DELETE FROM windows WHERE source_id='big.0001'`,
			} {
				if backend == "sqlite" && strings.Contains(statement, "object_keys") {
					continue
				}
				if err := f.exec(statement); err != nil {
					t.Fatal(err)
				}
			}
			if got := sources(Selection{Query: []seriesgroup.Values{{"__name__": {"b"}, "host": {"x"}}}}); got != other+" big.0000" {
				t.Errorf("a query of another shard: %s", got)
			}
			if got := sources(Selection{Query: name("b")}); !strings.Contains(got, "source big.0001 are missing at") {
				t.Errorf("a query of the damaged shard: %s", got)
			}
		})
	}
}

// A contract that the catalog could not read again is refused before it is
// stored.
func TestTooLargeContract(t *testing.T) {
	c := contract()
	for i := range 60 {
		tree := &seriesgroup.Node{Label: "a", Prefixes: []string{strings.Repeat("&", 3500)}}
		s := ShardedSource{ID: fmt.Sprint("s", i), URLFingerprint: pack.Sum(fmt.Append(nil, i)), Tree: tree}
		shards, err := s.Shards()
		if err != nil {
			t.Fatal(err)
		}
		c.Sources, c.ShardedSources = append(c.Sources, shards[0].Source, shards[1].Source), append(c.ShardedSources, s)
	}
	if err := validateContract(c); err == nil || !strings.Contains(err.Error(), "bytes") {
		t.Fatalf("contract above 1 MiB: %v", err)
	}
}

// A source with shards can be added to a catalog, and survives a backup and the
// move to PostgreSQL.
func TestAddedShardsSurviveBackupAndImport(t *testing.T) {
	next := hourContract()
	sharded := shardedContract(t, testTree())
	next.Sources = append(next.Sources, sharded.Sources[len(contract().Sources):]...)
	next.ShardedSources = sharded.ShardedSources
	for name, fixture := range map[string]func(*testing.T, Contract) ledgerFixture{"sqlite": sqliteLedgerFixtureFor, "postgres": postgresLedgerFixtureFor} {
		t.Run(name, func(t *testing.T) {
			f := fixture(t, hourContract())
			added, err := f.repo.(StreamAdder).AddStreams(t.Context(), next)
			if err != nil || len(added) != 3 {
				t.Fatalf("%+v: %v", added, err)
			}
			status, err := f.repo.Status(t.Context())
			if err != nil || !EqualContract(status.Contract, next) || len(status.Coverage) != 4 {
				t.Fatalf("%+v: %v", status, err)
			}
			if _, err := f.repo.(StreamAdder).AddStreams(t.Context(), hourContract()); err == nil {
				t.Fatal("the shards were removed")
			}
		})
	}
	t.Run("import", func(t *testing.T) {
		ctx, dsn, _ := postgresTestDatabase(t)
		root := t.TempDir()
		s, err := CreateSQLite(ctx, filepath.Join(root, "state"), "original", next, BlobLocator{Type: "s3", Bucket: "test"})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if err := s.Backup(ctx, filepath.Join(root, "backup")); err != nil {
			t.Fatal(err)
		}
		restored, err := RestoreSQLite(ctx, filepath.Join(root, "backup"), filepath.Join(root, "restored"), "restored")
		if err != nil {
			t.Fatal(err)
		}
		defer restored.Close()
		destination, err := ImportSQLiteToPostgres(ctx, restored, dsn, "sharded-cutover")
		if err != nil {
			t.Fatal(err)
		}
		defer destination.Close()
		if got := postgresStatus(t, ctx, destination).Contract; !EqualContract(got, next) {
			t.Fatalf("%+v", got)
		}
	})
}

func BenchmarkStatusWithShards(b *testing.B) {
	for _, shards := range []int{0, 256} {
		b.Run(fmt.Sprint(shards), func(b *testing.B) {
			c := contract()
			if shards > 0 {
				c = shardedContract(b, balancedTree(0, shards))
			}
			db, err := CreateSQLite(context.Background(), filepath.Join(b.TempDir(), "catalog"), "shards", c, BlobLocator{Type: "local", Path: filepath.Join(b.TempDir(), "blobs")})
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()
			for b.Loop() {
				if _, err := db.Status(context.Background()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSelectShards(b *testing.B) {
	c := shardedContract(b, balancedTree(0, 256))
	for name, query := range map[string][]seriesgroup.Values{"all": nil, "one name": {{"__name__": {"metric_0077"}}}, "another label": {{"job": {"x"}}}} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				c.selectedSources(Selection{Query: query})
			}
		})
	}
}

// balancedTree divides n values of metric names in halves.
func balancedTree(from, n int) *seriesgroup.Node {
	if n == 1 {
		return nil
	}
	var prefixes []string
	for i := from; i < from+n/2; i++ {
		prefixes = append(prefixes, fmt.Sprintf("metric_%04d", i))
	}
	slices.Sort(prefixes)
	return &seriesgroup.Node{Label: "__name__", Prefixes: prefixes, With: balancedTree(from, n/2), Without: balancedTree(from+n/2, n-n/2)}
}
