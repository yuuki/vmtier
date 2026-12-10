package archive

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/pack"
)

// committedIndexes returns, for each committed pack of the test tenant in
// window order, whether its index object has the binary encoding. It checks
// that the key suffix names the encoding and that the complete decoder accepts
// the object.
func committedIndexes(t *testing.T, a *Archiver, start, end int64) []bool {
	t.Helper()
	ctx := context.Background()
	plan, err := a.Catalog.Select(ctx, catalog.Selection{Tenant: "7:3", Start: start, End: end, MaxPlanBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	var out []bool
	for _, window := range plan.Windows {
		for _, ref := range window.Packs {
			data, err := a.Store.Get(ctx, ref.IndexKey)
			if err != nil {
				t.Fatal(err)
			}
			binary := pack.IsBinaryIndex(data)
			if suffix := map[bool]string{false: ".json", true: ".idx"}[binary]; !strings.HasSuffix(ref.IndexKey, suffix) {
				t.Fatalf("index key %q does not name its encoding", ref.IndexKey)
			}
			idx, err := pack.ParseIndex(data, pack.Limits{})
			if err != nil || idx.SHA256 != ref.DataSHA256 || idx.Start != window.Start || idx.End != window.End {
				t.Fatalf("committed index %q: %v", ref.IndexKey, err)
			}
			out = append(out, binary)
		}
	}
	return out
}

// The index encoding is a property of each pack, not of the catalog: after
// the setting changes, one catalog holds indexes of both encodings. A query
// over them returns the samples of a catalog that holds only JSON indexes.
// Compaction reads sources of either encoding and writes the configured one.
func TestOneCatalogServesAndCompactsIndexesOfBothEncodings(t *testing.T) {
	ctx := context.Background()
	server, _ := newSQLiteSource(t, "multipack")
	now := testNow.Add(3 * time.Hour)
	encodings := []pack.IndexEncoding{pack.IndexEncodingJSON, pack.IndexEncodingBinary, pack.IndexEncodingBinary, pack.IndexEncodingJSON}
	archive := func(encoding func(int) pack.IndexEncoding) (*Archiver, Config, string) {
		cfg := baseConfig(server.URL)
		a, catalogPath := newSQLiteArchiver(t, cfg)
		for i := range encodings {
			a.Config.IndexEncoding = encoding(i)
			if result, err := a.RunPass(ctx, now); err != nil || result.CommittedWindows != 1 || result.Samples != 3 {
				t.Fatalf("window %d: %+v %v", i, result, err)
			}
		}
		return a, cfg, catalogPath
	}
	mixed, cfg, mixedPath := archive(func(i int) pack.IndexEncoding { return encodings[i] })
	jsonOnly, _, jsonPath := archive(func(int) pack.IndexEncoding { return pack.IndexEncodingJSON })
	start, end := cfg.CoverageStart, cfg.CoverageStart+int64(len(encodings))*cfg.Window.Milliseconds()
	stored := committedIndexes(t, mixed, start, end)
	if len(stored) < len(encodings) {
		t.Fatalf("committed %d packs", len(stored))
	}
	var binaries int
	for _, binary := range stored {
		if binary {
			binaries++
		}
	}
	if binaries == 0 || binaries == len(stored) {
		t.Fatalf("the catalog does not hold both encodings: %v", stored)
	}
	for _, binary := range committedIndexes(t, jsonOnly, start, end) {
		if binary {
			t.Fatal("the default encoding is not JSON")
		}
	}
	wantRows, want := sampleView(t, jsonOnly, cfg, jsonPath, start, end)
	rows, got := sampleView(t, mixed, cfg, mixedPath, start, end)
	if got != want || rows != wantRows || strings.Count(got, "=") != 3*len(encodings) {
		t.Fatalf("samples of the mixed catalog (%d rows):\n%s\nsamples of JSON indexes only (%d rows):\n%s", rows, got, wantRows, want)
	}
	compactor := &Compactor{Store: mixed.Store, Catalog: mixed.Catalog, TargetWindow: 2 * time.Hour, IndexEncoding: pack.IndexEncodingBinary}
	result, err := compactor.RunPass(ctx)
	if err != nil || result.Spans != 2 || result.ReplacedWindows != len(encodings) {
		t.Fatalf("compaction: %+v %v", result, err)
	}
	for _, binary := range committedIndexes(t, mixed, start, end) {
		if !binary {
			t.Fatal("a compacted pack does not have the configured binary index")
		}
	}
	if _, got = sampleView(t, mixed, cfg, mixedPath, start, end); got != want {
		t.Fatalf("after compaction:\n%s\nwant\n%s", got, want)
	}
	// Compaction with the default setting writes JSON indexes from binary sources.
	second := &Compactor{Store: mixed.Store, Catalog: mixed.Catalog, TargetWindow: 4 * time.Hour}
	if result, err := second.RunPass(ctx); err != nil || result.Spans != 1 {
		t.Fatalf("second compaction: %+v %v", result, err)
	}
	for _, binary := range committedIndexes(t, mixed, start, end) {
		if binary {
			t.Fatal("a pack compacted with the default setting has a binary index")
		}
	}
	if _, got = sampleView(t, mixed, cfg, mixedPath, start, end); got != want {
		t.Fatalf("after the second compaction:\n%s\nwant\n%s", got, want)
	}
	cfg.IndexEncoding = pack.IndexEncoding(7)
	if err := cfg.Validate(now); err == nil || !strings.Contains(err.Error(), "index encoding") {
		t.Fatalf("unknown index encoding accepted: %v", err)
	}
}
