package cold

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/pack"
)

// damageCatalog changes the catalog database of f outside vmtier.
func damageCatalog(t *testing.T, f *testFixture, statements ...string) {
	t.Helper()
	raw, err := sql.Open("sqlite3", filepath.Join(filepath.Dir(f.blobDir), "catalog", catalog.SQLiteFile))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	for _, statement := range statements {
		if _, err := raw.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
}

// A query over a window row that is lost or shortened while the coverage
// stays fails, with a cold and with a warm cache, before any object read.
func TestReaderRefusesMissingWindows(t *testing.T) {
	for _, damage := range []string{"removed", "shortened"} {
		for position, start := range map[string]int64{"first": 0, "middle": 100, "last": 200} {
			for _, warm := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/warm=%t", damage, position, warm), func(t *testing.T) {
					f := unpublishedFixture(t, longAge)
					for i := int64(0); i < 3; i++ {
						publish(t, f.db, "1:2", "hot", i*100, writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, i*100, i+1))
					}
					// The last sample of the damaged window.
					narrow := storage.NewSearchQuery(1, 2, start+90, start+90, nil, 100)
					if warm {
						for _, q := range []*storage.SearchQuery{storage.NewSearchQuery(1, 2, 0, 299, nil, 100), narrow} {
							if got, err := f.reader.Search(ctx, q); err != nil || len(got) == 0 {
								t.Fatalf("complete catalog: %v %v", got, err)
							}
						}
					}
					if damage == "removed" {
						damageCatalog(t, f, fmt.Sprintf(`DELETE FROM packs WHERE window_id=(SELECT id FROM windows WHERE start_ms=%d)`, start),
							fmt.Sprintf(`DELETE FROM windows WHERE start_ms=%d`, start))
					} else {
						damageCatalog(t, f, fmt.Sprintf(`UPDATE windows SET end_ms=end_ms-32 WHERE start_ms=%d`, start))
					}
					before := f.blobs.Stats()
					got, err := f.reader.Search(ctx, narrow)
					if err == nil || !strings.Contains(err.Error(), "are missing at") {
						t.Fatalf("missing window became %d blocks, %v", len(got), err)
					}
					if got, err := f.reader.Search(ctx, storage.NewSearchQuery(1, 2, 0, 299, nil, 100)); err == nil {
						t.Fatalf("missing window became a shorter result of %d blocks", len(got))
					}
					if f.blobs.Stats() != before {
						t.Fatal("object I/O for a plan with a missing window")
					}
				})
			}
		}
	}
}
