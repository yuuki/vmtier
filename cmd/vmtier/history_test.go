package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	vmencoding "github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/pack"
)

func TestImportHistory(t *testing.T) {
	const w = int64(3600000)
	start := (time.Now().UnixMilli()/w - 8) * w
	var fail atomic.Bool
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/export/native") {
			sec, _ := strconv.ParseFloat(r.URL.Query().Get("start"), 64)
			ms := int64(sec * 1000)
			calls.Add(1)
			if fail.Load() && ms == start && strings.Contains(r.URL.Path, "/3:4/") {
				out.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			out.Header().Set("Content-Type", "VictoriaMetrics/native")
			out.Write(vmencoding.MarshalInt64(vmencoding.MarshalInt64(nil, ms), ms+w-1))
			return
		}
		kind := "vector"
		if strings.HasPrefix(r.URL.Query().Get("query"), "{") {
			kind = "matrix"
		}
		fmt.Fprintf(out, `{"status":"success","data":{"resultType":%q,"result":[]}}`, kind)
	}))
	defer server.Close()
	root := t.TempDir()
	c := config.Config{Catalog: config.Catalog{Type: "sqlite", Path: filepath.Join(root, "db"), ID: "new"}, Store: config.Store{Type: "local", Path: filepath.Join(root, "objects")}, Sources: []config.Source{{ID: "hot", URL: "http://127.0.0.1:1"}}, Tenants: []string{"1:2", "3:4"}, CoverageStart: start, Window: "1h", HotRetention: "7h", ArchiveAge: "2h", SafetyMargin: "15m", Lateness: "30m", LatenessEnforced: true}
	cfg, plan := filepath.Join(root, "config"), filepath.Join(root, "plan")
	write := func(path string, v any) {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(cfg, c)
	gen := func(id string, i, j int64) historyGeneration {
		g := historyGeneration{ID: id, Inventory: "snapshot-" + id, Verified: true, Start: start + i*w, End: start + j*w, Retention: "720h", Sources: []config.Source{{ID: "hot", URL: server.URL}}}
		for k := i; k < j; k++ {
			for _, tenant := range c.Tenants {
				g.Empty = append(g.Empty, archive.HistoryWindow{Tenant: tenant, Source: "hot", Start: start + k*w})
			}
		}
		return g
	}
	p := historyPlan{CatalogID: "new", VMVersion: pack.VMVersion, Generations: []historyGeneration{gen("A", 0, 2), gen("B", 2, 3)}}
	invoke := func(id, want string, extra ...string) {
		t.Helper()
		write(plan, p)
		err := run(append([]string{"import-history", "-config", cfg, "-plan", plan, "-generation", id}, extra...))
		if (want == "" && err != nil) || (want != "" && (err == nil || !strings.Contains(err.Error(), want))) {
			t.Fatalf("want %q, got %v", want, err)
		}
	}
	invoke("A", "", "-check")
	p.Generations[0].Retention = "7h"
	invoke("A", "safe restore retention", "-check")
	p.Generations[0].Retention = "720h"
	p.Generations[0].Verified = false
	invoke("A", "verified inventory")
	p.Generations[0].Verified = true
	p.Generations[1].Start++
	invoke("A", "contiguous")
	p.Generations[1].Start--
	p.Generations[1].Sources[0].URL = c.Sources[0].URL + "/"
	invoke("A", "live Hot source", "-check")
	p.Generations[1].Sources = nil
	invoke("A", "source endpoints")
	p.Generations[1] = gen("B", 2, 3)
	if err := run([]string{"catalog", "init", "-config", cfg}); err != nil {
		t.Fatal(err)
	}
	invoke("B", "out of order")
	fail.Store(true)
	invoke("A", "503")
	protected, err := catalog.OpenHistory(t.Context(), c.Catalog.Path, c.Catalog.ID)
	if err != nil {
		t.Fatal(err)
	}
	intermediate, err := protected.Status(t.Context())
	protected.Close()
	if err != nil || intermediate.SchemaVersion != -catalog.SQLiteSchemaVersion || intermediate.Generation != 1 || intermediate.Coverage[0].End != start+w || intermediate.Coverage[1].End != start {
		t.Fatalf("interrupted import: %+v %v", intermediate, err)
	}
	if err := run([]string{"status", "-config", cfg}); err == nil || !strings.Contains(err.Error(), "unfinished") {
		t.Fatalf("guard: %v", err)
	}
	p.Generations[0].Inventory = "changed"
	invoke("A", "differs")
	p.Generations[0].Inventory = "snapshot-A"
	fail.Store(false)
	invoke("A", "")
	invoke("A", "")
	invoke("B", "")
	invoke("B", "new catalog")
	parsed, err := config.Read(cfg)
	if err != nil {
		t.Fatal(err)
	}
	db, err := openConfiguredSQLite(t.Context(), parsed)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	st, err := db.Status(t.Context())
	if err != nil || st.Generation != 6 || st.Coverage[0].End != start+3*w || st.Coverage[1].End != start+3*w {
		t.Fatalf("%+v %v", st, err)
	}
	// An unconfirmed empty window must not advance a fresh catalog.
	c.Catalog.Path = filepath.Join(root, "another")
	c.Catalog.ID = "another"
	c.Store.Path = filepath.Join(root, "other-objects")
	write(cfg, c)
	p.CatalogID = "another"
	p.Generations[0].Empty = nil
	if err := run([]string{"catalog", "init", "-config", cfg}); err != nil {
		t.Fatal(err)
	}
	invoke("A", "emptiness differs")
	invoke("A", "emptiness differs")
	// Six commits, one failed export and two emptiness checks.
	if calls.Load() != 9 {
		t.Fatalf("native requests %d", calls.Load())
	}
}

func TestHistoryDuplicateRestoreEndpoint(t *testing.T) {
	c := config.Config{Sources: []config.Source{{ID: "a", URL: "http://live-a"}, {ID: "b", URL: "http://live-b"}}}
	g := historyGeneration{Retention: "720h", Sources: []config.Source{{ID: "a", URL: "http://restore"}, {ID: "b", URL: "http://RESTORE:80/"}}}
	if _, _, err := g.validate(&c, time.Now()); err == nil || !strings.Contains(err.Error(), "duplicate restore endpoint") {
		t.Fatalf("got %v", err)
	}
}
