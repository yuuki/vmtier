package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	vmencoding "github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/pack"
)

// backfillSource serves one sample of series x{job="a"} at timestamp ts to
// the export and to the archiver's verification queries.
func backfillSource(t *testing.T, ts int64) *httptest.Server {
	t.Helper()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		seconds := func(name string) int64 {
			f, err := strconv.ParseFloat(q.Get(name), 64)
			if err != nil {
				t.Errorf("source parameter %s: %v", name, err)
			}
			return int64(f*1000 + 0.5)
		}
		if strings.HasSuffix(r.URL.Path, "/export/native") {
			start, end := seconds("start"), seconds("end")
			body := vmencoding.MarshalInt64(nil, start)
			body = vmencoding.MarshalInt64(body, end)
			if ts >= start && ts <= end {
				mn := pack.MetricName(pack.Tenant{}, map[string]string{"__name__": "x", "job": "a"})
				name := mn.MarshalNoAccountIDProjectID(nil)
				var block storage.Block
				block.Init(&storage.TSID{}, []int64{ts}, []int64{7}, 0, 64)
				p := block.MarshalPortable(nil)
				body = vmencoding.MarshalUint32(body, uint32(len(name)))
				body = append(body, name...)
				body = vmencoding.MarshalUint32(body, uint32(len(p)))
				body = append(body, p...)
			}
			w.Header().Set("Content-Type", "VictoriaMetrics/native")
			w.Write(body)
			return
		}
		// The audit reads the index statistics, and lists names and series.
		if strings.HasSuffix(r.URL.Path, "/status/tsdb") {
			w.Write([]byte(`{"status":"success","data":{"totalSeries":1,"labelValueCountByLabelName":[{"name":"__name__","value":1}]}}`))
			return
		}
		if labels := strings.HasSuffix(r.URL.Path, "/values"); labels || strings.HasSuffix(r.URL.Path, "/series") {
			list := []any{}
			switch {
			case labels:
				list = append(list, "x")
			case q.Get("match[]") == `{__name__="x"}`:
				list = append(list, map[string]string{"__name__": "x", "job": "a"})
			}
			json.NewEncoder(w).Encode(map[string]any{"status": "success", "isPartial": false, "data": list})
			return
		}
		end := seconds("time")
		matrix := strings.HasPrefix(q.Get("query"), "{")
		kind, result := "vector", []any{}
		if matrix {
			kind = "matrix"
		}
		if ts > end-time.Hour.Milliseconds() && ts <= end {
			metric := map[string]string{"__name__": "x", "job": "a"}
			switch {
			case matrix:
				result = append(result, map[string]any{"metric": metric, "values": []any{[]any{float64(ts) / 1000, "7"}}})
			case strings.HasPrefix(q.Get("query"), "stale_"):
				result = append(result, map[string]any{"metric": metric, "value": []any{float64(end) / 1000, "0"}})
			default:
				result = append(result, map[string]any{"metric": metric, "value": []any{float64(end) / 1000, "1"}})
			}
		}
		json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": kind, "result": result}})
	}))
	t.Cleanup(source.Close)
	return source
}

func TestRunBackfillCLIOnSQLite(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	hourMS := time.Hour.Milliseconds()
	origin := (time.Now().UnixMilli()/hourMS - 6) * hourMS
	source := backfillSource(t, origin+hourMS+5)
	cfg := &config.Config{
		Store:            config.Store{Type: "local", Path: filepath.Join(root, "blobs")},
		Catalog:          config.Catalog{Type: "sqlite", Path: filepath.Join(root, "catalog"), ID: "cli-backfill"},
		Tenants:          []string{"1:0"},
		Sources:          []config.Source{{ID: "hot", URL: source.URL}},
		ArchiveAge:       "2h",
		HotRetention:     "24h",
		Lateness:         "1h",
		SafetyMargin:     "2h",
		Window:           "1h",
		LatenessEnforced: true,
		CoverageStart:    origin,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	blobLoc, err := cfg.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreateSQLite(ctx, cfg.Catalog.Path, cfg.Catalog.ID, cfg.ArchiveContract(), blobLoc)
	if err != nil {
		t.Fatal(err)
	}
	// Two windows were published empty, before the sample reached Hot.
	for i := int64(0); i < 2; i++ {
		if _, err := db.PublishWindow(ctx, uint64(i), catalog.Publication{Tenant: "1:0", SourceID: "hot", Start: origin + i*hourMS, End: origin + (i+1)*hourMS}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	run := func(opt backfillOptions) (archive.BackfillResult, error) {
		t.Helper()
		var buf bytes.Buffer
		runErr := runBackfill(ctx, cfg, opt, &buf)
		var res archive.BackfillResult
		if err := json.Unmarshal(buf.Bytes(), &res); err != nil && runErr == nil {
			t.Fatal(err)
		}
		return res, runErr
	}
	// The tenant and the source default to the only configured ones.
	opt := backfillOptions{start: origin, end: origin + 2*hourMS}
	dry := opt
	dry.dryRun = true
	if res, err := run(dry); err != nil || !res.DryRun || res.ReplacedWindows != 1 || res.NewPacks != 0 {
		t.Fatalf("dry run: %+v %v", res, err)
	}
	res, err := run(opt)
	if err != nil || res.Windows != 2 || res.ReplacedWindows != 1 || res.AddedSamples != 1 || res.AddedSeries != 1 || res.NewPacks != 1 {
		t.Fatalf("backfill: %+v %v", res, err)
	}
	if res, err := run(opt); err != nil || res.ReplacedWindows != 0 {
		t.Fatalf("repeated backfill: %+v %v", res, err)
	}
	// A range outside the published windows is refused, with a result.
	if res, err := run(backfillOptions{start: origin, end: origin + 3*hourMS}); err == nil || res.ReplacedWindows != 0 {
		t.Fatalf("range beyond coverage: %+v %v", res, err)
	}

	db, err = catalog.OpenSQLite(ctx, cfg.Catalog.Path, cfg.Catalog.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	plan, err := db.Select(ctx, catalog.Selection{Tenant: "1:0", Start: origin, End: origin + 2*hourMS})
	if err != nil || len(plan.Windows) != 2 || len(plan.Windows[0].Packs) != 0 || len(plan.Windows[1].Packs) != 1 || plan.Generation != 3 {
		t.Fatalf("plan after backfill: %+v %v", plan, err)
	}
}

func TestBackfillCommandRequiresARange(t *testing.T) {
	for _, args := range [][]string{{"backfill"}, {"backfill", "-config", "x.json"}, {"backfill", "-config", "x.json", "-start", "1"}, {"backfill", "-config", "x.json", "-start", "1", "-end", "2", "extra"}} {
		if err := run(args); err == nil || !strings.Contains(err.Error(), "backfill requires") {
			t.Fatalf("%v: %v", args, err)
		}
	}
}
