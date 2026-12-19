package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/pack"
)

func overlapServer(t *testing.T, boundary int64, mode string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != http.MethodGet || q.Get("deny_partial_response") != "1" || !strings.Contains(r.URL.Path, "/1:2/") {
			t.Errorf("unexpected request %s", r.URL)
		}
		times := []int64{boundary - 1, boundary}
		values := []float64{7, decimal.StaleNaN}
		names := []string{"a", "b"}
		switch mode {
		case "missing":
			names = names[:1]
		case "empty":
			names = nil
		case "changed", "corrupt":
			values[0] = 9
		case "stale":
			values[1] = 8
		}
		native := strings.HasSuffix(r.URL.Path, "/export/native")
		if native && (q.Get("start") != fmt.Sprintf("%d.999", boundary/1000-1) || q.Get("end") != fmt.Sprintf("%d.000", boundary/1000)) {
			t.Error(r.URL)
		}
		body := encoding.MarshalInt64(encoding.MarshalInt64(nil, boundary-1), boundary)
		kind := "vector"
		result := []any{}
		for _, name := range names {
			labels := map[string]string{"__name__": name, "job": "test"}
			if native {
				mn := pack.MetricName(pack.Tenant{}, labels).MarshalNoAccountIDProjectID(nil)
				add := func(vs []float64) {
					vals, scale := decimal.AppendFloatToDecimal(nil, vs)
					var b storage.Block
					b.Init(&storage.TSID{}, times, vals, scale, 64)
					data := b.MarshalPortable(nil)
					body = append(encoding.MarshalUint32(body, uint32(len(mn))), mn...)
					body = append(encoding.MarshalUint32(body, uint32(len(data))), data...)
				}
				if mode == "first" {
					add([]float64{1, decimal.StaleNaN})
				}
				add(values)
				continue
			}
			expr := q.Get("query")
			if strings.HasPrefix(expr, "{") {
				rows := []any{}
				for i, ms := range times {
					rows = append(rows, []any{float64(ms) / 1000, fmt.Sprint(values[i])})
				}
				result = append(result, map[string]any{"metric": labels, "values": rows})
			} else {
				stale := 1
				if mode == "stale" {
					stale = 0
				}
				count := 2 - stale
				if strings.HasPrefix(expr, "stale_") {
					count = stale
				}
				result = append(result, map[string]any{"metric": labels, "value": []any{boundary / 1000, strconv.Itoa(count)}})
			}
		}
		if native {
			w.Header().Set("Content-Type", "VictoriaMetrics/native")
			w.Write(body)
			return
		}
		if strings.HasPrefix(q.Get("query"), "{") {
			kind = "matrix"
		}
		if kind == "vector" && mode == "hidden-partial" {
			fmt.Fprint(w, `{"isPartial":true,"isPartial":false,"status":"success","data":`)
			json.NewEncoder(w).Encode(map[string]any{"resultType": kind, "result": result})
			fmt.Fprint(w, "}")
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"status": "success", "isPartial": mode == "partial", "data": map[string]any{"resultType": kind, "result": result}})
	}))
}

func TestHistoryOverlap(t *testing.T) {
	const hour = int64(3600000)
	boundary := (time.Now().UnixMilli()/hour - 5) * hour
	for _, mode := range []string{"match", "missing", "changed", "stale", "partial", "empty", "truncated", "identity", "absent", "hidden-partial", "corrupt"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			first := overlapServer(t, boundary, "first")
			defer first.Close()
			second := overlapServer(t, boundary, mode)
			defer second.Close()
			file := func(name string, v any) string {
				b, err := json.Marshal(v)
				if err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(root, name)
				if err = os.WriteFile(path, b, 0600); err != nil {
					t.Fatal(err)
				}
				return path
			}
			sources := func(url string) []config.Source { return []config.Source{{ID: "hot", URL: url}} }
			c := config.Config{Catalog: config.Catalog{Type: "sqlite", Path: filepath.Join(root, "catalog"), ID: "new"}, Store: config.Store{Type: "local", Path: filepath.Join(root, "objects")}, Sources: sources(second.URL), Tenants: []string{"1:2"}, CoverageStart: boundary - hour, Window: "1h", HotRetention: "7h", ArchiveAge: "2h", SafetyMargin: "15m", Lateness: "30m", LatenessEnforced: true}
			p := historyPlan{CatalogID: "new", VMVersion: pack.VMVersion, Generations: []historyGeneration{{ID: "A", Inventory: "snapshot", Start: c.CoverageStart, End: boundary, Retention: "720h", Sources: sources(first.URL)}}}
			plan := file("plan", p)
			evidence := filepath.Join(root, "evidence")
			args := []string{"history-overlap", "-plan", plan, "-config", file("config", c), "-generation", "A", "-source", "hot", "-tenant", "1:2", "-start", fmt.Sprint(boundary - 1), "-end", fmt.Sprint(boundary + 1), "-closed"}
			if mode != "absent" {
				if err := run(append(args, "-save", evidence)); err != nil {
					t.Fatal(err)
				}
				first.Close()
			}
			if mode == "truncated" {
				if err := os.Truncate(evidence, 20); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "corrupt" {
				// A damaged capture now agrees with the changed successor.
				b, err := os.ReadFile(evidence)
				if err != nil {
					t.Fatal(err)
				}
				b = bytes.ReplaceAll(b, []byte(" 7\n"), []byte(" 9\n"))
				if err = os.WriteFile(evidence, b, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "identity" {
				p.Generations[0].Inventory = "other"
				file("plan", p)
			}
			err := run(append(args, "-compare", evidence))
			if (err == nil) != (mode == "match") {
				t.Fatalf("comparison: %v", err)
			}
			if mode == "missing" || mode == "changed" || mode == "stale" {
				if !strings.Contains(err.Error(), "mismatch") {
					t.Fatal(err)
				}
			}
			for _, path := range []string{c.Catalog.Path, c.Store.Path} {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("Cold path %s: %v", path, err)
				}
			}
		})
	}
}
