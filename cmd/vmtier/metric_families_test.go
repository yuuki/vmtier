package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/gateway"
	"github.com/yuuki/vmtier/internal/querylimit"
)

var (
	metricSampleLine = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[a-zA-Z_][a-zA-Z0-9_]*="(?:[^"\\\n]|\\.)*"(?:,[a-zA-Z_][a-zA-Z0-9_]*="(?:[^"\\\n]|\\.)*")*\})? (\S+)$`)
	metricHelpLine   = regexp.MustCompile(`^# HELP ([a-zA-Z_:][a-zA-Z0-9_:]*) ([^\\\n]+)$`)
	metricTypeLine   = regexp.MustCompile(`^# TYPE ([a-zA-Z_:][a-zA-Z0-9_:]*) (counter|gauge)$`)
)

// checkExposition checks the rules of the Prometheus text format 0.0.4 that
// /metrics must keep: each metric name has one HELP line and then one TYPE
// line before its first sample, its samples are together, every name is in
// metricFamilies, counters end in _total and gauges do not, and every value
// parses as a float. It returns the metric names in their order.
func checkExposition(t *testing.T, text string) []string {
	t.Helper()
	if !strings.HasSuffix(text, "\n") {
		t.Fatalf("exposition does not end with a newline:\n%s", text)
	}
	var names []string
	seen := map[string]bool{}
	current, state := "", "samples"
	for i, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		if m := metricHelpLine.FindStringSubmatch(line); m != nil {
			if seen[m[1]] {
				t.Fatalf("line %d: metric %s appears in two groups:\n%s", i+1, m[1], text)
			}
			if m[2] != metricFamilies[m[1]].help {
				t.Fatalf("line %d: help of %s differs from metricFamilies", i+1, m[1])
			}
			seen[m[1]], current, state = true, m[1], "help"
			names = append(names, m[1])
			continue
		}
		if m := metricTypeLine.FindStringSubmatch(line); m != nil {
			if state != "help" || m[1] != current {
				t.Fatalf("line %d: TYPE of %s does not follow its HELP line", i+1, m[1])
			}
			family, ok := metricFamilies[m[1]]
			if !ok || m[2] != family.kind {
				t.Fatalf("line %d: type of %s differs from metricFamilies", i+1, m[1])
			}
			if (m[2] == counter) != strings.HasSuffix(m[1], "_total") {
				t.Fatalf("line %d: %s is a %s; only counters end in _total", i+1, m[1], m[2])
			}
			state = "type"
			continue
		}
		m := metricSampleLine.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("line %d is not a valid sample, HELP or TYPE line: %q", i+1, line)
		}
		if _, ok := metricFamilies[m[1]]; !ok {
			t.Fatalf("line %d: metric %s is not in metricFamilies", i+1, m[1])
		}
		if m[1] != current || state == "help" {
			t.Fatalf("line %d: sample of %s is not in the group after its TYPE line:\n%s", i+1, m[1], text)
		}
		if _, err := strconv.ParseFloat(m[3], 64); err != nil {
			t.Fatalf("line %d: value %q of %s does not parse: %v", i+1, m[3], m[1], err)
		}
		state = "samples"
	}
	if state == "help" {
		t.Fatalf("exposition ends after a HELP line:\n%s", text)
	}
	return names
}

func TestExposeMetricsGroupsSamplesAfterTheirMetadata(t *testing.T) {
	raw := "vmtier_stream_windows{tenant=\"1:2\",source=\"a\"} 1\nvmtier_stream_packs{tenant=\"1:2\",source=\"a\"} 2\n" +
		"vmtier_ready 1\n\nvmtier_stream_windows{tenant=\"1:2\",source=\"b\"} 3\nvmtier_stream_packs{tenant=\"1:2\",source=\"b\"} 4\n"
	var out strings.Builder
	if err := exposeMetrics(&out, []byte(raw)); err != nil {
		t.Fatal(err)
	}
	want := "# HELP vmtier_stream_windows " + metricFamilies["vmtier_stream_windows"].help + "\n# TYPE vmtier_stream_windows gauge\n" +
		"vmtier_stream_windows{tenant=\"1:2\",source=\"a\"} 1\nvmtier_stream_windows{tenant=\"1:2\",source=\"b\"} 3\n" +
		"# HELP vmtier_stream_packs " + metricFamilies["vmtier_stream_packs"].help + "\n# TYPE vmtier_stream_packs gauge\n" +
		"vmtier_stream_packs{tenant=\"1:2\",source=\"a\"} 2\nvmtier_stream_packs{tenant=\"1:2\",source=\"b\"} 4\n" +
		"# HELP vmtier_ready " + metricFamilies["vmtier_ready"].help + "\n# TYPE vmtier_ready gauge\nvmtier_ready 1\n"
	if out.String() != want {
		t.Fatalf("exposition:\n%s\nwant:\n%s", out.String(), want)
	}
	checkExposition(t, out.String())
}

// Every name in metricFamilies is written by the code of this command, so the
// list holds no metric that /metrics no longer writes.
func TestMetricFamiliesNameWrittenMetrics(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var source strings.Builder
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") || file == "metric_families.go" {
			continue
		}
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		source.Write(data)
	}
	for name, family := range metricFamilies {
		if !strings.Contains(source.String(), name) {
			t.Errorf("metricFamilies lists %s, which no writer writes", name)
		}
		if family.help == "" || strings.ContainsAny(family.help, "\\\n") {
			t.Errorf("help of %s is empty or needs escaping", name)
		}
	}
}

func TestServiceMetricsAreAValidExposition(t *testing.T) {
	ctx := context.Background()
	c, _ := sqliteCLIConfig(t, t.TempDir(), false)
	c.Catalog.Type, c.Catalog.Path = "sqlite", filepath.Join(t.TempDir(), "catalog")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	blob, err := c.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreateSQLite(ctx, c.Catalog.Path, c.Catalog.ID, c.ArchiveContract(), blob)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := c.OpenBlobs()
	if err != nil {
		t.Fatal(err)
	}
	if closer, ok := store.(interface{ Close() error }); ok {
		defer closer.Close()
	}
	reader, err := c.RepositoryReader(store, db)
	if err != nil {
		t.Fatal(err)
	}
	api := gateway.New(metricsLimitBackend{}, gateway.Limits{})
	if _, err := api.InitSearch(ctx, nil, &storage.SearchQuery{AccountID: 1, ProjectID: 2, MinTimestamp: 1, MaxTimestamp: 2}); querylimit.Reason(err) != querylimit.ReadBytes {
		t.Fatalf("fixture refusal: %v", err)
	}
	var stats serviceStats
	stats.windowFailures.init(&c)
	stats.windowFailures.record("1:2", "hot", context.DeadlineExceeded)
	recorder := httptest.NewRecorder()
	serveMux(ctx, &c, reader, api, store, &stats).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("scrape status=%d", recorder.Code)
	}
	if got := recorder.Header().Get("Content-Type"); got != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("Content-Type %q", got)
	}
	names := checkExposition(t, recorder.Body.String())
	// The labeled families written in loops are among the checked groups.
	for _, want := range []string{"vmtier_stream_coverage_end_ms", "vmtier_stream_archive_lag_seconds", "vmtier_coverage_end_ms", "vmtier_query_limit_refusals_total", "vmtier_archive_failed_windows_total", "vmtier_catalog_unpublished_objects", "vmtier_build_info", "vmtier_ready"} {
		found := false
		for _, name := range names {
			found = found || name == want
		}
		if !found {
			t.Fatalf("scrape lacks %s:\n%s", want, recorder.Body.String())
		}
	}
}
