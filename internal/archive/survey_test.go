package archive

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/seriesgroup"
)

func shardSurvey(source *groupSource, maxSeries int64) (*ShardSurvey, time.Time) {
	day := time.UnixMilli(groupStart).UTC().Truncate(24 * time.Hour)
	cfg := source.config(1000)
	cfg.Tenants, cfg.Retention = []string{"1:2"}, 72*time.Hour
	return &ShardSurvey{Config: cfg, SourceID: "hot", URL: "http://source.invalid", Day: day, MaxSeries: maxSeries, Replicas: 1, retryDelay: time.Microsecond}, day.Add(24 * time.Hour)
}

// checkShards compares the report with the series that each shard selects.
func checkShards(t *testing.T, report *ShardReport, series []map[string]string, replicas int) {
	t.Helper()
	groups, err := report.Tree.Groups()
	if err != nil || len(groups) != len(report.Shards) {
		t.Fatalf("%d groups, %+v: %v", len(groups), report, err)
	}
	for i, group := range groups {
		n := 0
		for _, labels := range series {
			if group.Matches(labels) {
				n++
			}
		}
		s := report.Shards[i]
		if s.Series != int64((n+replicas-1)/replicas) || s.Series > report.MaxSeries || s.ID != fmt.Sprintf("hot.%04d", i) {
			t.Errorf("shard %d has %d series: %+v", i, n, s)
		}
	}
}

// A few metrics hold most series, and more names exist than the source lists.
func TestProposedShardsAreSmallEnough(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2))
	source := &groupSource{}
	for name := range 1500 {
		for i := range 12000/(name+3) + 1 {
			source.series = append(source.series, map[string]string{
				"__name__": fmt.Sprintf("%s_%c%c_metric_%d", []string{"node", "container", "kube", "app"}[rnd.IntN(4)], 'a'+rnd.IntN(26), 'a'+rnd.IntN(26), name),
				"instance": fmt.Sprintf("10.0.%d.%d:9100", i%16, i/16), "job": "x",
			})
			if name > 2 && i > 0 {
				source.series[len(source.series)-1]["__name__"] = source.series[len(source.series)-2]["__name__"]
			}
		}
	}
	survey, now := shardSurvey(source, 3000)
	report, err := survey.Run(context.Background(), now)
	if err != nil || !report.Proposed || report.Tenants[0].Series != int64(len(source.series)) {
		t.Fatalf("%+v: %v", report, err)
	}
	checkShards(t, report, source.series, 1)
	checkFewShards(t, report, len(source.series))

	// The proposed tree is a configured one, and is measured without a change.
	configured, _ := shardSurvey(source, 3000)
	configured.Tree = report.Tree
	again, err := configured.Run(context.Background(), now)
	if err != nil || again.Proposed || !slices.Equal(again.Shards, report.Shards) {
		t.Fatalf("%+v: %v", again, err)
	}
	configured.MaxSeries = 1000
	if again, err = configured.Run(context.Background(), now); !errors.Is(err, ErrShardTooLarge) || len(again.Shards) != len(report.Shards) || again.Error == "" {
		t.Fatalf("%+v: %v", again, err)
	}
}

func TestShardSurveyWithReplicas(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c", "d", "a", "b", "c", "d")}
	survey, now := shardSurvey(source, 2)
	survey.Replicas = 2
	report, err := survey.Run(context.Background(), now)
	if err != nil || report.Tenants[0].Series != 4 || len(report.Shards) != 2 {
		t.Fatalf("%+v: %v", report, err)
	}
	checkShards(t, report, source.series, 2)
}

// Every tenant gets the same shards, so the largest one decides each division.
func TestShardSurveyOfSeveralTenants(t *testing.T) {
	first, second := &groupSource{series: namedSeries("a", "b", "c", "z")}, &groupSource{series: namedSeries("a", "x", "y", "z")}
	survey, now := shardSurvey(first, 2)
	survey.Config.Tenants = []string{"1:2", "3:4"}
	survey.Config.HTTPClient = &http.Client{Transport: tenantSources{"/select/1:2/": first, "/select/3:4/": second}}
	report, err := survey.Run(context.Background(), now)
	if err != nil || len(report.Tenants) != 2 {
		t.Fatalf("%+v: %v", report, err)
	}
	groups, err := report.Tree.Groups()
	if err != nil {
		t.Fatal(err)
	}
	for i, group := range groups {
		most := 0
		for _, source := range []*groupSource{first, second} {
			most = max(most, len(source.matching("{"+group.Selector()+"}")))
		}
		if report.Shards[i].Series != int64(most) || most > 2 {
			t.Errorf("shard %d has %d series: %+v", i, most, report.Shards[i])
		}
	}
}

type tenantSources map[string]*groupSource

func (s tenantSources) RoundTrip(r *http.Request) (*http.Response, error) {
	for prefix, source := range s {
		if strings.HasPrefix(r.URL.Path, prefix) {
			return source.RoundTrip(r)
		}
	}
	return nil, fmt.Errorf("unexpected request %s", r.URL)
}

func TestShardSurveyFailures(t *testing.T) {
	refuse := func(path, message string) func(string, int) (int, string) {
		return func(p string, _ int) (int, string) {
			if p == path {
				return http.StatusUnprocessableEntity, message
			}
			return 0, ""
		}
	}
	same := []map[string]string{{"__name__": "a", "x": "\x01"}, {"__name__": "a", "x": "\x02"}, {"__name__": "a", "x": "\x00"}}
	for name, tc := range map[string]struct {
		source *groupSource
		change func(*ShardSurvey)
		want   string
	}{
		"no series":                {&groupSource{}, nil, "no series"},
		"short queries only":       {&groupSource{series: namedSeries("a"), refuse: refuse("query", "too long query")}, nil, "-search.maxQueryLen"},
		"no statistics":            {&groupSource{series: namedSeries("a"), refuse: refuse("status/tsdb", "down")}, nil, "tenant 1:2"},
		"values that no tree has":  {&groupSource{series: same}, nil, "cannot be divided"},
		"a day before retention":   {&groupSource{series: namedSeries("a")}, func(s *ShardSurvey) { s.Day = s.Day.AddDate(0, 0, -3) }, "does not have the whole day"},
		"a day that is not over":   {&groupSource{series: namedSeries("a")}, func(s *ShardSurvey) { s.Day = s.Day.AddDate(0, 0, 1) }, "does not have the whole day"},
		"no size":                  {&groupSource{series: namedSeries("a")}, func(s *ShardSurvey) { s.MaxSeries = 0 }, "must be positive"},
		"a tree that is not valid": {&groupSource{series: namedSeries("a")}, func(s *ShardSurvey) { s.Tree = &seriesgroup.Node{Label: "a"} }, "needs a prefix"},
	} {
		survey, now := shardSurvey(tc.source, 1)
		if tc.change != nil {
			tc.change(survey)
		}
		if report, err := survey.Run(context.Background(), now); err == nil || !strings.Contains(err.Error(), tc.want) || report.Error == "" {
			t.Errorf("%s: %+v: %v", name, report, err)
		}
	}
	survey, now := shardSurvey(&groupSource{series: namedSeries("a", "b")}, 2)
	if report, err := survey.Run(context.Background(), now); err != nil || !report.Proposed || report.Tree != nil || len(report.Shards) != 0 {
		t.Errorf("a source that needs no shards: %+v: %v", report, err)
	}
}

func checkFewShards(t *testing.T, report *ShardReport, series int) {
	t.Helper()
	least := (series + int(report.MaxSeries) - 1) / int(report.MaxSeries)
	t.Logf("%d series, %d shards, %d at least", series, len(report.Shards), least)
	if len(report.Shards) > 2*least+1 {
		t.Errorf("%d shards for %d series, although %d can be enough", len(report.Shards), series, least)
	}
}

// The source counts only 1,000 values: of many with the same number of series
// the first ones in their order.
func TestProposedShardsOfManyEqualValues(t *testing.T) {
	rnd := rand.New(rand.NewPCG(3, 4))
	id := func(int) string { return fmt.Sprintf("%016x", rnd.Uint64()) }
	pod := func(i int) string { return fmt.Sprintf("app-%c%c-%05x", 'a'+i%23, 'a'+i%7, rnd.Uint32()>>12) }
	number := func(i int) string { return fmt.Sprint(i) }
	for name, tc := range map[string]struct {
		label         string
		value         func(int) string
		values, each  int
		maxSeriesList bool
	}{
		"identifiers":                      {"id", id, 20000, 1, false},
		"numbers":                          {"id", number, 20000, 1, false},
		"pods":                             {"pod", pod, 4000, 5, false},
		"names":                            {"__name__", pod, 20000, 1, false},
		"identifiers of too many series":   {"id", id, 20000, 1, true},
		"names without a list for a group": {"__name__", pod, 20000, 1, true},
	} {
		t.Run(name, func(t *testing.T) {
			source := &groupSource{}
			for i := range tc.values {
				value := tc.value(i)
				for n := range tc.each {
					labels := map[string]string{"__name__": "big", "n": fmt.Sprint(n)}
					labels[tc.label] = value
					source.series = append(source.series, labels)
				}
			}
			source.refuse = func(path string, matching int) (int, string) {
				if tc.maxSeriesList && strings.HasPrefix(path, "label/") && matching < len(source.series) && matching > 1000 {
					return http.StatusUnprocessableEntity, "the number of matching timeseries exceeds 1000"
				}
				return 0, ""
			}
			survey, now := shardSurvey(source, 2000)
			report, err := survey.Run(context.Background(), now)
			if err != nil {
				t.Fatalf("%+v: %v", report, err)
			}
			checkShards(t, report, source.series, 1)
			checkFewShards(t, report, len(source.series))
		})
	}
}

// A label with few values is preferred, if they are small enough.
func TestProposedShardsPreferStableLabels(t *testing.T) {
	source := &groupSource{}
	for i := range 8000 {
		source.series = append(source.series, map[string]string{"__name__": "big", "id": fmt.Sprintf("%08x", i*7919), "cpu": fmt.Sprint(i % 64), "mode": fmt.Sprint(i % 8), "job": []string{"a", "b"}[min(i%10, 1)]})
	}
	survey, now := shardSurvey(source, 1000)
	report, err := survey.Run(context.Background(), now)
	if err != nil {
		t.Fatalf("%+v: %v", report, err)
	}
	checkShards(t, report, source.series, 1)
	checkFewShards(t, report, len(source.series))
	groups, _ := report.Tree.Groups()
	for _, group := range groups {
		for _, c := range group {
			if c.Label != "cpu" {
				t.Fatalf("divided by %s: %+v", c.Label, group)
			}
		}
	}
}

// A replica that is not reachable leaves series out without an error.
func TestShardSurveyNoticesUnstableCounts(t *testing.T) {
	source := &groupSource{series: namedSeries("a", "b", "c", "d")}
	survey, now := shardSurvey(source, 2)
	source.refuse = func(path string, matching int) (int, string) {
		if path == "status/tsdb" && matching < 4 {
			source.onDay = func(_ string, labels map[string]string) bool { return labels["__name__"] != "a" }
		}
		return 0, ""
	}
	if report, err := survey.Run(context.Background(), now); !errors.Is(err, ErrUnstableCounts) || len(report.Shards) != 2 {
		t.Fatalf("%+v: %v", report, err)
	}
}

// The limits of a configuration end the survey early, and the report has the
// shards until then.
func TestShardSurveyStopsAtTheLimits(t *testing.T) {
	source := &groupSource{}
	for i := range 200 {
		source.series = append(source.series, map[string]string{"__name__": fmt.Sprintf("m%03d", i)})
	}
	survey, now := shardSurvey(source, 1)
	survey.Config.Tenants = nil
	for i := range 100 {
		survey.Config.Tenants = append(survey.Config.Tenants, fmt.Sprintf("1:%d", i))
	}
	survey.Config.Sources = []Source{{ID: "hot", URL: survey.URL}, {ID: "other", URL: "http://other.invalid"}}
	report, err := survey.Run(context.Background(), now)
	if err == nil || !strings.Contains(err.Error(), "more than 99 shards") || len(report.Shards) != 99 || report.Tree == nil {
		t.Fatalf("%d shards: %v", len(report.Shards), err)
	}
}
