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
	return &ShardSurvey{Config: cfg, SourceID: "hot", URL: "http://source.invalid", Day: day, MaxSeries: maxSeries, Replicas: 1}, day.Add(24 * time.Hour)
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
			if labels["__name__"] != "" && group.Matches(labels) {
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
	least := len(source.series)/3000 + 1
	t.Logf("%d series, %d shards, %d at least", len(source.series), len(report.Shards), least)
	if len(report.Shards) > 3*least {
		t.Errorf("%d shards for %d series", len(report.Shards), len(source.series))
	}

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
		"a day of the future":      {&groupSource{series: namedSeries("a")}, func(s *ShardSurvey) { s.Day = s.Day.AddDate(0, 0, 2) }, "does not have the whole day"},
		"no size":                  {&groupSource{series: namedSeries("a")}, func(s *ShardSurvey) { s.MaxSeries = 0 }, "must be positive"},
		"a tree that is not valid": {&groupSource{series: namedSeries("a")}, func(s *ShardSurvey) { s.Tree = &seriesgroup.Node{Label: "a"} }, "needs a prefix"},
	} {
		survey, now := shardSurvey(tc.source, 1)
		if tc.change != nil {
			tc.change(survey)
		}
		if report, err := survey.Run(context.Background(), now); err == nil || !strings.Contains(err.Error(), tc.want) || report.Error == "" || report.Tree != nil {
			t.Errorf("%s: %+v: %v", name, report, err)
		}
	}
	survey, now := shardSurvey(&groupSource{series: namedSeries("a", "b")}, 2)
	if report, err := survey.Run(context.Background(), now); err != nil || !report.Proposed || report.Tree != nil || len(report.Shards) != 0 {
		t.Errorf("a source that needs no shards: %+v: %v", report, err)
	}
}
