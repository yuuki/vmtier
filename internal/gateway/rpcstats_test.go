package gateway

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
)

func histogramCount(t *testing.T, s RPCSnapshot) string {
	t.Helper()
	var out strings.Builder
	s.Duration.Write(&out, "d", "")
	for _, line := range strings.Split(out.String(), "\n") {
		if strings.HasPrefix(line, "d_count ") {
			return strings.TrimPrefix(line, "d_count ")
		}
	}
	t.Fatalf("no count in %s", out.String())
	return ""
}

// Each supported RPC counts its calls, its errors and its duration; a search
// ends when its iterator closes, and a refused RPC counts only as refused.
func TestRPCStatsCountCallsErrorsAndDurations(t *testing.T) {
	fail := false
	a := New(backendFunc(func(context.Context, *storage.SearchQuery) ([]storage.MetricBlock, error) {
		if fail {
			return nil, errors.New("backend failed")
		}
		return []storage.MetricBlock{block(3, 7, "cpu", []int64{1000}, map[string]string{"job": "api"})}, nil
	}), Limits{})
	sq := storage.NewSearchQuery(3, 7, 0, 2000, nil, 100)
	ctx := context.Background()
	it, err := a.InitSearch(ctx, nil, sq)
	if err != nil {
		t.Fatal(err)
	}
	if got := histogramCount(t, a.RPCStats()[rpcSearch]); got != "0" {
		t.Fatalf("search ended before its iterator closed: count %s", got)
	}
	for _, ok := it.NextBlock(ctx, nil); ok; _, ok = it.NextBlock(ctx, nil) {
	}
	it.MustClose()
	it.MustClose()
	if _, err := a.LabelNames(ctx, nil, sq, 10); err != nil {
		t.Fatal(err)
	}
	if _, err := a.LabelValues(ctx, nil, sq, "job", 10); err != nil {
		t.Fatal(err)
	}
	fail = true
	if _, err := a.SearchMetricNames(ctx, nil, sq); err == nil {
		t.Fatal("backend failure was not returned")
	}
	if _, err := a.InitSearch(ctx, nil, sq); err == nil {
		t.Fatal("backend failure was not returned")
	}
	if _, err := a.TSDBStatus(ctx, nil, sq, "", 10); err == nil || err.Error() != "vmtier read-only gateway: unsupported RPC tsdbStatus" {
		t.Fatalf("tsdbStatus refusal changed: %v", err)
	}
	if _, err := a.Tenants(ctx, nil, storage.TimeRange{}); err == nil {
		t.Fatal("tenants was not refused")
	}
	stats := a.RPCStats()
	want := [len(RPCs)]struct {
		requests, errors uint64
		count            string
	}{rpcSearch: {2, 1, "2"}, rpcSearchMetricNames: {1, 1, "1"}, rpcLabelNames: {1, 0, "1"}, rpcLabelValues: {1, 0, "1"}}
	for i, w := range want {
		if stats[i].Requests != w.requests || stats[i].Errors != w.errors || histogramCount(t, stats[i]) != w.count {
			t.Fatalf("%s: requests=%d errors=%d count=%s, want %+v", RPCs[i], stats[i].Requests, stats[i].Errors, histogramCount(t, stats[i]), w)
		}
	}
	refused := a.UnsupportedRPCCalls()
	for i, name := range UnsupportedRPCs {
		want := uint64(0)
		if name == "tsdb_status" || name == "tenants" {
			want = 1
		}
		if refused[i] != want {
			t.Fatalf("%s refused %d times, want %d", name, refused[i], want)
		}
	}
	// The existing totals keep their meaning: every call of search, metadata
	// included, and no refused RPC.
	if a.Requests.Load() != 5 || a.Errors.Load() != 2 {
		t.Fatalf("requests=%d errors=%d", a.Requests.Load(), a.Errors.Load())
	}
}

// A search whose request context ends before vmselect closes the iterator is
// counted as an error once.
func TestRPCStatsCountCanceledSearchOnce(t *testing.T) {
	a := New(backendFunc(func(context.Context, *storage.SearchQuery) ([]storage.MetricBlock, error) {
		return []storage.MetricBlock{block(3, 7, "cpu", []int64{1000}, nil)}, nil
	}), Limits{})
	ctx, cancel := context.WithCancel(context.Background())
	it, err := a.InitSearch(ctx, nil, storage.NewSearchQuery(3, 7, 0, 2000, nil, 100))
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, ok := it.NextBlock(context.Background(), nil); ok {
		t.Fatal("canceled search returned a block")
	}
	it.MustClose()
	s := a.RPCStats()[rpcSearch]
	if s.Requests != 1 || s.Errors != 1 || histogramCount(t, s) != "1" {
		t.Fatalf("requests=%d errors=%d count=%s", s.Requests, s.Errors, histogramCount(t, s))
	}
}
