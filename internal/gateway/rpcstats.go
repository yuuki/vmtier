package gateway

import (
	"sync/atomic"
	"time"

	"github.com/yuuki/vmtier/internal/telemetry"
)

// RPCs are the names of the supported RPCs, as the metrics label them.
var RPCs = [...]string{"search", "search_metric_names", "label_names", "label_values"}

const (
	rpcSearch = iota
	rpcSearchMetricNames
	rpcLabelNames
	rpcLabelValues
)

const (
	unsupportedTagValueSuffixes = iota
	unsupportedSeriesCount
	unsupportedTSDBStatus
	unsupportedDeleteSeries
	unsupportedRegisterMetricNames
	unsupportedTenants
	unsupportedMetricNamesUsageStats
	unsupportedResetMetricNamesUsageStats
	unsupportedSearchMetadata
)

// UnsupportedRPCs are the names of the RPCs that the gateway refuses, as the
// metrics label them, in the snake_case of RPCs.
var UnsupportedRPCs = [...]string{
	"tag_value_suffixes", "series_count", "tsdb_status", "delete_series", "register_metric_names",
	"tenants", "metric_names_usage_stats", "reset_metric_names_usage_stats", "search_metadata",
}

// unsupportedOperations are the names that the refusal errors give, in the
// order of UnsupportedRPCs. The errors keep these names.
var unsupportedOperations = [len(UnsupportedRPCs)]string{
	"tagValueSuffixes", "seriesCount", "tsdbStatus", "deleteSeries", "registerMetricNames",
	"tenants", "metricNamesUsageStats", "resetMetricNamesUsageStats", "searchMetadata",
}

// rpcStats observes the calls of one supported RPC. A search call ends when
// its iterator closes, so its duration includes the transfer to vmselect.
type rpcStats struct {
	requests, errors atomic.Uint64
	duration         *telemetry.Histogram
}

func (a *API) initRPCStats() {
	for i := range a.rpcs {
		a.rpcs[i].duration = telemetry.NewHistogram(telemetry.QueryBuckets)
	}
}

// begin counts a call and returns the function that records its end.
func (a *API) begin(rpc int) func(error) {
	s := &a.rpcs[rpc]
	s.requests.Add(1)
	started := time.Now()
	return func(err error) {
		if err != nil {
			s.errors.Add(1)
		}
		s.duration.ObserveSince(started)
	}
}

// RPCSnapshot is the state of the counters of one supported RPC.
type RPCSnapshot struct {
	Requests, Errors uint64
	Duration         *telemetry.Histogram
}

// RPCStats returns the counters of each supported RPC, in the order of RPCs.
func (a *API) RPCStats() [len(RPCs)]RPCSnapshot {
	var out [len(RPCs)]RPCSnapshot
	for i := range a.rpcs {
		out[i] = RPCSnapshot{a.rpcs[i].requests.Load(), a.rpcs[i].errors.Load(), a.rpcs[i].duration}
	}
	return out
}

// UnsupportedRPCCalls returns the calls of each refused RPC, in the order of
// UnsupportedRPCs.
func (a *API) UnsupportedRPCCalls() [len(UnsupportedRPCs)]uint64 {
	var out [len(UnsupportedRPCs)]uint64
	for i := range a.unsupported {
		out[i] = a.unsupported[i].Load()
	}
	return out
}

// refuse counts a call of a refused RPC and returns its error.
func (a *API) refuse(rpc int) error {
	a.unsupported[rpc].Add(1)
	return unsupported(unsupportedOperations[rpc])
}
