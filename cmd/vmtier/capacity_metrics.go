package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"runtime/metrics"
	"sort"
	"sync"
	"time"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/cold"
	"github.com/yuuki/vmtier/internal/gateway"
)

type streamMetricKey struct{ tenant, source string }

// Only configured stream pairs are registered. Neither timestamps nor error
// strings can add a label value, so retries cannot grow this map.
type windowFailureMetrics struct {
	mu     sync.Mutex
	counts map[streamMetricKey][len(windowFailureReasons)]uint64
}

// windowFailureReasons are the reason labels of failed windows. A data
// mismatch is "verification" even when it ends in a timeout or cancellation.
var windowFailureReasons = [...]string{"error", "timeout", "canceled", "verification"}

func (m *windowFailureMetrics) init(tenants []string, sources []archive.Source) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.counts = make(map[streamMetricKey][len(windowFailureReasons)]uint64, len(tenants)*len(sources))
	for _, tenant := range tenants {
		for _, source := range sources {
			m.counts[streamMetricKey{tenant, source.ID}] = [len(windowFailureReasons)]uint64{}
		}
	}
}

func (m *windowFailureMetrics) record(tenant, source string, err error) {
	if err == nil {
		return
	}
	reason := 0
	if errors.Is(err, archive.ErrVerificationMismatch) {
		reason = 3
	} else if errors.Is(err, context.DeadlineExceeded) {
		reason = 1
	} else if errors.Is(err, context.Canceled) {
		reason = 2
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := streamMetricKey{tenant, source}
	if count, ok := m.counts[key]; ok {
		count[reason]++
		m.counts[key] = count
	}
}

func (m *windowFailureMetrics) write(w io.Writer) {
	m.mu.Lock()
	keys := make([]streamMetricKey, 0, len(m.counts))
	counts := make(map[streamMetricKey][len(windowFailureReasons)]uint64, len(m.counts))
	for key, count := range m.counts {
		keys = append(keys, key)
		counts[key] = count
	}
	m.mu.Unlock()
	sort.Slice(keys, func(i, j int) bool {
		return keys[i].tenant < keys[j].tenant || (keys[i].tenant == keys[j].tenant && keys[i].source < keys[j].source)
	})
	for _, key := range keys {
		for reason, count := range counts[key] {
			fmt.Fprintf(w, "vmtier_archive_failed_windows_total{tenant=%q,source=%q,reason=%q} %d\n", key.tenant, key.source, windowFailureReasons[reason], count)
		}
	}
}

func writeCapacityMetrics(ctx context.Context, w io.Writer, reader *cold.Reader, api *gateway.API, stats *serviceStats) {
	admission := api.AdmissionStats()
	fmt.Fprintf(w, "vmtier_query_memory_limit_bytes %d\nvmtier_query_work_bytes %d\nvmtier_query_memory_reserved_bytes %d\n", admission.LimitBytes, admission.WorkBytes, admission.ReservedBytes)
	cache := reader.CacheStats()
	fmt.Fprintf(w, "vmtier_cache_used_bytes %d\nvmtier_cache_limit_bytes %d\nvmtier_cache_entries %d\nvmtier_cache_inflight_reads %d\n", cache.UsedBytes, cache.LimitBytes, cache.Entries, cache.Inflight)
	fmt.Fprintf(w, "vmtier_cache_evictions_total %d\nvmtier_cold_corrupt_reads_total %d\n", cache.Evictions, reader.CorruptReads.Load())
	writeDiskCacheMetrics(w, reader)
	work := reader.WorkStats()
	fmt.Fprintf(w, "vmtier_query_read_bytes_total %d\nvmtier_query_decoded_bytes_total %d\nvmtier_query_result_estimate_bytes_total %d\nvmtier_query_index_estimate_peak_bytes %d\nvmtier_query_work_peak_bytes %d\n", work.ReadBytes, work.DecodedBytes, work.ResultEstimateBytes, work.IndexEstimatePeakBytes, work.PeakBytes)
	jsonIndexes, binaryIndexes := reader.IndexReads()
	fmt.Fprintf(w, "vmtier_query_index_reads_total{encoding=\"json\"} %d\nvmtier_query_index_reads_total{encoding=\"binary\"} %d\n", jsonIndexes, binaryIndexes)
	jsonDecode, binaryDecode := reader.IndexDecodeTime()
	fmt.Fprintf(w, "vmtier_query_index_decode_seconds_total{encoding=\"json\"} %g\nvmtier_query_index_decode_seconds_total{encoding=\"binary\"} %g\n", jsonDecode.Seconds(), binaryDecode.Seconds())
	writeGoMemoryMetrics(w)
	writeBuildInfoMetric(w, currentBuild())
	for reason, count := range api.LimitRefusals() {
		fmt.Fprintf(w, "vmtier_query_limit_refusals_total{reason=%q} %d\n", reason, count)
	}
	if stats != nil {
		stats.windowFailures.write(w)
		stats.orphanGC.write(w)
		stats.compaction.write(w)
		memory := stats.archiveMemory.Snapshot()
		fmt.Fprintf(w, "vmtier_archive_verifier_bytes %d\nvmtier_archive_verifier_peak_bytes %d\nvmtier_archive_pack_bytes %d\nvmtier_archive_pack_peak_bytes %d\n", memory.VerifierBytes, memory.VerifierPeakBytes, memory.PackBytes, memory.PackPeakBytes)
		fmt.Fprintf(w, "vmtier_archive_normalizer_bytes %d\nvmtier_archive_normalizer_peak_bytes %d\n", memory.NormalizerBytes, memory.NormalizerPeakBytes)
	}
	if reader.Repository != nil {
		writeRepositoryCapacityMetrics(ctx, w, reader.Repository)
	}
}

func writeRepositoryCapacityMetrics(ctx context.Context, w io.Writer, repo catalog.Repository) {
	// Omit unknown gauges rather than presenting false zeroes.
	if unpublished, err := repo.UnpublishedObjects(ctx); err == nil {
		writeLedgerStates(w, "vmtier_catalog_unpublished_objects", catalog.LedgerStateValues{Pending: unpublished.Pending, Retired: unpublished.Retired, Deleting: unpublished.Deleting, Foreign: unpublished.Foreign})
		// Keys recorded before the ledger kept sizes have none: while any are
		// counted as unsized, the byte sum of their state is a lower bound.
		writeLedgerStates(w, "vmtier_catalog_unpublished_object_bytes", unpublished.Bytes)
		writeLedgerStates(w, "vmtier_catalog_unpublished_objects_unsized", unpublished.Unsized)
	}
	// Capacity is an optional capability of the service backends, not a
	// requirement on the publication repository.
	capacityReader, ok := repo.(catalog.CapacityReader)
	if !ok {
		fmt.Fprintln(w, "vmtier_catalog_capacity_available 0")
		return
	}
	capacity, err := capacityReader.Capacity(ctx)
	if err != nil {
		// Omit unknown gauges rather than presenting stale values or false zeroes.
		fmt.Fprintln(w, "vmtier_catalog_capacity_available 0")
		return
	}
	fmt.Fprintln(w, "vmtier_catalog_capacity_available 1")
	// Only SQLite has local catalog files; PostgreSQL storage is monitored
	// with PostgreSQL's own tools.
	if files := capacity.Files; files != nil {
		fmt.Fprintf(w, "vmtier_catalog_file_bytes{file=\"database\"} %d\nvmtier_catalog_file_bytes{file=\"wal\"} %d\nvmtier_catalog_file_bytes{file=\"shared_memory\"} %d\n", files.DatabaseBytes, files.WALBytes, files.SharedMemoryBytes)
	}
	fmt.Fprintf(w, "vmtier_catalog_committed_object_bytes{kind=\"data\"} %d\nvmtier_catalog_committed_object_bytes{kind=\"index\"} %d\nvmtier_catalog_windows %d\nvmtier_catalog_packs %d\n", capacity.CommittedDataBytes, capacity.CommittedIndexBytes, capacity.Windows, capacity.Packs)
	// Label values come only from the catalog's coverage rows, so the series
	// are bounded by the contract's tenants and sources.
	for _, s := range capacity.Streams {
		fmt.Fprintf(w, "vmtier_stream_committed_object_bytes{tenant=%q,source=%q,kind=\"data\"} %d\nvmtier_stream_committed_object_bytes{tenant=%q,source=%q,kind=\"index\"} %d\nvmtier_stream_windows{tenant=%q,source=%q} %d\nvmtier_stream_packs{tenant=%q,source=%q} %d\nvmtier_stream_last_window_packs{tenant=%q,source=%q} %d\n",
			s.Tenant, s.SourceID, s.CommittedDataBytes, s.Tenant, s.SourceID, s.CommittedIndexBytes, s.Tenant, s.SourceID, s.Windows, s.Tenant, s.SourceID, s.Packs, s.Tenant, s.SourceID, s.LastWindowPacks)
	}
}

// writeLedgerStates writes one gauge per object ledger state.
func writeLedgerStates(w io.Writer, name string, v catalog.LedgerStateValues) {
	fmt.Fprintf(w, "%[1]s{state=\"pending\"} %[2]d\n%[1]s{state=\"retired\"} %[3]d\n%[1]s{state=\"deleting\"} %[4]d\n%[1]s{state=\"foreign\"} %[5]d\n", name, v.Pending, v.Retired, v.Deleting, v.Foreign)
}

// Runtime counters complement component accounting. Go runtime memory excludes
// SQLite's C allocations and other resident mappings; RSS is measured externally.
func writeGoMemoryMetrics(w io.Writer) {
	names := []struct{ runtime, prometheus string }{
		{"/memory/classes/heap/objects:bytes", "vmtier_go_heap_objects_bytes"},
		{"/gc/heap/allocs:bytes", "vmtier_go_heap_alloc_bytes_total"},
		{"/memory/classes/total:bytes", "vmtier_go_memory_total_bytes"},
		{"/memory/classes/heap/released:bytes", "vmtier_go_heap_released_bytes"},
	}
	samples := make([]metrics.Sample, len(names))
	for i, name := range names {
		samples[i].Name = name.runtime
	}
	metrics.Read(samples)
	for i, sample := range samples {
		if sample.Value.Kind() == metrics.KindUint64 {
			fmt.Fprintf(w, "%s %d\n", names[i].prometheus, sample.Value.Uint64())
		}
	}
	fmt.Fprintf(w, "vmtier_go_goroutines %d\nvmtier_process_start_time_seconds %.3f\n", runtime.NumGoroutine(), float64(processStart.UnixMilli())/1000)
}

// processStart is the start of this process, close enough for restart and
// uptime alerts.
var processStart = time.Now()

func writeDiskCacheMetrics(w io.Writer, reader *cold.Reader) {
	if reader.Disk == nil {
		return
	}
	d := reader.Disk.Stats()
	fmt.Fprintf(w, "vmtier_disk_cache_entry_limit %d\nvmtier_disk_cache_job_limit %d\nvmtier_disk_cache_fill_limit %d\nvmtier_disk_cache_buffer_limit_bytes %d\n", d.EntryLimit, d.JobLimit, d.FillLimit, d.BufferLimit)
	fmt.Fprintf(w, "vmtier_disk_cache_evictions_by_limit_total{limit=\"bytes\"} %d\n", d.EvictionReasons.BytesOnly)
	fmt.Fprintf(w, "vmtier_disk_cache_evictions_by_limit_total{limit=\"entries\"} %d\n", d.EvictionReasons.EntriesOnly)
	fmt.Fprintf(w, "vmtier_disk_cache_evictions_by_limit_total{limit=\"both\"} %d\n", d.EvictionReasons.Both)
	flag := func(v bool) int {
		if v {
			return 1
		}
		return 0
	}
	fmt.Fprintf(w, "vmtier_disk_cache_stalled %d\nvmtier_disk_cache_frozen %d\nvmtier_disk_cache_recovery_batches_total %d\n", flag(d.Stalled), flag(d.Frozen), d.Batches)
	fmt.Fprintf(w, "vmtier_disk_cache_active %d\nvmtier_disk_cache_jobs %d\nvmtier_disk_cache_fills %d\nvmtier_disk_cache_entries %d\n", flag(d.Active), d.Jobs, d.Fills, d.Entries)
	fmt.Fprintf(w, "vmtier_disk_cache_buffer_bytes %d\nvmtier_disk_cache_used_bytes %d\nvmtier_disk_cache_reserved_bytes %d\nvmtier_disk_cache_limit_bytes %d\n", d.Buffers, d.Used, d.Reserved, d.Limit)
	fmt.Fprintf(w, "vmtier_disk_cache_recovery_seconds %g\nvmtier_disk_cache_wait_seconds_total %g\n", d.Recovery.Seconds(), d.Wait.Seconds())
	for _, c := range []struct {
		name  string
		value uint64
	}{
		{"vmtier_disk_cache_hits_total", d.Hits},
		{"vmtier_disk_cache_misses_total", d.Misses},
		{"vmtier_disk_cache_bypasses_total", d.Bypasses},
		{"vmtier_disk_cache_timeouts_total", d.Timeouts},
		{"vmtier_disk_cache_budget_exhaustions_total", d.Exhausted},
		{"vmtier_disk_cache_dropped_fills_total", d.Dropped},
		{"vmtier_disk_cache_io_errors_total", d.Errors},
		{"vmtier_disk_cache_corruptions_total", d.Corruptions},
		{"vmtier_disk_cache_evicted_bytes_total", d.EvictionReasons.ChargedBytes},
		{"vmtier_disk_cache_successful_fills_total", d.SuccessfulFills},
		{"vmtier_disk_cache_evictions_total", d.Evictions},
		{"vmtier_disk_cache_read_bytes_total", d.ReadBytes},
		{"vmtier_disk_cache_written_bytes_total", d.WrittenBytes},
		{"vmtier_disk_cache_trials_total", d.Trials},
		{"vmtier_disk_cache_recoveries_total", d.Recoveries},
		{"vmtier_disk_cache_retries_total", d.Retries},
	} {
		fmt.Fprintf(w, "%s %d\n", c.name, c.value)
	}
}
