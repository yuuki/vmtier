package main

import (
	"bufio"
	"bytes"
	"io"
	"strings"
)

// metricFamily is the metadata that /metrics writes before the samples of one
// metric name: its Prometheus type and one line of help.
type metricFamily struct{ kind, help string }

const (
	counter   = "counter"
	gauge     = "gauge"
	histogram = "histogram"
)

// metricFamilies lists every metric that /metrics can write. A sample whose
// name is missing here is written without metadata, and the tests fail.
var metricFamilies = map[string]metricFamily{
	// Optional persistent index cache (capacity_metrics.go).
	"vmtier_disk_cache_stalled":                  {gauge, "Whether the current recovery attempt has made no batch progress for 30 seconds."},
	"vmtier_disk_cache_frozen":                   {gauge, "Whether the disk cache has stopped writes to protect capacity accounting."},
	"vmtier_disk_cache_active":                   {gauge, "Whether the disk cache is accepting normal requests."},
	"vmtier_disk_cache_jobs":                     {gauge, "Disk cache reads and fills holding worker slots."},
	"vmtier_disk_cache_fills":                    {gauge, "Disk cache fills holding worker slots."},
	"vmtier_disk_cache_entries":                  {gauge, "Index files tracked by the disk cache."},
	"vmtier_disk_cache_buffer_bytes":             {gauge, "Bytes reserved for disk cache worker buffers."},
	"vmtier_disk_cache_used_bytes":               {gauge, "Space charged to tracked index files in bytes, including pending reservations."},
	"vmtier_disk_cache_reserved_bytes":           {gauge, "Space reserved for pending index files in bytes."},
	"vmtier_disk_cache_entry_limit":              {gauge, "Configured maximum number of tracked disk indexes."},
	"vmtier_disk_cache_job_limit":                {gauge, "Configured maximum concurrent disk cache jobs."},
	"vmtier_disk_cache_fill_limit":               {gauge, "Configured maximum concurrent disk cache fills."},
	"vmtier_disk_cache_buffer_limit_bytes":       {gauge, "Configured disk cache worker buffer budget in bytes."},
	"vmtier_disk_cache_evictions_by_limit_total": {counter, "LRU evictions by binding limit when selecting each victim."},
	"vmtier_disk_cache_evicted_bytes_total":      {counter, "Allocation-rounded bytes released by disk cache LRU evictions."},
	"vmtier_disk_cache_successful_fills_total":   {counter, "Disk index fills reported successful."},
	"vmtier_disk_cache_limit_bytes":              {gauge, "Configured disk cache capacity in bytes."},
	"vmtier_disk_cache_recovery_seconds":         {gauge, "Elapsed time of the current or most recent disk cache recovery attempt."},
	"vmtier_disk_cache_recovery_batches_total":   {counter, "Directory batches processed during disk cache recovery."},
	"vmtier_disk_cache_wait_seconds_total":       {counter, "Time spent waiting for disk index probes."},
	"vmtier_disk_cache_hits_total":               {counter, "Verified disk indexes accepted by a query."},
	"vmtier_disk_cache_misses_total":             {counter, "Disk index lookups that missed or finished without an accepted result."},
	"vmtier_disk_cache_bypasses_total":           {counter, "Disk index probes skipped before admission."},
	"vmtier_disk_cache_timeouts_total":           {counter, "Disk probes and trial fills that reached their time limit."},
	"vmtier_disk_cache_budget_exhaustions_total": {counter, "Disk probes skipped or ended because a query exhausted its wait budget."},
	"vmtier_disk_cache_dropped_fills_total":      {counter, "Disk cache fills skipped or reported unsuccessful."},
	"vmtier_disk_cache_io_errors_total":          {counter, "Errors during disk cache initialization or I/O."},
	"vmtier_disk_cache_corruptions_total":        {counter, "Corrupt disk index results observed by the cache manager."},
	"vmtier_disk_cache_evictions_total":          {counter, "Index files evicted from the disk cache."},
	"vmtier_disk_cache_read_bytes_total":         {counter, "Bytes supplied by accepted disk index hits."},
	"vmtier_disk_cache_written_bytes_total":      {counter, "Bytes reported by successful disk index fills."},
	"vmtier_disk_cache_trials_total":             {counter, "Disk cache trials admitted after cooldown."},
	"vmtier_disk_cache_recoveries_total":         {counter, "Successful trials that restored disk cache admission."},
	"vmtier_disk_cache_retries_total":            {counter, "Disk cache initialization retries."},

	// Gateway queries (main.go).
	"vmtier_query_requests_total":                 {counter, "Calls of all supported vmselect RPCs (search and metadata) that the gateway received."},
	"vmtier_query_errors_total":                   {counter, "Calls of all supported vmselect RPCs that failed before the gateway returned their result."},
	"vmtier_blocks_total":                         {counter, "Blocks that the gateway returned to vmselect."},
	"vmtier_cache_hits_total":                     {counter, "Reads of immutable index and block bytes that the cache answered."},
	"vmtier_cache_misses_total":                   {counter, "Reads of immutable index and block bytes that the cache did not answer."},
	"vmtier_query_rpc_requests_total":             {counter, "Calls of each supported vmselect RPC."},
	"vmtier_query_rpc_errors_total":               {counter, "Calls of each supported vmselect RPC that ended with an error."},
	"vmtier_query_duration_seconds":               {histogram, "Duration of each supported vmselect RPC; a search ends when vmselect closes its iterator."},
	"vmtier_query_unsupported_rpc_requests_total": {counter, "Calls of each vmselect RPC that the read-only gateway refuses."},

	// Archive passes of this process (serve.go).
	"vmtier_archive_passes_total":                   {counter, "Archive passes that the scheduler started in this process."},
	"vmtier_archive_failed_passes_total":            {counter, "Archive passes that ended with an error."},
	"vmtier_archive_committed_windows_total":        {counter, "Windows that this process published."},
	"vmtier_archive_samples_total":                  {counter, "Samples in the windows that this process published."},
	"vmtier_archive_bytes_total":                    {counter, "Object bytes of the windows that this process published."},
	"vmtier_archive_last_commit_timestamp_seconds":  {gauge, "Unix time of the last publication by this process; zero before one."},
	"vmtier_archive_source_samples_total":           {counter, "Rows that the source exported for the published windows."},
	"vmtier_archive_stored_samples_total":           {counter, "Rows that the packs of the published windows hold."},
	"vmtier_archive_normalized_windows_total":       {counter, "Windows published in the normalized form."},
	"vmtier_archive_normalization_fallbacks_total":  {counter, "Window attempts that archived the exported blocks without normalization."},
	"vmtier_archive_series_groups_total":            {counter, "Groups of series that the committed windows were built from."},
	"vmtier_archive_workers":                        {gauge, "Streams that this process may archive at the same time (service.archive_workers)."},
	"vmtier_archive_leader":                         {gauge, "1 when this process holds the archiver lease, else 0."},
	"vmtier_archive_lease_acquisitions_total":       {counter, "PostgreSQL archive lease acquisitions by this process."},
	"vmtier_archive_lease_renewal_failures_total":   {counter, "PostgreSQL archive lease renewals that failed and ended the leadership of this process."},
	"vmtier_archive_lease_acquire_errors_total":     {counter, "PostgreSQL archive lease acquisitions that failed for a reason other than another holder."},
	"vmtier_archive_lease_losses_total":             {counter, "Archive passes that found the PostgreSQL lease of this process lost, which ended its leadership."},
	"vmtier_archive_last_success_timestamp_seconds": {gauge, "Unix time of the last archive pass without an error; zero before one."},
	"vmtier_archive_pass_duration_seconds":          {histogram, "Duration of each archive pass, with the compaction and garbage collection that it runs."},
	"vmtier_archive_window_duration_seconds":        {histogram, "Time from the start of a window attempt to its publication, for each published window."},
	"vmtier_archive_failed_windows_total":           {counter, "Window attempts that failed, by tenant, source and reason; verification means the data disagreed."},
	"vmtier_archive_verifier_bytes":                 {gauge, "Estimated memory that the archive verifier retains now."},
	"vmtier_archive_verifier_peak_bytes":            {gauge, "Largest estimated memory that the archive verifier retained."},
	"vmtier_archive_pack_bytes":                     {gauge, "Estimated memory of the pack that the archiver uploads and reads back now, and of those that wait."},
	"vmtier_archive_pack_peak_bytes":                {gauge, "Largest estimated memory of the packs that are uploaded or wait."},
	"vmtier_archive_normalizer_bytes":               {gauge, "Estimated memory that the window normalizer retains now."},
	"vmtier_archive_normalizer_peak_bytes":          {gauge, "Largest estimated memory that the window normalizer retained."},

	// Object store and S3 budget (serve.go).
	"vmtier_object_get_requests_total":                {counter, "Object GET requests of this process."},
	"vmtier_object_range_requests_total":              {counter, "Object range GET requests of this process."},
	"vmtier_object_download_bytes_total":              {counter, "Object bytes that this process downloaded."},
	"vmtier_object_upload_bytes_total":                {counter, "Request body bytes sent to the object store, including S3 SDK retries and multipart request bodies."},
	"vmtier_object_put_requests_total":                {counter, "Single-object PUT requests of this process."},
	"vmtier_object_delete_requests_total":             {counter, "Object DELETE requests of this process."},
	"vmtier_object_multipart_create_requests_total":   {counter, "S3 multipart upload create attempts, including SDK retries."},
	"vmtier_object_multipart_part_requests_total":     {counter, "S3 multipart part PUT attempts, including SDK retries."},
	"vmtier_object_multipart_complete_requests_total": {counter, "S3 multipart upload complete attempts, including SDK retries."},
	"vmtier_object_multipart_abort_requests_total":    {counter, "S3 multipart upload abort attempts, including SDK retries."},
	"vmtier_s3_attempts_total":                        {counter, "S3 attempts that the request budget admitted, including SDK retries."},
	"vmtier_s3_waited_requests_total":                 {counter, "S3 attempts that waited for the request budget."},
	"vmtier_s3_wait_seconds_total":                    {counter, "Time that S3 attempts waited for the request budget."},
	"vmtier_s3_rejected_requests_total":               {counter, "S3 attempts that the request budget refused because its queue was full."},
	"vmtier_s3_canceled_requests_total":               {counter, "S3 attempts canceled while they waited for the request budget."},
	"vmtier_s3_in_flight_requests":                    {gauge, "S3 attempts that hold a request budget permit now."},
	"vmtier_s3_queued_requests":                       {gauge, "S3 attempts that wait for the request budget now."},
	"vmtier_s3_responses_total":                       {counter, "S3 HTTP attempts, including SDK retries, by status class; transport_error has no 2xx-5xx response, also when the request was canceled."},
	"vmtier_s3_throttled_responses_total":             {counter, "S3 HTTP responses with status 429 or 503, which ask the client to slow down."},

	// Query admission, cache and runtime memory (capacity_metrics.go).
	"vmtier_query_memory_limit_bytes":          {gauge, "Shared query memory admission allowance."},
	"vmtier_query_work_bytes":                  {gauge, "Memory reservation of each accepted query."},
	"vmtier_query_memory_reserved_bytes":       {gauge, "Query memory reserved now."},
	"vmtier_cache_used_bytes":                  {gauge, "Bytes that the immutable cache retains, with bookkeeping."},
	"vmtier_cache_limit_bytes":                 {gauge, "Byte limit of the immutable cache."},
	"vmtier_cache_entries":                     {gauge, "Entries in the immutable cache."},
	"vmtier_cache_inflight_reads":              {gauge, "Shared object reads in progress."},
	"vmtier_cache_evictions_total":             {counter, "Entries that the immutable cache evicted."},
	"vmtier_cold_corrupt_reads_total":          {counter, "Cold object reads whose bytes are not the recorded object (SHA-256, length or directory header differs): corrupt Cold data."},
	"vmtier_query_read_bytes_total":            {counter, "Logical encoded index and payload bytes charged to searches."},
	"vmtier_query_decoded_bytes_total":         {counter, "Decoded row work charged to searches, at 32 bytes per row."},
	"vmtier_query_result_estimate_bytes_total": {counter, "Estimated result bookkeeping bytes charged to searches."},
	"vmtier_query_index_estimate_peak_bytes":   {gauge, "Largest estimated memory of one pack directory read."},
	"vmtier_query_work_peak_bytes":             {gauge, "Largest logical work charged to one query."},
	"vmtier_query_index_reads_total":           {counter, "Pack directories that searches read, by encoding."},
	"vmtier_query_index_decode_seconds_total":  {counter, "Time that searches spent decoding pack directories, by encoding."},
	"vmtier_query_limit_refusals_total":        {counter, "Queries refused by a resource limit, by reason."},
	"vmtier_go_heap_objects_bytes":             {gauge, "Go runtime heap object bytes, including objects not yet collected."},
	"vmtier_go_heap_alloc_bytes_total":         {counter, "Cumulative Go heap allocation bytes."},
	"vmtier_go_memory_total_bytes":             {gauge, "Memory mapped by the Go runtime."},
	"vmtier_go_heap_released_bytes":            {gauge, "Go heap memory released to the operating system."},
	"vmtier_go_goroutines":                     {gauge, "Goroutines that exist now."},
	"vmtier_process_start_time_seconds":        {gauge, "Unix time at which this process started."},
	"vmtier_build_info":                        {gauge, "Constant 1; the labels identify the running build."},

	// Catalog capacity (capacity_metrics.go).
	"vmtier_catalog_unpublished_objects":         {gauge, "Object ledger records that no window references, by state."},
	"vmtier_catalog_unpublished_object_bytes":    {gauge, "Recorded object sizes of the ledger records that no window references, by state."},
	"vmtier_catalog_unpublished_objects_unsized": {gauge, "Ledger records without a recorded size that no window references, by state."},
	"vmtier_catalog_capacity_available":          {gauge, "1 when this scrape observed the catalog capacity, else 0."},
	"vmtier_catalog_file_bytes":                  {gauge, "Apparent length of the local SQLite catalog files, by file."},
	"vmtier_catalog_committed_object_bytes":      {gauge, "Byte lengths in committed pack descriptors, by kind; not measured bucket usage."},
	"vmtier_catalog_windows":                     {gauge, "Committed windows in the catalog, including empty windows."},
	"vmtier_catalog_packs":                       {gauge, "Pack references in the catalog."},
	"vmtier_stream_committed_object_bytes":       {gauge, "Byte lengths in committed pack descriptors, by tenant, source and kind."},
	"vmtier_stream_windows":                      {gauge, "Committed windows, by tenant and source."},
	"vmtier_stream_packs":                        {gauge, "Pack references, by tenant and source."},
	"vmtier_stream_last_window_packs":            {gauge, "Pack references of the newest window, by tenant and source; a window has at most 1,024."},

	// Garbage collection and Cold retention (orphan_gc.go).
	"vmtier_orphan_gc_enabled":                        {gauge, "1 when garbage collection is configured, else 0."},
	"vmtier_orphan_gc_passes_total":                   {counter, "Garbage collection passes of this process."},
	"vmtier_orphan_gc_failed_passes_total":            {counter, "Garbage collection passes that ended with an error."},
	"vmtier_orphan_gc_claimed_objects_total":          {counter, "Object keys that garbage collection claimed, including retried claims."},
	"vmtier_orphan_gc_aborted_uploads_total":          {counter, "Recorded multipart uploads that garbage collection aborted."},
	"vmtier_orphan_gc_deleted_objects_total":          {counter, "Objects that garbage collection deleted."},
	"vmtier_orphan_gc_last_success_timestamp_seconds": {gauge, "Unix time of the last garbage collection pass without an error; zero before one."},
	"vmtier_cold_retired_windows_total":               {counter, "Windows that this process retired by Cold retention."},
	"vmtier_cold_retention_seconds":                   {gauge, "Configured Cold retention; zero keeps Cold data forever."},

	// Compaction (compaction.go).
	"vmtier_compaction_enabled":                        {gauge, "1 when compaction is configured, else 0."},
	"vmtier_compaction_passes_total":                   {counter, "Compaction passes of this process."},
	"vmtier_compaction_failed_passes_total":            {counter, "Compaction passes that ended with an error."},
	"vmtier_compaction_spans_total":                    {counter, "Compacted spans that this process committed."},
	"vmtier_compaction_replaced_windows_total":         {counter, "Source windows that compaction replaced."},
	"vmtier_compaction_old_packs_total":                {counter, "Source packs that compaction superseded."},
	"vmtier_compaction_new_packs_total":                {counter, "Compacted packs that this process committed."},
	"vmtier_compaction_last_success_timestamp_seconds": {gauge, "Unix time of the last compaction pass without an error; zero before one."},
	"vmtier_compaction_window_seconds":                 {gauge, "Configured compaction window."},

	// Coverage and readiness (serve.go).
	"vmtier_stream_coverage_end_ms":            {gauge, "End of the contiguous coverage in milliseconds, by tenant and source."},
	"vmtier_stream_coverage_start_ms":          {gauge, "Start of the retained coverage in milliseconds, by tenant and source."},
	"vmtier_stream_archive_lag_seconds":        {gauge, "Time from the coverage end to the end of the newest eligible window, by tenant and source."},
	"vmtier_stream_retention_headroom_seconds": {gauge, "Coverage end plus Hot retention minus now, by tenant and source."},
	"vmtier_catalog_retired_windows":           {gauge, "Base windows retired over the lifetime of the catalog."},
	"vmtier_coverage_end_ms":                   {gauge, "End of the contiguous coverage of all sources in milliseconds, by tenant."},
	"vmtier_archive_lag_seconds":               {gauge, "Time from the coverage end to the end of the newest eligible window, by tenant."},
	"vmtier_retention_headroom_seconds":        {gauge, "Coverage end plus Hot retention minus now, by tenant."},
	"vmtier_catalog_generation":                {gauge, "Persisted generation of the catalog."},
	"vmtier_publication_allowance_seconds":     {gauge, "Configured publication allowance: how long queries do without an eligible window."},
	"vmtier_required_end_ms":                   {gauge, "End of the range that queries require in Cold now, in milliseconds. A tenant whose coverage ends before it is not ready."},
	"vmtier_ready":                             {gauge, "1 when the catalog answers and every tenant has the required coverage, else 0."},
}

// metricFamilyName returns the metric name that a sample belongs to: the
// _bucket, _sum and _count samples of a histogram belong to the histogram.
func metricFamilyName(sample string) string {
	if _, ok := metricFamilies[sample]; ok {
		return sample
	}
	for _, suffix := range []string{"_bucket", "_sum", "_count"} {
		if base, ok := strings.CutSuffix(sample, suffix); ok && metricFamilies[base].kind == histogram {
			return base
		}
	}
	return sample
}

// exposeMetrics writes the sample lines in raw in the Prometheus text format
// 0.0.4: the samples of one metric name together, in the order of their first
// line, after the HELP and TYPE lines of that name. The writers of a scrape
// can then write their samples in any order.
func exposeMetrics(w io.Writer, raw []byte) error {
	var order []string
	samples := make(map[string][]string)
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	scanner.Buffer(make([]byte, 0, 64*1024), len(raw)+1)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			continue
		}
		name := metricFamilyName(line[:strings.IndexAny(line+" ", "{ ")])
		if _, ok := samples[name]; !ok {
			order = append(order, name)
		}
		samples[name] = append(samples[name], line)
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	out := bufio.NewWriter(w)
	for _, name := range order {
		if family, ok := metricFamilies[name]; ok {
			if _, err := out.WriteString("# HELP " + name + " " + family.help + "\n# TYPE " + name + " " + family.kind + "\n"); err != nil {
				return err
			}
		}
		for _, line := range samples[name] {
			if _, err := out.WriteString(line + "\n"); err != nil {
				return err
			}
		}
	}
	return out.Flush()
}
