# ADR 0030: Build a new Cold archive from vmstorage backups

## Status

Implemented for a fresh SQLite (local or S3) or PostgreSQL (S3) catalog. The
operator restores each generation and verifies its completeness. The
command archives the assigned windows from restored stock vmselect
endpoints. The pack format, query gateway and live scheduler are unchanged.

## Why bound the import?

An operator has several generations of cluster data directories in object
storage, one directory per vmstorage node. Cold readers need native packs,
indexes and committed catalog windows. A VM data part has none of those
publication guarantees. [Catalog import](../commands.md) only moves existing
vmtier metadata.

Today's [service](../serve.md#scheduling-and-publication) can catch up from a
fixed Hot-only vmselect that holds the entire history and keeps receiving new
data. An old snapshot usually ends much earlier. The scheduler keeps trying
windows up to the current archive-age boundary. Past the snapshot's end,
native export, raw samples and counts can **all agree on an empty result**.
Publishing it permanently skips that history. Stopping the service by hand
at the right moment is unsafe. The [backfill command](0023-manual-backfill.md) requires already published windows.

## Procedure

### 1. Plan complete windows before writing

Choose a fresh catalog ID, a dedicated S3 prefix disjoint from the backups
and any live archive, and the final service configuration. Keep the production
source IDs, URLs and their fingerprints in the contract. For each logical
source the operator must establish that the restored generations are copies
of that same source with the expected shard membership and tenant mapping.
Keep the restored vmselect addresses in a separate, offline import plan.
The [source contract](0008-adding-streams.md) prevents changing a bound
URL. Adding a source starts a new stream at the current archive-age boundary,
so it cannot fill historical windows.

Record each generation's immutable object versions or file inventory with
checksums, VM revision, node IDs, capture times, and evidence for its complete
interval per tenant and source. Require a consistent snapshot or stopped copy
of each node. A live recursive copy, the last object modification time and the
minimum and maximum observed samples cannot establish completeness.

Intersect the guaranteed ranges of **all** required nodes. Account for the
original retention at capture on the left. On the right, allow for writes
still in flight at the earliest capture. If the historical
[searchable lateness bound](0010-lateness-until-searchable.md) was enforced,
the earliest consistent capture time minus that bound is an upper limit.
Otherwise require separate evidence of a closed interval. Exclude later
corrections and deletions that a snapshot would undo. Round the start up and
the exclusive end down to UTC window boundaries.

For each tenant/source assign every whole window in `[coverage_start_ms, T)`
to exactly one generation. Choose a common handoff time `T` inside the
overlap with live Hot. With many daily backups of rolling history, start
at the first uncovered window and choose the complete generation covering it
that reaches furthest forward. Repeat until `T`. Skip unused generations.
Reject gaps, split windows and unknown coverage before writing anything.

Check the overlap at each transition using labels, timestamps, values and
stale markers after 1 ms deduplication. Keep the first copy's comparison
data for the next restore. Stop on disagreement before publishing any
generation. Reject unexpected empty results. An explicitly confirmed empty
window still needs normal verification. A missing node can also leave a
plausible **nonempty** result.

### 2. Restore one generation at a time

An external batch job reads the backup with read-only credentials and handles
restore and VM process lifecycle. Copy each directory tree into its
own clean, writable local volume. Check the inventory, including indexes,
metadata and any [snapshot link targets][snapshot], before startup. Do not
overlay directories across nodes or generations. [vmrestore][restore] applies
only to backups produced by vmbackup.

Start an isolated stock vmstorage per node with its own `-storageDataPath`.
Set `-retentionPeriod` **before first startup** to cover the oldest timestamp
through the expected end of the run plus a safety margin. VM can
[remove expired data][retention]. A longer retention cannot recover data
already lost at capture. Block ingestion and deletes. Use one dedicated stock
vmselect per logical source covering all its nodes, with partial responses
and result caching disabled, no replica skipping and 1 ms deduplication.
The plan rejects restore URLs matching a configured live Hot endpoint.
Check DNS aliases, proxies and actual node membership separately.
Never include the Cold gateway. Check the [VM pin](../compatibility.md)
(`v1.156.0-cluster`) and qualify an upgrade on disposable copies first if
the backup is older. Stop if the data cannot be served faithfully at the pin.

Run [preflight](../preflight.md) on representative busy windows before fixing
the width. Use a separate candidate config pointing to the restored vmselect
with its actual retention. A window has a 128 MiB input limit and a
five-million sample limit even with [pack rotation](../archive-packs.md).
Budget backup downloads, local disk for one generation plus VM working space,
and Cold PUTs and read-backs. Include other clients sharing provider limits.

### 3. Publish offline, oldest first

Prepare [history.json](../../examples/history.json) and the final service configuration
([SQLite](../../examples/serve-sakura.json) or [PostgreSQL](../../examples/serve-postgres.json)). The example dates and
inventory references are placeholders. Use a common assignment for all
configured tenants and sources. Each generation must name every source ID
exactly once. Use UTC epoch milliseconds for `[start_ms,end_ms)`. Start
at `coverage_start_ms`, list generations in order, and use the previous
end for each subsequent start. Each timestamp must be divisible by the
window size. The last end determines `T`. Each `restore_retention` must reflect the effective restored
VM retention in Go duration syntax. Keep `cold_retention` unset.

#### Compare before confirming the plan

Run a read-only pass **before** initializing Cold or confirming the draft.
Keep `completeness_verified` false. For every tenant and logical source,
select an explicit nonempty overlap around each transition, including
the last one to live Hot. Both sides must guarantee the entire interval
is retained and closed to late writes. Only then supply `-closed`.
Use UTC epoch milliseconds with `start < boundary < end`. The exclusive
end must already be at least the archive age old. The start must remain
inside the safe retention of each source while reading it.

Adapt [the example](../../examples/history-overlap.sh) to your boundaries
and run each step from the same protected evidence directory.

```sh
# With A online, save A's overlap at its end.
sh history-overlap.sh A
# Stop A and restore B. Compare B with A, then save B's final overlap.
sh history-overlap.sh B
# Stop B and compare its evidence with the configured live Hot.
sh history-overlap.sh live
```

Both invocations for a pair name the **earlier** generation. The command
selects its successor from the draft, or live Hot for the final transition.
Check which inventory is mounted each time, especially when reusing a URL.
Verify the running VM pin externally. The command checks the plan's version,
but cannot attest a server or tell which snapshot sits behind an endpoint.

The v1 evidence file contains a JSON header binding the exact draft SHA-256,
inventories or live source configuration digest, VM version, stream and
interval. Sorted canonical label sets precede their ordered millisecond and
round-trip value pairs (including explicit `stale` markers), followed by a
sample count and a SHA-256 digest of all preceding lines. This catches
accidental corruption. It cannot authenticate an untrusted capture. Successful
output includes that digest and sets `Matched` to true only for a comparison.
Protect the file and diagnostics as source data. The reader
compares records sequentially after the archive's native export, 1 ms
deduplication, raw and count checks. Each invocation holds one bounded
interval, under the same limits as an archived window: at most five million
samples inside the interval, or five million exported rows if the interval
cannot be normalized, plus the byte and pack limits. Choose a smaller guaranteed overlap if limits are exceeded.

Stop on any error, including missing evidence, empty or partial results,
or a difference. Discard failed captures and use fresh evidence paths.
Investigate the first differing series or sample and the node inventories.
If necessary obtain a bridging backup and repeat the checks with a new
draft. Matching overlap cannot prove completeness elsewhere or detect
identical omissions. Retain the draft, evidence and successful output.
Change only the confirmation flags before freezing the plan. Restore the
same inventories again for import. Neither the offline `-check` nor import
runs the comparison automatically.

#### Confirm and import

Set `completeness_verified` only after external inventory, coverage and
overlap checks. The command cannot verify the inventory reference, node
membership, binary provenance, previous deletions or capture consistency.
For a known empty window add an entry like
`{"tenant":"1:2","source":"hot","start_ms":1738627200000}` to that
generation's `empty_windows`. Use canonical tenant IDs. Either direction
of disagreement with the verified in-window sample count stops the import.

Initialize SQLite on persistent disk or use a dedicated PostgreSQL schema and S3. Keep the working
catalog outside the running service. Bind the immutable plan digest to the new
catalog ID before the first write and refuse a missing or changed plan on
resume. SQLite holds the directory lock. PostgreSQL uses the existing renewable
command lease and fenced publisher. Binding the plan and finishing the import
each lock catalog_state and check the lease in their transaction. A lost
lease stops the command. Wait for release or expiry before resuming.
The PostgreSQL role needs permission to create and drop the guard table in
the catalog schema. Stop all service processes before starting. No scheduler, Cold retention or
gateway runs against the working catalog during import.

The command processes one restored generation per invocation.
Run from a stable working directory. The first command checks the plan
without opening a catalog or contacting either backend. Use the intended
catalog path and ID from the service configuration.

```sh
vmtier import-history -config serve.json -plan history.json -generation A -check
vmtier catalog init -config serve.json
# With A restored and validated
vmtier import-history -config serve.json -plan history.json -generation A
# After switching the isolated cluster to B and validating it
vmtier import-history -config serve.json -plan history.json -generation B
vmtier status -config serve.json
vmtier verify -config serve.json
```

Keep the exact plan bytes (up to 16 MiB). The first invocation creates an
auxiliary catalog table holding the SHA-256 digest. Until the last generation
finishes, ordinary opens including service startup, inspection, backup and
migration fail. The same transaction that creates the table negates the
catalog schema version so older releases also refuse to open it. Only the
importer accepts this temporary version. Completion restores the positive
version atomically with dropping the table. Do not upgrade during import. Resume by
repeating the interrupted command with the same restored generation and
plan. If the plan is wrong, start over with a new catalog and prefix. A
completed final invocation removes the table and closes the import to
further writes from this command. If its response is lost, check `status`
for the final coverage before retrying.

The plan identifies the target catalog, the generation inventories, restore
endpoints, effective restore retention, and assigned intervals for all
streams. The external job checks the restored files and running node set against the
selected inventory. The importer checks the logical source mapping and
progress. A completed invocation reports the committed ends and exits.

- Check the final contract and blob locator. Take the next window from each
  stream's committed end. Stop at the assigned generation boundary and never
  export past `T`. Check both the planned interval and the actual restored
  retention before export and before commit. Keep the archive-age check.
  Do not inflate the live `hot_retention` to admit old data.
- Reuse the [archive pipeline](../../internal/archive/pipeline.go) with the
  explicit restore endpoint for all reads of the window. Require native
  export, exact raw comparison, normal and stale counts, and the plan's
  completeness checks. Record fresh keys in the ledger before PUT and
  compare both uploaded objects byte for byte on read-back. Keep object I/O
  outside database transactions.
- Use [PublishWindow](../../internal/catalog/sqlite.go) as the sole visibility
  point. Commit all packs and advance one stream together. After an uncertain
  commit, reload coverage first. Retry uncommitted work with fresh keys and
  reject conflicting publication digests. Keep failed uploads in the ledger.
  Preserve the plan and comparison results with the catalog backup.
- Release a generation's scratch space only after all its streams reach their
  assigned ends and checks pass. Retain overlap comparisons for the next
  generation. Never delete the source backups as part of this job.

### 4. Hand off to the live archive scheduler

Check that every stream covers the full planned prefix through `T`. Run
`status` and `verify` offline. PostgreSQL imports directly into the configured schema.
Allow time for verification, migration and catch-up when choosing `T`.
The [timing contract](../design.md#data-and-time-contract) gives two bounds
for the final backup window and the first live window.

```text
T <= floor((last_backup_window_export_time - archive_age) / window) * window
T > first_live_window_commit_time - live_retention + safety_margin
```

Recheck actual Hot availability and the second inequality through the first
live commit. If the margin is tight, extend Hot retention **before** expiry.
If the data has expired, obtain a bridging backup. Never fill a gap with empty windows.
After handoff enable `cold_retention` only if it preserves the desired history.

Start normal `serve` using the original production source configuration.
Wait for `/ready` and, with a publication allowance, for an archive lag of 0 on
every stream, and compare Cold-only results, generation boundaries and the
Hot transition with reference data before routing queries. Include a sample
at `T-1ms` and one at `T` in a test fixture. Keep the previous deployment
and its objects intact until acceptance.

## Example and acceptance criteria

Suppose all dates are midnight UTC in 2025, windows are 6 hours, and the
following complete intervals have been established for one stream.

| Input | Complete interval | Assigned interval | Windows |
| --- | --- | --- | ---: |
| Backup A | `[Jan 1, Feb 4)` | `[Jan 1, Feb 4)` | 136 |
| Backup B | `[Feb 3, Mar 9)` | `[Feb 4, Mar 9)` | 132 |
| Live Hot at Apr 11, age 30 days | Retention 37 days, margin 1 day | `[Mar 9, Mar 12)` | 12 |

The import ends at Mar 9 after 268 windows per stream. At Apr 11 the first
live window has three days left before the safety margin. At Apr 14 it is
already too late. If B instead begins at Feb 4 00:01, no generation covers
the entire Feb 4 00:00–06:00 window. Planning must fail before any publication.

Run `make build stock` and `python3 scripts/e2e_history.py` for the
two-generation copy, restore, verification and Cold-only sample comparison
after live catch-up. The test also compares series metadata and rates across
both transitions with a full-history cluster. Set `MOTO_SERVER` to the moto_server executable to
exercise S3 instead of local objects. Add `--postgres` with Moto and local PostgreSQL binaries on PATH to run with a disposable PostgreSQL cluster. The fixture uses stopped copies and
synthetic data. Validate real workloads and provider behavior on the
target deployment as well.

## Scope

New coverage can only append at each stream’s end. Extending history
backwards would require a new catalog with a [complete rebuild](../operations.md#late-writes-backfill-and-deletion)
or a separate verified migration of the retained windows. This command
does not prepend, overwrite or resurrect retired windows. Disconnected
historical islands need a separate coverage and query design.

[snapshot]: https://github.com/VictoriaMetrics/VictoriaMetrics/blob/02bcbd7e56a1d341b31dfb74d96d631e8df323f7/lib/storage/storage.go#L440-L472
[restore]: https://github.com/VictoriaMetrics/VictoriaMetrics/blob/02bcbd7e56a1d341b31dfb74d96d631e8df323f7/docs/victoriametrics/vmrestore.md#L16
[retention]: https://github.com/VictoriaMetrics/VictoriaMetrics/blob/02bcbd7e56a1d341b31dfb74d96d631e8df323f7/app/vmstorage/main.go#L40-L42
