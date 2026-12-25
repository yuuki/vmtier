# ADR 0037: A selection requires windows for the whole committed coverage

## Status

Accepted and implemented for SQLite and PostgreSQL (#142).

## Context

`coverage` records the committed range `[start_ms, end_ms)` of each stream, and
`windows` holds the spans that partition it. `Select` read both in one
snapshot but did not compare them. When a window row was lost or shortened
while the coverage stayed, a query over it succeeded with fewer blocks or none.
The gateway's coverage check did not help, because the coverage end was
unchanged. This broke the rule that missing Cold data is an error, never an
empty result, and `PlanComplete` (S-READ-2).

vmtier's own transactions keep the two tables consistent. The state needs
damage from outside: a manual change of the database, or a damaged index that
hides rows which the table still holds. For PostgreSQL the second case includes
a change of the text collation order under an existing index, for example after
an operating system upgrade. Opening a catalog, `status`, readiness and a
SQLite backup do not find the damage. Restore and import do, but they do not
run in normal service. `verify` skipped the range.

## Decision

- `Select` fails when the windows that it read for a selected stream do not
  cover the intersection of the selection and the stream's committed range. It
  compares the rows it already read with the coverage of the same snapshot, so
  it adds no database query.
- The committed range is the stream's own. A range before the origin of an
  added stream or before a retained start, and a range that is not archived
  yet, are not required ([ADR 0007](0007-cold-retention.md),
  [ADR 0008](0008-adding-streams.md)). The gateway still checks the coverage
  end against the archive age.
- A published window without packs covers its range. A compacted span covers
  all of its base windows.
- The rule holds for every caller of `Select`: queries, `plan`, `verify`,
  compaction and backfill.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Check only in `cold.Reader` | `verify`, compaction and backfill would each need their own check, and `verify` would still accept the damage |
| Check the whole catalog when it opens | The damage can appear while the process runs, and the scan grows with the history |
| Return the rest of the result with a warning | The query protocol of stock VictoriaMetrics has no place for it here: partial responses are denied ([ADR 0001](0001-native-gateway.md)) |

## Consequences

- A query over a damaged range fails until the catalog is repaired. A query
  that does not need the damaged range still succeeds.
- `plan` cannot print a plan over the damaged range; its error names the stream
  and the first missing time. `status` still works.
- A compaction pass searches all streams for candidates before it compacts. A
  search that reaches the damaged range fails, and the pass then compacts
  nothing in any stream, as for other invalid stored windows. Archiving
  continues. The failed pass counts in `vmtier_compaction_failed_passes_total`.
- The check looks for missing ranges only. A row whose bounds changed without
  leaving a gap is the subject of the publication digest and of the comparison
  of each pack index with its window.
- Since the windows of all sources come from one query ([ADR
  0039](0039-archive-streams-with-millions-of-series.md)), a selection does not read
  the rows of a stream whose coverage ends at or before its start, so it does not
  report damage there. A plan above the window or pack limit is refused as such
  before missing windows are looked for.
- A query does not read the shards that cannot have its series, so it does not report
  damage there either. The other callers of `Select` read every shard.
