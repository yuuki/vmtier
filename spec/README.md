# Formal model of archive publication

[`VmtierPublication.tla`](VmtierPublication.tla) is a TLA+ model of how
archivers publish windows into the PostgreSQL catalog: the archiver lease and
its fencing token, the upload of a window under a fresh attempt key with a
read-back comparison, and the single catalog transaction that makes the window
visible. `make test-tla` checks it with TLC; CI runs the same target.

The model is small and adversarial rather than detailed. It explores every
interleaving of two archivers over a few windows while:

- the database clock advances at any time, so a lease expires while its holder
  still believes it is the leader and can still try to publish;
- a database reply is lost, so an archiver does not know whether its
  transaction committed, and may replay the same publication;
- an upload stores wrong bytes, and any attempt can be abandoned, leaving an
  orphan object;
- garbage collection claims, deletes and forgets the recorded key of an
  unpublished attempt at any time, racing every archiver step;
- Cold retention retires the oldest window of a stream at any time.

[`spec/lean/Lifecycle`](lean/Lifecycle/Model.lean) ([the Lean model](../docs/lean-verification.md)) restates five of the
invariants below and `WindowsAppendOnly` for a single catalog owner (and
`MonotoneFencing` and `TokensUnique` for two processes under the lease, see
below), with one step for every call of
the Go code, so that its traces can drive the code
([ADR 0024](../docs/adr/0024-lifecycle-verification-path.md)), and since
[ADR 0025](../docs/adr/0025-compaction-and-backfill-in-the-lifecycle-model.md)
also compaction and backfill on the SQLite catalog, with variants that fail
for the reason of `VmtierPublication_CompactUnrecorded.cfg` and
`VmtierPublication_BackfillUnrecorded.cfg`
([the list](../docs/verification.md#tla-configurations-and-their-counterparts-in-the-life-cycle-model)).
Since [ADR 0026](../docs/adr/0026-multipart-uploads-in-the-lifecycle-model.md)
it also has multipart uploads, with a variant that fails for the reason of
`VmtierPublication_MultipartUnrecorded.cfg`. Since
[ADR 0027](../docs/adr/0027-archiver-lease-in-the-lifecycle-model.md) it has
the archiver lease and the fencing token too, with variants that fail for
the reason of `VmtierPublication_NoFencing.cfg` and
`VmtierPublication_CompactNoFencing.cfg`, checked against the PostgreSQL
catalog. Since [ADR 0029](../docs/adr/0029-tla-model-stays.md) the life-cycle
model states `ReferencedObjectsImmutable` and has a variant that fails for
the reason of `VmtierPublication_ReusedKeys.cfg`. The TLA+ model keeps all
of its steps and stays: nothing was removed from it, and it alone has the
lease together with the collector, retention, multipart uploads and
backfill. The [property registry](../docs/properties.md) names both statements
of a property under one identifier.

Recorded runs of the Go code are checked against this model too:
[`specular/`](specular/README.md) checks traces against canonical steps and
keeps reachability witnesses for batch forgetting and stale replacement plans
([ADR 0031](../docs/adr/0031-specular-and-tla-trace-validation.md)).

## What corresponds to what

| Model | Code |
|---|---|
| `Acquire`, `Renew`, `Release` | `AcquireLease`, `RenewLease`, `ReleaseLease` in [`internal/catalog/postgres_lease.go`](../internal/catalog/postgres_lease.go) |
| `mode` (`follower`, `leader`, `draining`), `StepDown` | `runPostgresArchiveLoop`, `runArchiveLeadership` in [`cmd/vmtier/postgres_service.go`](../cmd/vmtier/postgres_service.go) |
| `LoadStatus`, `StartAttempt`, stale `localGen`/`localCov` | `RunPass`, `publishStream` in [`internal/archive/sqlite.go`](../internal/archive/sqlite.go) |
| `Put`, `VerifyUpload`, fresh keys | `uploadPack` in [`internal/archive/pipeline.go`](../internal/archive/pipeline.go) |
| `CreateMultipart`, `RecordMultipart`, `UploadParts`, `CompleteMultipart`, `AbortMultipart`, `mpu`, `ledgerUpload` | `S3.PutRecorded`, `S3.AbortMultipartUpload` in [`internal/objectstore/multipart.go`](../internal/objectstore/multipart.go) and `RecordMultipartUpload` in [`internal/catalog/postgres_pending.go`](../internal/catalog/postgres_pending.go) |
| `ledger`, the recording in `StartAttempt` | `RecordPendingObjects` in [`internal/catalog/postgres_pending.go`](../internal/catalog/postgres_pending.go), called by `uploadPack` before its PUT |
| `Publish` | `publishWindow`, `consumePending`, `writePublication`, `reserveObjectKey` in [`internal/catalog/postgres.go`](../internal/catalog/postgres.go) |
| `StartCompact`, `CompactCommit` | `Compactor.RunPass` in [`internal/archive/compact.go`](../internal/archive/compact.go) and `CompactWindows` in [`internal/catalog/postgres_compact.go`](../internal/catalog/postgres_compact.go) |
| `StartBackfill` (commits through `CompactCommit`) | `Backfiller.Run` in [`internal/archive/backfill.go`](../internal/archive/backfill.go) and `BackfillWindow` in [`internal/catalog/postgres_compact.go`](../internal/catalog/postgres_compact.go) |
| `Retire`, `origin`, `retired` | `RetireWindows` in [`internal/catalog/postgres_pending.go`](../internal/catalog/postgres_pending.go), driven by `Collector.retire` in [`internal/archive/gc.go`](../internal/archive/gc.go) |
| `gc`, `GcClaim`, `GcAbort`, `GcDelete`, `GcForget`, `GcAbandon` | `Collector.RunPass` in [`internal/archive/gc.go`](../internal/archive/gc.go): `ClaimUnpublishedObjectsWithUploads`, then `AbortMultipartUpload` (if recorded) and `Delete` as separate S3 calls from the collector's memory, then `ForgetDeletedObjects`; a failed abort/deletion (`DeferClaimedObjects`) or a crash abandons the key, which stays claimed. Ledger calls in [`internal/catalog/postgres_pending.go`](../internal/catalog/postgres_pending.go) |
| `strays` | Uploads that land after their key stopped being pending: acknowledged late orphans |
| `LeaseValid` | `validateLease`, with `clock_timestamp()` as `dbNow` |

A window span is a triple `<<stream, idx, end>>` and its verified content is
the same triple: export/compaction and verification yield the same samples
whenever they succeed, which the model takes as given. The publication digest
covers the pack references, so two publications or compactions of a span are
equal if and only if their keys are. Each span has one pack. A backfill
replaces a span with a pack that holds its samples and added ones; the model
gives both packs the same content, so it checks the protocol of the
replacement, not that the union keeps every stored sample (the Go tests of
`internal/archive/backfill_test.go` check that).

Compaction and backfill save the source digests before `RecordReplacement`
records a fresh pending key. Even if retention removes the sources in
between, recording can succeed. `CompactCommit` must reject a stale plan,
leaving its key available for collection.

A lost S3 completion reply ends the attempt with a stored object and
no active multipart upload. The ledger retains the upload ID until
publication or collection. The database reply budget does not limit S3
reply loss. The SDK retry and abort that find no upload are implicit.

A collector claims a batch atomically and deletes one key at a time.
A late PUT can land after its delete while the collector works on another
key. One transaction forgets all successful deletes, including the first
key even if the object has reappeared. Failed or skipped keys stay deleting.
A crash discards the whole in-memory batch. The default is one collector.
The two-collector configuration also covers overlapping claims because
PostgreSQL can return deleting rows to another pass without a lease.

## Properties

| Property | Meaning |
|---|---|
| `CoverageContiguous` | Coverage of each stream is contiguous from its retained start and partitioned by non-overlapping spans. A failed attempt never advances it. |
| `GenerationCounts` | Each publication and compaction increments generation; remaining base windows plus retired base windows never exceed generation. |
| `ReferencedObjectsVerified` | Every key in the catalog names an object holding exactly the verified span. Orphans are allowed; garbage collection never deletes a referenced object. |
| `PublishedKeysUnrecorded` | A published key has no ledger record or upload ID, so garbage collection can never claim it. |
| `StoredObjectsAccounted` | Every stored object is published, recorded in the ledger, or a late orphan: compaction, retirement and garbage collection leave nothing else behind. |
| `MultipartUploadsAccounted` | Every incomplete multipart upload holding uploaded parts is durably recorded with its upload ID in the ledger, so garbage collection can abort it after a crash. |
| `MonotoneFencing` | No publication or compaction commits after one made with a newer fencing token. |
| `PublicationAuthorized` | Each generation advance uses the live lease's token, including commits with a lost reply. A replay acknowledgment also requires a valid lease. |
| `ReplayMatchesDigest` | An acknowledged replay matches the stored stream, span bounds and key. |
| `TokensUnique` | A fencing token is handed to one owner only. |
| `WindowsAppendOnly` | Published spans leave only by atomic compaction replacement, by a backfill's atomic replacement with a span of the same bounds, or by Cold retention, which moves the stream's start past them and never back. |
| `ReferencedObjectsImmutable` | An object never changes once the catalog references it. |

The maximum committed token survives retirement. The model observes a publication replay
acknowledgment when a verified attempt advances its local coverage without
advancing the generation. A status reload can change local coverage only
while the archiver is idle. The action properties check these observations
independently of the switches in `Publish`. Database time is sampled at the
atomic publication step. The model abstracts the two Go lease checks into
that step. `TestPostgresLeaseExpiresDuringPublication` exercises expiry
between them and `TestPostgresPublicationReplayAndRestart` checks the digest
comparison with a changed pack checksum.

## Configurations

Each `.cfg` file states its expected outcome on its first line. The variants
that must fail show that the checks would catch the defect they introduce, so
the model does not pass vacuously.

| Configuration | Expected | What it shows |
|---|---|---|
| `VmtierPublication.cfg` | pass | The protocol as implemented, two streams of one window. Attempts record their keys and publication consumes them; garbage collection is off. |
| `VmtierPublication_TwoWindows.cfg` | pass | The same with one stream of two windows, whose oldest window may be retired at any time. |
| `VmtierPublication_TwoCollectors.cfg` | pass | Two collectors, two fresh keys and one stream. Both collectors can hold the same deleting row and finish independently. |
| `VmtierPublication_Collect.cfg` | pass | The protocol with garbage collection and Cold retention acting at any time on two streams, within smaller attempt, clock and lost-reply bounds. |
| `VmtierPublication_RetainCollect.cfg` | pass | The same on one stream of two windows, so that retirement and an attempt for the next window interleave. |
| `VmtierPublication_Compact.cfg` | pass | Window compaction racing publication, two-archiver lease fencing, lost replies, and Cold retention. |
| `VmtierPublication_CompactReplay.cfg` | pass | Window compaction with lost database replies, idempotent replay, Cold retention, and garbage collection. |
| `VmtierPublication_CompactNoFencing.cfg` | `MonotoneFencing` violated | Without lease fencing, a stale leader publishes or compacts after its successor committed, caught even when compaction removes earlier rows from `windows`. |
| `VmtierPublication_CompactUnrecorded.cfg` | `StoredObjectsAccounted` violated | Compaction that does not record superseded source keys in the ledger leaks them permanently. |
| `VmtierPublication_Backfill.cfg` | pass | An administrator's backfill of a base window racing publication, two-archiver lease fencing, lost replies, and Cold retention. Its three attempts allow a compaction or a backfill in one behavior, not both. |
| `VmtierPublication_BackfillReplay.cfg` | pass | Backfill of a base window with lost database replies, idempotent replay, Cold retention, and garbage collection, within the same three attempts. |
| `VmtierPublication_BackfillSpan.cfg` | pass | Four attempts of one archiver: two publications, their compaction and a backfill of the compacted span, with lost replies and garbage collection. Cold retention is off to bound the state space (about 10 million states). |
| `VmtierPublication_BackfillSpanReached.cfg` | `NeverBackfillsCompactedSpan` violated | Witness: the bounds of `VmtierPublication_BackfillSpan.cfg` reach a backfill of a compacted span. |
| `VmtierPublication_BackfillUnrecorded.cfg` | `StoredObjectsAccounted` violated | A backfill of the only window that does not record the superseded key in the ledger leaks its object permanently. |
| `VmtierPublication_Multipart.cfg` | pass | S3 multipart upload with durable upload-ID recording before part upload, immediate abort on failure, crash abandonment, Cold retention, and two-step GC abort/delete. |
| `VmtierPublication_MultipartCompact.cfg` | pass | S3 multipart upload combined with window compaction and lost database replies (including lost `RecordMultipart` replies). |
| `VmtierPublication_MultipartUnrecorded.cfg` | `MultipartUploadsAccounted` violated | Uploading parts without recording `upload_id` in the ledger leaves an uncollectable multipart upload with stored parts after a crash. |
| `VmtierPublication_NoPendingCheck.cfg` | `ReferencedObjectsVerified` violated | A publication that consumes the record without checking that it is still pending publishes a key that garbage collection claimed; the collector then deletes its object. |
| `VmtierPublication_RetireUnrecorded.cfg` | `StoredObjectsAccounted` violated | Retirement that does not record the retired key leaves the object behind for good. |
| `VmtierPublication_NoExpiry.cfg` | `PublicationAuthorized` violated | Owner and token still match, but the lease has expired before publication. |
| `VmtierPublication_NoDigest.cfg` | `ReplayMatchesDigest` violated | After a lost reply a different key for the same window gets a success acknowledgment. |
| `VmtierPublication_NoFencingCatalog.cfg` | pass | Without the lease check in `publishWindow`, the catalog still stays consistent. |
| `VmtierPublication_NoFencing.cfg` | `MonotoneFencing` violated | Without the lease check, a stale holder publishes after its successor. |
| `VmtierPublication_ReusedKeys.cfg` | `ReferencedObjectsVerified` violated | Keys derived from the window, without the ledger: a retry overwrites a published object. |
| `VmtierPublication_NoReadBack.cfg` | `ReferencedObjectsVerified` violated | Without the read-back comparison, a wrong upload is published. |

Two consequences for the design:

- The catalog's consistency rests on the generation check, the coverage-end
  check, the digest comparison and the object-key reservation inside the
  transaction, together with fresh keys and read-back outside it. The lease
  adds exclusivity: one archiver at a time, and no publication by a holder
  whose successor already published.
- The database clock determines lease validity at publication. Catalog
  consistency survives even without fencing in the checked instances.
  Garbage collection may claim a key at any time. The pending check in the
  publication transaction keeps a claimed key out of the catalog.

## Not modeled

- PostgreSQL failover. Replication, promotion and fencing of the old primary
  are outside the model, which treats the database as one serializable node.
- Several packs per window, empty windows and the SQLite backend, whose
  directory lock gives one owner without a lease. An empty span has no
  attempt key in its digest. Matching bounds and digest can acknowledge
  a replay before `checkCompactionMatch` compares `ExpectedDigests`.
  The model also follows the shipped compactor in selecting at least two
  windows. It excludes direct catalog calls that replace one window with
  fewer packs at unchanged bounds.
- Readers. Garbage collection never deletes a published object, so the
  invariants on the catalog and objects imply that every plan a reader selects
  stays readable while its windows are published. A plan selected before a
  retirement relies on the minimum age of garbage collection exceeding the
  gateway's request cap, a timing assumption the model does not include.
  The Quint model [`specs/coldread.qnt`](../specs/README.md) checks readers
  against retirement and garbage collection, with that timing assumption and
  with a retired key's age starting after its retirement commits (ADR 0014).
- Copies of the catalog. The model has one database; a restored or copied
  PostgreSQL catalog is kept from collecting the original's pending keys by
  the database incarnation recorded with each key (ADR 0006), which the model
  does not include.
- Key freshness. Attempt keys are fresh by construction (`FreshKeys`); the code
  relies on 128-bit random nonces. With reused keys, a key forgotten by
  garbage collection could be recorded again by another attempt, and the
  pending check would not tell the attempts apart.
- Liveness. Faults are unbounded within their budgets, so progress is not
  checked.

## The groups of series in Lean

[`lean/VmtierGroups.lean`](lean/VmtierGroups.lean) proves that a decision tree of
`internal/seriesgroup` puts every series into exactly one group
([ADR 0039](../docs/adr/0039-archive-streams-with-millions-of-series.md), item 3),
and that a query leaves out only groups without a series that it matches (item 6).

| Theorem | Meaning |
|---|---|
| `partition` | For every tree and every series, exactly one group selects the series, if the source evaluates each predicate and its negation as complements. |
| `matches_partition` | The predicates of the code are complements, so its own check puts each series into exactly one group. |
| `siblings_merge` | The two sides of a node together select what the group of the node selects, so small groups can be merged into it. |
| `missing_label_is_without` | With nonempty prefixes, a series without the label is on the side of the negation. |
| `mayHold_keeps` | If a series has the known label values of an alternative of a query, exactly one group that is not left out selects it. |
| `mayHold_subset` | Only groups of the tree remain. |
| `namesOf_bounds`, `left_out_pack_holds_no_match` | The recorded range of a pack contains the names of its series, so a pack that a query leaves out has no series with one of the names of the query. |
| `left_out_holds_no_match` | A group that every alternative of a query leaves out has no series with the known values of any of them. |

The premise of `partition` is a part of the assumption A-VM-2 about stock
VictoriaMetrics. The definitions contain the rest of it: `selects` says that a source
evaluates the conditions of a group one by one, and `sel` is one function for all
groups. The two alternatives of a selector, for series with and without a metric
name, are not in the model. Neither is how the known values follow from the filters
of a query, which the fuzz target of `internal/gateway` checks.
Two examples show what happens without it: a series is in two groups, or in none.
The tests of `internal/seriesgroup` compare the predicates with the storage
engine of the pin.

## The timing contract in Lean

[`lean/VmtierTiming.lean`](lean/VmtierTiming.lean) proves, for every
integer input, the arithmetic of the timing contract in
[docs/design.md](../docs/design.md#data-and-time-contract). It models
`cold.Reader.RequiredEnd` and `EligibleEnd` (Go's truncating `/` is `Int.tdiv`),
`archive.Config.validateTime`, the coverage check of `cold.Reader.Search`
and `archive.RetentionBoundary`.

| Theorem | Meaning |
|---|---|
| `requiredEnd_gt` | The required end trails `now - H - G` by less than one window, whatever the sign. `G` is the publication allowance. |
| `eligibleEnd_le` | Once `now ≥ H`, the archiver never selects a window `validateTime` would refuse as too young. |
| `requiredEnd_le` | Once `now ≥ H + G`, a window that the gateway requires has been eligible for at least `G`. |
| `requiredEnd_eq_eligibleEnd` | With `G = 0` both ends are the same. |
| `archivable_after_allowance` | A window can still be archived when its allowance ends. |
| `timeValid_iff`, `archivable_interval_nonempty` | A window can be archived exactly while `start + w + H ≤ now < start + R - s`, an interval of `R - H - s - w > 0` milliseconds. |
| `export_complete` | With `validateTime` checked at the export's start and before publication, every sample ingress accepts for the window was searchable in Hot before the export, and Hot retained it throughout: the window is complete. |
| `query_no_gap` | For `R ≥ H + G + w`, every requested timestamp in an accepted range falls below the coverage end or within Hot retention. |
| `query_no_gap_with_delay` | Under the full policy the same holds when Hot applies its retention up to the safety margin later than the coverage check, by its own clock. |
| `query_complete` | For a sample searchable by query time, the Hot alternative includes both visibility and retention. The Cold alternative gives the upper bound only. |
| `retentionBoundary_le` | A Cold retention pass that runs (its boundary passed the origin) never retires a window younger than `cold_retention` plus one window. |
| `retention_complete` | For a sample searchable by query time, at or after its stream origin and younger than `cold_retention`, the sample falls in the retained Cold interval or is visible and within Hot retention. The catalog clock at retirement may lead the query clock by at most one window. |

The archive policy requires `R > H + G + s + w` to leave a nonempty export
interval. The query bound alone allows equality at `R = H + G + w`. Lean checks
a counterexample one millisecond below this bound, and one in which `R` leaves
out `G`. It also checks that
ingress can accept a write at 104 that first becomes searchable at 109,
after a query at 105, even with the full policy. The visibility premise
uses the query's clock. See [ADR 0010](../docs/adr/0010-lateness-until-searchable.md).

The proofs assume what the code cannot check: Hot retains samples younger
than `R`, ingress enforces `L` (measured until Hot serves the sample, on the
archiver's clock), export and oracle verification return what Hot serves,
compaction preserves exact sample contents across merged spans and `Select`
returns spans straddling query boundaries, and the catalog partitions
`[start, coverage)` contiguously with non-overlapping spans, which the TLA+
model checks. `make test-lean` builds them with the toolchain that
`lean/lean-toolchain` pins (elan on `PATH` installs it); CI runs it.

## Running

```sh
make test-tla                                       # every configuration
python3 scripts/tlc.py --java java --jar .cache/tla/tla2tools-1.7.4.jar \
  --version 1.7.4 --sha256 <digest> --only VmtierPublication.cfg spec/VmtierPublication.tla
```

The runner downloads the pinned `tla2tools.jar` release into `.cache/tla/`,
checks its SHA-256 digest, and needs Java 11 or later. Change the model
together with the code it mirrors: a change to the lease, publication or
upload protocol should keep every configuration ending as it states.
