# ADR 0026: Multipart uploads in the life-cycle model

## Status

Accepted. It extends [ADR 0024](0024-lifecycle-verification-path.md) and
[ADR 0025](0025-compaction-and-backfill-in-the-lifecycle-model.md) and is the
second of the three stages of issue #96. Nothing is removed from
`spec/VmtierPublication.tla`: the removal of its multipart part is a separate
decision.

## Context

An object of at least `store.multipart_threshold_bytes` is uploaded to S3 in
parts ([ADR 0018](0018-s3-multipart-upload.md) states the design). An upload that
holds parts holds storage that no listing of objects shows. The catalog must
therefore know its upload ID: `putMultipart` records the ID in the ledger
record of the key before the first part, and the collector aborts the recorded
upload of a claimed key before it deletes the object (S-OBJ-5
MultipartUploadsAccounted).

The property was stated in TLA+ only, and no execution of the code was
compared with that model. The simulated store of the life-cycle path was the
directory store, which has no multipart upload, and the order of the requests
is decided in `objectstore.S3`, which the path did not run.

## Decision

- **Steps follow the requests.** `specs/lifecycle.qnt` gains one step for
  every request of a multipart upload: the creation, the catalog's record of
  the upload ID, each part, the completion, and the client's abort after an
  error; for the collector, the abort of the recorded upload of a claimed
  key. Each has the outcomes `ok`, `fail` and `lost`; a completion also
  `torn`, so that the read back still has something to catch. With
  `MULTIPART` these steps take the place of the index PUT of an archiver, a
  compactor and a backfiller.
- **One object, two parts.** The model uploads the index of an attempt in
  parts, always in two. Both objects of an attempt go through the same code
  (`putObject`), and the tests can make the index large at a low cost: labels
  are stored in the index, so 44 series with a label of 60,000 bytes give an
  index of about 6 MB with one sample each. A payload of 5 MiB would need
  about 600,000 samples for every attempt.
- **The real S3 client.** The tests give every process a real
  `objectstore.S3` client. `internal/simtest` has an S3 endpoint in memory
  whose `RoundTrip` stops every HTTP request until the test grants it an
  outcome, so every request is one step. The client is configured with one
  attempt for each request. Production code is unchanged:
  `objectstore.NewS3` takes `http.DefaultTransport`, and the test puts the
  endpoint in its place while it makes a client. The smallest threshold that
  the client accepts is 5 MiB, which is why the index must be that large.
- **The abort's deadline.** The client gives the abort that follows a failed
  request five seconds. The tests advance the virtual clock by 15 minutes
  before every step, so an abort that ended with its deadline could never be
  granted. The endpoint lets an abort wait for its grant whatever its context
  says: it stands for a request that was sent in time and answered late. The
  state of the endpoint after it is the state after an abort in time. A
  simulated timeout fails a waiting abort, as it fails every other call.
- **Variants and mutants.** Three variants must violate
  `MultipartUploadsAccounted` (a fourth, added after review, violates
  `CollectedUploadsLeaveNothing`, see the consequences): parts without the record of the upload ID (as
  `VmtierPublication_MultipartUnrecorded.cfg`), an upload ID recorded on a key
  that the collector has claimed, and a collector that deletes without the
  abort. Each has a mutant of the Go code; three more mutants have no model
  variant.
- **A test of its own for the simulation.** `TestLifecycleSimulation` keeps
  its two runs for each seed. `TestLifecycleSimulationMultipart` runs one
  seed for every twenty of that test on the S3 endpoint, because a run uploads
  about 6 MB for every attempt: it takes 4 seconds, and 40 under the race
  detector, where the tests of the package must end within ten minutes. The mutation run has a third suite for it,
  which runs only on the mutants that expect a detection of it.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| A wrapper of the directory store that splits a PUT into the steps of a multipart upload | The order of the requests (record before parts, abort after an error) is decided in `objectstore.S3`; a wrapper would state that order a second time and test its own copy |
| A smaller threshold for the tests | `normalizeS3Config` refuses a threshold or a part below 5 MiB, as S3 does; lowering it needs a change of production code |
| A transport parameter of `NewS3` | A change of production code for the tests only; the replacement of `http.DefaultTransport` while a client is made needs none, and no test of the package runs in parallel |
| A real S3 server (MinIO) under the simulation | Its requests cross a real network, which the virtual clock and the scheduler do not control; `scripts/e2e*.py` already run against one |
| Multipart upload of the payload, or of both objects | See "One object, two parts"; both objects would double the steps of every attempt in the model |
| A multipart run for every seed of the simulation | 400 seeds would take about 25 minutes more, and the 40 seeds of the unit tests about 25 minutes under the race detector |
| Remove the TLA+ multipart steps now | A separate decision, to be taken when this stage is reviewed |

## Consequences

A change to `putMultipart`, `RecordMultipartUpload` or the collector's abort
that leaves parts which the catalog does not know fails a named check. S-OBJ-5
is now checked on executions of the code, with the SQLite catalog.

An upload without a part is outside the property, in both models. One stays
when the reply of a creation is lost, or when the record of the upload ID
fails and the abort fails too: the client then knows no upload ID that the
catalog holds, and nothing in vmtier aborts it. The model has a witness for
it (`NeverEmptyUploadLeft`), and `docs/operations.md` already names the
remedy in its paragraph on garbage collection, a bucket lifecycle rule
scoped to `AbortIncompleteMultipartUpload`. A process that stops between
the creation and the record leaves one too.

An adversarial review of the model found that no property required the
collector to abort before it deletes: with the other order, a completion
between the two calls stores the object again, and the collector forgets the
key. S-OBJ-6 CollectedUploadsLeaveNothing now states it, with a variant
(`lifecycle_multipart_delete_first`) and a mutant.

No model instance has a multipart upload of the backfiller, and none has a
multipart compaction with retirement. The simulation on the S3 endpoint
reaches those steps, so they are tested and not model-checked.

The S3 endpoint of the tests is a model of S3 written for this path
(assumption A-STORE-3). It accepts no part after an abort; a provider that
accepts a part whose request overlapped the abort is outside the path. The
client's retries, the request budget and PostgreSQL are outside it too:
`docs/verification.md` lists the limits.

Multipart uploads are now stated in two models. Until the TLA+ part is
removed, a change to the upload must update both.

## Amendment: a lost reply of a refused abort (2026-12-21)

The weekly model-based test (seed 357 of `lifecycle_multipart`) found a
difference. A completion took effect and lost its reply, the client's abort
then found no upload, and the collector later claimed the key. The model let
the collector's abort of that key end as `lost`: the key failed and waited
for the next pass. The code deleted the object and forgot the key. S3
refuses the abort of an upload that is gone (NoSuchUpload), and
`AbortMultipartUpload` returns that refusal as success (ADR 0018).

The model was wrong. It defines `lost` as a call that took effect and
returned an error, and every other step with a lost reply requires that
effect. The abort of `gcAbort` and of `mpTakes` did not. The S3 endpoint of
the tests and the simulation follow the definition: a refused request has no
reply to lose, so the client sees the refusal, and the simulation records
such a grant as `ok`. A real lost reply of the refusal is the outcome `fail`
in the model: no effect and an error, and a step that the model already has
with the same state. `leaseRelease` had the same gap for a release that the
catalog refuses (ErrLeaseLost); the code cannot see a difference there, and
the model now requires the effect too.

We did not make the endpoint lose the refusal. That would make `lost` mean
two things, and the real case is already the `fail` step. The witness
`NeverCollectorAbortFoundNoUpload` keeps the situation as a trace that the
code replays.
