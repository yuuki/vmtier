# ADR 0016: S3 multipart upload for large objects

## Status

Accepted and implemented for the service backends (#47). It bumps the catalog
schemas to SQLite 5 and PostgreSQL 6 (`catalog-upgrade` required) while keeping
pack and index format v1 unchanged. Multipart upload is opt-in through
`store.multipart_threshold_bytes` (with optional `store.multipart_part_bytes`).
Real Sakura Object Storage multipart qualification remains part of #15 before
claiming provider support.

## Context

Every pack (at most 64 MiB) and index (at most 16 MiB) was previously uploaded
in a single `PutObject` request with `Content-MD5`. Against an S3-compatible
object store, single-PUT uploads have two drawbacks for large packs (such as
dense hourly packs or wider spans produced by window compaction, #45):

- A transient transport or 5xx error late in a large upload retransmits the
  entire object from byte 0.
- Future increases to pack size limits would exceed what one HTTP PUT can
  reliably transfer within a bounded request timeout.

At the same time, switching small objects to multipart upload is strictly worse:
every multipart upload adds at least two extra S3 requests
(`CreateMultipartUpload` and `CompleteMultipartUpload`) plus one `UploadPart`
per part, all competing for the shared per-process S3 request budget.

### Controlled measurements

`TestMultipartMeasurement` (`internal/objectstore/multipart_test.go`, run with
`VMTIER_MEASURE_MULTIPART=1`) measured HTTP request count and retransmitted
bytes across 8, 16, 32, and 64 MiB objects comparing single `PutObject` against
sequential multipart uploads with 5, 8, and 16 MiB parts, both cleanly and with
one transient HTTP 503 injected at 75% transfer:

| Object size | Mode / part size | Clean HTTP requests | Fault HTTP requests | Total sent on fault | Retransmitted on fault |
| --- | --- | ---: | ---: | ---: | ---: |
| 8 MiB | Single PUT | 1 | 2 | 14.20 MiB | 6.20 MiB |
| 8 MiB | Multipart 5 MiB | 4 | 5 | 11.84 MiB | 3.84 MiB |
| 8 MiB | Multipart 8 MiB | 3 | 4 | 14.03 MiB | 6.03 MiB |
| 16 MiB | Single PUT | 1 | 2 | 28.19 MiB | 12.19 MiB |
| 16 MiB | Multipart 5 MiB | 6 | 7 | 19.95 MiB | 3.95 MiB |
| 16 MiB | Multipart 8 MiB | 4 | 5 | 22.16 MiB | 6.16 MiB |
| 16 MiB | Multipart 16 MiB | 3 | 4 | 28.22 MiB | 12.22 MiB |
| 32 MiB | Single PUT | 1 | 2 | 56.09 MiB | 24.09 MiB |
| 32 MiB | Multipart 5 MiB | 9 | 10 | 35.95 MiB | 3.95 MiB |
| 32 MiB | Multipart 8 MiB | 6 | 7 | 38.22 MiB | 6.22 MiB |
| 32 MiB | Multipart 16 MiB | 4 | 5 | 44.09 MiB | 12.09 MiB |
| 64 MiB | Single PUT | 1 | 2 | 112.03 MiB | 48.03 MiB |
| 64 MiB | Multipart 5 MiB | 15 | 16 | 67.84 MiB | 3.84 MiB |
| 64 MiB | Multipart 8 MiB | 10 | 11 | 70.02 MiB | 6.02 MiB |
| 64 MiB | Multipart 16 MiB | 6 | 7 | 76.18 MiB | 12.18 MiB |

These measurements justify two choices:

1. **Recommended threshold: 16 MiB (`16777216`), default part size: 8 MiB
   (`8388608`).** Below 16 MiB (all typical indexes and small/medium packs),
   single `PutObject` uses 1 request instead of 3–6 and retransmits at most a
   few MiB on error. At 16–64 MiB, 8 MiB parts split uploads into 2–8 parts:
   a late transient failure on a 64 MiB pack drops retransmitted data from
   48.03 MiB to 6.02 MiB (8.0× less) while using 10 clean requests instead of
   15 with 5 MiB parts (33% less S3 request-budget consumption).
2. **Opt-in by default (`store.multipart_threshold_bytes` omitted or 0).**
   Today's 64 MiB pack limit still fits in one PUT, existing deployments need
   no new S3 IAM permissions until they opt in, and real Sakura Object Storage
   multipart behavior and quotas must be qualified under #15 before making
   multipart a default.

## Decision

- **Configurable opt-in threshold and bounded parts.**
  - `store.multipart_threshold_bytes` enables S3 multipart upload for objects
    whose length is at least the threshold (accepted range: 5 MiB–64 MiB;
    omitted or 0 disables multipart upload).
  - `store.multipart_part_bytes` optionally sets the part size in
    `[5 MiB, min(threshold, 64 MiB)]`; when omitted, it defaults to
    `min(8 MiB, threshold)`. Part counts are bounded by S3's 10,000-part limit.
  - Both fields require `store.type = "s3"`, a service catalog (`sqlite` or
    `postgres`, which provides the object ledger for crash cleanup), and
    `service.orphan_gc_interval` enabled so crash-left multipart uploads are
    reclaimed. They do not alter the pinned `BlobLocator` and may be changed on
    restart.
- **Sequential parts, per-part Content-MD5, and read-back verification.**
  - Parts are uploaded sequentially so one archive or compaction worker uses at
    most one slot of the shared per-process S3 budget at a time and never
    starves concurrent Cold reads.
  - Every `UploadPart` sends a base64 `Content-MD5` header and explicit
    `Content-Length`, with `RequestChecksumCalculationWhenRequired` preserved
    so no optional trailing checksum headers are negotiated.
  - `UploadPart`'s `ETag` response header is echoed verbatim to
    `CompleteMultipartUpload` solely as the opaque part-completion token
    required by the S3 wire protocol. vmtier never inspects, compares, stores,
    or trusts part ETags or composite multipart completion ETags for integrity
    or CAS. The existing whole-object read-back (`Get` + exact length and
    byte-for-byte/SHA-256 verification) remains mandatory before catalog
    publication or compaction commit.
- **Shared S3 request budget.**
  - `CreateMultipartUpload`, every `UploadPart` (including SDK retries),
    `CompleteMultipartUpload`, and `AbortMultipartUpload` execute through the
    existing `budgetTransport` and `countedTransport` on the process's single S3
    client. Each S3 API call carries the per-request client timeout inside the
    attempt's overall context deadline.
- **Immediate abort and crash cleanup through the object ledger.**
  - Catalog schemas bump to **SQLite 5** and **PostgreSQL 6** (`catalog-upgrade`
    required), adding a nullable `upload_id TEXT` column to `pending_objects`
    (bounded to 1..1024 printable UTF-8 bytes without ASCII control characters,
    with DB `CHECK` constraints forbidding `upload_id` on `retired` rows and
    enforcing `octet_length(upload_id) BETWEEN 1 AND 1024`).
    Adding a nullable column without a default rewrites no rows in PostgreSQL.
  - As before, an attempt records both pack keys as `pending` in
    `pending_objects` before any object I/O. For an object at or above the
    multipart threshold, `S3.PutRecorded` calls `CreateMultipartUpload` and then
    invokes `RecordMultipartUpload(key, uploadID)` **before uploading part 1**.
    `RecordMultipartUpload` requires `state = 'pending'` (and on PostgreSQL the
    current database incarnation) and `upload_id IS NULL`; if garbage collection
    already claimed the key, it fails with `ErrUnrecordedObject` and the
    uploader immediately aborts the upload without sending any part.
  - On any failure (recording error, part failure, missing part token,
    completion error, or context cancellation), the uploader immediately calls
    `AbortMultipartUpload` with a bounded non-canceled cleanup context
    (`min(timeout, 5s)`) through the shared S3 budget. Secondary abort errors
    are appended as error text without overriding `errors.Is` classification of
    the primary failure cause.
  - If the process crashes (for example SIGKILL or power loss) or immediate
    abort fails, the `upload_id` remains durably recorded in `pending_objects`.
    Garbage collection (`Collector.RunPass`) claims `(key, upload_id)` via
    `ClaimUnpublishedObjectsWithUploads`, calls `AbortMultipartUpload` (where
    `NoSuchUpload` succeeds idempotently without incrementing
    `vmtier_orphan_gc_aborted_uploads_total`) before `DeleteObject` (handling
    the case where `CompleteMultipartUpload` committed before the crash), and
    forgets the row only after both succeed. Failures defer the key so retries
    are idempotent.
  - `PublishWindow` and `CompactWindows` delete the consumed `pending_objects`
    row (and its `upload_id`) atomically at commit.
  - SQLite backup/restore and SQLite-to-PostgreSQL import preserve and validate
    `upload_id` (rejecting any `retired` row carrying an `upload_id`). On
    PostgreSQL, pending rows of another database incarnation remain `foreign`
    and are never claimed or aborted by a restored copy (ADR 0006).
  - A brief window exists between the S3 server creating an `UploadId` and
    `RecordMultipartUpload` committing; during that window zero parts have been
    uploaded (zero part bytes stored). Operators enabling multipart upload may
    complement vmtier's GC with an S3 bucket lifecycle rule scoped strictly to
    `AbortIncompleteMultipartUpload` (for example after 7 days); lifecycle rules
    must still never expire or delete completed objects.
- **Formal verification and compatibility proxy.**
  - `spec/VmtierPublication.tla` models `CreateMultipart`, `RecordMultipart`
    (including lost DB replies), `UploadParts`, `CompleteMultipart`,
    `AbortMultipart`, crash `Abandon`, and two-step `GcAbort` + `GcDelete`.
    `VmtierPublication_Multipart.cfg` and `VmtierPublication_MultipartCompact.cfg`
    verify `MultipartUploadsAccounted` alongside all publication, compaction,
    and GC invariants; `VmtierPublication_MultipartUnrecorded.cfg` shows that
    uploading parts without recording `upload_id` first violates
    `MultipartUploadsAccounted`.
  - `scripts/s3_compat_proxy.py` allows `CreateMultipartUpload`, `UploadPart`
    (requiring and validating `Content-MD5` and passing only the protocol part
    token), `CompleteMultipartUpload` (stripping both HTTP `ETag` and XML
    `<ETag>` on 2xx responses), and `AbortMultipartUpload`, while continuing to
    reject conditional headers (`If-*`, `x-amz-copy-source-if-*`, `x-amz-if-*`,
    `x-amz-mp-object-size`), `ListMultipartUploads`, and `ListParts` with HTTP
    501, and stripping `ETag` on GET/HEAD/PutObject.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Use `ListMultipartUploads` in GC instead of recording `upload_id` | Violates ADR 0002 / ADR 0006: requires LIST, mixes uploads of multiple catalogs sharing a prefix, and races with in-flight uploads |
| Rely solely on an S3 `AbortIncompleteMultipartUpload` lifecycle rule | Leaves cleanup outside vmtier's catalog authority and metrics; lifecycle rules are documented only as a complement for 0-part pre-record creates |
| Concurrent part uploads per pack | Consumes multiple slots of the shared S3 budget per worker and risks starving concurrent Cold queries on small replica budgets |
| Separate `pending_multipart_uploads` table | Duplicates key/state/incarnation/claim locking across two tables when each attempt key is unique and starts at most one multipart upload |
| Trust composite multipart ETags instead of read-back | Composite ETags are provider-specific and opaque; ADR 0002 requires independent length and SHA-256 read-back verification |

## Consequences

- Existing SQLite (schema 1–4) and PostgreSQL (schema 1–5) catalogs require an
  explicit `vmtier catalog-upgrade` to SQLite 5 / PostgreSQL 6; earlier releases
  refuse the upgraded schema.
- Deployments that enable `store.multipart_threshold_bytes` require
  `service.orphan_gc_interval` and S3 multipart permissions
  (`CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`,
  `AbortMultipartUpload`) on the configured prefix, in addition to `PutObject`,
  `GetObject`, and `DeleteObject`. Deployments that leave it unset keep
  single-PUT behavior and need no new S3 permissions.
- New Prometheus metrics expose multipart traffic (counted disjointly from
  single-object `vmtier_object_put_requests_total` and
  `vmtier_object_delete_requests_total`) and active GC aborts:
  `vmtier_object_multipart_create_requests_total`,
  `vmtier_object_multipart_part_requests_total`,
  `vmtier_object_multipart_complete_requests_total`,
  `vmtier_object_multipart_abort_requests_total`, and
  `vmtier_orphan_gc_aborted_uploads_total`.
- Local loopback measurements and proxy tests do not qualify Sakura Object
  Storage's multipart quotas, authentication, or error semantics; production
  qualification remains tracked in #15.
