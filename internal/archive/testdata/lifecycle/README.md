# Kept traces of the life-cycle model (spec/lean/Lifecycle)

`TestLifecycleTraces` replays every `.json` file here against the code
(`docs/verification.md`).

- `witness-<module>-<definition>.json`: the trace that reaches the situation
  which a `reachable` check of `specs/checks.json` names. `make
  lifecycle-witnesses` writes the missing ones from the model. `make
  test-lifecycle` fails when a kept trace is no longer a run of the model that
  reaches its situation, and `scripts/test_kept_traces.py` when one is missing.
  The traces are samples with weights that prefer calls that
  succeed and a few chosen faults, so that a trace reaches a compaction or a
  backfill in sixty steps. A trace whose parameters hold `"MULTIPART": 1` is
  one of an instance with multipart uploads: the test replays it on the S3
  endpoint of `internal/simtest`, with a real S3 client for every process.
  A trace with `"LEASE": 1` is one of an instance with the archiver lease:
  the test replays it on a PostgreSQL catalog and skips it without
  `VMTIER_TEST_POSTGRES_DSN` (`make test-mbt` starts a server).
- Any other file is a kept failure of a model-based test: the trace of the
  model that the code did not follow, copied here under a name that says what
  it shows. Do not delete one to make a test pass. A failed simulation is
  kept as its seed (`lifecycleRegressionSeeds`, or
  `lifecycleMultipartRegressionSeeds` for a run on the S3 endpoint,
  `lifecycleLeaseRegressionSeeds` for one with the lease), not as a
  file here: its
  saved trace holds the steps of the defective code.
