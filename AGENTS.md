# AGENTS.md

## Rules
- Durability contract: export, verify (oracle and counts), PUT, read back and compare bytes, then one catalog transaction, the only visibility point.
- Never run object I/O inside a database transaction; a failed attempt leaves at most unreferenced orphans and never advances coverage.
- Record every object key in the catalog's ledger before its PUT; publication consumes the records, and garbage collection deletes only keys it claimed from the ledger, never listed or published ones.
- Retries use fresh attempt keys; after an ambiguous commit, reload coverage first; replaying a window with another publication digest is an error.
- Published windows are immutable once committed except for atomic compaction replacement, add-only manual backfill (which keeps the bounds and every stored sample) or Cold retention (oldest first), with superseded and retired objects deleted only through the deferred ledger; restore and migration use a new catalog ID; the catalog cannot be rebuilt from an object listing.
- A catalog's contract may only grow by added tenants and sources; processes accept a stored contract that covers their configuration.
- SQLite has one owner process (directory flock); PostgreSQL checks the lease and fencing token inside each publication and compaction transaction.
- Missing, corrupt or timed-out Cold data is an error, never an empty result; check catalog availability on every query, even with a warm cache.
- Caches hold only immutable, checksum-verified bytes; all S3 attempts (SDK retries too) share one per-process budget, a permit held until the body closes.
- Query work is reserved before backend work and released with the iterator.
- Never patch stock VictoriaMetrics: vmtier serves through an unmodified stock vmselect.
- Record material format, protocol or operational decisions in an ADR (`docs/adr/`).
- Every property that a model or the verification tests check is listed once, in `specs/properties.json`; `docs/verification.md` says how each is checked and what is not.

## Verification rules
- Before changing code, find the properties it must keep in `docs/properties.md` (source: `specs/properties.json`) and read their models.
- For new behavior, state the requirement and the model change first, check the model, then write the code.
- The model and the code are checked separately: never edit a model only to match the code. When they differ, decide from the requirement, the ADRs and the invariants which one is wrong, and record the decision.
- When a check fails, find the cause from its counterexample, seed or trace before changing anything.
- Never make a check pass by weakening it: no weaker invariant or assertion, no `sorry`, new axiom or unproved assumption, no skipped test, no smaller bound, fewer seeds or removed mutant, no changed expectation in `specs/checks.json`, `specs/mutants.json` or a `.cfg`.
- A change to a verification condition (model, invariant, expectation, bound, seed set, mutant, registry entry) goes in its own commit with the reason; never mix it into a code change.
- Keep every defect found as a reproducible regression: a simulation seed in `lifecycleRegressionSeeds` (`lifecycleMultipartRegressionSeeds` for a run with multipart uploads, `lifecycleLeaseRegressionSeeds` for one with the lease), a model trace in `internal/archive/testdata/lifecycle/`, a witness in the model, or a test (`docs/verification.md`, "Failure reports").
- Claim "verified" only for what a tool checked, and say which tool, model, bound and assumptions; sampled tests and simulations are "tested".
- The checks are the acceptance condition, and they run outside the agent: do not edit workflows, required checks or branch protection to get a change accepted.

## Compatibility contracts
- VM pin `v1.156.0-cluster`: `go.mod`, `pack.VMVersion`/`pack.VMRevision`, `scripts/vm-source.sh` change together; upgrade as `docs/compatibility.md` says.
- Never relabel old packs or regenerate an old fixture to make a new decoder pass; pack and index format v1: `internal/pack`.
- Catalog schemas (SQLite 5, PostgreSQL 6): `internal/catalog`; object keys: `internal/archive/pipeline.go`, `validObjectKey`, `validKey`.
- CLI commands, flags and `vmtier_*` metrics (`cmd/vmtier`); configuration keys (`internal/config`); refusal reasons (`internal/querylimit`).
- Supported and rejected RPCs (`internal/gateway`); `/health`, `/serving`, `/ready`, `/metrics`; `release/` assets.

## Before opening a pull request
- `make bootstrap` (once per checkout or `go.mod` change), `make check`; also catalog, PostgreSQL or migration → `make test-integration`.
- Archive contents, publication, query results, RPC or S3 → `make build stock`, then the stock-VM differential, recovery or migration suites (`scripts/e2e*.py`).
- Decoders, key handling or matchers → `make test-fuzz`; commands, defaults or metrics → `docs/`, `examples/`, the smoke test in `scripts/release.py`.
- Leases, the upload, the publication, compaction or backfill transaction, garbage collection or retention → update `spec/VmtierPublication.tla` and `make test-tla` (Java 11+); the timing contract (`validateTime`, `RequiredEnd`, `RetentionBoundary`, the gateway's coverage check) and the groups of series (`internal/seriesgroup`) → `spec/lean` and `make test-lean`; windows built from groups of series (`internal/archive/groups.go`), the read path against retention and garbage collection, shared reads and the cache, query admission and iterators, or the S3 budget → `specs/*.qnt`, `specs/checks.json` and `make test-quint` (Node.js 20+, Java 17+).
- The object life cycle (ledger records, upload and read back, multipart uploads and their upload IDs, the archiver lease and its fencing token, publication, retirement, the collector, the compactor, the backfiller and their replacement transaction) → update `specs/lifecycle.qnt` first, then `make test-quint QUINT_SPEC=lifecycle.qnt` (Java 17+), `make lifecycle-witnesses`, `make verify` (the registry, model-based tests, trace validation, mutants; Node.js 20+) and `make test-dst`; a new safety mechanism needs a model variant in `specs/checks.json` and a mutant in `specs/mutants.json` that the checks detect; the inductive invariant in `spec/veil` → `make test-veil`.
- `spec/VmtierPublication.tla`, the code that it mirrors, the recorded trace format or `spec/specular` → `make test-specular` (Java 11+), and `make test-specular-traces test-specular-mutants`; a step of the code that the model lacks goes into a derived module with its reason (`spec/specular/README.md`), never into a weaker check; `make specular-run`, `specular-baseline` and `specular-diff` start coding agents and run only with `SPECULAR_AI=1` (`docs/specular.md`).
- Properties, tests or code symbols renamed → `make test-properties`; `make properties` renders `docs/properties.md`.
- Release tooling or new linked modules → `make test-scripts`, the CI `release-check` job, `release/licenses.json`, `THIRD_PARTY_NOTICES.md`.

## Git conventions
- Branches: `<type>/<issue>-<summary>` (`<type>/<summary>` without an issue); tools' `agent/*`, `claude/*`, `copilot/*`, `dependabot/*` keep their names.
- Commits and PR titles: Conventional Commits 1.0.0, types `feat` `fix` `perf` `refactor` `test` `docs` `build` `ci` `chore` `revert`; scopes: `archive`, `catalog`, `pack`, `cold`, `gateway`, `objectstore`, `config`, `release`.
