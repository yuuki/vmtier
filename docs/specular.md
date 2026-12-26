# Specular and trace validation against the TLA+ model

This page describes how vmtier uses
[Specular](https://github.com/specular-org/Specular) with its existing TLA+
model, what runs without an AI, what a result means, and what the first runs
found. The decision is [ADR 0031](adr/0031-specular-and-tla-trace-validation.md).
The other verification methods are in [verification.md](verification.md).

Specular finds bugs in concurrent system code with coding agents. The agents
write or adopt a TLA+ model of the code, model-check it, validate recorded
runs of the code against it, and reproduce violations as tests of the code.
vmtier already has a model, [`spec/VmtierPublication.tla`](../spec/README.md),
so every run here is a "bring your own model" (BYOM) run.

## What was added

Two parts. The first needs no AI, no login and no payment. The second
starts agents and is started only on purpose.

| Part | What it does | Command | AI |
| --- | --- | --- | --- |
| Derived model | Reachability checks for batch forgetting and stale replacement records | `make specular-model` | no |
| Trace validation against TLA+ | Asks TLC whether the canonical model has a behavior for each recorded run of the Go code | `make test-specular`, `make test-specular-traces` | no |
| Negative controls | The same check on kept runs with a defect written into them, and on runs of deliberately broken code | `make test-specular` (controls), `make test-specular-mutants` | no |
| BYOM input | The directory that Specular takes: byte copies of the models with digests, recorded runs, replay instructions | `make specular-byom` | no |
| Audit | Compares the model files of a Specular run with the canonical ones and fails when a check became weaker | `make specular-results`, `scripts/specular.py audit` | no |
| Specular run | One BYOM run of the pinned Specular release | `make specular-run SPECULAR_AI=1` | **yes** |
| Baseline and difference | A persistent baseline, and a check of the changes since it | `make specular-baseline SPECULAR_AI=1`, `make specular-diff SPECULAR_AI=1` | **yes** |

Before this, the TLA+ model was only model-checked: no execution of the code
was compared with it. The code ran against `specs/lifecycle.qnt` only. The
TLA+ model is the only one that has the lease together with the collector,
Cold retention, multipart uploads and backfill.

### How the parts connect

```
spec/VmtierPublication.tla + *.cfg          canonical, never edited from here
        |--- VmtierPublicationImpl.tla      observes two canonical behaviors
        |--- VmtierPublicationTrace.tla     observations of a run constrain Next
        ^
        |  scripts/specular_trace.py: projection, TLC run, verdict
        |
recorded runs of the code                   internal/simtest, TestLifecycleSimulation*,
(internal/simtest/trace.go)                 internal/archive/testdata/lifecycle

scripts/specular.py byom  ->  .cache/specular/byom/  ->  specular run --byom ... --guidance spec/specular/guidance.md
```

Existing parts that are reused without change: the TLA+ model and its 25
configurations, the TLC runner `scripts/tlc.py` and the pinned
`tla2tools.jar`, the simulation harness `internal/simtest` with its fault
injection, the recorded-trace format, the 58 kept traces, the mutants of
`specs/mutants.json` and `scripts/mutate.py`, and `scripts/with_postgres.py`.
No production code is instrumented.

## Setup

```sh
make specular-doctor      # what is installed; uses no network and no AI
make bootstrap            # Go modules (once), for the targets that record runs
make test-specular        # needs Java 11 or later only
```

For a run with agents, in addition:

```sh
make specular-install                  # specular-cli 1.7.1 from PyPI, checked by SHA-256
make specular-install SPECULAR_TOOLS=1 # Specular's own tools: Maven, GitHub, Maven Central
claude                                 # log the agent in once (Claude Code is Specular's default agent)
SPECULAR_HOME=../vmtier-specular/home .cache/specular/venv/bin/specular setup
                                       # once, interactive: links Specular's skills and MCP servers into the agent's profile
```

Versions are pinned in the `Makefile`:

| Tool | Version | Pinned by |
| --- | --- | --- |
| Specular | `specular-cli` 1.7.1 (tag `v1.7.1`, commit `c13474a3c2bc0ac1b8bdc9aaccf770e51b04300d`) | `SPECULAR_VERSION`, `SPECULAR_SHA256` (the wheel on PyPI) |
| TLC of the checks without AI | `tla2tools` 1.7.4, the same as `make test-tla` | `TLA_VERSION`, `TLA_SHA256` |
| TLC inside a Specular run | Specular's own (`tlaplus` v1.8.0 and CommunityModules) | the Specular release |

Requirements of a Specular run, from its documentation: Python 3.10 or
later, JDK 21 or later, Maven, Git, the GitHub CLI and the agent's CLI. It
recommends 32 GB of memory. To upgrade Specular, change both variables in
one commit, run `make specular-install` and `make specular-run
SPECULAR_DRY_RUN=1`, and read its release notes for changes to BYOM.

Where files go:

| Directory | Content |
| --- | --- |
| `.cache/specular/` (`SPECULAR_HOME`) | The virtual environment of Specular, the BYOM directory, the work directories of TLC |
| `../vmtier-specular/` (`SPECULAR_STATE`) | Specular's runs (`home/runs/`) and the persistent baseline (`ci/`). Specular refuses to keep them inside the checkout |

## Running without AI

```sh
make specular-model         # TLC over the derived module: 9 configurations
make test-specular          # the derived module, 58 kept traces, 14 negative controls
make test-specular-traces   # record SPECULAR_SEEDS seeds of the simulation and check them (Go, PostgreSQL)
make test-specular-mutants  # the failing run of each of the 80 mutants (Go, PostgreSQL)
python3 scripts/specular.py check <trace.json|.ndjson>...   # any recorded run
```

`make test-specular` needs Java only and takes about three minutes on four
cores. It is suitable for the required CI path; this change does not edit
the workflows (AGENTS.md), so a maintainer adds the job, like the `tla` job
with `make test-specular` as its command.

### What a result means

The four kinds of evidence are different. This page uses these words only as
follows.

| Word | What was done | What it establishes | What it does not |
| --- | --- | --- | --- |
| **Model-checked** (`make test-tla`, `make specular-model`) | TLC explored every reachable state of a finite instance of a model | No state of that instance breaks the property | Anything about larger instances or about the code |
| **Trace-validated** (`make test-specular*`) | TLC found a behavior of the model that passes through the states that one run of the code showed | That run is a behavior of the model, as far as the projection observes it | Anything about runs that were not recorded, or about what the projection does not show |
| **Reproduced in the code** | A deterministic Go test fails on the defective code and passes on the corrected code | The defect exists in the code | That there are no other defects |
| **Proved** (`make test-lean`, `make test-veil`) | A proof checker accepted a proof | The theorem, for every value | Nothing here is proved: no command of this page produces a proof |

A trace-validated run is "tested", in the words of
[verification.md](verification.md#methods-and-what-a-result-means).

The verdicts of `scripts/specular.py check`:

- `accepted by the canonical model`: the canonical steps alone have a
  behavior for the run.
- `rejected at call n` means the restricted search found no canonical
  behavior reaching the observation after call n. Compare the two printed
  observations and check the [search restrictions](../spec/specular/README.md)
  and projection before assessing the code and model against the requirement.
- `violation of P`: a behavior that follows the run breaks the canonical
  property P.

## Running Specular (AI)

These commands start coding agents. Read this before the first run.

- **Cost and time.** Specular publishes no price. A run uses the agent's
  highest effort by default, runs six phases, and can take hours. The run
  summary and `ci-result.json` report tokens and an estimated cost after
  the run. Set `SPECULAR_MODEL` and `SPECULAR_EFFORT` to limit it.
- **Permissions.** Specular starts Claude Code with
  `--dangerously-skip-permissions`: the agents run commands without asking.
  Run it in a disposable machine or container, or with Specular's sandbox
  (`SPECULAR_SANDBOX=on`, see its documentation). `make specular-run` passes
  `--keep-original`, so the agents work on a private copy of the checkout
  and leave a patch; the working tree is not modified.
- **Login.** Specular uses the login of the installed agent CLI. It reads
  no API key itself.

```sh
make specular-run SPECULAR_DRY_RUN=1   # Specular's plan; starts no agent
make specular-run SPECULAR_AI=1        # one BYOM run
make specular-baseline SPECULAR_AI=1   # once: the persistent baseline (specular run --ci-init)
make specular-diff SPECULAR_AI=1       # the changes since the baseline (specular run --incremental)
make specular-results                  # reports of the last run, and the audit of its model
```

Without `SPECULAR_AI=1` each of the three targets stops with a message and
starts nothing. No other target starts an agent.

What a BYOM run does (Specular's `skills/byom`): it skips its code analysis
phase, adopts the supplied model, traces and harness, makes a focused pass
over the code for scenarios related to the model, adds what is missing,
validates and model-checks, confirms findings by reproducing them, and
classifies them. It reports what it reused, changed and added in
`byom-modification-report.md`. That report is written by an agent and is
not a complete list of differences, so `make specular-results` compares the
files itself.

The guidance [`spec/specular/guidance.md`](../spec/specular/guidance.md)
tells the agents what the supplied files are, which questions have priority,
and the rules for changing a model. BYOM limits the code analysis to the
scope of the model; the guidance asks for the behaviors outside it under
"Additional Exploration", and the section "Code analysis outside the model"
below records what a separate analysis of the code found.

### Working with a run

1. `make specular-results`. Exit status 2: a finding was reproduced in the
   code (`REPRODUCED`, `ENV_LIMITED` or `PENDING REPAIR` in
   `confirmed-bugs.md`). Exit status 1: a model file of the run is weaker
   than the canonical one.
2. For every finding, write down its class: an implementation bug, an error
   of the specification, an abstraction that is too coarse, a wrong
   assumption about the environment, or an unconfirmed candidate. A
   deliberate violation of a model (a configuration that expects a
   violation, a mutant) is a negative control and never a finding.
3. An implementation bug gets a deterministic Go test in the repository and
   a regression as [verification.md](verification.md#failure-reports) says.
4. A change of a model is adopted only by hand: copy the changed module
   into `spec/specular/` as a derived module, give the difference an
   identifier and a reason in `spec/specular/README.md`, add a witness and
   negative controls, and run `make specular-model test-specular`. A change
   of the canonical model follows AGENTS.md: its own commit, with the
   reason, after `make test-tla`.
5. `scripts/specular.py audit <dir>` on any directory with model files
   reports what changed and fails when a check is weaker: an invariant or a
   property left out of a configuration, a step left out of `Next`, a
   changed bound or expected outcome, a removed definition, or an added
   `ASSUME`. It cannot judge a changed definition: read
   `model-audit.diff`.

## Changes since the first runs

PR #130 added batch collection (D-1), separate selection and recording
(D-2), overlapping collectors and lost multipart completion replies to
the canonical model. Both derived modules extend that model directly.
Trace validation no longer retries a rejected trace with extra actions.
The two witnesses check the canonical behaviors that replaced those actions.
The measurements below describe the original experiment.

## Results of the first runs

Run on 2026-12-20 at commit `28f9ad4` plus this change, on four cores with
15 GB of memory. No Specular run with agents was made (see "Not done").

### Model checking

| Check | Result |
| --- | --- |
| `make specular-model`: 4 configurations of `VmtierPublicationImpl` that must pass (the constants of `Collect`, `RetainCollect`, `Multipart`, `CompactReplay`) | pass; 650,511 to 2,070,521 distinct states each; 12 to 33 s each |
| 2 witnesses (`_Reached`, `_StaleReached`) | violated as expected: both added steps are reached |
| 3 negative controls (`_NoPendingCheck`, `_RetireUnrecorded`, `_CompactUnrecorded`) | violated as expected, with the property of the canonical configuration |

### Trace validation

| Runs | Result |
| --- | --- |
| 52 kept traces of `internal/archive/testdata/lifecycle` (model traces of `specs/lifecycle.qnt` that `TestLifecycleTraces` replays against the code) | all accepted by the canonical model; about 100 s in total |
| 36 recorded runs of the code, seeds 1 to 15 of the simulation (`TestLifecycleSimulation` with and without compaction and backfill, 2 runs with multipart uploads, 4 on PostgreSQL with the lease; 65 to 261 calls each, 4,696 calls in all) | 35 accepted by the canonical model, 1 by the derived model only (seed 2 with compaction and backfill: D-1 and D-2); 1 to 43 s each, about 200 s in all |

The recorded runs were made after the correction of F-1. Seeds 1 to 3 were
also recorded before it, with the same verdicts.

### Negative controls and mutants

`make test-specular` writes seven defects into the observations of kept runs,
two runs each. All 14 are rejected: a published window with a damaged
object, a claimed key of a published window, coverage past the published
windows, a generation that skips, a forgotten key that was never deleted, a
lease token used twice, and a live lease taken by another archiver.

`make test-specular-mutants` runs each of the 80 deliberate defects of the Go
code (`specs/mutants.json`) under the simulation suite that detects it, and
checks the run that the suite kept as its failure.
[`spec/specular/mutants.json`](../spec/specular/mutants.json) has the verdict
of every mutant.

| Verdict | Mutants | Meaning |
| --- | --- | --- |
| `rejected` | 26 | The trace search cannot reproduce the failing run: detected |
| `unprojected` | 2 | The run has no projection onto the model (`record-after-put`, `swallow-record-error`: an object or an attempt whose key the ledger never had): detected |
| `no run kept` | 28 | The mutants of the groups of series, of the shards of a source, of the names of packs, of the workers of a pass and of the reads of queries: the simulation has one series for each window, no shards, one worker and no concurrent queries, and passes; tests of their own detect them |
| `accepted` | 24 | The failing run is a behavior of the TLA+ model: this check cannot see the defect |

For `collector-ignores-abort-error`, the failed abort leaves the upload
in progress. The pending forget call already lists the key as deleted.
Canonical `GcStep` requires an abort before `GcDelete` for that key, so
the run is rejected at deletion, before forgetting the ledger entry
could violate `MultipartUploadsAccounted`.

28 of 80 are detected by the TLA+ model alone, from the recorded run and
without the property checks of the Go tests. They include all mutants of
the read back, of the ledger and publication records, of the replacement
transaction's records and bounds, of the upload ID, and 8 of the 10 mutants
of the lease.

A mutant whose failing run is accepted is not a missed bug of the code: the
suite that kept the run detects it. It shows what this check cannot see.
The accepted classes are:

| Class | Mutants | Why the model accepts the run |
| --- | --- | --- |
| No progress | `publish-always-fails`, `claim-skips-claimed`, `claim-skips-pending`, `compact-merges-nothing`, `compact-never-wraps`, `retire-does-nothing` | The model has no liveness property: a run in which nothing happens is a behavior |
| Sample contents | `compact-changes-values`, `compact-first-window-only`, `backfill-changes-stored-values`, `backfill-exports-first-base-window` | The model gives every pack of a span the same content |
| The order of calls only | `swallow-put-error`, `multipart-no-abort-after-error`, `multipart-swallows-completion-error`, `multipart-repeats-first-part`, `compact-swallows-commit-error`, `compact-misaligned-buckets`, `compact-forgets-position`, `reuse-attempt-keys`, `lease-retry-extends`, `lease-renew-keeps-expiry` | The states of the run are states of the model; only the comparison of the calls with `specs/lifecycle.qnt` (R-LIFE-1) fails. The model has no expiry time to observe, only whether the lease is live |
| The payload object alone | `forget-undeleted`, `swallow-delete-error` | The index object stands for the pair; a payload left behind is not projected |
| Which state a process read | `no-generation-check`, `compact-ignores-digests` | The run does not show which catalog state an attempt read, so the search lets the model read a newer one |

### Findings

Every finding has one class. None is a violation of a safety property of the
code.

| # | Finding | Class | Found by | State |
| --- | --- | --- | --- | --- |
| F-1 | After a publication that failed (for example a commit whose reply was lost), `archivePass.runStream` kept the generation that the pass read at its start and used it for the next stream. That stream was exported, uploaded and read back in full, and then refused with a generation conflict; it left two pending keys per pack and got a retry delay. AGENTS.md: "after an ambiguous commit, reload coverage first" | **Implementation bug** (cost and progress; no safety property broken) | Code analysis; the TLA+ model has the same behavior and no property about it | Reproduced by `TestLostPublicationReplyDoesNotFailHealthyStream` (`internal/archive/lost_reply_test.go`), which failed before the correction. Fixed in #126. The pass reloads generation and coverage before the next attempt |
| F-2 | The TLA+ model has no property for the rule of F-1: `Publish` with a lost reply leaves `localGen`, and `StartAttempt` does not require a reload. Model and code agreed, so no check could fail | **Abstraction too coarse** (a rule without a formal statement) | The same analysis | The Go tests cover reloading. The TLA+ model permits stale clients (#120). `specs/workers.qnt` states the rule since then (S-WORK-1) |
| F-3 | The original collector model held one key; the code forgets a batch. A late PUT between deleting a key and forgetting the batch could fall outside that model (D-1) | **Abstraction too coarse** | Trace validation, seed 2 with compaction and backfill, call 71 | Covered by canonical batch collection since #130 |
| F-4 | The original model selected sources and recorded the key in one step. The code records later, after a retirement may have removed the sources (D-2) | **Abstraction too coarse** | Trace validation, the same run, call 114 | Covered by canonical selection and recording since #130 |
| F-5 | Cold retention and the collector take no lease. A stale leader with a shorter `cold_retention` can retire windows that the current leader's configuration keeps. `Retire` in the model has no lease either | **Environment assumption** (replicas have the same configuration; ADR 0007 states it as an operating rule) | Code analysis | Not changed |
| F-6 | `consumePending` (`internal/catalog/postgres.go`) accepts a pending record of another database incarnation, while the claim does not. If a claim's commit is lost in a failover after the object was deleted, a late attempt can publish the key | **Environment assumption** (A-CAT-1: a committed transaction is durable; failover is outside the model) | Code analysis | Not changed; not reproduced |
| F-7 | The collector treats "not found" from the store as done. After a change of bucket, prefix or endpoint it forgets records of objects that still exist in the old place | **Environment assumption** (one store per catalog) | Code analysis | Not changed |
| F-8 | Two collectors (a stale leader and its successor) can hold the same `deleting` key; the original model had one collector | **Abstraction too coarse**; harmless (deletes are idempotent, keys are fresh). Tested with 300 rounds on PostgreSQL | Code analysis | Covered by the two-collector configuration in #130 |
| F-9 | A completed multipart upload whose reply is lost is reported as a failure: the client's abort finds no upload, the attempt is abandoned, and the collector later deletes a complete object | **Abstraction too coarse** (`CompleteMultipart` originally had no lost reply); equals `CompleteMultipart` then `Abandon`. Costs one more export | Code analysis, with a test on the S3 endpoint of `internal/simtest` | Covered by #130 |
| F-10 | A replay of an empty span is acknowledged without a check of `ExpectedDigests`, because the digest of a span without packs has no attempt key. `CompactWindows` also accepts a same-bounds replacement of one window with fewer packs, which no caller sends | **Abstraction too coarse** (the model has no window without a key) | Code analysis, with two tests on SQLite | Not changed |
| F-11 | On PostgreSQL the settling of retired keys runs in a second transaction after the replacement committed. Its error is returned, so a committed replacement is reported as failed | **Abstraction too coarse**; safe (the next claim settles) | Code analysis | Not changed; no fault was injected |
| F-12 | `RecordPendingObjects` on PostgreSQL could leave a key both published and pending if the same key were recorded twice across a publication | **Unconfirmed candidate**: no caller records a key twice | Code analysis | Not reproduced |

F-1 was reproduced in the code and corrected. F-3 and F-4 were found and
located by TLC from recorded runs. F-5 to F-12 come from reading the code;
where the table names a test, that test passed on the current code and
shows the behavior, and it is not in the repository. None of F-5 to F-12
was reproduced as a failure.

F-1 is the only change of production code. It keeps the model: a read of
the catalog state by an idle archiver is the model's `LoadStatus`.

### Code analysis outside the model

BYOM skips Specular's code analysis phase. To cover it, the code of the six
areas of the guidance was analyzed apart from the model, with the question
of what the code does that the model has no step for. Findings F-1, F-2 and
F-5 to F-12 come from that analysis. Further behaviors of the code without a
counterpart in the TLA+ model, all without a known defect:

- Two keys per pack and several packs per window; several streams and
  tenants in one retirement transaction.
- Batches, `MaxBatches`, the deferral order and `failedBefore` of the
  collector; `MinAge`, `MinRetiredObjectAge` and the unsettled record time
  of retired keys.
- The per-stream retry delay, the compactor's skip list, the "must reduce
  packs" rule, the sample-limit subdivision and `MaxSpans`.
- The database incarnation of a ledger record.
- Partial progress of a multipart upload; SDK retries; the request budget.
- A commit that lands after the client gave up, while the same process runs
  a new attempt under the same token.

### Not done, and limits

- **No Specular run with agents.** The pinned release and its own tools
  were installed (`make specular-install SPECULAR_TOOLS=1` ended with
  "Specular tools are ready"), and `make specular-run`, `specular-baseline`
  and `specular-diff` were run with `SPECULAR_DRY_RUN=1`: Specular accepted
  the BYOM directory, the guidance and the target, and planned the phases
  with the analysis skipped. The agent integration (`specular setup`, which
  links Specular's skills and MCP servers into the agent's profile) was not
  made, and no agent was started. A real run needs an agent login, runs
  agents without permission prompts and is billed, so it is left to a
  person who starts it on purpose.
- **The lease with the collector, retention, multipart uploads or backfill.**
  The simulation with the lease has none of them (the PostgreSQL ledger
  uses the database clock, which the tests do not control), so no recorded
  run has that combination. It is model-checked only.
- **PostgreSQL forms of the ledger calls**, `RetireWindows` and
  `BackfillWindow`: recorded runs use the SQLite forms, except for the
  lease, publication and compaction.
- **The service loop** `runArchiveLeadership`, PostgreSQL failover, clock
  skew, several streams, several packs per window, empty windows.
- **What the projection does not show** is listed in
  [`spec/specular/README.md`](../spec/specular/README.md#what-it-does-not-check).
- **Bounds.** Every result of TLC is for a finite instance. The derived
  module was checked with at most four attempts and two archivers.
- **Trusted.** `scripts/specular_trace.py`, the abstraction function of the
  Go tests, TLC.

## Cost

| Command | Time on four cores | Needs | Money |
| --- | --- | --- | --- |
| `make specular-model` | about 90 s | Java | none |
| `make test-specular` | about 3 min | Java | none |
| `make test-specular-traces` (3 seeds) | about 1 min to record, 90 s to check | Go, PostgreSQL, Java | none |
| `make test-specular-mutants` | about 25 min | Go, PostgreSQL, Java | none |
| `make specular-run SPECULAR_AI=1` | not measured; hours by Specular's documentation | all of the above, Maven, an agent login | billed by the agent's provider; not measured |

The memory of a TLC run of this page stays below the 4 GB heap that
`scripts/specular.py check --heap` sets by default.
