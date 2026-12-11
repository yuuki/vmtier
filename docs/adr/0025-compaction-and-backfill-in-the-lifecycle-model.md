# ADR 0025: Compaction and backfill in the life-cycle model

## Status

Accepted. It extends [ADR 0024](0024-lifecycle-verification-path.md) and is
the first of the three stages of issue #96. Nothing is removed from
`spec/VmtierPublication.tla`: the removal of its compaction and backfill
parts is a separate decision, to be taken when this stage is reviewed.

## Context

Compaction ([ADR 0015](0015-window-compaction.md)) and backfill
([ADR 0023](0023-manual-backfill.md)) replace published windows. They were
modeled in TLA+ only, and no execution of the code was compared with that
model. The life-cycle model of ADR 0024 drives the code, but it had neither
process. ADR 0013 chose not to port the TLA+ model to Quint, because a port
without a harness checks nothing new. The harness now exists for the SQLite
catalog, and both processes run on it.

## Decision

- **Steps follow the calls.** `specs/lifecycle.qnt` gains one step for every
  call of `Compactor.RunPass` and `Backfiller.Run` on the catalog and the
  store: the read of the catalog, the selection, the read of each source
  object, the record, the two uploads, the two reads back, and the
  replacement transaction, each with the outcomes of the existing steps and
  a crash. An administrator's late write to the source is a step without a
  call.
- **Separate instances.** `lifecycle_compact`, `lifecycle_compact_two_faults`,
  `lifecycle_backfill` and `lifecycle_replace` have the new processes; the
  switches `COMPACT` and `BACKFILL` are off in `lifecycle_impl`, whose
  reachable states do not change (8,832,868 before and after).
- **`WindowsAppendOnly` as an invariant.** The TLA+ model states it as a
  property of every step. `scripts/quint.py` checks invariants, so every
  action of the Quint model writes its next state through one function that
  evaluates the step predicate and remembers a failure in a history variable.
  The invariant on that variable holds exactly when every step from a
  reachable state satisfies the predicate. While the predicate holds the
  variable is constant, so it adds no state.
- **A property for the samples.** `ReplacementsKeepSamples` (S-COV-4) is new:
  no replacement loses a stored sample. The TLA+ model gives a replaced
  window and its replacement the same content and cannot state it. The Quint
  model has one late sample for each base window, which is enough to tell a
  compaction that commits a plan built from a superseded source window. The
  Go tests compare every sample of the packs before and after each step.
- **`GenerationCounts` as an equality.** The generation is the number of
  published base windows plus the number of committed replacements. The TLA+
  model has a lower bound when compaction runs.
- **Replay.** A pass of the code never repeats a call. After a lost reply it
  ends, and the next pass reads the catalog. The model therefore has no
  second call with the same digest, and the branch of `replaceWindows` that
  accepts one never runs on this path. What the model checks about a lost
  reply is that the replacement counts once and that the next pass finds
  nothing to do.
- **Biased sampling for traces.** `sampleStep` chooses a call that succeeds
  three times as often as `step` does. The kept traces and the fresh traces of
  the three new instances are sampled with it, because 200,000 uniform samples
  did not reach a compaction. Every execution of `sampleStep` is an execution
  of `step`; TLC checks `step`.
- **The code side.** The compactor and the backfiller run in the simulation
  for the even seeds. Production code is unchanged.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| One larger `lifecycle_impl` with both processes | It has 8.8 million states already; the four new instances have between 0.6 and 2.2 million each |
| A sibling model file for replacements | The upload steps, the ledger and the collector would be stated twice; the switches keep one statement |
| Check `WindowsAppendOnly` as a temporal property | `scripts/quint.py` and the route from Quint to TLC check invariants; the history variable gives the same statement without a second route |
| Kept traces from TLC's counterexamples | Quint 0.35 writes no trace file for a counterexample of TLC; the simulator does |
| Model the content of every window | The merge of samples is the subject of the archive tests; the model needs only enough content to see a replacement that drops some |
| Remove the TLA+ compaction and backfill steps now | The lease is still only in TLA+, and compaction under the lease (`MonotoneFencing`) has no Quint counterpart; the user decides the removal after review |

## Consequences

A change to `CompactWindows`, `BackfillWindow`, the compactor or the
backfiller that breaks a life-cycle property fails a named check, as a change
to the archiver does. Seven mutants of that code are in `specs/mutants.json`.
The first run of them found that the regenerated kept traces no longer
detected an older mutant; the situation is now a witness of the model.

Compaction and backfill are now stated in two models. Until the TLA+ parts are
removed, a change to the replacement transaction must update both.

The path runs a compaction pass of one span and a backfill of one stored
window. The loop over several spans, the subdivision at the sample limit, a
backfill of a range of several windows, a conflict with a stored sample and a
dry run are outside it; `docs/verification.md` lists the limits. The Veil
model of `spec/veil` does not have the new steps.

The model checking of `lifecycle.qnt` and the validation of recorded runs take
longer; the measured times are in `docs/verification.md`.
