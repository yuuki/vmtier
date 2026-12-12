# Veil: the object life cycle for any number of keys

[`VmtierLifecycle.lean`](VmtierLifecycle.lean) is a model of the life of an
archive object in [Veil](https://github.com/verse-lab/veil), a verifier for
transition systems in Lean 4. It is an abstraction of
[`specs/lifecycle.qnt`](../../specs/lifecycle.qnt).

The Quint model is checked for a few keys, attempts and windows. This model
has no bound: the proof holds for every number of keys, attempts and windows.
The proof is an inductive invariant:

1. the invariant holds in the initial state;
2. every step keeps the invariant;
3. the invariant contains the safety properties.

`./check.sh` (or `make test-veil` from the repository root) runs the proof and
the two broken variants. It needs `elan` on `PATH` or in `$HOME/.elan/bin`.

## What is proved

The model has two sorts without a bound, `key` and `attempt`. Lean proves each
theorem for every type `key` and every type `attempt` that has at least one
element, finite or infinite.

The invariant is the conjunction of 24 clauses. Six are the safety
properties:

| Clause | `specs/lifecycle.qnt` | Statement |
|---|---|---|
| `published_objects_durable` | `PublishedObjectsDurable` | `published K → good K` |
| `published_keys_unrecorded` | `PublishedKeysUnrecorded` | `published K → ¬ pending K ∧ ¬ retired K ∧ ¬ deleting K` |
| `collector_spares_published` | `CollectorSparesPublished` | `gc_todo K → ¬ published K` |
| `stored_objects_accounted` | `StoredObjectsAccounted` | `good K ∨ bad K → published K ∨ pending K ∨ retired K ∨ deleting K ∨ stray K` |
| `window_keys_published` | the definition of `publishedKeys` | `window A ∧ owns A K → published K` |
| `published_key_has_window` | the definition of `publishedKeys` | `published K → ∃ a, window a ∧ owns a K` |

The other 18 clauses are auxiliary. They are in `VmtierLifecycle.lean`, each
with a comment. When one of 16 of them is removed, Veil can no longer prove
the invariant. `object_one_state` and `retired_is_sent` can be removed alone;
`published_is_sent` is necessary only for `retired_is_sent`. The three are
kept because they say what the encoding means.

Veil splits the proof into 300 verification conditions: 25 conditions (the 24
clauses and `doesNotThrow`: the step has no failing assertion) for the
initial state and for each of the 11 steps. Step 3 above needs no condition:
the safety properties are clauses of the invariant.

`CoverageContiguous` and `GenerationCounts` of the Quint model are **not**
proved here. This model has no generation, no coverage and no window index.

## What the result is, exactly

Veil 2 has two modes. By default (`veil.smt.trust true`) it sends each
condition to the SMT solver cvc5, accepts the answer "unsat" and closes the
Lean proof with `sorry`. That is an SMT result.

`VmtierLifecycle.lean` sets `veil.smt.trust false`. In this mode Veil asks
cvc5 for a proof and rebuilds it as a Lean proof (the `lean-smt` package).
`#gen_theorems` then adds one Lean theorem for each condition, named
`VmtierLifecycle.initializer_<clause>` or `VmtierLifecycle.<step>_<clause>`,
and the Lean kernel checks it. The file ends with an audit. The audit fails
the build unless all 300 theorems exist and depend on no axiom other than
`propext`, `Classical.choice` and `Quot.sound`, the three standard axioms of
Lean. A proof that trusts the solver depends on `sorryAx`.
[`VmtierLifecycle/AuditControl.lean`](VmtierLifecycle/AuditControl.lean) is the
control: it uses the default mode and requires that the audit sees `sorryAx`.

So, for the model in this directory:

- **Checked by the Lean kernel:** the 300 theorems. Each says that the
  initial state or one step, as Veil defines them from the text of the model
  (`initializer.ext`, `<step>.ext`), establishes or keeps one clause when all
  clauses hold before (`meetsSpecificationIfSuccessfulAssuming`). cvc5 is not
  trusted for them: a wrong answer of cvc5 cannot make such a theorem.
- **Not a Lean theorem:** the last step of the argument, "the initial state
  satisfies the invariant and every step keeps it, hence every reachable
  state satisfies it". This version of Veil gives the 300 theorems and no
  single theorem about reachable states. The step is ordinary induction on
  the length of a run.
- **SMT results only:** the `sat trace` and `unsat trace` commands, and the
  rejection of the broken variants (the solver finds a counterexample to
  induction and a trace). The audit does not cover them.
- **Not checked by any tool:** that this model is a correct abstraction of
  `specs/lifecycle.qnt` and of the Go code. The comments in
  `VmtierLifecycle.lean` map every relation and step to the Quint model; the
  section below lists the differences. This is a manual argument.

### Trusted

- The Lean 4 kernel and the Lean toolchain.
- Veil's translation of the model text into Lean definitions (the semantics
  of `action`, `require`, `:= *`, `after_init`), and the reading of the
  theorem statements given above.
- The compiled Veil library. `lake` downloads it from the release `v4.35.0`
  of Veil (`veil-x86_64-unknown-linux-gnu.tar.gz`) instead of compiling it.
  Lean does not check again the proofs inside imported libraries.
- The audit code at the end of `VmtierLifecycle.lean` (`collectAxioms`).
- For the variants and the traces only: cvc5.

## The abstraction and its differences from `specs/lifecycle.qnt`

The state is a set of relations over keys and attempts. The tables at the top
of `VmtierLifecycle.lean` map each relation and each step to the Quint model
and to the Go code.

The model allows more than the Quint model. Every step of the Quint model
(with the switches of `lifecycle_impl`) is no step, one step or two steps
here:

- a step that changes only a budget or a counter (a failed `archLoad`, a
  failed or refused `gcClaim`) is no step;
- `archLoad` is `arch_take_key` twice, once for each key;
- a collector step that also ends the pass is that step and then `gc_reset`;
- every other step is one step, as the table in `VmtierLifecycle.lean` says.

The states between two such steps are more states that the proof covers.

Allowed here and not in the Quint model:

- Any number of keys, attempts, windows, faults, crashes and claims. There
  are no `MAX_*` bounds and no fault budget.
- Any number of archivers at once: every attempt is its own archiver.
- An attempt owns any set of keys, not an index key and a payload key. The
  set can be empty or infinite. An attempt takes its keys one at a time
  (`arch_take_key`) before it records them.
- An attempt sends its PUTs in any order and reads a key back as soon as the
  PUT of that key returned success. It calls the publication when every one
  of its keys passed the read back.
- The publication does not check the generation, the coverage end or the
  window index. It requires only that every key of the attempt is pending.
- Retention retires any published window, not only the oldest.
- A claim takes any set of pending, retired and deleting keys. The record
  time, the order of the keys, the threshold and `BATCH` do not limit it.
- The collector has no program counter. It claims, deletes, forgets and
  drops its memory at any time, and it deletes its claimed keys in any order.
  A new claim adds to the memory.

Left out:

- The generation, the coverage, the retained start and the window index, and
  with them `CoverageContiguous` and `GenerationCounts`.
- The record times (`at`, `seq`) and `gcDefer`, which only changes them.
- The switches of the Quint model. This model is the implementation
  (`lifecycle_impl`): every switch is true. The two variants below remove one
  mechanism each.
- Everything that the Quint model leaves out: empty windows as a special
  case, several packs per window, and readers.
- The archiver lease, which the Quint model has since
  [ADR 0027](../../docs/adr/0027-archiver-lease-in-the-lifecycle-model.md).
- Compaction and backfill, which the Quint model has since
  [ADR 0025](../../docs/adr/0025-compaction-and-backfill-in-the-lifecycle-model.md),
  and multipart uploads, which it has since
  [ADR 0026](../../docs/adr/0026-multipart-uploads-in-the-lifecycle-model.md):
  this model has none of them, and its invariant has no clause for
  `WindowsAppendOnly`, `ReplacementsKeepSamples` or
  `MultipartUploadsAccounted`.

One restriction is kept because safety needs it: an attempt sends the PUT of
a key once (`sent`). The Quint model has the same restriction in its program
counter.

The outcome "partial" of the Quint model is `torn_fail` here, because
`partial` is a keyword of Lean.

## The broken variants

Veil has no command that expects a failure. Each variant is a separate file
with the complete output of `#check_invariants` as expected text under
`#guard_msgs`. Lean compares the output with that text. A solver error, a
timeout or an unknown answer gives a different text, and the build fails.
`check.sh` also reads the expected failures from the files and the build log.

`gen-variants.sh` writes the model part of each variant from
`VmtierLifecycle.lean` with one line changed. `check.sh` fails if a variant
is not up to date.

| File | Change | Veil reports | Trace to the violation |
|---|---|---|---|
| [`VmtierLifecycle/NoPendingCheck.lean`](VmtierLifecycle/NoPendingCheck.lean) | `arch_publish` does not require its keys to be pending | `arch_publish` does not keep `published_objects_durable`, `published_keys_unrecorded`, `collector_spares_published`, `forgotten_unrecorded` | take key, record, PUT, read back, claim, delete, publish: a published key has no good object |
| [`VmtierLifecycle/NoReadBack.lean`](VmtierLifecycle/NoReadBack.lean) | `arch_get` passes without comparing the object | `arch_get` does not keep `verified_pending_good` | take key, record, PUT, read back, publish: a published key has a bad object |

The other 296 and 299 conditions of the variants are still reported as
proved. `NoReadBack` is the variant `lifecycle_no_read_back` of the Quint
model. `NoPendingCheck` is `NoPendingCheck` of the TLA+ model
(`spec/VmtierPublication_NoPendingCheck.cfg`); the Quint variant
`lifecycle_publish_keeps_records` also keeps the records, this one does not.

A failed condition means "not inductive", which alone does not show a real
defect. The `sat trace` in each variant shows that the violation is
reachable. `VmtierLifecycle.lean` has the same two schedules as `unsat trace`.

## How to run

```sh
./spec/veil/check.sh        # or: make test-veil
```

The script exits with a status other than 0 if:

- `lake build` fails for any reason (a build error, no network on the first
  run, a missing solver, a timeout, a condition that is not proved);
- the log does not show 300 proved conditions, the audit line, the control
  line and the five traces;
- a variant is not rejected in exactly the expected conditions, or a variant
  file is not up to date.

Expected last lines:

```
check.sh: OK in 300 s
  model: 300 of 300 conditions proved; 300 theorems checked by the Lean kernel
  variant no_read_back: rejected (arch_get does not preserve verified_pending_good); violation trace found
  variant no_pending_check: rejected (arch_publish does not preserve 4 clauses); violation trace found
```

Measured on 4 cores with 15 GB of memory:

- `./check.sh` with the packages already built: 233 s, 300 s and 446 s of
  wall-clock time in three runs. The model alone takes about 4 min 20 s;
  without the proof reconstruction (`veil.smt.trust true`) it takes about
  1 min 30 s.
- The first `lake build`, which downloads the Lean toolchain, the Veil
  release and cvc5 and compiles the other packages: about 8 min more.
  `.lake/` then holds 1.9 GB.

The first run needs network access to `github.com` (the packages, the Veil
release, the cvc5 library) and `releases.lean-lang.org` (the toolchain).

`VEIL_TIMEOUT` (seconds, default 3600) limits `lake build`. `VEIL_LOG` names
the file for the build log.

To see a counterexample to induction, remove the line
`set_option veil.printCounterexamples false` from a variant and run
`lake build`: Veil prints the state before the step for each failed clause.

## Versions

| Tool | Version |
|---|---|
| elan | 4.2.4 |
| Lean | 4.35.0 (`leanprover/lean4:v4.35.0`, commit `eb6cafb7290e8bd5f2937522d8d804f58f02bafc`) |
| Veil | tag `v4.35.0`, commit `00a1f980bd46bf3f039d355db141183d05797e9f` |
| lean-smt (`smt`) | `293dab6cf91febf02d952a37b8268ea9953bb07c` (tag `v4.35.0-veil-no-mathlib` of `verse-lab/lean-smt`) |
| lean-cvc5 (`cvc5`) | `d19a134c237ec7f0cb86c2027062eedeb577a9a9` |
| cvc5 | 1.3.2, the static library that lean-cvc5 downloads from `abdoo8080/cvc5`; Veil links it, no `cvc5` program runs |
| z3 | not used |

[`lake-manifest.json`](lake-manifest.json) pins the commit of every package.
Mathlib is not a dependency.
