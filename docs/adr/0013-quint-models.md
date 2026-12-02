# ADR 0013: Quint models of the read path and shared resources

## Status

Accepted. `make test-quint` checks the models in `specs/`; CI runs it in the
`quint` job.

## Context

`spec/VmtierPublication.tla` checks the publication protocol, the object ledger,
garbage collection and retirement, and `spec/lean` proves the arithmetic of the
timing contract. Several rules in `AGENTS.md` had no formal model:

- missing, corrupt or timed-out Cold data is an error, never an empty result,
  and every query checks the catalog, even with a warm cache;
- caches hold only immutable, checksum-verified bytes;
- all S3 attempts share one per-process budget, with a permit held until the
  response body closes;
- query work is reserved before backend work and released with the iterator.

The TLA+ model also leaves readers out, and ADR 0007 argues in prose that a
query holding a plan selected before a retirement finishes before the retired
objects are deleted. These mechanisms are concurrent (mutexes, condition
broadcasts, context cancellation, `context.AfterFunc`, shared flights) and their
failure modes are races that unit tests reach only by chance.

## Decision

- Model these mechanisms in Quint, in `specs/`: `coldread.qnt` (reads against
  publication, retirement and garbage collection, with the gateway's and the
  catalog's clocks), `sharedread.qnt` (shared reads and the cache), `admission.qnt`
  (query admission and result iterators) and `s3budget.qnt` (the S3 request
  budget). Each model keeps only the state and steps that decide its safety
  properties and states which steps are atomic and why.
- Keep the TLA+ model and the Lean proofs as they are. `coldread.qnt` takes the
  publication protocol as the TLA+ model checks it, instead of modeling it
  again.
- Each model has an implementation configuration, configurations that each
  remove one mechanism (each must fail the property it protects), and
  reachability witnesses (each must be refuted). `specs/checks.json` states the
  expected outcome of every check; `scripts/quint.py` runs them with Quint's
  simulator, with Apalache (bounded) and with TLC (exhaustive over the finite
  instance), and reports which kind of result each is.
- Pin Quint with `specs/package-lock.json` and Apalache, which also provides the
  TLC that Quint runs, by version and SHA-256 digest in the `Makefile`.
- Replay counterexample traces against the code in Go tests where a test can
  force the interleaving, and name the test of each check in `checks.json`.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Extend `spec/VmtierPublication.tla` with readers, the cache, the budget and admission | One model would mix independent mechanisms and grow a state space that TLC already needs minutes for; the read-side mechanisms do not interact with the lease |
| Port the TLA+ model to Quint | Duplicates a checked model without checking anything new |
| Rely on Go race and stress tests | They reach a rare interleaving only by chance, and do not state the property they protect |
| Simulation only (`quint run`) | Random executions prove nothing; the models are small enough for exhaustive checking |
| Apalache only | Its bounded checks of these models take much longer than exhaustive TLC runs of the same instances; it serves as a second, independent translation |

## Consequences

The read-side rules of `AGENTS.md` are stated as invariants and checked in
every reachable state of small instances; the result for each check says
whether it came from simulation, bounded or exhaustive model checking.
A change to the budget, shared reads, the cache, admission, iterators or the
read path needs a matching change to the model and `make test-quint` (Node.js
20 or later, Java 17 or later).

The first version of the models left out steps that matter, and an
adversarial review found them. It found that the
query admission model lacked the stock server's answer after a client
cancellation, that the reader model treated a PostgreSQL retirement as one
step, that the shared-read model checked the caller's context more often than
the code, that no property covered pacing, and that some stated results rested
on bounded runs too short to reach the situation they were about. The models
now include those steps, and the results in `specs/README.md` say which backend
reached which situation. The review led to two code changes:

- [ADR 0014](0014-retired-keys-age-from-commit.md): on PostgreSQL a retired
  key's age starts after its retirement commits. Before, a late commit could let
  garbage collection delete an object that a query, within its request cap,
  still needed; the query then failed.
- `Reader.sharedRead` checks the caller's context on every iteration. Before, a
  caller whose context ended while it waited for an abandoned read could start
  a new backend read, holding one of the shared-read slots for nothing.

Neither defect returned wrong or shorter results: in both, a query failed or a
live caller could be refused. The models make two assumptions explicit. The
argument of ADR 0007 needs the catalog's clock not to step ahead of a gateway's
by more than `MinRetiredObjectAge` minus the request cap between a retirement
and the end of a query that selected the window before it; when it does, the
query fails on a missing object, never with a shorter result
(`docs/operations.md`). And the stock vmselect server ends a response with its
end marker after the client canceled, however many blocks it sent; the
vmselect client fails such a request by checking its own context. A client
without that check could take a shorter result as complete.

The models check models, not the code: their link to the code is the mapping in
`specs/README.md` and the Go tests that replay counterexamples. Liveness, larger
instances, byte-level limits, PostgreSQL copies and failover, and the legacy JSON
catalog stay unverified; `specs/README.md` lists them.
