import Lifecycle.Check.Instance

/-!
# Situations that must be reachable

A property that holds because nothing happens says nothing. Each entry names
a situation that `specs/checks.json` lists as `reachable`, under its name
there: `Never…` is the false claim, and the predicate here is true on the
step that refutes it. A kept trace of the directory
`internal/archive/testdata/lifecycle` reaches each, and the Go tests replay
the same trace against the code.
-/

namespace Lifecycle.Check

def isOk (o : Outcome) : Bool := o = .ok

/-- No pass of an archiver of the instance is in flight. -/
def archiversIdle (e : Edge) : Bool := e.inst.bounds.archivers.all fun a => (e.after.up (.arch a)).stage = .idle

def someKey (s : State) (p : Nat → Bool) : Bool := (allKeys s).any p
def someWindow (s : State) (p : Window → Bool) : Bool := s.windows.any p
def _root_.Lifecycle.Window.span (w : Window) : Bool := decide (1 < w.hi - w.lo)

/-- The collector deleted or aborted one of the keys `ks` in this pass. -/
def meets (xs ys : List Nat) : Bool := xs.any (· ∈ ys)

def situations : List (String × (Edge → Bool)) :=
  let s (e : Edge) := e.after
  [ ("NeverFullyPublished", fun e => e.inst.bounds.windows ≤ (s e).coverage),
    ("NeverRetired", fun e => (s e).start ≠ 0),
    -- The collector deleted the object of a key that a retirement recorded.
    ("NeverCollectedRetired", fun e => e.action = .gcDelete .ok && meets (s e).gc.retired (s e).gc.deleted),
    ("NeverStray", fun e => someKey (s e) (s e).ghost.strays),
    -- An upload that landed after the collector forgot its key: an object
    -- that no record names. Only the age that a claim asks for prevents it.
    ("NeverStrayAfterForget", fun e => someKey (s e) fun k =>
      (s e).ghost.strays k && (s e).ghost.forgotten k && (s e).objects k ≠ .absent),
    ("NeverLostCommit", fun e => match e.action with | .publish _ .lost => true | _ => false),
    -- A publication refused with nothing injected: a claimed key or a stale
    -- generation.
    ("NeverPublicationRefused", fun e => (match e.action with | .publish _ .ok => true | _ => false)
      && (s e).generation = 0 && (s e).attempts > 0 && someKey (s e) fun k => (s e).ledger k = .deleting),
    ("NeverBadObject", fun e => someKey (s e) fun k => (s e).objects k = .bad),
    -- The collector claimed the keys of an attempt that has not uploaded.
    ("NeverClaimedBeforeUpload", fun e => (s e).gc.phase = .deleting && e.inst.bounds.archivers.any fun a =>
      let u := (s e).up (.arch a)
      u.stage = .recorded && meets (keysOf u.att) (s e).gc.todo),
    -- A claimed key whose deletion failed has the newest record time.
    ("NeverDeferred", fun e => (match e.action with | .gcDefer o => o ≠ .fail | _ => false) && (s e).seq > 0
      && someKey (s e) fun k => (s e).ledger k = .deleting && (s e).time k = (s e).seq && (s e).objects k ≠ .absent),
    ("NeverForgotten", fun e => someKey (s e) (s e).ghost.forgotten),
    -- A read back that ends the attempt with nothing injected: it found a
    -- damaged payload, or a damaged index.
    ("NeverBadPayloadCaught", fun e => match e.action with
      | .getData (.arch a) .ok => ((s e).up (.arch a)).stage = .idle
          && someKey (s e) fun k => k % 2 = 0 && (s e).objects k = .bad && (s e).ledger k = .pending
      | _ => false),
    ("NeverBadIndexCaught", fun e => match e.action with
      | .getIndex (.arch a) .ok => ((s e).up (.arch a)).stage = .idle
          && someKey (s e) fun k => k % 2 = 1 && (s e).objects k = .bad && (s e).ledger k = .pending
      | _ => false),
    -- The attempt ends with a payload PUT that returned an error.
    ("NeverPayloadPutError", fun e => match e.action with
      | .putData (.arch a) o => o ≠ .ok && o ≠ .torn && ((s e).up (.arch a)).stage = .idle
      | _ => false),
    -- A claim that asks for no pending or retired key still returns the keys
    -- of an earlier pass.
    ("NeverReclaimed", fun e => e.action = .gcClaim 0 .ok && !(s e).gc.todo.isEmpty),
    -- A publication refused for its generation alone: both objects are stored
    -- and both keys are pending.
    ("NeverStalePublication", fun e => (match e.action with | .publish _ .ok => true | _ => false)
      && (s e).start > 0 && (s e).generation = (s e).start
      && ((List.range e.inst.bounds.attempts).map (· + 1)).any fun a =>
        ((keysOf a).all fun k => (s e).ledger k = .pending && (s e).objects k = .good)
          && e.inst.bounds.archivers.all fun i => ((s e).up (.arch i)).att ≠ a),
    -- Replacements.
    ("NeverCompacted", fun e => e.action = .compCommit .ok && someWindow (s e) (·.span)),
    ("NeverBackfilled", fun e => e.action = .bfCommit .ok && someWindow (s e) (!·.fill.isEmpty)),
    ("NeverBackfillsCompactedSpan", fun e =>
      (s e).bf.phase = .staging && ((s e).up .bf).stage = .loaded && (s e).bf.hi - (s e).bf.lo > 1),
    ("NeverLostCompaction", fun e => e.action = .compCommit .lost),
    -- After a compaction that lost its reply, the next pass finds nothing to
    -- compact; the same for a backfill.
    ("NeverCompactionRerunAfterLostReply", fun e => e.action = .compSelect .ok && (s e).comp.phase = .idle
      && someWindow (s e) fun w => w.att ∈ (s e).ghost.lost && w.span),
    ("NeverBackfillRerunAfterLostReply", fun e => e.action = .srcGet .bf .ok && (s e).bf.phase = .idle
      && someWindow (s e) fun w => w.att ∈ (s e).ghost.lost && !w.fill.isEmpty),
    -- Refused with nothing injected and no claim: only the comparison of the
    -- digests (of the bounds and the digest) refuses the commit.
    ("NeverStaleCompactionRefused", fun e => e.action = .compCommit .ok && (s e).ghost.replacements = 1
      && (someWindow (s e) fun w => w.hi - w.lo = 1 && !w.fill.isEmpty) && e.used.claims = 0),
    ("NeverStaleBackfillRefused", fun e => e.action = .bfCommit .ok && (s e).ghost.replacements = 1
      && (someWindow (s e) fun w => w.span && w.fill.isEmpty) && 0 ∈ (s e).late && e.used.claims = 0),
    -- Nothing is retired, so the deleted key came from a replacement.
    ("NeverCollectedSuperseded", fun e => e.action = .gcDelete .ok && (s e).start = 0
      && (s e).ghost.replacements > 0 && meets (s e).gc.retired (s e).gc.deleted),
    ("NeverRetiredSpan", fun e => e.action = .retire && !e.inst.cfg.backfill && (s e).ghost.replacements > 0 && (s e).start = 2),
    ("NeverBackfilledFilledWindow", fun e => e.action = .bfCommit .ok && someWindow (s e) fun w => w.fill.length > 1),
    -- Refused because a compaction advanced the generation under the attempt.
    ("NeverPublicationRefusedByCompaction", fun e => (match e.action with | .publish _ .ok => true | _ => false)
      && e.used = {} && (s e).ghost.replacements > 0 && (s e).coverage < e.inst.bounds.windows
      && (s e).attempts > (s e).coverage + (s e).ghost.replacements && archiversIdle e && (s e).comp.phase = .idle),
    ("NeverBackfilledSecondWindowOfSpan", fun e => e.action = .bfCommit .ok && someWindow (s e) fun w => w.span && 1 ∈ w.fill),
    ("NeverCompactionReadBackCaught", fun e => e.action = .getData .comp .ok && (s e).comp.phase = .idle
      && someKey (s e) fun k => (s e).objects k = .bad && (s e).ledger k = .pending),
    ("NeverCompactionRecordError", fun e => e.action = .record .comp .fail && (s e).comp.phase = .idle),
    -- The search position. A later bucket is merged while an earlier one
    -- still holds its windows.
    ("NeverCompactedLaterBucketFirst", fun e => e.action = .compCommit .ok && (s e).start = 0
      && (someWindow (s e) fun w => w.span && e.inst.cfg.target ≤ w.lo)
      && 2 ≤ ((s e).windows.filter fun w => decide (w.hi ≤ e.inst.cfg.target)).length),
    -- The second Select gave the candidate; after a first that found nothing,
    -- and after a first that failed.
    ("NeverCompactionWrapped", fun e => e.action = .compSelect .ok && (s e).comp.phase = .selected
      && (s e).comp.lo < (s e).comp.pos && someWindow (s e) fun w => w.lo = (s e).comp.pos && w.span),
    ("NeverCompactionWrappedAfterError", fun e => e.action = .compSelect .ok && (s e).comp.phase = .selected
      && (s e).comp.lo < (s e).comp.pos
      && ((s e).comp.pos / e.inst.cfg.target + 1) * e.inst.cfg.target ≤ bucketEnd e.inst.cfg (s e).comp.cov
      && 2 ≤ (bucketWindows e.inst.cfg (s e) (s e).comp ((s e).comp.pos / e.inst.cfg.target)).length),
    ("NeverSearchTimedOutWithCandidate", fun e => e.action = .compSelect .slow && (s e).comp.phase = .selected),
    -- Multipart uploads.
    ("NeverMultipartPublished", fun e => e.inst.cfg.multipart && (s e).coverage > 0
      && match e.action with | .publish _ .ok => true | _ => false),
    ("NeverClientAborted", fun e => match e.action with
      | .mp (.arch a) .abort .ok => e.used.crashes = 0 && e.used.claims = 0 && ((s e).up (.arch a)).stage = .idle
      | _ => false),
    ("NeverCollectorAbortedParts", fun e => someKey (s e) (s e).ghost.reclaimed),
    ("NeverCollectorAbortFailed", fun e => e.action = .gcAbort .fail
      && someKey (s e) fun k => ((s e).mpu k).getD 0 > 0 && k ∈ (s e).gc.failed),
    -- The upload had completed, so S3 refused the abort (NoSuchUpload), which
    -- is no error (ADR 0018, ADR 0026).
    ("NeverCollectorAbortFoundNoUpload", fun e => e.action = .gcAbort .ok
      && someKey (s e) fun k => k ∈ (s e).gc.aborted && k ∈ (s e).gc.todo && (s e).objects k ≠ .absent),
    ("NeverAbortedOnSecondPass", fun e => e.action = .gcAbort .ok && e.used.claims = 2 && e.used.crashes = 0
      && (s e).gc.aborted.any (s e).ghost.reclaimed && !someKey (s e) (s e).ghost.forgotten),
    -- The catalog refused the upload ID because the collector had claimed the
    -- key; S3 refused a part because the collector had aborted the upload.
    ("NeverUploadRecordRefused", fun e => match e.action with
      | .mp (.arch a) .record .ok => ((s e).up (.arch a)).mp = .failed
      | _ => false),
    ("NeverUploadRefusedAfterCollectorAbort", fun e => match e.action with
      | .mp (.arch a) .part .ok | .mp (.arch a) .complete .ok => ((s e).up (.arch a)).mp = .failed
      | _ => false),
    ("NeverLostCompletion", fun e => match e.action with | .mp (.arch _) .complete .lost => true | _ => false),
    -- An upload without parts that no process works on and no record names.
    -- Nothing in vmtier aborts it (docs/verification.md).
    ("NeverEmptyUploadLeft", fun e => (someKey (s e) fun k => (s e).mpu k = some 0 && !(s e).uploads k)
      && archiversIdle e && (s e).comp.phase = .idle && (s e).bf.phase = .idle),
    ("NeverMultipartCompacted", fun e => e.inst.cfg.multipart && e.action = .compCommit .ok && someWindow (s e) (·.span)),
    -- The lease. A publication, and a compaction, that only the lease check
    -- refused.
    ("NeverPublicationFenced", fun e => (match e.action with | .publish _ .ok => true | _ => false)
      && (s e).ghost.fenced > 0 && (s e).ghost.replacements = 0 && (s e).comp.phase = .idle
      && (s e).attempts = (s e).coverage + 1),
    ("NeverExpiredLeaseRefused", fun e => match e.action with
      | .publish a .ok => (s e).ghost.fenced > 0 && (s e).ghost.replacements = 0 && (s e).comp.phase = .idle
          && (s e).attempts = (s e).coverage + 1 && (s e).held a > 0 && !(s e).lease.live && (s e).lease.owner = a
          && (s e).lease.token = (s e).held a
      | _ => false),
    ("NeverCompactionFenced", fun e => e.action = .compCommit .ok && (s e).ghost.fenced > 0 && (s e).ghost.replacements = 0),
    ("NeverTakenOver", fun e => match e.action with
      | .leaseAcquire a .ok => (s e).lease.token = 2 && (s e).held a = 2 | _ => false),
    ("NeverLeaseHeld", fun e => match e.action with
      | .leaseAcquire a .ok => (s e).held a = 0 && (s e).lease.live | _ => false),
    ("NeverRenewRefused", fun e => match e.action with | .leaseRenew a .ok => (s e).draining a | _ => false),
    ("NeverDrainsValidLease", fun e => match e.action with
      | .leaseRenew a o => o ≠ .ok && (s e).lease.live && (s e).lease.owner = a && (s e).draining a | _ => false),
    -- The lease check refused a process after its successor committed: the
    -- case that S-LEASE-1 is about.
    ("NeverFencedAfterSuccessor", fun e => (match e.action with | .publish _ .ok => true | _ => false) && (s e).ghost.fencedStale),
    ("NeverReleased", fun e => match e.action with
      | .leaseRelease _ .ok => (s e).lease.owner = 0 && (s e).lease.token > 0 | _ => false),
    ("NeverStaleRelease", fun e => match e.action with
      | .leaseRelease a .ok => (s e).lease.live && (s e).lease.owner ≠ a | _ => false),
    ("NeverPublishedUnderTwoTokens", fun e => match e.action with
      | .publish a .ok => (s e).ghost.maxToken = 2 && (s e).ghost.minToken = 1 && (s e).coverage = 2
          && ((s e).up (.arch a)).stage = .idle && (s e).ghost.fenced = 0 && e.used.faults = 0 && (s e).attempts = 2
          && (s e).held a = 2 && (s e).generation = 2
      | _ => false),
    ("NeverSourceGone", fun e => e.action = .srcGet .comp .ok && (s e).comp.phase = .idle
      && (s e).ghost.replacements = 0 && (s e).start > 0) ]

def situationNamed (name : String) : Option (Edge → Bool) := (situations.find? (·.1 = name)).map (·.2)

end Lifecycle.Check
