import Lifecycle.Proofs.Lease
import Lifecycle.Proofs.Coverage
import Lifecycle.Proofs.Uploads
import Lifecycle.Proofs.Multipart
import Lifecycle.Proofs.Transactions
import Lifecycle.Proofs.Collector

/-! # The inductive invariant -/

namespace Lifecycle

theorem ObjectsInv.step {cfg : Config} (I : cfg.Implementation) {s s' : State} {a : Action} (A : AttemptsInv s)
    (h : ObjectsInv cfg s) (hs : step cfg s a = some s') : ObjectsInv cfg s' := by
  cases a with
  | archLoad => exact h.archLoad I A hs
  | record => exact h.record I A hs
  | putData => exact h.putData A hs
  | putIndex => exact h.putIndex I A hs
  | mp p call o =>
    cases call with
    | create => exact h.mpCreate I A hs
    | record => exact h.mpRecord I A hs
    | part => exact h.mpPart A hs
    | complete => exact h.mpComplete A hs
    | abort => exact h.mpAbort A hs
  | getData => exact h.getData I A hs
  | getIndex => exact h.getIndex I A hs
  | publish => exact h.publish I A hs
  | crash => exact h.crash hs
  | retire => exact h.retire I A hs
  | gcClaim => exact h.gcClaim I A hs
  | gcAbort => exact h.gcAbort I A hs
  | gcDelete => exact h.gcDelete I A hs
  | gcForget => exact h.gcForget I A hs
  | gcDefer => exact h.gcDefer A hs
  | gcCrash => exact h.gcCrash A hs
  | srcGet => exact h.srcGet A hs
  | compCommit => exact h.compCommit I A hs
  | bfCommit => exact h.bfCommit I A hs
  | compLoad | compSelect | lateWrite | bfLoad | bfSelect | leaseAcquire | leaseExpire | leaseRenew | leaseRelease =>
    exact h.other rfl hs

/-- What every reachable state of the implementation satisfies. -/
structure Inv (cfg : Config) (s : State) : Prop where
  attempts : AttemptsInv s
  windows : WindowsInv s
  passes : PassInv cfg s
  objects : ObjectsInv cfg s
  lease : LeaseInv s

theorem Inv.init (cfg : Config) : Inv cfg Lifecycle.init :=
  ⟨.init, .init, .init cfg, .init cfg, .init⟩

theorem Inv.step {cfg : Config} (I : cfg.Implementation) {s s' : State} {a : Action} (h : Inv cfg s)
    (hs : step cfg s a = some s') : Inv cfg s' where
  attempts := h.attempts.step I hs
  windows := h.windows.step (commit_of_step I h.passes hs)
  passes := h.passes.step h.windows h.attempts.nodup hs
  objects := h.objects.step I h.attempts hs
  lease := h.lease.step I hs

theorem Inv.reachable {cfg : Config} (I : cfg.Implementation) {s : State} (h : Reachable cfg s) : Inv cfg s := by
  induction h with
  | init => exact .init cfg
  | step _ hs ih => exact ih.step I hs

end Lifecycle
