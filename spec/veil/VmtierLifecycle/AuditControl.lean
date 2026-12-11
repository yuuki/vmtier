module

public import Veil

/-!
The control of the audit in `VmtierLifecycle.lean`.

This module leaves `veil.smt.trust` at its default, `true`: Veil accepts the
"unsat" answer of the solver and closes the Lean proof with `sorry`. The audit
must see that: the generated theorem must depend on `sorryAx`. If it did not,
the audit of the real model would prove nothing.
-/

veil module VmtierLifecycleAuditControl

type key

relation good : key → Bool

#gen_state

after_init {
  good K := false
}

action keep (k : key) {
  good k := good k
}

invariant [nothing_good] ¬ good K

#gen_spec

/--
info: Initialization must establish the invariant:
  doesNotThrow ... ✅
  nothing_good ... ✅
The following set of actions must preserve the invariant and successfully terminate:
  keep
    doesNotThrow ... ✅
    nothing_good ... ✅
---
warning: Trusting SMT solver for 2 goals. `set_option veil.smt.trust false` to enable proof reconstruction.
-/
#guard_msgs in
#check_invariants

#gen_theorems

open Lean Elab Command in
run_cmd do
  let name := `VmtierLifecycleAuditControl.initializer_nothing_good
  let axioms : Array Name ← collectAxioms name
  unless axioms.contains ``sorryAx do
    throwError "audit control: {name} must depend on sorryAx, but its axioms are {axioms}"
  logInfo m!"audit control: a trusted solver answer shows as sorryAx"

end VmtierLifecycleAuditControl
