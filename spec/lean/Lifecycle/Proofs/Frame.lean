import Lifecycle.Properties
import Lifecycle.Proofs.Attr

/-!
# What the helpers of the model change

One equation for each field of the state after a helper, so that the proofs
never unfold a helper to see that it leaves a field alone.
-/

namespace Lifecycle

attribute [grind =] upd updAll idxKey dataKey
attribute [fields] upd updAll

@[grind =] theorem mem_keysOf (k a : Nat) : k ∈ keysOf a ↔ k = 2 * a - 1 ∨ k = 2 * a := by
  simp [keysOf, idxKey, dataKey]

@[fields, grind =] theorem mem_publishedKeys (s : State) (k : Nat) :
    k ∈ publishedKeys s ↔ ∃ w ∈ s.windows, k ∈ keysOf w.att := by
  simp [publishedKeys]

/-- Every action is a guard and a new state. -/
theorem guarded {α : Type} {g : Prop} [Decidable g] {x y : α} (h : (if g then some x else none) = some y) :
    g ∧ y = x := by
  split at h
  · exact ⟨‹g›, by cases h; rfl⟩
  · cases h

/-- Turns `h : step … = some s'` into the guards of the step, and replaces
`s'` by the new state. The definitions are unfolded before. -/
syntax "take_step" ident : tactic
macro_rules
  | `(tactic| take_step $h) => `(tactic|
      first
        | (have guard := (guarded $h).1; have new := (guarded $h).2; clear $h; subst new)
        | (have new := (Option.some.inj $h).symm; clear $h; subst new)
        | (split at $h:ident <;> first | contradiction | take_step $h))

/-! ## The state after a branch -/

@[fields] theorem ite_generation {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).generation = if c then x.generation else y.generation := by split <;> rfl
@[fields] theorem ite_coverage {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).coverage = if c then x.coverage else y.coverage := by split <;> rfl
@[fields] theorem ite_start {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).start = if c then x.start else y.start := by split <;> rfl
@[fields] theorem ite_windows {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).windows = if c then x.windows else y.windows := by split <;> rfl
@[fields] theorem ite_seq {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).seq = if c then x.seq else y.seq := by split <;> rfl
@[fields] theorem ite_attempts {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).attempts = if c then x.attempts else y.attempts := by split <;> rfl
@[fields] theorem ite_comp {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).comp = if c then x.comp else y.comp := by split <;> rfl
@[fields] theorem ite_bf {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).bf = if c then x.bf else y.bf := by split <;> rfl
@[fields] theorem ite_gc {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).gc = if c then x.gc else y.gc := by split <;> rfl
@[fields] theorem ite_late {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).late = if c then x.late else y.late := by split <;> rfl
@[fields] theorem ite_lease {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).lease = if c then x.lease else y.lease := by split <;> rfl
@[fields] theorem ite_objects {c : Prop} [Decidable c] (x y : State) (i : Nat) :
    (if c then x else y).objects i = if c then x.objects i else y.objects i := by split <;> rfl
@[fields] theorem ite_ledger {c : Prop} [Decidable c] (x y : State) (i : Nat) :
    (if c then x else y).ledger i = if c then x.ledger i else y.ledger i := by split <;> rfl
@[fields] theorem ite_up {c : Prop} [Decidable c] (x y : State) (i : Proc) :
    (if c then x else y).up i = if c then x.up i else y.up i := by split <;> rfl
@[fields] theorem ite_arch {c : Prop} [Decidable c] (x y : State) (i : Nat) :
    (if c then x else y).arch i = if c then x.arch i else y.arch i := by split <;> rfl
@[fields] theorem ite_mpu {c : Prop} [Decidable c] (x y : State) (i : Nat) :
    (if c then x else y).mpu i = if c then x.mpu i else y.mpu i := by split <;> rfl
@[fields] theorem ite_uploads {c : Prop} [Decidable c] (x y : State) (i : Nat) :
    (if c then x else y).uploads i = if c then x.uploads i else y.uploads i := by split <;> rfl
@[fields] theorem ite_held {c : Prop} [Decidable c] (x y : State) (i : Nat) :
    (if c then x else y).held i = if c then x.held i else y.held i := by split <;> rfl
@[fields] theorem ite_forgotten {c : Prop} [Decidable c] (x y : State) (i : Nat) :
    (if c then x else y).ghost.forgotten i = if c then x.ghost.forgotten i else y.ghost.forgotten i := by split <;> rfl
@[fields] theorem ite_strays {c : Prop} [Decidable c] (x y : State) (i : Nat) :
    (if c then x else y).ghost.strays i = if c then x.ghost.strays i else y.ghost.strays i := by split <;> rfl
@[fields] theorem ite_replacements {c : Prop} [Decidable c] (x y : State) :
    (if c then x else y).ghost.replacements = if c then x.ghost.replacements else y.ghost.replacements := by split <;> rfl

/-! ## `endPass` -/

@[simp, fields, grind =] theorem endPass_generation (s : State) (p : Proc) : (endPass s p).generation = s.generation := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_coverage (s : State) (p : Proc) : (endPass s p).coverage = s.coverage := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_start (s : State) (p : Proc) : (endPass s p).start = s.start := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_windows (s : State) (p : Proc) : (endPass s p).windows = s.windows := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_objects (s : State) (p : Proc) : (endPass s p).objects = s.objects := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_ledger (s : State) (p : Proc) : (endPass s p).ledger = s.ledger := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_time (s : State) (p : Proc) : (endPass s p).time = s.time := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_seq (s : State) (p : Proc) : (endPass s p).seq = s.seq := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_attempts (s : State) (p : Proc) : (endPass s p).attempts = s.attempts := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_gc (s : State) (p : Proc) : (endPass s p).gc = s.gc := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_late (s : State) (p : Proc) : (endPass s p).late = s.late := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_mpu (s : State) (p : Proc) : (endPass s p).mpu = s.mpu := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_uploads (s : State) (p : Proc) : (endPass s p).uploads = s.uploads := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_lease (s : State) (p : Proc) : (endPass s p).lease = s.lease := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_held (s : State) (p : Proc) : (endPass s p).held = s.held := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_draining (s : State) (p : Proc) : (endPass s p).draining = s.draining := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_ghost (s : State) (p : Proc) : (endPass s p).ghost = s.ghost := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_up (s : State) (p : Proc) (q : Proc) :
    ((endPass s p).up q) = if q = p then {} else s.up q := by cases p <;> rfl

@[simp, fields, grind =] theorem endPass_comp (s : State) (p : Proc) :
    (endPass s p).comp = if p = .comp then {} else s.comp := by cases p <;> rfl
@[simp, fields, grind =] theorem endPass_bf (s : State) (p : Proc) :
    (endPass s p).bf = if p = .bf then {} else s.bf := by cases p <;> rfl

/-! ## `setUp` -/

@[simp, fields, grind =] theorem setUp_generation (s : State) (p : Proc) (u : Upload) : (setUp s p u).generation = s.generation := rfl
@[simp, fields, grind =] theorem setUp_coverage (s : State) (p : Proc) (u : Upload) : (setUp s p u).coverage = s.coverage := rfl
@[simp, fields, grind =] theorem setUp_start (s : State) (p : Proc) (u : Upload) : (setUp s p u).start = s.start := rfl
@[simp, fields, grind =] theorem setUp_windows (s : State) (p : Proc) (u : Upload) : (setUp s p u).windows = s.windows := rfl
@[simp, fields, grind =] theorem setUp_objects (s : State) (p : Proc) (u : Upload) : (setUp s p u).objects = s.objects := rfl
@[simp, fields, grind =] theorem setUp_ledger (s : State) (p : Proc) (u : Upload) : (setUp s p u).ledger = s.ledger := rfl
@[simp, fields, grind =] theorem setUp_attempts (s : State) (p : Proc) (u : Upload) : (setUp s p u).attempts = s.attempts := rfl
@[simp, fields, grind =] theorem setUp_arch (s : State) (p : Proc) (u : Upload) : (setUp s p u).arch = s.arch := rfl
@[simp, fields, grind =] theorem setUp_comp (s : State) (p : Proc) (u : Upload) : (setUp s p u).comp = s.comp := rfl
@[simp, fields, grind =] theorem setUp_bf (s : State) (p : Proc) (u : Upload) : (setUp s p u).bf = s.bf := rfl
@[simp, fields, grind =] theorem setUp_gc (s : State) (p : Proc) (u : Upload) : (setUp s p u).gc = s.gc := rfl
@[simp, fields, grind =] theorem setUp_late (s : State) (p : Proc) (u : Upload) : (setUp s p u).late = s.late := rfl
@[simp, fields, grind =] theorem setUp_mpu (s : State) (p : Proc) (u : Upload) : (setUp s p u).mpu = s.mpu := rfl
@[simp, fields, grind =] theorem setUp_uploads (s : State) (p : Proc) (u : Upload) : (setUp s p u).uploads = s.uploads := rfl
@[simp, fields, grind =] theorem setUp_lease (s : State) (p : Proc) (u : Upload) : (setUp s p u).lease = s.lease := rfl
@[simp, fields, grind =] theorem setUp_held (s : State) (p : Proc) (u : Upload) : (setUp s p u).held = s.held := rfl
@[simp, fields, grind =] theorem setUp_ghost (s : State) (p : Proc) (u : Upload) : (setUp s p u).ghost = s.ghost := rfl
@[simp, fields, grind =] theorem setUp_up (s : State) (p : Proc) (u : Upload) (q : Proc) :
    ((setUp s p u).up q) = if q = p then u else s.up q := rfl

/-! ## `stamp` -/

@[simp, fields, grind =] theorem stamp_generation (s : State) (ks : List Nat) : (stamp s ks).generation = s.generation := rfl
@[simp, fields, grind =] theorem stamp_coverage (s : State) (ks : List Nat) : (stamp s ks).coverage = s.coverage := rfl
@[simp, fields, grind =] theorem stamp_start (s : State) (ks : List Nat) : (stamp s ks).start = s.start := rfl
@[simp, fields, grind =] theorem stamp_windows (s : State) (ks : List Nat) : (stamp s ks).windows = s.windows := rfl
@[simp, fields, grind =] theorem stamp_objects (s : State) (ks : List Nat) : (stamp s ks).objects = s.objects := rfl
@[simp, fields, grind =] theorem stamp_ledger (s : State) (ks : List Nat) : (stamp s ks).ledger = s.ledger := rfl
@[simp, fields, grind =] theorem stamp_attempts (s : State) (ks : List Nat) : (stamp s ks).attempts = s.attempts := rfl
@[simp, fields, grind =] theorem stamp_up (s : State) (ks : List Nat) : (stamp s ks).up = s.up := rfl
@[simp, fields, grind =] theorem stamp_arch (s : State) (ks : List Nat) : (stamp s ks).arch = s.arch := rfl
@[simp, fields, grind =] theorem stamp_comp (s : State) (ks : List Nat) : (stamp s ks).comp = s.comp := rfl
@[simp, fields, grind =] theorem stamp_bf (s : State) (ks : List Nat) : (stamp s ks).bf = s.bf := rfl
@[simp, fields, grind =] theorem stamp_gc (s : State) (ks : List Nat) : (stamp s ks).gc = s.gc := rfl
@[simp, fields, grind =] theorem stamp_late (s : State) (ks : List Nat) : (stamp s ks).late = s.late := rfl
@[simp, fields, grind =] theorem stamp_mpu (s : State) (ks : List Nat) : (stamp s ks).mpu = s.mpu := rfl
@[simp, fields, grind =] theorem stamp_uploads (s : State) (ks : List Nat) : (stamp s ks).uploads = s.uploads := rfl
@[simp, fields, grind =] theorem stamp_lease (s : State) (ks : List Nat) : (stamp s ks).lease = s.lease := rfl
@[simp, fields, grind =] theorem stamp_held (s : State) (ks : List Nat) : (stamp s ks).held = s.held := rfl
@[simp, fields, grind =] theorem stamp_ghost (s : State) (ks : List Nat) : (stamp s ks).ghost = s.ghost := rfl

/-! ## `setLedger` -/

@[simp, fields, grind =] theorem setLedger_generation (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).generation = s.generation := rfl
@[simp, fields, grind =] theorem setLedger_coverage (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).coverage = s.coverage := rfl
@[simp, fields, grind =] theorem setLedger_start (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).start = s.start := rfl
@[simp, fields, grind =] theorem setLedger_windows (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).windows = s.windows := rfl
@[simp, fields, grind =] theorem setLedger_objects (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).objects = s.objects := rfl
@[simp, fields, grind =] theorem setLedger_attempts (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).attempts = s.attempts := rfl
@[simp, fields, grind =] theorem setLedger_up (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).up = s.up := rfl
@[simp, fields, grind =] theorem setLedger_arch (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).arch = s.arch := rfl
@[simp, fields, grind =] theorem setLedger_comp (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).comp = s.comp := rfl
@[simp, fields, grind =] theorem setLedger_bf (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).bf = s.bf := rfl
@[simp, fields, grind =] theorem setLedger_gc (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).gc = s.gc := rfl
@[simp, fields, grind =] theorem setLedger_late (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).late = s.late := rfl
@[simp, fields, grind =] theorem setLedger_mpu (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).mpu = s.mpu := rfl
@[simp, fields, grind =] theorem setLedger_lease (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).lease = s.lease := rfl
@[simp, fields, grind =] theorem setLedger_held (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).held = s.held := rfl
@[simp, fields, grind =] theorem setLedger_ghost (s : State) (ks : List Nat) (r : Rec) : (setLedger s ks r).ghost = s.ghost := rfl
@[simp, fields, grind =] theorem setLedger_ledger (s : State) (ks : List Nat) (r : Rec) (j : Nat) :
    (setLedger s ks r).ledger j = if j ∈ ks then r else s.ledger j := rfl
@[simp, fields, grind =] theorem setLedger_uploads (s : State) (ks : List Nat) (r : Rec) (j : Nat) :
    (setLedger s ks r).uploads j = if r ≠ .deleting ∧ j ∈ ks then false else s.uploads j := by (simp only [setLedger]; grind)

/-! ## `recordKeys` -/

@[simp, fields, grind =] theorem recordKeys_generation (s : State) (a : Nat) : (recordKeys s a).generation = s.generation := rfl
@[simp, fields, grind =] theorem recordKeys_coverage (s : State) (a : Nat) : (recordKeys s a).coverage = s.coverage := rfl
@[simp, fields, grind =] theorem recordKeys_start (s : State) (a : Nat) : (recordKeys s a).start = s.start := rfl
@[simp, fields, grind =] theorem recordKeys_windows (s : State) (a : Nat) : (recordKeys s a).windows = s.windows := rfl
@[simp, fields, grind =] theorem recordKeys_objects (s : State) (a : Nat) : (recordKeys s a).objects = s.objects := rfl
@[simp, fields, grind =] theorem recordKeys_attempts (s : State) (a : Nat) : (recordKeys s a).attempts = s.attempts := rfl
@[simp, fields, grind =] theorem recordKeys_up (s : State) (a : Nat) : (recordKeys s a).up = s.up := rfl
@[simp, fields, grind =] theorem recordKeys_arch (s : State) (a : Nat) : (recordKeys s a).arch = s.arch := rfl
@[simp, fields, grind =] theorem recordKeys_comp (s : State) (a : Nat) : (recordKeys s a).comp = s.comp := rfl
@[simp, fields, grind =] theorem recordKeys_bf (s : State) (a : Nat) : (recordKeys s a).bf = s.bf := rfl
@[simp, fields, grind =] theorem recordKeys_gc (s : State) (a : Nat) : (recordKeys s a).gc = s.gc := rfl
@[simp, fields, grind =] theorem recordKeys_late (s : State) (a : Nat) : (recordKeys s a).late = s.late := rfl
@[simp, fields, grind =] theorem recordKeys_mpu (s : State) (a : Nat) : (recordKeys s a).mpu = s.mpu := rfl
@[simp, fields, grind =] theorem recordKeys_lease (s : State) (a : Nat) : (recordKeys s a).lease = s.lease := rfl
@[simp, fields, grind =] theorem recordKeys_held (s : State) (a : Nat) : (recordKeys s a).held = s.held := rfl
@[simp, fields, grind =] theorem recordKeys_ghost (s : State) (a : Nat) : (recordKeys s a).ghost = s.ghost := rfl
@[simp, fields, grind =] theorem recordKeys_ledger (s : State) (a : Nat) (j : Nat) :
    (recordKeys s a).ledger j = if j ∈ keysOf a then .pending else s.ledger j := rfl
@[simp, fields, grind =] theorem recordKeys_uploads (s : State) (a : Nat) (j : Nat) :
    (recordKeys s a).uploads j = if j ∈ keysOf a then false else s.uploads j := by (simp only [recordKeys, setLedger, stamp]; grind)

/-! ## `setMpu` -/

@[simp, fields, grind =] theorem setMpu_generation (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).generation = s.generation := rfl
@[simp, fields, grind =] theorem setMpu_coverage (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).coverage = s.coverage := rfl
@[simp, fields, grind =] theorem setMpu_start (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).start = s.start := rfl
@[simp, fields, grind =] theorem setMpu_windows (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).windows = s.windows := rfl
@[simp, fields, grind =] theorem setMpu_objects (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).objects = s.objects := rfl
@[simp, fields, grind =] theorem setMpu_ledger (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).ledger = s.ledger := rfl
@[simp, fields, grind =] theorem setMpu_attempts (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).attempts = s.attempts := rfl
@[simp, fields, grind =] theorem setMpu_up (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).up = s.up := rfl
@[simp, fields, grind =] theorem setMpu_arch (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).arch = s.arch := rfl
@[simp, fields, grind =] theorem setMpu_comp (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).comp = s.comp := rfl
@[simp, fields, grind =] theorem setMpu_bf (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).bf = s.bf := rfl
@[simp, fields, grind =] theorem setMpu_gc (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).gc = s.gc := rfl
@[simp, fields, grind =] theorem setMpu_late (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).late = s.late := rfl
@[simp, fields, grind =] theorem setMpu_uploads (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).uploads = s.uploads := rfl
@[simp, fields, grind =] theorem setMpu_lease (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).lease = s.lease := rfl
@[simp, fields, grind =] theorem setMpu_held (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).held = s.held := rfl
@[simp, fields, grind =] theorem setMpu_ghost (s : State) (k : Nat) (n : Option Nat) : (setMpu s k n).ghost = s.ghost := rfl
@[simp, fields, grind =] theorem setMpu_mpu (s : State) (k : Nat) (n : Option Nat) (j : Nat) :
    (setMpu s k n).mpu j = if j = k then n else s.mpu j := rfl

/-! ## `afterPut` -/

@[simp, fields, grind =] theorem afterPut_generation (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).generation = s.generation := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_coverage (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).coverage = s.coverage := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_start (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).start = s.start := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_windows (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).windows = s.windows := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_ledger (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).ledger = s.ledger := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_attempts (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).attempts = s.attempts := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_up (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).up = s.up := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_arch (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).arch = s.arch := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_comp (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).comp = s.comp := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_bf (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).bf = s.bf := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_gc (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).gc = s.gc := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_late (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).late = s.late := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_mpu (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).mpu = s.mpu := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_uploads (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).uploads = s.uploads := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_lease (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).lease = s.lease := by (unfold afterPut; split <;> rfl)
@[simp, fields, grind =] theorem afterPut_held (s : State) (k : Nat) (o : Outcome) : (afterPut s k o).held = s.held := by (unfold afterPut; split <;> rfl)

@[simp, fields, grind =] theorem afterPut_objects (s : State) (k : Nat) (o : Outcome) (j : Nat) :
    (afterPut s k o).objects j = if o = .fail ∨ j ≠ k then s.objects j else if o = .ok ∨ o = .lost then .good else .bad := by
  unfold afterPut; split <;> simp_all [upd] <;> grind
@[simp, fields, grind =] theorem afterPut_strays (s : State) (k : Nat) (o : Outcome) (j : Nat) :
    (afterPut s k o).ghost.strays j
      = if o ≠ .fail ∧ j = k ∧ (s.ledger k = .deleting ∨ s.ghost.forgotten k = true) then true else s.ghost.strays j := by
  unfold afterPut; split <;> simp_all <;> grind
@[simp, fields, grind =] theorem afterPut_forgotten (s : State) (k : Nat) (o : Outcome) :
    (afterPut s k o).ghost.forgotten = s.ghost.forgotten := by unfold afterPut; split <;> rfl
@[simp, fields, grind =] theorem afterPut_replacements (s : State) (k : Nat) (o : Outcome) :
    (afterPut s k o).ghost.replacements = s.ghost.replacements := by unfold afterPut; split <;> rfl

/-! ## `noteRefused` -/

@[simp, fields, grind =] theorem noteRefused_generation (s : State) (t : Nat) : (noteRefused s t).generation = s.generation := rfl
@[simp, fields, grind =] theorem noteRefused_coverage (s : State) (t : Nat) : (noteRefused s t).coverage = s.coverage := rfl
@[simp, fields, grind =] theorem noteRefused_start (s : State) (t : Nat) : (noteRefused s t).start = s.start := rfl
@[simp, fields, grind =] theorem noteRefused_windows (s : State) (t : Nat) : (noteRefused s t).windows = s.windows := rfl
@[simp, fields, grind =] theorem noteRefused_objects (s : State) (t : Nat) : (noteRefused s t).objects = s.objects := rfl
@[simp, fields, grind =] theorem noteRefused_ledger (s : State) (t : Nat) : (noteRefused s t).ledger = s.ledger := rfl
@[simp, fields, grind =] theorem noteRefused_attempts (s : State) (t : Nat) : (noteRefused s t).attempts = s.attempts := rfl
@[simp, fields, grind =] theorem noteRefused_up (s : State) (t : Nat) : (noteRefused s t).up = s.up := rfl
@[simp, fields, grind =] theorem noteRefused_arch (s : State) (t : Nat) : (noteRefused s t).arch = s.arch := rfl
@[simp, fields, grind =] theorem noteRefused_comp (s : State) (t : Nat) : (noteRefused s t).comp = s.comp := rfl
@[simp, fields, grind =] theorem noteRefused_bf (s : State) (t : Nat) : (noteRefused s t).bf = s.bf := rfl
@[simp, fields, grind =] theorem noteRefused_gc (s : State) (t : Nat) : (noteRefused s t).gc = s.gc := rfl
@[simp, fields, grind =] theorem noteRefused_late (s : State) (t : Nat) : (noteRefused s t).late = s.late := rfl
@[simp, fields, grind =] theorem noteRefused_mpu (s : State) (t : Nat) : (noteRefused s t).mpu = s.mpu := rfl
@[simp, fields, grind =] theorem noteRefused_uploads (s : State) (t : Nat) : (noteRefused s t).uploads = s.uploads := rfl
@[simp, fields, grind =] theorem noteRefused_lease (s : State) (t : Nat) : (noteRefused s t).lease = s.lease := rfl
@[simp, fields, grind =] theorem noteRefused_held (s : State) (t : Nat) : (noteRefused s t).held = s.held := rfl

/-! ## `noteCommit` -/

@[simp, fields, grind =] theorem noteCommit_generation (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).generation = s.generation := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_coverage (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).coverage = s.coverage := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_start (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).start = s.start := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_windows (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).windows = s.windows := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_objects (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).objects = s.objects := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_ledger (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).ledger = s.ledger := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_attempts (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).attempts = s.attempts := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_up (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).up = s.up := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_arch (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).arch = s.arch := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_comp (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).comp = s.comp := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_bf (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).bf = s.bf := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_gc (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).gc = s.gc := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_late (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).late = s.late := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_mpu (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).mpu = s.mpu := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_uploads (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).uploads = s.uploads := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_lease (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).lease = s.lease := by (unfold noteCommit; split <;> rfl)
@[simp, fields, grind =] theorem noteCommit_held (cfg : Config) (s : State) (t : Nat) : (noteCommit cfg s t).held = s.held := by (unfold noteCommit; split <;> rfl)

@[simp, fields, grind =] theorem noteRefused_forgotten (s : State) (t : Nat) : (noteRefused s t).ghost.forgotten = s.ghost.forgotten := rfl
@[simp, fields, grind =] theorem noteCommit_forgotten (cfg : Config) (s : State) (t : Nat) :
    (noteCommit cfg s t).ghost.forgotten = s.ghost.forgotten := by unfold noteCommit; split <;> rfl

@[simp, fields, grind =] theorem noteRefused_strays (s : State) (t : Nat) : (noteRefused s t).ghost.strays = s.ghost.strays := rfl
@[simp, fields, grind =] theorem noteCommit_strays (cfg : Config) (s : State) (t : Nat) :
    (noteCommit cfg s t).ghost.strays = s.ghost.strays := by unfold noteCommit; split <;> rfl

@[simp, fields, grind =] theorem noteRefused_replacements (s : State) (t : Nat) : (noteRefused s t).ghost.replacements = s.ghost.replacements := rfl
@[simp, fields, grind =] theorem noteCommit_replacements (cfg : Config) (s : State) (t : Nat) :
    (noteCommit cfg s t).ghost.replacements = s.ghost.replacements := by unfold noteCommit; split <;> rfl

end Lifecycle
