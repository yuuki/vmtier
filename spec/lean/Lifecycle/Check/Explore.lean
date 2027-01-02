import Std.Data.HashSet
import Lifecycle.Check.Instance

/-!
# Exhaustive search of a finite instance

Breadth-first search over the normal forms of the states. The result is a
fact about one finite instance, found by compiled code: a test of the model
and of the definitions, not a proof. The theorems do not use it.
-/

namespace Lifecycle.Check

/-! ## A state as bytes, to recognize a state that was seen before -/

abbrev Bytes := ByteArray

@[inline] def put (b : Bytes) (n : Nat) : Bytes :=
  if n < 255 then b.push n.toUInt8 else (b.push 255).append (toString n).toUTF8 |>.push 255

def putList {α : Type} (f : Bytes → α → Bytes) (b : Bytes) (xs : List α) : Bytes :=
  xs.foldl f (put b xs.length)

def putNats (b : Bytes) (xs : List Nat) : Bytes := putList put b xs
def putBool (b : Bytes) (x : Bool) : Bytes := put b x.toNat
def putWindow (b : Bytes) (w : Window) : Bytes := putNats (put (put (put b w.lo) w.hi) w.att) w.fill
def putUpload (b : Bytes) (u : Upload) : Bytes := put (put (put b u.stage.ctorIdx) u.att) u.mp.ctorIdx

def putRep (b : Bytes) (x : Rep) : Bytes :=
  let b := [x.phase.ctorIdx, x.cov, x.st, x.lo, x.hi, x.n, x.who, x.tok, x.pos, x.onward].foldl put b
  putNats (putList putWindow (putBool b x.wraps) x.src) x.adds

def putGc (b : Bytes) (g : Gc) : Bytes :=
  [g.todo, g.deleted, g.failed, g.uploads, g.aborted, g.order, g.retired].foldl putNats (put b g.phase.ctorIdx)

def putProc (b : Bytes) : Proc → Bytes
  | .arch a => put (put b 0) a
  | .comp => put b 1
  | .bf => put b 2

def putAction (b : Bytes) (a : Action) : Bytes :=
  let b := put (put b a.ctorIdx) (Action.outcome a).ctorIdx
  match a with
  | .archLoad n _ | .publish n _ | .gcClaim n _ | .compLoad n _ | .lateWrite n
  | .leaseAcquire n _ | .leaseRenew n _ | .leaseRelease n _ => put b n
  | .bfLoad lo hi _ => put (put b lo) hi
  | .record p _ | .putData p _ | .putIndex p _ | .getData p _ | .getIndex p _ | .srcGet p _ | .crash p => putProc b p
  | .mp p c _ => put (putProc b p) c.ctorIdx
  | _ => b

/-- The bytes of a normal form. `last` is part of it, as in the earlier
Quint model, so that the numbers of states can be compared. -/
def encode (i : Instance) (last : Option Action) (u : Used) (s : State) : Bytes :=
  let keys := (List.range (2 * i.bounds.attempts)).map (· + 1)
  let procs := i.bounds.archivers
  let g := s.ghost
  let b := [u.claims, u.faults, u.crashes, s.generation, s.coverage, s.start, s.seq, s.attempts, s.lease.owner,
    s.lease.token, s.lease.live.toNat, g.replacements, g.maxToken, g.minToken, g.fenced, g.fencedStale.toNat].foldl put
      (ByteArray.emptyWithCapacity 160)
  let b := match last with | none => put b 0 | some a => putAction (put b 1) a
  let b := putList putWindow b s.windows
  let b := keys.foldl (fun b k =>
    put (put (put (put b ((s.objects k).ctorIdx * 4 + (s.ledger k).ctorIdx)) (s.time k)) (match s.mpu k with | none => 0 | some n => n + 1))
      ((s.uploads k).toNat + 2 * (g.forgotten k).toNat + 4 * (g.strays k).toNat + 8 * (g.reclaimed k).toNat)) b
  let b := procs.foldl (fun b a =>
    let j := s.arch a
    putBool (put (put (put (put (put (putUpload b (s.up (.arch a))) j.idx) j.gen) j.tok) (s.resume a)) (s.held a)) (s.draining a)) b
  let b := put b (s.resume 0)
  let b := putRep (putRep (putUpload (putUpload b (s.up .comp)) (s.up .bf)) s.comp) s.bf
  let b := putNats (putNats (putGc b s.gc) s.late) g.lost
  putList (fun b (p : Nat × Nat) => put (put b p.1) p.2) b g.granted

structure Node where
  state : State
  used : Used
  /-- The steps to the state, the last first. -/
  path : List Action
  deriving Inhabited

/-- A question to a search: does a step exist for which `test` is true? -/
structure Ask where
  name : String
  test : Edge → Bool

structure Result where
  /-- The first step found for each question, with the steps to it. -/
  found : List (String × List Action)
  states : Nat
  transitions : Nat
  /-- The search ended because no state was left. -/
  complete : Bool

/-- The normal form without the last step: what decides the future. Two
states that differ only in it have the same successors, so the search
expands one of them. -/
def futureKey (i : Instance) (u : Used) (s : State) : Bytes := encode i none u s

/-- Searches breadth-first. Unless `all`, it stops when every question has an
answer; so "not found" means "does not exist" only when it is `complete`.
`countLast`: count states with their last step, as the Quint model did. -/
partial def explore (i : Instance) (asks : List Ask) (all : Bool) (countLast : Bool := false) : Result := Id.run do
  let start : Node := { state := normalize i.cfg i.bounds init, used := {}, path := [] }
  let mut seen : Std.HashSet Bytes := {}
  let mut counted : Std.HashSet Bytes := {}
  seen := seen.insert (futureKey i {} start.state)
  let mut level := #[start]
  let mut transitions := 0
  let mut states := 1
  let mut found : List (String × List Action) := []
  let mut open_ := asks
  while level.size > 0 do
    let mut next : Array Node := #[]
    -- The successors of a level are computed in parallel; the order of the
    -- results, and so the answer, does not depend on the number of cores.
    let chunk := max 64 (level.size / 64 + 1)
    let questions := open_
    let tasks := (List.range ((level.size + chunk - 1) / chunk)).map fun c =>
      let nodes := level.extract (c * chunk) ((c + 1) * chunk)
      Task.spawn fun _ => nodes.flatMap fun n =>
        ((successors i n.state n.used).map fun (a, u, s') =>
          let e : Edge := { inst := i, before := n.state, action := a, used := u, after := s' }
          let node : Node := { state := s', used := u, path := a :: n.path }
          (futureKey i u s', if countLast then encode i (some a) u s' else ByteArray.empty, node,
            (questions.filter fun (q : Ask) => q.test e).map fun (q : Ask) => q.name)).toArray
    for t in tasks do
      for (key, full, node, hits) in t.get do
        transitions := transitions + 1
        for name in hits do
          if open_.any (·.name = name) then
            found := (name, node.path.reverse) :: found
            open_ := open_.filter (·.name ≠ name)
        if !all && open_.isEmpty then
          return { found := found.reverse, states, transitions, complete := false }
        if countLast then
          if !counted.contains full then
            counted := counted.insert full
            states := states + 1
        if !seen.contains key then
          seen := seen.insert key
          next := next.push node
          if !countLast then states := states + 1
    level := next
  return { found := found.reverse, states, transitions, complete := true }

end Lifecycle.Check
