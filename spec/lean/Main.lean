import Lifecycle.Check.Manifest
import Lifecycle.Check.Controls

/-!
# `lifecycle`: the finite checks and the traces

Run from `spec/lean`, for example `lake exe lifecycle check ../../specs/checks.json`.
A proof needs none of this; `lake build` checks the proofs.
-/

open Lifecycle Lifecycle.Check

def usage : String := "usage:
  lifecycle check MANIFEST [--shard I/N] [--only TEXT]
      the finite checks of the manifest, one search for each instance
  lifecycle count INSTANCE...
      the reachable states of an instance, counted as the Quint model did
  lifecycle find INSTANCE NAME [--lean]
      the shortest run to a broken property or to a situation
  lifecycle generate INSTANCE --out DIR [--traces N] [--steps N] [--seed N] [--uniform]
      random runs, one trace file each
  lifecycle witnesses MANIFEST DIR [--write]
      the kept traces: each reaches its situation; --write makes the missing ones
  lifecycle replay FILE...
      traces that the code recorded: each must be a run of the model
  lifecycle controls DIR
      damages every kept trace in every step; the replay must refuse each"

def die {α : Type} (why : String) : IO α := throw (IO.userError why)

def get {α : Type} (what : String) : Except String α → IO α
  | .ok a => pure a
  | .error e => die s!"{what}: {e}"

def readJson (file : System.FilePath) : IO Lean.Json := do
  get file.toString (Lean.Json.parse (← IO.FS.readFile file))

def instanceOf (name : String) : IO Instance :=
  match instanceNamed name with
  | some i => pure i
  | none => die s!"no instance {name}"

/-- Splits the arguments into positional ones, options and flags. -/
def options (flags : List String) : List String → IO (List String × List (String × String))
  | [] => pure ([], [])
  | a :: rest => do
    if flags.contains a then
      let (ps, os) ← options flags rest
      return (ps, (a, "") :: os)
    if a.startsWith "--" then
      match rest with
      | v :: rest =>
        let (ps, os) ← options flags rest
        return (ps, (a, v) :: os)
      | [] => die s!"{a} needs a value"
    let (ps, os) ← options flags rest
    return (a :: ps, os)

def known (names : List String) (os : List (String × String)) : IO Unit :=
  for (n, _) in os do
    unless names.contains n do die s!"unknown option {n}\n{usage}"

def natOption (os : List (String × String)) (name : String) (default : Nat) : IO Nat :=
  match os.lookup name with
  | none => pure default
  | some v => match v.toNat? with
    | some n => pure n
    | none => die s!"{name} {v} is not a number"

def check (args : List String) : IO UInt32 := do
  let (ps, os) ← options [] args
  known ["--shard", "--only"] os
  let [file] := ps | die usage
  let all ← get file (parseManifest (← readJson file))
  let names := (all.map (·.main)).eraseDups.filter fun n =>
    match os.lookup "--only" with | some t => (n.splitOn t).length > 1 | none => true
  let names ← match os.lookup "--shard" with
    | none => pure names
    | some v => match (v.splitOn "/").map String.toNat? with
      | [some i, some n] =>
        if 1 ≤ i ∧ i ≤ n then pure ((names.zipIdx.filter fun x => x.2 % n = i - 1).map (·.1)) else die s!"--shard {v}"
      | _ => die s!"--shard {v} is not I/N"
  if names.isEmpty then die "no check selected"
  let mut failed := 0
  let mut count := 0
  for n in names do
    let t0 ← IO.monoMsNow
    let vs ← get n (checkInstance n (all.filter (·.main = n)))
    for v in vs do
      IO.println s!"{if v.ok then "ok  " else "FAIL"} {v.text}"
      count := count + 1
      unless v.ok do failed := failed + 1
    IO.println s!"     {n}: {(← IO.monoMsNow) - t0} ms"
    (← IO.getStdout).flush
  IO.println s!"{count} checks of {names.length} instances, {failed} failed"
  return if failed = 0 then 0 else 1

def count (args : List String) : IO UInt32 := do
  for n in args do
    let r := explore (← instanceOf n) [] (all := true) (countLast := true)
    IO.println s!"{n}: {r.states} states, {r.transitions} steps"
    (← IO.getStdout).flush
  return 0

/-- The question that a name stands for: a situation, or a broken property. -/
def askNamed (name : String) : IO Ask := do
  if let some p := situationNamed name then return ⟨name, p⟩
  let ps := propertiesNamed name
  if ps.isEmpty then die s!"no situation or property {name}"
  return ⟨name, fun e => (firstBroken ps e).isSome⟩

def find (args : List String) : IO UInt32 := do
  let (ps, os) ← options ["--lean"] args
  known ["--lean"] os
  let [inst, name] := ps | die usage
  let i ← instanceOf inst
  let r := explore i [← askNamed name] (all := false)
  match r.found with
  | (_, path) :: _ =>
    if os.isEmpty then
      for a in path do IO.println (showAction a)
    else
      for a in concrete i.cfg (runOf i path) do IO.println (((reprStr a).replace "Lifecycle.Action" "").replace "Lifecycle.Outcome" "" |>.replace "Lifecycle.Proc" "" |>.replace "Lifecycle.MpCall" "")
    return 0
  | [] =>
    IO.println s!"{inst}: no reachable step shows {name}"
    return 1

def writeTrace (dir : System.FilePath) (name : String) (i : Instance) (run : List Edge) (seed note : String) : IO Unit := do
  IO.FS.createDirAll dir
  IO.FS.writeFile (dir / s!"{name}.json") (((Trace.ofRun i run).toJson seed note).pretty ++ "\n")

def generate (args : List String) : IO UInt32 := do
  let (ps, os) ← options ["--uniform"] args
  known ["--uniform", "--out", "--traces", "--steps", "--seed"] os
  let some out := os.lookup "--out" | die usage
  let n ← natOption os "--traces" 10
  let steps ← natOption os "--steps" 40
  let seed ← natOption os "--seed" 24301
  if ps.isEmpty ∨ n = 0 then die usage
  for name in ps do
    let i ← instanceOf name
    let mut reached : List String := []
    for k in List.range n do
      let run := sample i (os.lookup "--uniform").isNone steps (seed * 1000003 + k)
      for e in run do
        if let some p := firstBroken properties e then die s!"{name}: the model itself breaks {p} (seed {seed}, trace {k})"
        for (s, p) in situations do
          if !reached.contains s && p e then reached := s :: reached
      writeTrace out s!"{name}-{seed}-{k}" i run (toString seed) ""
    IO.println s!"{name}: {n} traces of at most {steps} steps; they reach {reached.length} situations"
  return 0

def parseFile (file : System.FilePath) : IO (Except String Trace) := do
  return parseTrace (← readJson file)

/-- A kept trace is a run of its instance, and its last step is the
situation that its name says. -/
def checkWitness (file : System.FilePath) (c : Check) : IO (Option String) := do
  let i ← instanceOf c.main
  let some p := situationNamed c.property | die s!"no situation {c.property}"
  match ← parseFile file with
  | .error e => return some e
  | .ok t =>
    if t.main ≠ c.main then return some s!"it is a run of {t.main}"
    if (t.windows, t.batch, t.target, t.multipart, t.lease)
        ≠ (i.bounds.windows, i.cfg.batch, i.cfg.target, i.cfg.multipart, i.cfg.lease) then
      return some s!"its parameters are not the ones of {c.main}"
    match replay t (some i) with
    | .error e => return some e
    | .ok r => return if p r.last then none else some s!"its last step is not {c.property}"

def witnesses (args : List String) : IO UInt32 := do
  let (ps, os) ← options ["--write"] args
  known ["--write"] os
  let [file, dir] := ps | die usage
  let cs := (← get file (parseManifest (← readJson file))).filter (·.expect = "reachable")
  let nameOf (c : Check) := s!"witness-{c.main}-{c.property}"
  let mut failed := 0
  for c in cs do
    let path := System.FilePath.mk dir / s!"{nameOf c}.json"
    if !(← path.pathExists) && !os.isEmpty then
      let i ← instanceOf c.main
      match (explore i [← askNamed c.property] (all := false)).found with
      | (_, as) :: _ =>
        writeTrace dir (nameOf c) i (runOf i as) "" s!"reaches the situation that {c.property} denies"
        IO.println s!"wrote {path}"
      | [] => IO.println s!"FAIL {nameOf c}: no reachable step shows it"; failed := failed + 1; continue
    if !(← path.pathExists) then
      IO.println s!"FAIL {nameOf c}: the kept trace is missing"
      failed := failed + 1
    else if let some e ← checkWitness path c then
      IO.println s!"FAIL {nameOf c}: {e}"
      failed := failed + 1
  for f in ← System.FilePath.readDir dir do
    if f.fileName.startsWith "witness-" && !cs.any fun c => f.fileName = nameOf c ++ ".json" then
      IO.println s!"FAIL {f.fileName}: no check of the manifest names it"
      failed := failed + 1
  IO.println s!"{cs.length} kept traces, {failed} failed"
  return if failed = 0 then 0 else 1

def replayFiles (files : List String) : IO UInt32 := do
  if files.isEmpty then die "no trace to replay"
  let mut failed := 0
  let mut steps := 0
  let mut compared := 0
  for f in files do
    match (← parseFile f).bind (replay ·) with
    | .ok r => steps := steps + r.steps; compared := compared + r.compared
    | .error e => IO.println s!"FAIL {f}: {e}"; failed := failed + 1
  IO.println s!"{files.length} traces, {steps} steps, {compared} states compared, {failed} traces rejected"
  return if failed = 0 then 0 else 1

def checkControls (args : List String) : IO UInt32 := do
  let [dir] := args | die usage
  let files := (← System.FilePath.readDir dir).filter fun f => f.fileName.endsWith ".json"
  if files.isEmpty then die s!"no trace in {dir}"
  let work ← files.mapM fun f => do
    let t ← get f.fileName (← parseFile f.path)
    return (f.fileName, Task.spawn fun _ => controls t (instanceNamed t.main))
  let mut tried := 0
  let mut accepted := 0
  for (name, task) in work do
    let r := task.get
    tried := tried + r.tried
    accepted := accepted + r.accepted.length
    for what in r.accepted do IO.println s!"FAIL {name}: accepted with a wrong {what}"
  IO.println s!"{files.size} traces, {tried} damaged versions, {accepted} accepted"
  return if accepted = 0 then 0 else 1

def main (args : List String) : IO UInt32 := do
  try
    match args with
    | "check" :: rest => check rest
    | "count" :: rest => count rest
    | "find" :: rest => find rest
    | "generate" :: rest => generate rest
    | "witnesses" :: rest => witnesses rest
    | "controls" :: rest => checkControls rest
    | "replay" :: rest => replayFiles rest
    | _ => IO.eprintln usage; return 2
  catch e =>
    IO.eprintln s!"lifecycle: {e}"
    return 2
