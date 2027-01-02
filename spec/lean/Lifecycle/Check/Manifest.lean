import Lifecycle.Check.Replay
import Lifecycle.Check.Situations
import Lifecycle.Check.Explore
import Lifecycle.Check.Sample
import Lifecycle.Check.Instances

/-!
# The checks of `specs/checks.json`

One search of an instance answers every check of it. `pass`: no reachable
state or step breaks the property; `violation`: one does; `reachable`: one is
in the situation.
-/

namespace Lifecycle.Check

open Lean (Json)

structure Check where
  main : String
  property : String
  expect : String

def parseManifest (j : Json) : Parse (List Check) := do
  let all ← (← (← j.getObjVal? "checks").getArr?).toList.filterMapM fun c => do
    if (← (← c.getObjVal? "spec").getStr?) ≠ specName then return none
    let expect ← (← c.getObjVal? "expect").getStr?
    return some { main := ← (← c.getObjVal? "main").getStr?, property := ← (← c.getObjVal? "property").getStr?
                  expect }
  if all.isEmpty then throw s!"the manifest has no check of {specName}"
  return all

def Check.ask (c : Check) : Parse Ask := do
  let name := s!"{c.expect} {c.property}"
  if c.expect = "reachable" then
    let some p := situationNamed c.property | throw s!"no situation {c.property}"
    return ⟨name, p⟩
  if c.expect ≠ "pass" ∧ c.expect ≠ "violation" then throw s!"{c.main} {c.property}: unknown expectation {c.expect}"
  let ps := propertiesNamed c.property
  if ps.isEmpty then throw s!"no property {c.property}"
  return ⟨name, fun e => (firstBroken ps e).isSome⟩

def showAction (a : Action) : String :=
  let t := stepOf init a (observe {} 0 [] init)
  t.name ++ (if t.who = 0 then "" else s!" {t.who}") ++ (match t.outcome with | some o => s!" {o}" | none => "")
    ++ (match a with | .gcClaim t _ => s!" (time {t})" | .bfLoad lo hi _ => s!" [{lo}, {hi})" | .lateWrite i => s!" {i}" | _ => "")

structure Verdict where
  ok : Bool
  text : String

/-- Checks one instance. -/
def checkInstance (name : String) (cs : List Check) : Parse (List Verdict) := do
  let some i := instanceNamed name | throw s!"no instance {name}"
  let asks ← cs.mapM fun c => c.ask
  let r := explore i asks (all := false)
  return (cs.zip asks).map fun (c, a) =>
    let size := s!"{r.states} states, {r.transitions} steps"
    match c.expect, r.found.find? (·.1 = a.name) with
    | "pass", none =>
      -- The search stops early only when every question has an answer.
      if r.complete then ⟨true, s!"{name} {c.property}: holds in every reachable state ({size})"⟩
      else ⟨false, s!"{name} {c.property}: the search did not end"⟩
    | "pass", some (_, path) => ⟨false, s!"{name} {c.property}: broken by {"; ".intercalate (path.map showAction)}"⟩
    | e, some (_, path) => ⟨true, s!"{name} {c.property}: {if e = "violation" then "broken as expected" else "reached"} after {path.length} steps"⟩
    | e, none => ⟨false, s!"{name} {c.property}: expected {e}, and no reachable step shows it ({size})"⟩

end Lifecycle.Check
