/-!
# Groups of series (ADR 0039, item 3)

`internal/seriesgroup` divides the series of a tenant by a decision tree. This
file proves that every series is in exactly one leaf, for the predicates of the
code and for a source that evaluates them, if the source treats the selector of
a node and its negation as complements.
-/

namespace VmtierGroups

/-- `seriesgroup.Node`: a leaf, or a predicate with the tree of the series for
which it is true and the tree of the others. -/
inductive Tree (Pred : Type) where
  | leaf
  | node (p : Pred) (with_ without : Tree Pred)

/-- `seriesgroup.Condition`: a predicate and whether it is negated. -/
structure Condition (Pred : Type) where
  pred : Pred
  negated : Bool

/-- `Node.Groups`: the conditions of each leaf, from the root. -/
def Tree.groups {Pred : Type} : Tree Pred → List (List (Condition Pred))
  | .leaf => [[]]
  | .node p a b =>
      a.groups.map (⟨p, false⟩ :: ·) ++ b.groups.map (⟨p, true⟩ :: ·)

/-- A source selects a series for a group if it does so for every condition.
This is itself a part of the assumption about the source (A-VM-2): the engine
does not evaluate the filters of a selector independently. That `sel` is a
function says that the answer does not change between the groups. -/
def selects {Pred Series : Type} (sel : Condition Pred → Series → Bool)
    (g : List (Condition Pred)) (s : Series) : Bool :=
  g.all (sel · s)

/-- The main part of the assumption about the source (A-VM-2): for each series, exactly one of
a predicate and its negation is true. -/
def Complementary {Pred Series : Type} (sel : Condition Pred → Series → Bool) : Prop :=
  ∀ p s, sel ⟨p, true⟩ s = !sel ⟨p, false⟩ s

private theorem countP_cons_map {Pred Series : Type} (sel : Condition Pred → Series → Bool)
    (c : Condition Pred) (s : Series) (gs : List (List (Condition Pred))) :
    (gs.map (c :: ·)).countP (selects sel · s) =
      if sel c s then gs.countP (selects sel · s) else 0 := by
  induction gs with
  | nil => simp
  | cons g gs ih =>
    simp only [List.map_cons, List.countP_cons, ih]
    cases h : sel c s <;> simp [selects, h]

/-- Every series is in exactly one group, whatever the tree. -/
theorem partition {Pred Series : Type} (sel : Condition Pred → Series → Bool)
    (h : Complementary sel) (t : Tree Pred) (s : Series) :
    t.groups.countP (selects sel · s) = 1 := by
  induction t with
  | leaf => simp [Tree.groups, selects]
  | node p a b iha ihb =>
    simp only [Tree.groups, List.countP_append, countP_cons_map, iha, ihb, h p s]
    cases sel ⟨p, false⟩ s <;> simp

/-- `seriesgroup.Merge`: a series is in the group of a node exactly if it is in one
of the groups of its two sides, and never in both. Siblings can therefore take
the place of their node and back, whatever the other groups are. -/
theorem siblings_merge {Pred Series : Type} (sel : Condition Pred → Series → Bool)
    (h : Complementary sel) (g : List (Condition Pred)) (p : Pred) (s : Series) :
    [g ++ [⟨p, false⟩], g ++ [⟨p, true⟩]].countP (selects sel · s) =
      [g].countP (selects sel · s) := by
  simp only [selects, List.countP_cons, List.countP_nil, List.all_append, List.all_cons,
    List.all_nil, Bool.and_true, h p s]
  cases g.all (sel · s) <;> cases sel ⟨p, false⟩ s <;> simp

/-- The predicate of the code: the value of `label` starts with one of the
prefixes. A label that a series does not have is empty. -/
structure Prefixes where
  label : String
  prefixes : List (List Char)

/-- `Group.Matches` for one condition. -/
def matches_ (c : Condition Prefixes) (s : String → List Char) : Bool :=
  (c.pred.prefixes.any (·.isPrefixOf (s c.pred.label))) != c.negated

theorem matches_complementary : Complementary matches_ := by
  intro p s
  simp [matches_]

/-- Every series is in exactly one group of the code. -/
theorem matches_partition (t : Tree Prefixes) (s : String → List Char) :
    t.groups.countP (selects matches_ · s) = 1 :=
  partition matches_ matches_complementary t s

/-- `Node.validate` refuses an empty prefix. A series without the label is
then never on the side of the prefixes. -/
theorem missing_label_is_without (p : Prefixes) (hne : ∀ x ∈ p.prefixes, x ≠ [])
    (s : String → List Char) (hs : s p.label = []) :
    matches_ ⟨p, false⟩ s = false := by
  have h : p.prefixes.any (·.isPrefixOf (s p.label)) = false := by
    rw [List.any_eq_false]
    intro x hx
    have := hne x hx
    cases x with
    | nil => contradiction
    | cons c cs => simp [hs]
  simp [matches_, h]

/-- The assumption is needed: a source that selects a series for a predicate
and for its negation, as the pinned VictoriaMetrics does for `x=~".*"` when `x` is
missing, has the series in two groups. -/
example : (Tree.node () .leaf .leaf).groups.countP
    (selects (fun _ (_ : Unit) => true) · ()) = 2 := by decide

/-- And a source that selects it for neither loses it, although the checks of
each group agree. -/
example : (Tree.node () .leaf .leaf).groups.countP
    (selects (fun _ (_ : Unit) => false) · ()) = 0 := by decide

end VmtierGroups
