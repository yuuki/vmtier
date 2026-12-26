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

/-! ## Groups that a query can leave out (ADR 0039, item 6) -/

/-- `seriesgroup.Values`: for some labels, the values that a series can have if
one alternative of a query matches it. -/
abbrev Values := String → Option (List (List Char))

/-- The series has one of the known values of every label. -/
def Values.Admits (known : Values) (s : String → List Char) : Prop :=
  ∀ l vs, known l = some vs → s l ∈ vs

/-- The part of the known values that is on one side of a node. -/
def Values.side (known : Values) (c : Condition Prefixes) : Values := fun l =>
  if l = c.pred.label then
    (known l).map (·.filter fun v => (c.pred.prefixes.any (·.isPrefixOf v)) != c.negated)
  else known l

/-- `Node.MayHold` for one alternative: the groups that are not left out. A side
of a node is left out if its label has known values and none is on that side. -/
def Tree.mayHold (known : Values) : Tree Prefixes → List (List (Condition Prefixes))
  | .leaf => [[]]
  | .node p a b =>
      (if known.side ⟨p, false⟩ p.label = some [] then []
        else (a.mayHold (known.side ⟨p, false⟩)).map (⟨p, false⟩ :: ·)) ++
      (if known.side ⟨p, true⟩ p.label = some [] then []
        else (b.mayHold (known.side ⟨p, true⟩)).map (⟨p, true⟩ :: ·))

private theorem admits_side {known : Values} {s : String → List Char}
    (h : known.Admits s) (c : Condition Prefixes) (hc : matches_ c s = true) :
    (known.side c).Admits s := by
  intro l vs hl
  unfold Values.side at hl
  split at hl
  · rename_i heq
    cases hk : known l with
    | none => simp [hk] at hl
    | some ws =>
      simp only [hk, Option.map_some, Option.some.injEq] at hl
      subst hl
      rw [List.mem_filter]
      refine ⟨h l ws hk, ?_⟩
      subst heq
      simpa [matches_] using hc
  · exact h l vs hl

private theorem side_nonempty {known : Values} {s : String → List Char}
    (h : known.Admits s) (c : Condition Prefixes) (hc : matches_ c s = true) :
    known.side c c.pred.label ≠ some [] := by
  intro he
  have := admits_side h c hc c.pred.label [] he
  simp at this

private theorem countP_side {c : Condition Prefixes} {s : String → List Char}
    (hc : matches_ c s = false) (q : Prop) [Decidable q] (gs : List (List (Condition Prefixes))) :
    (if q then [] else gs.map (c :: ·)).countP (selects matches_ · s) = 0 := by
  split
  · rfl
  · rw [countP_cons_map, hc]; rfl

/-- A series that a query can match keeps its group: exactly one group that is not
left out has it. -/
theorem mayHold_keeps (t : Tree Prefixes) (known : Values) (s : String → List Char)
    (h : known.Admits s) :
    (t.mayHold known).countP (selects matches_ · s) = 1 := by
  induction t generalizing known with
  | leaf => simp [Tree.mayHold, selects]
  | node p a b iha ihb =>
    have hp := matches_complementary p s
    simp only [Tree.mayHold, List.countP_append]
    cases hc : matches_ ⟨p, false⟩ s with
    | true =>
      rw [hc] at hp
      rw [countP_side hp, ite_eq_right (side_nonempty h ⟨p, false⟩ hc), countP_cons_map, hc,
        iha _ (admits_side h _ hc)]
      rfl
    | false =>
      rw [hc] at hp
      rw [countP_side hc, ite_eq_right (side_nonempty h ⟨p, true⟩ hp), countP_cons_map, hp,
        ihb _ (admits_side h _ hp)]
      rfl

/-- Only groups of the tree remain. -/
theorem mayHold_subset (t : Tree Prefixes) (known : Values) :
    ∀ g ∈ t.mayHold known, g ∈ t.groups := by
  induction t generalizing known with
  | leaf => simp [Tree.mayHold, Tree.groups]
  | node p a b iha ihb =>
    intro g hg
    simp only [Tree.mayHold, List.mem_append] at hg
    simp only [Tree.groups, List.mem_append, List.mem_map]
    rcases hg with hg | hg
    · split at hg
      · simp at hg
      · obtain ⟨x, hx, rfl⟩ := List.mem_map.mp hg
        exact .inl ⟨x, iha _ x hx, rfl⟩
    · split at hg
      · simp at hg
      · obtain ⟨x, hx, rfl⟩ := List.mem_map.mp hg
        exact .inr ⟨x, ihb _ x hx, rfl⟩

/-- A query is a list of alternatives, and a group is left out only if each of them
leaves it out. So a group that is left out has no series with the known values of any
alternative. That every series that the query matches has them is a premise about the
matcher, which is tested. An empty list leaves out every group; the code selects all
sources then. -/
theorem left_out_holds_no_match (t : Tree Prefixes) (query : List Values)
    (g : List (Condition Prefixes)) (hg : g ∈ t.groups)
    (out : ∀ known ∈ query, g ∉ t.mayHold known) (s : String → List Char)
    (hs : selects matches_ g s = true) : ∀ known ∈ query, ¬ known.Admits s := by
  intro known hk h
  have one := mayHold_keeps t known s h
  have ⟨g', hg', hs'⟩ := List.countP_pos_iff.mp (by omega : 0 < (t.mayHold known).countP (selects matches_ · s))
  have : g' = g := unique t s g' (mayHold_subset t known g' hg') hs' g hg hs
  exact out known hk (this ▸ hg')
where
  unique : ∀ (t : Tree Prefixes) (s : String → List Char) (x : List (Condition Prefixes)),
      x ∈ t.groups → selects matches_ x s = true → ∀ y ∈ t.groups, selects matches_ y s = true → x = y
    | .leaf, _, x, hx, _, y, hy, _ => by simp_all [Tree.groups]
    | .node p a b, s, x, hx, hxs, y, hy, hys => by
      have hp := matches_complementary p s
      simp only [Tree.groups, List.mem_append, List.mem_map] at hx hy
      rcases hx with ⟨x, hx, rfl⟩ | ⟨x, hx, rfl⟩ <;> rcases hy with ⟨y, hy, rfl⟩ | ⟨y, hy, rfl⟩ <;>
        simp only [selects, List.all_cons, Bool.and_eq_true] at hxs hys
      · rw [unique a s x hx hxs.2 y hy hys.2]
      · rw [hp, hxs.1] at hys; simp at hys
      · rw [hp, hys.1] at hxs; simp at hxs
      · rw [unique b s x hx hxs.2 y hy hys.2]

/-- The decision must look at every alternative: with only the first one, the group
of a series that the second matches is left out. -/
example :
    let t : Tree Prefixes := .node ⟨"n", [['a']]⟩ .leaf .leaf
    let first : Values := fun l => if l = "n" then some [['a']] else none
    let second : Values := fun l => if l = "n" then some [['b']] else none
    (t.mayHold first).length = 1 ∧ (t.mayHold second).length = 1 ∧
      ¬ (t.mayHold first).any (selects matches_ · fun _ => ['b']) := by decide

/-! ## Packs that a query can leave out (ADR 0039, item 6) -/

/-- `catalog.NamesOf`: the smallest and the largest name of the series of a pack. -/
def namesOf {Name : Type} (le : Name → Name → Bool) : List Name → Option (Name × Name)
  | [] => none
  | n :: rest => match namesOf le rest with
    | none => some (n, n)
    | some (lo, hi) => some (if le n lo then n else lo, if le hi n then n else hi)

/-- `NameRange.mayHold`: a range that is not recorded can have every name. -/
def rangeMayHold {Name : Type} (le : Name → Name → Bool) (range : Option (Name × Name))
    (known : List Name) : Bool :=
  match range with
  | none => true
  | some (lo, hi) => known.any fun n => le lo n && le n hi

/-- The order of the names, that of their bytes, is total and transitive. -/
structure Order {Name : Type} (le : Name → Name → Bool) : Prop where
  total : ∀ a b, le a b = true ∨ le b a = true
  trans : ∀ a b c, le a b = true → le b c = true → le a c = true

theorem namesOf_bounds {Name : Type} {le : Name → Name → Bool} (o : Order le) :
    ∀ (names : List Name) (lo hi : Name), namesOf le names = some (lo, hi) →
      ∀ n ∈ names, le lo n = true ∧ le n hi = true
  | [], _, _, h, _, _ => by simp [namesOf] at h
  | x :: rest, lo, hi, h, n, hn => by
    have refl : ∀ a, le a a = true := fun a => (o.total a a).elim id id
    unfold namesOf at h
    cases hr : namesOf le rest with
    | none =>
      have : rest = [] := by
        cases rest with
        | nil => rfl
        | cons y ys =>
          unfold namesOf at hr
          split at hr <;> simp at hr
      subst this
      simp only [hr, Option.some.injEq, Prod.mk.injEq] at h
      simp only [List.mem_singleton] at hn
      obtain ⟨rfl, rfl⟩ := h
      subst hn
      exact ⟨refl _, refl _⟩
    | some r =>
      obtain ⟨l, u⟩ := r
      simp only [hr, Option.some.injEq, Prod.mk.injEq] at h
      obtain ⟨rfl, rfl⟩ := h
      have ih := namesOf_bounds o rest l u hr
      rcases List.mem_cons.mp hn with rfl | hn
      · constructor
        · split
          · exact refl _
          · rename_i h'; exact (o.total n l).resolve_left h'
        · split
          · exact refl _
          · rename_i h'; exact (o.total u n).resolve_left h'
      · have ⟨hl, hu⟩ := ih n hn
        constructor
        · split
          · rename_i h'; exact o.trans _ _ _ h' hl
          · exact hl
        · split
          · rename_i h'; exact o.trans _ _ _ hu h'
          · exact hu

/-- A pack whose range excludes the known names has no series with one of them. -/
theorem range_excludes {Name : Type} {le : Name → Name → Bool} (o : Order le)
    (names known : List Name) (out : rangeMayHold le (namesOf le names) known = false) :
    ∀ n ∈ names, n ∉ known := by
  intro n hn hk
  cases h : namesOf le names with
  | none => simp [h, rangeMayHold] at out
  | some r =>
    obtain ⟨lo, hi⟩ := r
    have ⟨hl, hu⟩ := namesOf_bounds o names lo hi h n hn
    simp only [h, rangeMayHold, List.any_eq_false] at out
    exact out n hk (by simp [hl, hu])

/-- `catalog.NamesOf` with its limit: a pack with a name that is too long has no
recorded range. -/
def recorded {Name : Type} (le : Name → Name → Bool) (short : Name → Bool)
    (names : List Name) : Option (Name × Name) :=
  if names.all short then namesOf le names else none

/-- `queryNames`: an alternative lists its names or not (`none`). The names of a query
are known only if it has alternatives and each of them lists its names. -/
def queryNames {Name : Type} (query : List (Option (List Name))) : Option (List Name) :=
  if query.all (·.isSome) && !query.isEmpty then some (query.flatMap (·.getD [])) else none

/-- `leaveOutPacks` for one pack. -/
def packMayHold {Name : Type} (le : Name → Name → Bool) (range : Option (Name × Name))
    (query : List (Option (List Name))) : Bool :=
  match queryNames query with
  | none => true
  | some known => rangeMayHold le range known

/-- If a pack is left out, every alternative of the query lists its names, and no
series of the pack has one of them. That a series that an alternative matches has one
of its listed names is a premise about the matcher, which is tested. -/
theorem left_out_pack_holds_no_match {Name : Type} {le : Name → Name → Bool} (o : Order le)
    (short : Name → Bool) (names : List Name) (query : List (Option (List Name)))
    (out : packMayHold le (recorded le short names) query = false) :
    ∀ alternative ∈ query, ∃ known, alternative = some known ∧ ∀ n ∈ names, n ∉ known := by
  intro alternative ha
  unfold packMayHold queryNames at out
  split at out
  · simp at out
  · rename_i known hq
    split at hq
    · rename_i hall
      simp only [Option.some.injEq] at hq
      subst hq
      simp only [Bool.and_eq_true, List.all_eq_true] at hall
      obtain ⟨listed, rfl⟩ := Option.isSome_iff_exists.mp (hall.1 alternative ha)
      refine ⟨listed, rfl, fun n hn hk => ?_⟩
      unfold recorded at out
      split at out
      · exact range_excludes o names _ out n hn (List.mem_flatMap.mpr ⟨_, ha, hk⟩)
      · simp [rangeMayHold] at out
    · simp at hq

/-- An alternative that does not list its names keeps every pack. -/
example : packMayHold Nat.ble (recorded Nat.ble (fun _ => true) [2, 3]) [some [5], none] = true ∧
    packMayHold Nat.ble (recorded Nat.ble (fun _ => true) [2, 3]) [some [5], some [1]] = false := by
  decide

end VmtierGroups
