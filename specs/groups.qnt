// -*- mode: Bluespec; -*-
/**
 * How the archiver builds one window from groups of series:
 * buildVerifiedPacks (internal/archive/groups.go), the decision trees of
 * internal/seriesgroup and stageVerifiedPacks (internal/archive/pipeline.go).
 *
 * ADR 0039, item 3: the groups of a window are exported and verified one after
 * the other. A group that exceeds a limit is split and its parts take its
 * place. The window is published only with the verified packs of every group.
 *
 * The tree is its set of leaves, and a leaf is its set of series. That the
 * leaves of a real tree divide the series, also after a split, is proved in
 * spec/lean/VmtierGroups.lean under the assumption A-VM-2. Here a split
 * takes any two nonempty parts.
 *
 * A pack is the series that it holds; `id` tells packs of equal content apart.
 * An export emits packs before the group is verified, so a group can fail with
 * packs that were uploaded. Those must not be published. Upload, read-back, the
 * ledger and the publication transaction are the subject of lifecycle.qnt.
 *
 * The split points outlive an attempt (ADR 0039: a retry makes progress), and
 * the packs of an attempt do not.
 */
module groups {
  // The series of the window.
  const SERIES: Set[int]
  // Bound on the packs that are ever built.
  const MAX_PACKS: int

  // Switches that are true in the implementation.
  // The window is published only when no group is left.
  const PUBLISH_NEEDS_ALL: bool
  // The packs of a group that is split are dropped.
  const SPLIT_DROPS_PACKS: bool
  // Both parts of a split take the place of the group.
  const SPLIT_KEEPS_BOTH: bool
  // A new attempt starts without the packs of the one before.
  const RETRY_DROPS_PACKS: bool

  type Pack = { id: int, series: Set[int] }

  // The leaves of the tree of the stream.
  var tree: Set[Set[int]]
  // The groups of this attempt that are not verified yet, without `current`.
  var todo: Set[Set[int]]
  // The packs of the verified groups of this attempt.
  var kept: Set[Pack]
  // The group that is being exported, and the packs that it emitted.
  var building: bool
  var current: Set[int]
  var emitted: Set[Pack]
  var packs: int
  // The packs of the committed window.
  var published: bool
  var window: Set[Pack]

  def seriesOf(ps: Set[Pack]): Set[int] = ps.map(p => p.series).flatten()

  action keepWindow = all { published' = published, window' = window }

  action init = all {
    tree' = Set(SERIES),
    todo' = Set(SERIES),
    kept' = Set(),
    building' = false,
    current' = Set(),
    emitted' = Set(),
    packs' = 0,
    published' = false,
    window' = Set(),
  }

  // The archiver starts the export of the next group.
  action start(g: Set[int]): bool = all {
    not(published), not(building), todo.contains(g),
    building' = true, current' = g, emitted' = Set(),
    todo' = todo.exclude(Set(g)),
    tree' = tree, kept' = kept, packs' = packs, keepWindow,
  }

  // The export emits a pack with some series of the group.
  action emit(part: Set[int]): bool = all {
    building, packs < MAX_PACKS,
    part.size() > 0, part.subseteq(current.exclude(seriesOf(emitted))),
    packs' = packs + 1,
    emitted' = emitted.union(Set({ id: packs + 1, series: part })),
    tree' = tree, todo' = todo, kept' = kept, building' = building, current' = current, keepWindow,
  }

  // The checks against the source agree: the packs hold the whole group.
  action verify = all {
    building, seriesOf(emitted) == current,
    kept' = kept.union(emitted),
    building' = false, current' = Set(), emitted' = Set(),
    tree' = tree, todo' = todo, packs' = packs, keepWindow,
  }

  // The group exceeds a limit, before or after it emitted packs.
  action split(part: Set[int]): bool = all {
    building, part.size() > 0, part.subseteq(current), part != current,
    val rest = current.exclude(part)
    val parts = if (SPLIT_KEEPS_BOTH) Set(part, rest) else Set(part)
    all {
      tree' = tree.exclude(Set(current)).union(parts),
      todo' = todo.union(parts),
    },
    kept' = if (SPLIT_DROPS_PACKS) kept else kept.union(emitted),
    building' = false, current' = Set(), emitted' = Set(),
    packs' = packs, keepWindow,
  }

  // The attempt ends with any other error or a crash; the next one starts with
  // the groups of the tree. A crash also loses the tree (`forget`).
  action abandon(forget: bool): bool = all {
    not(published),
    val leaves = if (forget) Set(SERIES) else tree
    all { tree' = leaves, todo' = leaves },
    kept' = if (RETRY_DROPS_PACKS) Set() else kept,
    building' = false, current' = Set(), emitted' = Set(),
    packs' = packs, keepWindow,
  }

  // The catalog transaction.
  action publish = all {
    not(published), not(building),
    PUBLISH_NEEDS_ALL implies todo == Set(),
    published' = true, window' = kept,
    tree' = tree, todo' = todo, kept' = kept, building' = building, current' = current, emitted' = emitted, packs' = packs,
  }

  action done = all {
    published,
    tree' = tree, todo' = todo, kept' = kept, building' = building, current' = current, emitted' = emitted, packs' = packs, keepWindow,
  }

  action step = any {
    { nondet g = oneOf(SERIES.powerset()) start(g) },
    { nondet part = oneOf(SERIES.powerset()) emit(part) },
    verify,
    { nondet part = oneOf(SERIES.powerset()) split(part) },
    { nondet forget = oneOf(Set(false, true)) abandon(forget) },
    publish,
    done,
  }

  // S-GROUP-2: a published window has every series, and each in one pack only.
  val EverySeriesPublishedOnce =
    published implies SERIES.forall(s => window.filter(p => p.series.contains(s)).size() == 1)

  // The groups of the tree always divide the series.
  val TreeDividesSeries = and {
    tree.flatten() == SERIES,
    tree.forall(a => tree.forall(b => a == b or a.intersect(b) == Set())),
  }

  // During an attempt, the verified packs and the groups that are left have
  // every series once.
  val AttemptAccountsForEverySeries = and {
    seriesOf(kept).union(todo.flatten()).union(current) == SERIES,
    seriesOf(kept).intersect(todo.flatten().union(current)) == Set(),
  }

  val Safety = and { EverySeriesPublishedOnce, TreeDividesSeries, AttemptAccountsForEverySeries }

  // Witnesses: the model reaches these states, so each is expected to fail.
  val NeverPublishedFromGroups = not(published and tree.size() == SERIES.size())
  val NeverSplitAfterUpload = not(published and packs > window.size() and tree.size() > 1)
}

module groups_impl {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = true).*
}

// The window is published while a group is left.
module groups_partial {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = false, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = true).*
}

// The packs of a group that was too large are published with those of its parts.
module groups_keep_split_packs {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = false, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = true).*
}

// A split loses one of its parts.
module groups_lose_part {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = false, RETRY_DROPS_PACKS = true).*
}

// A retry keeps the packs of the failed attempt.
module groups_keep_attempt {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = false).*
}
