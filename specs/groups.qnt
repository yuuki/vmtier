// -*- mode: Bluespec; -*-
/**
 * How the archiver builds one window from groups of series:
 * buildVerifiedPacks (internal/archive/groups.go), the decision trees of
 * internal/seriesgroup and stageVerifiedPacks (internal/archive/pipeline.go).
 *
 * ADR 0039, item 3: the groups of a window are exported and verified one after
 * the other. A group that exceeds a limit is split and its parts take its
 * place. Small groups that are the parts of one node are merged again. The window
 * is published only with the verified packs of every group.
 *
 * The tree is its set of leaves, and a leaf is its set of series. That the
 * leaves of a real tree divide the series, also after a split, is proved in
 * spec/lean/VmtierGroups.lean under the assumption A-VM-2. Here a split
 * takes any two nonempty parts, and a merge any two groups: siblings_merge in the
 * same file proves that the parts of a node together are the group of the node.
 *
 * A pack is the series that it holds; `id` tells packs of equal content apart.
 * An export emits packs before the group is verified, so a group can fail with
 * packs that were uploaded. Those must not be published. Upload, read-back, the
 * ledger and the publication transaction are the subject of lifecycle.qnt.
 *
 * Small packs of verified groups wait in memory and become one pack before their
 * upload, so that a window has fewer objects. `flush` is the upload of a pack
 * that waited; an upload that fails ends the attempt.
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
  // A group is merged only while this attempt has not verified it.
  const MERGE_NEEDS_UNVERIFIED: bool
  // Only packs of verified groups are joined into one.
  const JOIN_NEEDS_VERIFIED: bool
  // A joined pack takes the place of both packs.
  const JOIN_REPLACES: bool
  // The window is published only when no verified pack waits for its upload.
  const PUBLISH_NEEDS_FLUSH: bool

  type Pack = { id: int, series: Set[int] }

  // The leaves of the tree of the stream.
  var tree: Set[Set[int]]
  // The groups of this attempt that are not verified yet, without `current`.
  var todo: Set[Set[int]]
  // The uploaded packs of the verified groups of this attempt.
  var kept: Set[Pack]
  // The packs of verified groups that are in memory only.
  var waiting: Set[Pack]
  // The group that is being exported, and the packs that it emitted.
  var building: bool
  var current: Set[int]
  var emitted: Set[Pack]
  var packs: int
  // Two groups were merged.
  var merged: bool
  // Two packs became one.
  var joined: bool
  // The packs of the committed window.
  var published: bool
  var window: Set[Pack]

  def seriesOf(ps: Set[Pack]): Set[int] = ps.map(p => p.series).flatten()

  action keepWindow = all { published' = published, window' = window }

  action init = all {
    tree' = Set(SERIES),
    todo' = Set(SERIES),
    kept' = Set(),
    waiting' = Set(),
    building' = false,
    current' = Set(),
    emitted' = Set(),
    packs' = 0,
    merged' = false,
    joined' = false,
    published' = false,
    window' = Set(),
  }

  // The archiver starts the export of the next group.
  action start(g: Set[int]): bool = all {
    not(published), not(building), todo.contains(g),
    building' = true, current' = g, emitted' = Set(),
    todo' = todo.exclude(Set(g)),
    tree' = tree, kept' = kept, packs' = packs, merged' = merged, joined' = joined, waiting' = waiting, keepWindow,
  }

  // The export emits a pack with some series of the group.
  action emit(part: Set[int]): bool = all {
    building, packs < MAX_PACKS,
    part.size() > 0, part.subseteq(current.exclude(seriesOf(emitted))),
    packs' = packs + 1,
    emitted' = emitted.union(Set({ id: packs + 1, series: part })),
    tree' = tree, todo' = todo, kept' = kept, building' = building, current' = current, merged' = merged, joined' = joined, waiting' = waiting, keepWindow,
  }

  // The checks against the source agree: the packs hold the whole group. All of
  // them were uploaded, or all but one.
  action verify(held: Set[Pack]): bool = all {
    building, seriesOf(emitted) == current,
    held.size() <= 1, held.subseteq(emitted),
    kept' = kept.union(emitted.exclude(held)), waiting' = waiting.union(held),
    building' = false, current' = Set(), emitted' = Set(),
    tree' = tree, todo' = todo, packs' = packs, merged' = merged, joined' = joined, keepWindow,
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
    packs' = packs, merged' = merged, joined' = joined, waiting' = waiting, keepWindow,
  }

  // Two groups become one again: before their export, when the groups of this
  // attempt prove smaller than expected, or for the next attempt or window. An
  // attempt that has just begun has verified nothing.
  action merge(a: Set[int], b: Set[int]): bool = all {
    not(published), not(building), a != b,
    tree.contains(a), tree.contains(b),
    MERGE_NEEDS_UNVERIFIED implies (todo.contains(a) and todo.contains(b)),
    tree' = tree.exclude(Set(a, b)).union(Set(a.union(b))),
    todo' = todo.exclude(Set(a, b)).union(Set(a.union(b))),
    merged' = true,
    joined' = joined,
    kept' = kept, building' = building, current' = current, emitted' = emitted, packs' = packs, waiting' = waiting, keepWindow,
  }

  // Two packs that wait become one.
  action join(a: Pack, b: Pack): bool = all {
    not(published), packs < MAX_PACKS, a != b,
    waiting.contains(a),
    if (JOIN_NEEDS_VERIFIED) waiting.contains(b) else waiting.union(emitted).contains(b),
    val both = { id: packs + 1, series: a.series.union(b.series) }
    waiting' = (if (JOIN_REPLACES) waiting.exclude(Set(a, b)) else waiting.exclude(Set(a))).union(Set(both)),
    kept' = kept,
    packs' = packs + 1,
    joined' = true,
    tree' = tree, todo' = todo, building' = building, current' = current, emitted' = emitted, merged' = merged, keepWindow,
  }

  // A pack that waited is uploaded and read back.
  action flush(p: Pack): bool = all {
    not(published), waiting.contains(p),
    waiting' = waiting.exclude(Set(p)), kept' = kept.union(Set(p)),
    tree' = tree, todo' = todo, building' = building, current' = current, emitted' = emitted, packs' = packs, merged' = merged, joined' = joined, keepWindow,
  }

  // The attempt ends with any other error or a crash; the next one starts with
  // the groups of the tree. A crash also loses the tree (`forget`).
  action abandon(forget: bool): bool = all {
    not(published),
    val leaves = if (forget) Set(SERIES) else tree
    all { tree' = leaves, todo' = leaves },
    kept' = if (RETRY_DROPS_PACKS) Set() else kept,
    waiting' = if (RETRY_DROPS_PACKS) Set() else waiting,
    building' = false, current' = Set(), emitted' = Set(),
    packs' = packs, merged' = merged, joined' = joined, keepWindow,
  }

  // The catalog transaction.
  action publish = all {
    not(published), not(building),
    PUBLISH_NEEDS_ALL implies todo == Set(),
    PUBLISH_NEEDS_FLUSH implies waiting == Set(),
    published' = true, window' = kept,
    tree' = tree, todo' = todo, kept' = kept, building' = building, current' = current, emitted' = emitted, packs' = packs, merged' = merged, joined' = joined, waiting' = waiting,
  }

  action done = all {
    published,
    tree' = tree, todo' = todo, kept' = kept, building' = building, current' = current, emitted' = emitted, packs' = packs, merged' = merged, joined' = joined, waiting' = waiting, keepWindow,
  }

  action step = any {
    { nondet g = oneOf(SERIES.powerset()) start(g) },
    { nondet part = oneOf(SERIES.powerset()) emit(part) },
    { nondet held = oneOf(emitted.powerset()) verify(held) },
    { nondet part = oneOf(SERIES.powerset()) split(part) },
    { nondet a = oneOf(SERIES.powerset()) nondet b = oneOf(SERIES.powerset()) merge(a, b) },
    { nondet a = oneOf(waiting) nondet b = oneOf(waiting.union(emitted)) join(a, b) },
    { nondet p = oneOf(waiting) flush(p) },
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
    seriesOf(kept.union(waiting)).union(todo.flatten()).union(current) == SERIES,
    seriesOf(kept.union(waiting)).intersect(todo.flatten().union(current)) == Set(),
  }

  val Safety = and { EverySeriesPublishedOnce, TreeDividesSeries, AttemptAccountsForEverySeries }

  // Witnesses: the model reaches these states, so each is expected to fail.
  val NeverPublishedFromGroups = not(published and tree.size() == SERIES.size())
  val NeverSplitAfterUpload = not(published and packs > window.size() and tree.size() > 1)
  val NeverPublishedAfterMerge = not(published and merged and tree.size() > 1)
  val NeverPublishedJoined = not(published and joined and window.size() > 1)
}

module groups_impl {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = true, MERGE_NEEDS_UNVERIFIED = true, JOIN_NEEDS_VERIFIED = true, JOIN_REPLACES = true, PUBLISH_NEEDS_FLUSH = true).*
}

// The window is published while a group is left.
module groups_partial {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = false, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = true, MERGE_NEEDS_UNVERIFIED = true, JOIN_NEEDS_VERIFIED = true, JOIN_REPLACES = true, PUBLISH_NEEDS_FLUSH = true).*
}

// The packs of a group that was too large are published with those of its parts.
module groups_keep_split_packs {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = false, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = true, MERGE_NEEDS_UNVERIFIED = true, JOIN_NEEDS_VERIFIED = true, JOIN_REPLACES = true, PUBLISH_NEEDS_FLUSH = true).*
}

// A split loses one of its parts.
module groups_lose_part {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = false, RETRY_DROPS_PACKS = true, MERGE_NEEDS_UNVERIFIED = true, JOIN_NEEDS_VERIFIED = true, JOIN_REPLACES = true, PUBLISH_NEEDS_FLUSH = true).*
}

// A retry keeps the packs of the failed attempt.
module groups_keep_attempt {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = false, MERGE_NEEDS_UNVERIFIED = true, JOIN_NEEDS_VERIFIED = true, JOIN_REPLACES = true, PUBLISH_NEEDS_FLUSH = true).*
}

// A verified group is merged with one that is left, and exported again.
module groups_merge_verified {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = true, MERGE_NEEDS_UNVERIFIED = false, JOIN_NEEDS_VERIFIED = true, JOIN_REPLACES = true, PUBLISH_NEEDS_FLUSH = true).*
}

// A verified pack is joined with one of a group that can still fail.
module groups_join_unverified {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = true, MERGE_NEEDS_UNVERIFIED = true, JOIN_NEEDS_VERIFIED = false, JOIN_REPLACES = true, PUBLISH_NEEDS_FLUSH = true).*
}

// The window has a joined pack and also one of its parts.
module groups_join_keeps_part {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = true, MERGE_NEEDS_UNVERIFIED = true, JOIN_NEEDS_VERIFIED = true, JOIN_REPLACES = false, PUBLISH_NEEDS_FLUSH = true).*
}

// The window is published while a verified pack waits for its upload.
module groups_publish_waiting {
  import groups(SERIES = 1.to(3), MAX_PACKS = 6,
    PUBLISH_NEEDS_ALL = true, SPLIT_DROPS_PACKS = true, SPLIT_KEEPS_BOTH = true, RETRY_DROPS_PACKS = true, MERGE_NEEDS_UNVERIFIED = true, JOIN_NEEDS_VERIFIED = true, JOIN_REPLACES = true, PUBLISH_NEEDS_FLUSH = false).*
}
