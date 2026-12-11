import Lake
open Lake DSL

-- Veil is pinned to the release tag v4.35.0, which is the commit
-- 00a1f980bd46bf3f039d355db141183d05797e9f. lake-manifest.json pins that
-- commit and the commit of every other package.
require veil from git "https://github.com/verse-lab/veil.git" @ "v4.35.0"

package vmtierVeil

-- VmtierLifecycle.lean is the model. VmtierLifecycle/*.lean are the variants
-- that Veil must reject and the control of the audit. `./check.sh` runs all.
@[default_target]
lean_lib VmtierLifecycle where
  globs := #[.andSubmodules `VmtierLifecycle]
