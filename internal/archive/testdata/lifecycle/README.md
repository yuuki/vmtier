# Kept traces of specs/lifecycle.qnt

`TestLifecycleTraces` replays every `.json` file here against the code
(`docs/verification.md`).

- `witness-<module>-<definition>.json`: the trace that reaches the situation
  which a `reachable` check of `specs/checks.json` names. `make
  lifecycle-witnesses` rewrites all of them from the model; run it after the
  model changed. `scripts/test_spectrace.py` fails when one is missing.
- Any other file is a kept failure: the trace that a failed model-based test
  or simulation wrote to `.cache/verify/failures/`, copied here under a name
  that says what it shows. Do not delete one to make a test pass.
