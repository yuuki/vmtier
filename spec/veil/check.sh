#!/bin/sh
# Checks the Veil model of the object life cycle. See README.md.
#
# The script succeeds only if all of these hold:
#   - Veil proves every clause of the invariant of VmtierLifecycle.lean, for
#     the initial state and for every step, and the Lean kernel accepts the
#     300 proofs with no axiom but the three standard axioms;
#   - Veil rejects each broken variant, in exactly the expected clauses, and
#     finds a trace to the violation;
#   - the control of the audit shows that a trusted solver answer is seen.
# A failure of the tools (a build error, a missing solver, a timeout, an
# unknown answer) is a failure of this script. It is never counted as an
# expected rejection: Lean compares the output of each variant with the
# expected text (#guard_msgs), and this script reads the build log again.
#
# Environment:
#   VEIL_TIMEOUT  seconds for `lake build` (default 3600)
#   VEIL_LOG      where to write the build log (default: a temporary file)
set -eu
cd "$(dirname "$0")"

fail() {
  echo "check.sh: FAIL: $*" >&2
  if [ -n "${log:-}" ] && [ -f "$log" ]; then
    echo "check.sh: the build log is $log" >&2
  fi
  exit 1
}

if ! command -v lake >/dev/null 2>&1 && [ -x "$HOME/.elan/bin/lake" ]; then
  PATH="$HOME/.elan/bin:$PATH"
  export PATH
fi
command -v lake >/dev/null 2>&1 || fail "lake is not on PATH; install elan (see README.md)"

log=${VEIL_LOG:-$(mktemp "${TMPDIR:-/tmp}/vmtier-veil.XXXXXX")}
limit=${VEIL_TIMEOUT:-3600}
start=$(date +%s)

# The variants must be the model with one line changed.
./gen-variants.sh --check || fail "the variant files are not up to date"

# The expected rejections must be in the variant files, with their guard.
expect_guard() {
  file=$1; shift
  [ "$(grep -c '^#guard_msgs (error, drop all) in$' "$file")" = 1 ] ||
    fail "$file: the guard of #check_invariants is missing"
  grep -A1 '^#guard_msgs (error, drop all) in$' "$file" | grep -q '^#check_invariants$' ||
    fail "$file: the guard does not guard #check_invariants"
  want=$(printf '%s\n' "$@")
  got=$(awk '/^  [a-z_]+$/ { step = $1 } /❌/ { print step ":" $1 }' "$file")
  [ "$got" = "$want" ] ||
    fail "$file: the expected failures are [$got], not [$want]"
}
expect_guard VmtierLifecycle/NoReadBack.lean \
  arch_get:verified_pending_good
expect_guard VmtierLifecycle/NoPendingCheck.lean \
  arch_publish:published_objects_durable \
  arch_publish:published_keys_unrecorded \
  arch_publish:collector_spares_published \
  arch_publish:forgotten_unrecorded

# Check everything again: remove the results of this package. The packages
# of Veil stay in .lake/packages.
rm -rf .lake/build

run_build() {
  if command -v timeout >/dev/null 2>&1; then
    timeout "$limit" lake build
  else
    lake build
  fi
}
status=0
run_build >"$log" 2>&1 || status=$?
[ "$status" = 0 ] || {
  grep -E '^error|❌|✖' "$log" | head -40 >&2 || true
  fail "lake build ended with status $status"
}

# Read the log again. Each module must have been checked in this run.
for module in VmtierLifecycle VmtierLifecycle.AuditControl \
  VmtierLifecycle.NoReadBack VmtierLifecycle.NoPendingCheck; do
  grep -Eq "^[^ ]+ \[[0-9]+/[0-9]+\] Built $module \(" "$log" ||
    fail "$module was not checked in this run"
done

count() { grep -c -- "$1" "$log" || true; }

# The model: 25 clauses (24 and `doesNotThrow`) for the initial state and 11
# steps. The guarded output of the variants is not in the log.
proved=$(grep -Ec '^ +[A-Za-z_]+ \.\.\. ✅$' "$log" || true)
[ "$proved" = 300 ] || fail "expected 300 proved conditions of the model, found $proved"
other=$(grep -E '^ +[A-Za-z_]+ \.\.\. ' "$log" | grep -vc ' \.\.\. ✅$' || true)
[ "$other" = 0 ] || fail "$other conditions of the model are not proved"
[ "$(count '^info: VmtierLifecycle.lean:[0-9:]* audit: 300 theorems checked by the Lean kernel; axioms: only \[propext, Classical.choice, Quot.sound\]$')" = 1 ] ||
  fail "the audit of the 300 theorems did not run"
[ "$(count 'Trusting SMT solver')" = 0 ] ||
  fail "a proof of the model trusts the solver"
[ "$(count '^info: VmtierLifecycle/AuditControl.lean:[0-9:]* audit control: a trusted solver answer shows as sorryAx$')" = 1 ] ||
  fail "the control of the audit did not run"

# The traces: three of the model and one violation in each variant.
[ "$(count '^info: VmtierLifecycle.lean:[0-9:]* ✅ Satisfying trace found$')" = 3 ] ||
  fail "the model must have three satisfying traces"
[ "$(count '^info: VmtierLifecycle/NoReadBack.lean:[0-9:]* ✅ Satisfying trace found$')" = 1 ] ||
  fail "no trace to the violation of the variant no_read_back"
[ "$(count '^info: VmtierLifecycle/NoPendingCheck.lean:[0-9:]* ✅ Satisfying trace found$')" = 1 ] ||
  fail "no trace to the violation of the variant no_pending_check"
if grep -Eq '^error|❌|✖' "$log"; then
  fail "the build log has an error"
fi

end=$(date +%s)
echo "check.sh: OK in $((end - start)) s"
echo "  model: 300 of 300 conditions proved; 300 theorems checked by the Lean kernel"
echo "  variant no_read_back: rejected (arch_get does not preserve verified_pending_good); violation trace found"
echo "  variant no_pending_check: rejected (arch_publish does not preserve 4 clauses); violation trace found"
echo "  log: $log"
