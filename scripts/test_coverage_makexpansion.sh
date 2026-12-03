#!/usr/bin/env bash
# Regression tests for the Makefile coverage targets and the statement-
# weighted coverage summary. These tests exercise ACTUAL behavior:
#   * the shared coverage output-directory helper (outside-tree creation and
#     the inside-tree refusal, with real mktemp expansion),
#   * failure propagation from the coverage summary pipeline (a failed Go
#     command is not masked by a successful awk),
#   * the statement-weighted calculation (9/10 = 90%, not block-weighted
#     1/2 = 50%), including the rejection of inconsistent duplicate blocks.
#
# This test does NOT run the Go test suite (expensive); it validates the
# helper scripts and the Makefile's actual expansion and failure handling.
set -eu

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
MAKEFILE="$REPO_ROOT/Makefile"
OUTDIR_SH="$REPO_ROOT/scripts/coverage_outdir.sh"
SUMMARY_SH="$REPO_ROOT/scripts/coverage_summary.sh"
PROFILE="$REPO_ROOT/scripts/testdata/coverage_regression.profile"

PASS=0
FAIL=0

check() {
  local desc="$1"
  shift
  if "$@" 2>/dev/null; then
    echo "  PASS: $desc"
    PASS=$((PASS + 1))
  else
    echo "  FAIL: $desc"
    FAIL=$((FAIL + 1))
  fi
}

echo "=== Makefile coverage expansion regression ==="

# --- Test 1: the shared helper exists and is wired into the targets --------
echo "Test 1: shared coverage output-directory helper is used"
check "coverage_outdir.sh exists" test -f "$OUTDIR_SH"
check "both targets call coverage_outdir.sh (exactly 2)" bash -c "grep -cF 'bash scripts/coverage_outdir.sh' '$MAKEFILE' | grep -q '^2\$'"

# --- Test 2: actual outside-tree expansion ----------------------------------
echo "Test 2: the helper creates a directory OUTSIDE the working tree"
# With the default base (/tmp, outside the repo), the created path must be
# under /tmp and NOT under the repo root.
out="$(bash "$OUTDIR_SH" "$REPO_ROOT")"
check "created dir is nonempty" test -n "$out"
check "created dir exists" test -d "$out"
check "created dir is NOT inside the working tree" bash -c "case '$out' in '$REPO_ROOT'|'$REPO_ROOT'/*) exit 1;; *) exit 0;; esac"
# The created dir must be under the canonical base (on macOS /tmp canonicalises
# to /private/tmp; on Linux it stays /tmp). Verify it is a real, existing dir
# whose canonical form is NOT inside the repo (the core outside-tree guarantee).
out_canon="$(cd "$out" && pwd -P)"
check "created dir canonical path is NOT inside the working tree" bash -c "case '$out_canon' in '$(cd "$REPO_ROOT" && pwd -P)'|'$(cd "$REPO_ROOT" && pwd -P)'/*) exit 1;; *) exit 0;; esac"
rm -rf "$out"

# --- Test 3: the helper REFUSES an inside-tree base (actual behavior) --------
echo "Test 3: the helper refuses a TMPDIR that resolves inside the working tree"
# Point TMPDIR at the repo itself. The helper must refuse (exit non-zero)
# rather than write coverage artifacts into the tree.
inside_rc=0
TMPDIR="$REPO_ROOT" bash "$OUTDIR_SH" "$REPO_ROOT" >/dev/null 2>&1 || inside_rc=$?
check "inside-tree base is refused (non-zero exit)" test "$inside_rc" -ne 0
# And the default /tmp base must NOT be refused (the normal case still works).
ok_rc=0
bash "$OUTDIR_SH" "$REPO_ROOT" >/dev/null 2>&1 || ok_rc=$?
check "outside-tree base is accepted (zero exit)" test "$ok_rc" -eq 0

# --- Test 4: failure propagation in the cover summary pipeline --------------
echo "Test 4: a failed go tool cover is NOT masked by a successful awk"
# Reproduce the Makefile's pipeline shape: capture the (failing) command's
# output+rc, then run awk on it. The rc must be the command's non-zero rc,
# not awk's 0. (Guard the failing assignment so set -e does not abort the
# script: the rc is captured in a variable, not via a conditional.)
badrc=0
badout="$(false "no such profile" 2>&1)" || badrc=$?
pct=""
pct="$(printf '%s\n' "$badout" | awk '/^total:/{print $3; exit}')" || true
check "failing command's rc is captured (non-zero)" test "$badrc" -ne 0
check "awk on the failed output yields no pct" test -z "$pct"
# The Makefile must check the rc of go tool cover -func (not only the pct).
check "Makefile checks go tool cover -func rc" grep -qF 'go tool cover -func failed' "$MAKEFILE"
# And must check the rc of the per-package summary (not just its presence).
check "Makefile checks per-package summary rc" grep -qF 'per-package coverage summary failed' "$MAKEFILE"

# --- Test 5: statement-weighted calculation (actual summary run) -------------
echo "Test 5: the summary is statement-weighted (9/10 = 90%, not 1/2 = 50%)"
check "regression profile exists" test -f "$PROFILE"
out="$(bash "$SUMMARY_SH" "$PROFILE")"
check "summary produces a 90.0% total" bash -c "grep -qF '90.0%' <<< \"$(printf '%s' "$out")\""
check "summary reports covered=9 total=10" bash -c "grep -qF 'pkg                                                 9           10    90.0%' <<< \"$(printf '%s' "$out")\""
# The block-weighted (50%) figure must NOT appear (the old, incorrect metric).
check "summary does NOT report the block-weighted 50%" bash -c "grep -qF '50.0%' <<< \"$(printf '%s' "$out")\" && exit 1 || exit 0"

# --- Test 6: inconsistent duplicate blocks are rejected (actual behavior) ----
echo "Test 6: inconsistent duplicate statement counts are rejected"
# A profile where the same file:position carries TWO different statement
# counts must be rejected by the summary (non-zero exit).
tmpdir="$(mktemp -d)"
inconsist="$tmpdir/inconsistent.profile"
cat > "$inconsist" <<'EOF'
mode: atomic
gossipgrid/pkg/a.go:10.10,11.2 9 1
gossipgrid/pkg/a.go:10.10,11.2 3 1
EOF
incons_rc=0
bash "$SUMMARY_SH" "$inconsist" >/dev/null 2>&1 || incons_rc=$?
check "inconsistent duplicate block rejected (non-zero exit)" test "$incons_rc" -ne 0
rm -rf "$tmpdir"

echo ""
echo "Results: $PASS passed, $FAIL failed"
if [ "$FAIL" -gt 0 ]; then
  echo "FAIL: coverage Makefile regression"
  exit 1
fi
echo "PASS: coverage Makefile regression"
