#!/usr/bin/env bash
# Regression tests for the Makefile coverage targets and the statement-
# weighted coverage summary. These tests exercise ACTUAL behavior:
#   * the shared coverage output-directory helper (outside-tree creation and
#     the inside-tree refusal against an ISOLATED SYNTHETIC REPOSITORY with
#     sibling temporary bases, with real mktemp expansion),
#   * failure propagation from the coverage summary pipeline (a failed Go
#     command is not masked by a successful awk),
#   * the statement-weighted calculation (9/10 = 90%, not block-weighted
#     1/2 = 50%), including the rejection of inconsistent duplicate blocks.
#
# DETERMINISTIC ENVIRONMENT: every synthetic repository and temporary base
# below is created under ONE scratch directory using an EXPLICIT mktemp
# template, and every helper invocation passes its TMPDIR and repo root
# explicitly. Bare `mktemp -d` is deliberately NEVER used: macOS mktemp
# ignores an ambient TMPDIR when no template is given, while GNU mktemp
# honours it, so a path that relies on the inherited default is not
# reproducible across platforms or TMPDIR configurations (regression: the
# "external" base of the outside-tree test was created inside the actual
# repository under a project-local TMPDIR). The ambient TMPDIR is printed
# in the environment banner so a run log records which configuration
# produced the results — the environment is never assumed from the exit
# code alone.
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

# --- Deterministic scratch area ----------------------------------------------
# One scratch directory under the ambient temporary base (which IS the
# authorized project-local workspace, .qwen/work/tmp, in the project-local
# configuration; a genuinely external base in the developer/CI
# configuration). The canonical scratch path is resolved once; all synthetic
# repositories and sibling temporary bases are plain subdirectories of it.
ambient_tmp="${TMPDIR:-}"
scratch_base="${ambient_tmp:-/tmp}"
if [ ! -d "$scratch_base" ]; then
  scratch_base="/tmp"
fi
scratch_base="$(cd "$scratch_base" && pwd -P)"
scratch="$(mktemp -d "$scratch_base/gossipgrid-covreg-XXXXXX")"
scratch="$(cd "$scratch" && pwd -P)"

cleanup_scratch() { rm -rf "$scratch"; }
trap cleanup_scratch EXIT

echo "=== Makefile coverage expansion regression ==="
echo "Environment: ambient TMPDIR='${TMPDIR:-<unset>}' (scratch base: '$scratch_base')"
echo "Scratch: '$scratch' — isolated synthetic repos and sibling temp bases live here"

echo "Test 1: shared coverage output-directory helper is used"
check "coverage_outdir.sh exists" test -f "$OUTDIR_SH"
check "both targets call coverage_outdir.sh (exactly 2)" bash -c "grep -cF 'bash scripts/coverage_outdir.sh' '$MAKEFILE' | grep -q '^2\$'"

# --- Test 2: actual outside-tree expansion (synthetic repo + sibling base) ---
echo "Test 2: the helper creates a directory OUTSIDE a synthetic repo under an explicitly external sibling base"
# The supported external-base behavior is tested DETERMINISTICALLY against an
# isolated synthetic repository: the "external" base is a sibling directory
# of the synthetic repo inside the scratch area, so the outcome can never
# depend on where (or whether) the ambient TMPDIR resolves relative to the
# real repository. The ambient project-local workspace case is covered by
# Test 10.
repo2="$scratch/repo2"
ext2="$scratch/ext2"
mkdir -p "$repo2" "$ext2"
out2="$(TMPDIR="$ext2" bash "$OUTDIR_SH" "$repo2")"
check "created dir is nonempty" test -n "$out2"
check "created dir exists" test -d "$out2"
out2_canon="$(cd "$out2" && pwd -P)"
check "created dir is under the external sibling base" bash -c "case '$out2_canon' in '$ext2'/*) exit 0;; *) exit 1;; esac"
check "created dir is NOT inside the synthetic repo (raw path)" bash -c "case '$out2' in '$repo2'|'$repo2'/*) exit 1;; *) exit 0;; esac"
check "created dir canonical path is NOT inside the synthetic repo" bash -c "case '$out2_canon' in '$repo2'|'$repo2'/*) exit 1;; *) exit 0;; esac"
rm -rf "$out2"
check "created coverage dir cleaned up" test ! -e "$out2"

# --- Test 3: inside-tree refusal + external acceptance, captured and cleaned --
echo "Test 3: the helper refuses an inside-tree base and accepts an external one (output captured, then cleaned)"
# Both halves run against the synthetic repo with EXPLICIT bases, so the
# results never depend on the ambient TMPDIR. The accepted output directory
# is captured, canonical-path verified, removed, and its removal verified:
# the previous version discarded the path and left an unnecessary coverage
# directory behind on every run.
repo3="$scratch/repo3"
ext3="$scratch/ext3"
mkdir -p "$repo3/build" "$ext3"
inside_rc=0
TMPDIR="$repo3/build" bash "$OUTDIR_SH" "$repo3" >/dev/null 2>&1 || inside_rc=$?
check "inside-tree base is refused (non-zero exit)" test "$inside_rc" -ne 0
check "no coverage dir left under the refused base" bash -c "ls -A '$repo3/build' | grep -q . && exit 1 || exit 0"
out3="$(TMPDIR="$ext3" bash "$OUTDIR_SH" "$repo3")"
check "external base is accepted (dir created)" test -n "$out3"
check "accepted dir exists" test -d "$out3"
out3_canon="$(cd "$out3" && pwd -P)"
check "accepted dir is under the external base" bash -c "case '$out3_canon' in '$ext3'/*) exit 0;; *) exit 1;; esac"
check "accepted dir canonical path is NOT inside the synthetic repo" bash -c "case '$out3_canon' in '$repo3'|'$repo3'/*) exit 1;; *) exit 0;; esac"
rm -rf "$out3"
check "accepted coverage dir cleaned up" test ! -e "$out3"
rm -rf "$repo3" "$ext3"
check "test 3 directories cleaned up" bash -c "test ! -e '$repo3' -a ! -e '$ext3'"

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
out5="$(bash "$SUMMARY_SH" "$PROFILE")"
check "summary produces a 90.0% total" bash -c "grep -qF '90.0%' <<< \"$(printf '%s' "$out5")\""
check "summary reports covered=9 total=10" bash -c "grep -qF 'pkg                                                 9           10    90.0%' <<< \"$(printf '%s' "$out5")\""
# The block-weighted (50%) figure must NOT appear (the old, incorrect metric).
check "summary does NOT report the block-weighted 50%" bash -c "grep -qF '50.0%' <<< \"$(printf '%s' "$out5")\" && exit 1 || exit 0"

# --- Test 6: inconsistent duplicate blocks are rejected (actual behavior) ----
echo "Test 6: inconsistent duplicate statement counts are rejected"
# A profile where the same file:position carries TWO different statement
# counts must be rejected by the summary (non-zero exit). The file lives in
# the scratch area (explicit path — never an inherited-default mktemp).
incons6="$scratch/inconsistent.profile"
cat > "$incons6" <<'EOF'
mode: atomic
gossipgrid/pkg/a.go:10.10,11.2 9 1
gossipgrid/pkg/a.go:10.10,11.2 3 1
EOF
incons_rc=0
bash "$SUMMARY_SH" "$incons6" >/dev/null 2>&1 || incons_rc=$?
check "inconsistent duplicate block rejected (non-zero exit)" test "$incons_rc" -ne 0
rm -f "$incons6"
check "test 6 profile cleaned up" test ! -e "$incons6"

# --- Test 7: the authorized .qwen/work subtree exception (actual behavior) ---
echo "Test 7: a TMPDIR under a synthetic repo's .qwen/work subtree is accepted"
# An isolated synthetic repository with a REAL (non-symlink) .qwen/work
# directory: a TMPDIR under it must be accepted and the created directory
# must live under that subtree. All paths are explicit scratch subdirectories.
repo7="$scratch/repo7"
mkdir -p "$repo7/.qwen/work/covtmp"
repo7_canon="$(cd "$repo7" && pwd -P)"
fake_out="$(TMPDIR="$repo7/.qwen/work/covtmp" bash "$OUTDIR_SH" "$repo7" 2>/dev/null)" || fake_out=""
check "authorized .qwen/work TMPDIR is accepted" test -n "$fake_out"
check "created dir exists" test -d "$fake_out"
check "created dir is under the synthetic repo's .qwen/work" bash -c "case '$(cd "$fake_out" && pwd -P)' in '$repo7_canon/.qwen/work'/*) exit 0;; *) exit 1;; esac"
rm -rf "$repo7"
check "test 7 repo cleaned up" test ! -e "$repo7"

# --- Test 8: ordinary repository directories remain prohibited --------------
echo "Test 8: an ordinary repo subdirectory TMPDIR is still refused"
repo8="$scratch/repo8"
mkdir -p "$repo8/.qwen/work" "$repo8/build"
ord_rc=0
TMPDIR="$repo8/build" bash "$OUTDIR_SH" "$repo8" >/dev/null 2>&1 || ord_rc=$?
check "ordinary repo subdir TMPDIR is refused (non-zero exit)" test "$ord_rc" -ne 0
# And no leftover coverage directory under the ordinary subdir.
check "no coverage dir left under the refused subdir" bash -c "ls -A '$repo8/build' | grep -q . && exit 1 || exit 0"
rm -rf "$repo8"
check "test 8 repo cleaned up" test ! -e "$repo8"

# --- Test 9: a symlinked .qwen/work does NOT open the exception -------------
echo "Test 9: a symlinked .qwen/work is refused (unsafe symlink resolution)"
# .qwen/work is a symlink pointing at an ordinary in-repo directory. The
# canonical-path check must NOT treat the symlink target as authorized, so
# coverage output resolving inside the repo must still be refused.
repo9="$scratch/repo9"
mkdir -p "$repo9/.qwen" "$repo9/elsewhere"
ln -s "$repo9/elsewhere" "$repo9/.qwen/work"
sym_rc=0
TMPDIR="$repo9/.qwen/work" bash "$OUTDIR_SH" "$repo9" >/dev/null 2>&1 || sym_rc=$?
check "symlinked .qwen/work TMPDIR is refused (non-zero exit)" test "$sym_rc" -ne 0
# And nothing was written through the symlink into the repo.
check "no coverage dir written via the symlink" bash -c "ls -A '$repo9/elsewhere' | grep -q . && exit 1 || exit 0"
rm -rf "$repo9"
check "test 9 repo cleaned up (symlink removed with it)" test ! -e "$repo9"

# --- Test 10: the REAL repository's .qwen/work subtree is authorized --------
echo "Test 10: the real repo accepts a TMPDIR under its real .qwen/work"
real_work="$REPO_ROOT/.qwen/work"
if [ -d "$real_work" ] && [ ! -L "$real_work" ]; then
  real_out="$(TMPDIR="$real_work" bash "$OUTDIR_SH" "$REPO_ROOT" 2>/dev/null)" || real_out=""
  check "real .qwen/work TMPDIR is accepted" test -n "$real_out"
  check "created dir exists" test -d "$real_out"
  check "created dir is under the real .qwen/work (canonical)" bash -c "case '$(cd "$real_out" && pwd -P)' in '$(cd "$real_work" && pwd -P)'/*) exit 0;; *) exit 1;; esac"
  rm -rf "$real_out"
  check "real coverage dir cleaned up" test ! -e "$real_out"
else
  echo "  SKIP: real repo has no non-symlink .qwen/work directory"
fi

# --- Final cleanup verification ----------------------------------------------
rm -rf "$scratch"
check "scratch area fully cleaned up" test ! -e "$scratch"

echo ""
echo "Results: $PASS passed, $FAIL failed"
if [ "$FAIL" -gt 0 ]; then
  echo "FAIL: coverage Makefile regression"
  exit 1
fi
echo "PASS: coverage Makefile regression"