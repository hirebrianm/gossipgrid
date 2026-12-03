#!/usr/bin/env bash
# Generate a per-package STATEMENT coverage summary from a Go coverage profile.
#
# Usage: scripts/coverage_summary.sh <profile-path>
#
# Profile data line format (after the "mode:" header):
#   "gossipgrid/cmd/gossipgrid/main.go:10.10,11.2 3 1"
# Fields: <file path>:<start>.<col>,<end>.<col> <numstatements> <hit>
# The file path and position are separated by ":". The position, numstatements,
# and hit are separated by spaces (the position itself contains commas).
#
# The second field is the number of instrumented STATEMENTS in that block.
# This script counts statements, not blocks: for each unique block
# (deduplicated by file:position) the statement count is added once to the
# package total, and once to the covered total when ANY duplicate of the
# block has a positive hit count (a block is covered when it was hit by any
# test binary). Inconsistent statement counts for duplicate blocks are
# rejected. Overall and per-package percentages are derived from the same
# statement-weighted dataset.
#
# The package is the path from after the module name to the last "/" before
# the .go filename. E.g. "gossipgrid/internal/web/server.go" -> "internal/web".
set -eu

if [ $# -ne 1 ] || [ ! -f "$1" ]; then
  echo "Usage: $0 <coverage-profile-path>" >&2
  exit 1
fi

profile="$1"

# Determine the module name from go.mod.
module=""
gomod="$(cd "$(dirname "$0")/.." && pwd)/go.mod"
if [ -f "$gomod" ]; then
  module=$(head -1 "$gomod" | sed 's/^module[[:space:]]*//')
fi
if [ -z "$module" ]; then
  module=$(tail -n +2 "$profile" | head -1 | sed 's|/.*||')
fi

# Deduplicate by file:position, weighting by the block's statement count.
# A block is "covered" if ANY of its duplicates has hit > 0. Duplicate
# blocks must carry the SAME statement count; a mismatch is rejected.
tail -n +2 "$profile" | sort | awk -v module="$module" '
{
    key = $1
    stmts = $2 + 0
    hit = $3 + 0
    # A block with 0 instrumented statements contributes nothing to the
    # statement-weighted total (skip it, not reject: Go emits such blocks for
    # single-line empty blocks or single-expression blocks where the
    # instrumentation counts 0). A negative count is a malformed profile (reject).
    if (stmts < 0) {
        printf "ERROR: block %s has a negative statement count (%d)\n", key, stmts > "/dev/stderr"
        bad = 1
        exit 1
    }
    if (stmts == 0) {
        # Zero-statement block: skip (contributes 0 to covered and total).
        # Still check for inconsistency with other duplicates.
        if (key in seen_stmts && seen_stmts[key] != 0) {
            printf "ERROR: inconsistent statement counts for block %s (%d vs 0)\n", key, seen_stmts[key] > "/dev/stderr"
            bad = 1
            exit 1
        }
        if (!(key in seen_stmts)) seen_stmts[key] = 0
        next
    }
    if (!(key in seen_stmts)) {
        seen_stmts[key] = stmts
    } else if (seen_stmts[key] != stmts) {
        printf "ERROR: inconsistent statement counts for block %s (%d vs %d)\n", key, seen_stmts[key], stmts > "/dev/stderr"
        bad = 1
        exit 1
    }
    if (hit_max[key] < hit) hit_max[key] = hit
    if (!seen[key]) { seen[key] = 1; order[++n] = key }
}
END {
    if (bad) exit 1
    for (i = 1; i <= n; i++) {
        filepos = order[i]
        hit = hit_max[filepos]
        stmts = seen_stmts[filepos]
        if (stmts == 0) continue  # zero-statement block: contributes nothing
        pos = index(filepos, ":")
        if (pos == 0) continue
        filepath = substr(filepos, 1, pos - 1)
        prefix = module "/"
        if (substr(filepath, 1, length(prefix)) == prefix) {
            filepath = substr(filepath, length(prefix) + 1)
        }
        lastslash = 0
        for (j = length(filepath); j >= 1; j--) {
            if (substr(filepath, j, 1) == "/") { lastslash = j; break }
        }
        if (lastslash == 0) {
            pkg = "."
        } else {
            pkg = substr(filepath, 1, lastslash - 1)
        }
        covered[pkg] += (hit > 0) ? stmts : 0
        total[pkg] += stmts
        if (pkgs[pkg] != pkg) { pkgs[pkg] = pkg; pkgs_order[++n_pkgs] = pkg }
    }
    printf "%-40s %12s %12s %8s\n", "Package", "Covered", "Total", "Pct"
    printf "%-40s %12s %12s %8s\n", "-------", "-------", "-----", "---"
    tot_c = 0; tot_t = 0
    for (i = 1; i <= n_pkgs; i++) {
        p = pkgs_order[i]
        c = covered[p] + 0
        t = total[p] + 0
        tot_c += c; tot_t += t
        pct = (t > 0) ? 100.0 * c / t : 0
        printf "%-40s %12d %12d %7.1f%%\n", p, c, t, pct
    }
    overall = (tot_t > 0) ? 100.0 * tot_c / tot_t : 0
    printf "%-40s %12d %12d %7.1f%%\n", "TOTAL (statement-weighted)", tot_c, tot_t, overall
}
'
