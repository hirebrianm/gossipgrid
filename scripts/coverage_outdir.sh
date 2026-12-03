#!/usr/bin/env bash
# Create a per-run coverage output directory OUTSIDE the repository working
# tree, even when TMPDIR itself resolves inside the tree (an artifact
# management requirement: coverage artifacts must never be written into the
# repository).
#
# Usage: scripts/coverage_outdir.sh [repo-root]
#
# Prints the created directory path on stdout. Exits non-zero on any failure
# (directory creation, or an output directory that still resolves inside the
# working tree — which is refused rather than silently accepted).
#
# The "outside the tree" check compares the CANONICAL (physical) path of the
# created directory against the canonical path of the repository root, so it
# is correct on both Linux (where /tmp is a real directory) and macOS (where
# /tmp is a symlink to /private/tmp): an output under /tmp canonicalises to
# /private/tmp, which is distinct from the repo's canonical path.
set -eu

# The repository root, for the "outside the working tree" check. Defaults to
# the parent of this script's directory (the repository root).
repo_root="${1:-$(cd "$(dirname "$0")/.." && pwd)}"
repo_resolved="$(cd "$repo_root" 2>/dev/null && pwd -P)" || {
  echo "ERROR: repository root $repo_root does not exist" >&2
  exit 1
}

# The requested base (the caller's TMPDIR, or /tmp when unset).
base="${TMPDIR:-/tmp}"

# Resolve the base to a canonical (physical) absolute path. If the base does
# not exist, fall back to /tmp (the default; a nonexistent base that would
# resolve inside the tree is refused up front, and /tmp is the safe default).
if [ ! -d "$base" ]; then
  base="/tmp"
fi
base_resolved="$(cd "$base" 2>/dev/null && pwd -P)" || base_resolved="/tmp"
# Ensure the base exists (it may have been the fallback /tmp on a system where
# the directory was created lazily; mktemp -d requires the parent to exist).
mkdir -p "$base_resolved" 2>/dev/null || true

# Create the per-run directory under the canonical base.
out="$(mktemp -d "$base_resolved/gossipgrid-coverage-XXXXXX")"
rc=$?
if [ $rc -ne 0 ] || [ -z "$out" ] || [ ! -d "$out" ]; then
  echo "ERROR: coverage output directory creation failed (rc=$rc)" >&2
  exit $rc
fi

# Refuse an output directory that resolves INSIDE the working tree (the
# artifact-management requirement: coverage output must be outside the
# repository, including when TMPDIR points into it).
out_resolved="$(cd "$out" && pwd -P)"
case "$out_resolved" in
  "$repo_resolved"|"$repo_resolved"/*)
    echo "ERROR: coverage output directory $out resolves inside the working tree ($repo_root); refusing" >&2
    rm -rf "$out"
    exit 1
    ;;
esac

printf '%s\n' "$out"
