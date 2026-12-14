#!/usr/bin/env bash
# Prints the commit that the check workflow uses for a branch (`fork-branches-check.yml`).
#
#   scripts/fork/branch-under-check.sh <branch>
#
# It is the branch of the repository, except when the workflow runs for candidates: a commit
# pushed to `check/candidates/<anything>` whose message holds lines `<branch> <commit>` and whose
# parents are these commits. A candidate then takes the place of its branch, so that a change of
# several branches is checked before any of them is published.
set -euo pipefail

branch="$1"
if [[ "${GITHUB_REF_NAME:-}" == check/candidates/* ]]; then
  commit="$(git log -1 --format=%B "$GITHUB_SHA" | awk -v b="$branch" '$1 == b && NF == 2 {print $2; exit}')"
  if [[ -n "$commit" ]]; then
    echo "$commit"
    exit 0
  fi
fi
git fetch --quiet origin "+refs/heads/$branch:refs/remotes/origin/$branch"
git rev-parse "origin/$branch"
