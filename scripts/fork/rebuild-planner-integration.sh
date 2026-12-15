#!/usr/bin/env bash
# Rebuild the planner integration branch of the fork: the engine integration branch plus the
# `planner/*` branches.
#
# The engine integration branch is the upstream tag plus the `fork/*` branches (see
# `rebuild-integration.sh`). Every `planner/*` branch holds one rewrite rule of the planner, or one
# family of rules that share their code, with its session variables, its tests and its notes:
#
#   planner/common           what the rules share (the report of the savings, the design notes, the
#                            places of the rules in the lists below); every other branch is based on it
#   planner/<rule>           one rule; based on other `planner/*` branches only when it uses their code
#   planner/combined-rules   what needs several independent rules at once; based on all of them
#
# This script merges them, in the fixed order below, on top of the engine integration branch:
#
#   scripts/fork/rebuild-planner-integration.sh <engine integration> <planner integration> [remote]
#
# With a remote, the branches are read from it (`<remote>/planner/<name>`), otherwise locally.
# The list of the branches, with their rule, their variables and what they are based on, is in
# `docs/fork/branches.md`.
#
# Independent rules add lines to the same lists (session variables, modules of the rules, stages of
# the optimizer, fields of the catalog). `planner/common` holds one comment line
# `// planner/<branch>` per rule in each list, and every rule adds its lines below its own: the
# branches then merge without conflict, in any order.
#
# Some files differ on every branch: the expected outputs of the planner tests
# (`src/frontend/planner_test/tests/testdata/output/`, generated on the branch with
# `./risedev do-apply-planner-test`) and the sorted lists of the session variables
# (`e2e_test/batch/catalog/pg_settings.slt.part`, `src/config/example.toml`,
# `src/config/docs.md`), where each branch has the lines of its own variables. When a merge
# conflicts on them only, the version of the merged branch is kept; `planner/combined-rules`,
# merged last, holds them as they are with every rule, and its versions are the ones of the
# result. After a change of a rule, merge its branch into `planner/combined-rules` and generate
# them again there.
#
# A conflict on any other file stops the script: make the two branches independent (or base one
# on the other), then run again.
#
# The merges are reproducible: the same branches give the same commits (fixed identity, dates of
# the merged branches).
set -euo pipefail

BRANCHES=(
  common
  prune-unread-first-last-value
  keep-group-key-single-row-input
  batch-empty-relation-pruning
  column-facts-and-empty-relations
  unique-key-simplifications
  repeated-lookup-merge
  union-join-factoring
  union-scans-merge-and-share
  shared-subplans-and-stacked-aggregations
  lookups-under-dedup
  status-ladder-case
  batch-lag-duplicate-detection
  batch-column-facts-and-unique-keys
  correctness-fixes
  subquery-unnesting
  null-join-keys
  batch-second-pass-and-window-topn
  batch-cost-based-join-ordering-and-cardinality-feedback
  batch-distributed-union
  narrow-value-aggregates
  batch-spool-identical-subplans
  batch-limit-pushdown
  null-safe-equality-to-equality
  batch-limit-over-distinct
  exists-subquery-simplification
  outer-join-reduction
  inline-values-join
  aggregation-below-join
  restrictions-from-or-conditions
  or-join-to-union
  set-operation-to-count
  set-operation-filter-merge
  reduce-group-keys
  prune-null-union-branches
  batch-inner-join-to-semi-join
  batch-join-keys-not-null
  batch-date-range-predicates
  streaming-distributed-union
  preserve-materialized-view-key
  join-below-group-ops
  lateral-table-functions-and-key-self-joins
  null-contradictions-and-in-lists
  push-filters-below-group-topn
  transitive-predicates
  subquery-agg-left-join
  group-key-star-joins
  locality-backfill-rules
  extended-unique-keys
  broadcast-small-join-side-and-cross-joins
  expand-branch-keys
  full-outer-join-keys
  materialized-view-functional-dependencies
  stream-key-reduction
  materialized-view-distribution-guard
  join-stream-key-constant-side
  streaming-distributed-union-widen-key
  narrow-join-inputs
  covered-outer-joins
  restrict-optional-join-side
  share-table-scans
  sink-fragment-reduction
  union-scans-without-copies
)
# Merged last: it is based on every branch above.
LAST=combined-rules

GENERATED=(
  src/frontend/planner_test/tests/testdata/output
  e2e_test/batch/catalog/pg_settings.slt.part
  src/config/example.toml
  src/config/docs.md
)

is_generated() {
  local file="$1" path
  for path in "${GENERATED[@]}"; do
    [[ "$file" == "$path" || "$file" == "$path"/* ]] && return 0
  done
  return 1
}

# Merges a branch; on a conflict that only concerns generated files, keeps its versions of them.
merge_branch() {
  local ref="$1" name="$2" target="$3" file conflicts
  export GIT_AUTHOR_DATE GIT_COMMITTER_DATE
  GIT_AUTHOR_DATE="$(git log -1 --format=%cI "$ref")"
  GIT_COMMITTER_DATE="$GIT_AUTHOR_DATE"
  if git merge --no-ff --no-edit -m "Merge branch 'planner/$name' into $target" "$ref"; then
    return 0
  fi
  conflicts="$(git diff --name-only --diff-filter=U)"
  [[ -n "$conflicts" ]] || { echo "merge of planner/$name failed" >&2; exit 1; }
  while IFS= read -r file; do
    if ! is_generated "$file"; then
      echo "CONFLICT while merging planner/$name: $(echo "$conflicts" | tr '\n' ' ')" >&2
      echo "Two branches touch the same lines of $file: make them independent, then run again." >&2
      exit 1
    fi
  done <<< "$conflicts"
  while IFS= read -r file; do
    if git cat-file -e "$ref:$file" 2>/dev/null; then
      git checkout --theirs -- "$file"
      git add -- "$file"
    else
      git rm -q --force -- "$file"
    fi
  done <<< "$conflicts"
  git commit -q --no-edit
}

# In a function, so that the script is read entirely before it checks out another tree.
main() {
  if [[ $# -lt 2 ]]; then
    sed -n '2,/^set -euo pipefail$/p' "$0" | sed '$d; s/^# \{0,1\}//'
    exit 2
  fi
  local base="$1" target="$2" prefix="${3:+$3/}" name last path
  export GIT_AUTHOR_NAME="fork planner integration" GIT_COMMITTER_NAME="fork planner integration"
  export GIT_AUTHOR_EMAIL="fork-planner-integration@users.noreply.github.com"
  export GIT_COMMITTER_EMAIL="$GIT_AUTHOR_EMAIL"

  git checkout -B "$target" "$base"
  for name in "${BRANCHES[@]}" "$LAST"; do
    merge_branch "${prefix}planner/$name" "$name" "$target"
  done

  # The generated files of the result are the ones of the last branch.
  last="${prefix}planner/$LAST"
  for path in "${GENERATED[@]}"; do
    git rm -r -q --cached --ignore-unmatch -- "$path"
    rm -rf -- "$path"
    git checkout "$last" -- "$path"
  done
  if ! git diff --cached --quiet; then
    git commit -q --amend --no-edit
  fi
  echo "$target rebuilt from $base with $((${#BRANCHES[@]} + 1)) branches"
}

main "$@"
