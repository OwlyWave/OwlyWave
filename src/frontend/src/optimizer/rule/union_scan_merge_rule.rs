// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Reads once the table that several branches of a `UNION ALL` read, each with its own filter
//! and projection.
//!
//! ```text
//! Union(all)                       Project(CASE WHEN flag = 0 THEN a WHEN .. END, ..)
//! ├─Project(a, x)                  └─Filter(CASE WHEN flag = 0 THEN p0 WHEN flag = 1 THEN p1 END)
//! │ └─Filter(p0)              =>     └─Expand(one copy of the row per branch, numbered by flag)
//! │   └─Scan(t)                        └─Scan(t, predicate: p0 OR p1)
//! └─Project(b, y)
//!   └─Filter(p1)
//!     └─Scan(t)
//! ```
//!
//! Each row of the table gives one row per branch whose filter is true, computed from that row
//! only: the `Expand` makes one copy of the row per branch, the copy of a branch is kept when the
//! filter of the branch is true (a `NULL` filter drops it, as before), and the projection of the
//! branch computes its columns. The multiset of rows is exactly that of the union: a row that
//! passes two filters gives two rows, a duplicate row of the input gives duplicate rows. The
//! stream key is the key of the table and the number of the branch, as the key of the union was
//! the key of the branch and the number of the branch.
//!
//! The table is scanned and backfilled once instead of once per branch. Used on demand, behind
//! `streaming_merge_union_scans` for streaming plans and `batch_merge_union_scans` for batch plans.
//!
//! The branches that are merged read either the same shared sub-plan (`Share`), whatever it
//! computes, which stays shared with its other consumers, or a scan of the same table.
//!
//! The branches that are not merged this way (a join, a table function above the scan of a
//! table) still read the same table in several places: [`UnionScanShareRule`], behind its own
//! variable `streaming_share_union_scans`, then reads it once, in a shared scan that each of them
//! filters and projects as its own scan did.

use std::collections::{BTreeSet, HashMap, HashSet};

use risingwave_common::catalog::TableId;
use risingwave_common::types::DataType;
use risingwave_common::util::iter_util::ZipEqFast;

use super::never_true_predicate_rule::is_never_true;
use super::prelude::{PlanRef, *};
use super::repeated_lookup_merge_rule::{
    PureScan, and_all, map_input_refs, pure_scan, referred_columns, table_column,
};
use crate::catalog::table_catalog::TableType;
use crate::expr::{Expr, ExprImpl, ExprType, FunctionCall, InputRef};
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::plan_node::{
    LogicalExpand, LogicalFilter, LogicalProject, LogicalScan, LogicalShare, LogicalUnion,
    PlanNodeId, PlanTreeNodeUnary,
};
use crate::utils::Condition;

/// What the branches that are merged read.
#[derive(PartialEq)]
pub(super) enum Base {
    /// A shared sub-plan, whose output columns the expressions of the branch refer to.
    Share(PlanNodeId),
    /// A scan of a table, whose columns the expressions of the branch refer to.
    Table(TableId),
}

/// A branch of the union, of the form `(Project | Filter)* base`.
pub(super) struct Branch {
    pub(super) base: Base,
    /// The base: the shared sub-plan, or one of the scans of the table.
    pub(super) plan: PlanRef,
    /// The conjuncts that a row of the base satisfies to give a row of the branch, over the
    /// columns of the base.
    pub(super) predicate: Vec<ExprImpl>,
    /// The output columns of the branch, over the columns of the base.
    pub(super) exprs: Vec<ExprImpl>,
}

fn is_movable(expr: &ExprImpl) -> bool {
    expr.is_pure() && expr.count_nows() == 0
}

/// A table whose columns carry a watermark is left alone: a column of the union that each branch
/// takes from another column would lose the watermark that the union derived.
fn has_watermark(pure: &PureScan) -> bool {
    pure.scan.table().watermark_columns.ones().next().is_some()
}

/// Whether the content of a shared sub-plan may be read by merged branches: nothing in it may
/// carry a watermark (a scan of a table with a watermark, a source, `now()`), for the same reason
/// as [`has_watermark`].
fn is_mergeable_share_content(plan: &PlanRef, visited: &mut HashSet<PlanNodeId>) -> bool {
    if !visited.insert(plan.id()) {
        return true;
    }
    if plan.as_logical_now().is_some() || plan.as_logical_source().is_some() {
        return false;
    }
    if let Some(scan) = plan.as_logical_scan()
        && scan.table().watermark_columns.ones().next().is_some()
    {
        return false;
    }
    plan.inputs()
        .iter()
        .all(|input| is_mergeable_share_content(input, visited))
}

/// Describes a branch of the union, if it has the form of a [`Branch`]. A table with a watermark
/// is only a concern of streaming plans (`for_batch`: a batch plan has no watermark).
pub(super) fn branch_of(plan: &PlanRef, for_batch: bool) -> Option<Branch> {
    // The projection and the filters above the base, over the output of the node reached.
    let mut exprs: Option<Vec<ExprImpl>> = None;
    let mut filter: Vec<ExprImpl> = vec![];
    let mut node = plan.clone();
    loop {
        if let Some(project) = node.as_logical_project() {
            let through =
                |expr: &ExprImpl| map_input_refs(expr, |r| project.exprs()[r.index()].clone());
            exprs = Some(match &exprs {
                Some(exprs) => exprs.iter().map(through).collect(),
                None => project.exprs().clone(),
            });
            filter = filter.iter().map(through).collect();
            node = project.input();
        } else if let Some(node_filter) = node.as_logical_filter() {
            filter.extend(node_filter.predicate().conjunctions.iter().cloned());
            node = node_filter.input();
        } else {
            break;
        }
    }

    // The base, and its output columns over the columns that the branch refers to.
    let (base, base_exprs, mut predicate): (Base, Vec<ExprImpl>, Vec<ExprImpl>) =
        if node.as_logical_share().is_some() {
            // Any shared sub-plan: each of its rows gives one row per branch whose filter is true.
            if !is_mergeable_share_content(&node, &mut HashSet::new()) {
                return None;
            }
            let identity = node
                .schema()
                .fields()
                .iter()
                .enumerate()
                .map(|(index, field)| InputRef::new(index, field.data_type()).into())
                .collect();
            (Base::Share(node.id()), identity, vec![])
        } else if node.as_logical_scan().is_some() {
            let pure = pure_scan(&node)?;
            if !for_batch && has_watermark(&pure) {
                return None;
            }
            (
                Base::Table(pure.scan.table().id()),
                pure.exprs,
                pure.predicate,
            )
        } else {
            return None;
        };
    let through = |expr: &ExprImpl| map_input_refs(expr, |r| base_exprs[r.index()].clone());
    let exprs: Vec<ExprImpl> = match exprs {
        Some(exprs) => exprs.iter().map(through).collect(),
        None => base_exprs.clone(),
    };
    predicate.extend(filter.iter().map(through));
    if !exprs.iter().chain(&predicate).all(is_movable) {
        return None;
    }
    Some(Branch {
        base,
        plan: node,
        predicate,
        exprs,
    })
}

pub(super) fn or(left: ExprImpl, right: ExprImpl) -> ExprImpl {
    FunctionCall::new_unchecked(ExprType::Or, vec![left, right], DataType::Boolean).into()
}

/// Reads once the table that several branches of a `UNION ALL` read. See the documentation of
/// the module. The variant for batch plans (`create_for_batch`) also merges the scans of a table
/// with a watermark.
pub struct UnionScanMergeRule {
    for_batch: bool,
}

impl Rule<Logical> for UnionScanMergeRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let union = plan.as_logical_union()?;
        if !union.all() || union.source_col().is_some() {
            return None;
        }
        let fields = plan.schema().fields().to_vec();
        let inputs = plan.inputs();
        let branches: Vec<Option<Branch>> = inputs
            .iter()
            .map(|input| {
                branch_of(input, self.for_batch).filter(|branch| {
                    branch.exprs.len() == fields.len()
                        && branch
                            .exprs
                            .iter()
                            .zip_eq_fast(fields.iter())
                            .all(|(expr, field)| expr.return_type() == field.data_type())
                })
            })
            .collect();

        // The groups of branches that read the same base, in the order of their first branch.
        let mut groups: Vec<Vec<usize>> = vec![];
        for (index, branch) in branches.iter().enumerate() {
            let Some(branch) = branch else { continue };
            match groups
                .iter_mut()
                .find(|group| branches[group[0]].as_ref().expect("a branch").base == branch.base)
            {
                Some(group) => group.push(index),
                None => groups.push(vec![index]),
            }
        }
        groups.retain(|group| group.len() >= 2);
        if groups.is_empty() {
            return None;
        }

        // The new inputs of the union: a merged group takes the place of its first branch.
        let mut new_inputs: Vec<Option<PlanRef>> = inputs.iter().cloned().map(Some).collect();
        for group in &groups {
            let members: Vec<&Branch> = group
                .iter()
                .map(|&index| branches[index].as_ref().expect("a branch"))
                .collect();
            new_inputs[group[0]] = Some(merge(&members, self.for_batch));
            for &index in &group[1..] {
                new_inputs[index] = None;
            }
        }
        let mut new_inputs: Vec<PlanRef> = new_inputs.into_iter().flatten().collect();
        if new_inputs.len() == 1 {
            return new_inputs.pop();
        }
        Some(LogicalUnion::new(true, new_inputs).into())
    }
}

impl UnionScanMergeRule {
    pub fn create() -> BoxedRule {
        Box::new(UnionScanMergeRule { for_batch: false })
    }

    /// The variant for batch plans, see the rule.
    pub fn create_for_batch() -> BoxedRule {
        Box::new(UnionScanMergeRule { for_batch: true })
    }
}

/// The conjuncts that every member requires, and for each member those it requires besides.
pub(super) fn split_predicates(members: &[&Branch]) -> (Vec<ExprImpl>, Vec<Vec<ExprImpl>>) {
    let common: Vec<ExprImpl> = members[0]
        .predicate
        .iter()
        .filter(|conjunct| {
            members
                .iter()
                .all(|member| member.predicate.contains(conjunct))
        })
        .cloned()
        .collect();
    let own: Vec<Vec<ExprImpl>> = members
        .iter()
        .map(|member| {
            member
                .predicate
                .iter()
                .filter(|conjunct| !common.contains(conjunct))
                .cloned()
                .collect()
        })
        .collect();
    (common, own)
}

/// The single read of the base of the members, which read the same base, filtered by `below`
/// (over the columns of the base); and the columns of the table that the single scan reads: a
/// column of the base is the column of the read at its position among them (see
/// [`position_in`]). The shared sub-plan is read as it is.
pub(super) fn read_base(
    members: &[&Branch],
    below: Vec<ExprImpl>,
) -> (PlanRef, Option<Vec<usize>>) {
    let first = members[0];
    match first.base {
        Base::Share(_) => {
            let input = if below.is_empty() {
                first.plan.clone()
            } else {
                LogicalFilter::create(
                    first.plan.clone(),
                    Condition {
                        conjunctions: below,
                    },
                )
            };
            (input, None)
        }
        Base::Table(_) => {
            let scan: &LogicalScan = first.plan.as_logical_scan().expect("a scan");
            let mut read: BTreeSet<usize> = referred_columns(
                members
                    .iter()
                    .flat_map(|member| member.exprs.iter().chain(&member.predicate)),
            );
            read.extend(referred_columns(&below));
            let read: Vec<usize> = read.into_iter().collect();
            let scan = scan
                .clone_with_output_indices(read.clone())
                .clone_with_predicate(Condition {
                    conjunctions: below,
                });
            (scan.into(), Some(read))
        }
    }
}

/// The column of the read of [`read_base`] of a column of the base.
pub(super) fn position_in(read: &Option<Vec<usize>>, column: usize) -> usize {
    match read {
        None => column,
        Some(read) => read
            .iter()
            .position(|&other| other == column)
            .expect("the column is read"),
    }
}

/// Whether no row can pass the filters of two of the branches: for every pair, the conjunction
/// of their predicates is never `TRUE` (see [`is_never_true`], and [`excludes`] for a conjunct
/// and its negation).
fn pairwise_disjoint(members: &[&Branch]) -> bool {
    members.iter().enumerate().all(|(i, left)| {
        members[i + 1..].iter().all(|right| {
            let conjunctions: Vec<ExprImpl> = left
                .predicate
                .iter()
                .chain(&right.predicate)
                .cloned()
                .collect();
            is_never_true(&Condition { conjunctions })
                || left
                    .predicate
                    .iter()
                    .any(|a| right.predicate.iter().any(|b| excludes(a, b)))
        })
    })
}

/// Whether two conjuncts are never both `TRUE`: one is the negation of the other (`NOT e`,
/// `e IS NULL` against `e IS NOT NULL`, `e IS TRUE` against `e IS NOT TRUE`, `e IS FALSE`
/// against `e IS NOT FALSE`), for the same pure expression `e`.
fn excludes(a: &ExprImpl, b: &ExprImpl) -> bool {
    let negation = |expr: &ExprImpl| -> Option<(ExprType, ExprImpl)> {
        let call = expr.as_function_call()?;
        let [input] = call.inputs() else {
            return None;
        };
        let opposite = match call.func_type() {
            ExprType::Not => return Some((ExprType::Not, input.clone())),
            ExprType::IsNull => ExprType::IsNotNull,
            ExprType::IsNotNull => ExprType::IsNull,
            ExprType::IsTrue => ExprType::IsNotTrue,
            ExprType::IsNotTrue => ExprType::IsTrue,
            ExprType::IsFalse => ExprType::IsNotFalse,
            ExprType::IsNotFalse => ExprType::IsFalse,
            _ => return None,
        };
        Some((opposite, input.clone()))
    };
    let is_negation_of = |negated: &ExprImpl, other: &ExprImpl| match negation(negated) {
        // `NOT e` against `e`.
        Some((ExprType::Not, inner)) => inner == *other && inner.is_pure(),
        // `e IS NULL` against `e IS NOT NULL`, ...
        Some((opposite, inner)) => other.as_function_call().is_some_and(|call| {
            call.func_type() == opposite && call.inputs() == [inner.clone()] && inner.is_pure()
        }),
        None => false,
    };
    is_negation_of(a, b) || is_negation_of(b, a)
}

fn literal_flag(branch: usize) -> ExprImpl {
    ExprImpl::literal_bigint(branch as i64)
}

/// The output columns of the merged branches over `plan`, whose column `flag` holds the number
/// of the branch of each row: `CASE` on the flag of the expressions of the branches, mapped onto
/// the columns of `plan` by `on_plan`.
fn project_branches(
    members: &[&Branch],
    plan: PlanRef,
    flag: usize,
    on_plan: impl Fn(&ExprImpl) -> ExprImpl,
) -> PlanRef {
    let flag_is = |branch: usize| -> ExprImpl {
        FunctionCall::new_unchecked(
            ExprType::Equal,
            vec![
                InputRef::new(flag, DataType::Int64).into(),
                literal_flag(branch),
            ],
            DataType::Boolean,
        )
        .into()
    };
    let exprs: Vec<ExprImpl> = (0..members[0].exprs.len())
        .map(|column| {
            let of_branch: Vec<ExprImpl> = members
                .iter()
                .map(|member| on_plan(&member.exprs[column]))
                .collect();
            if of_branch.iter().all(|expr| *expr == of_branch[0]) {
                return of_branch[0].clone();
            }
            let return_type = of_branch[0].return_type();
            let last = of_branch.len() - 1;
            let mut inputs = vec![];
            for (branch, expr) in of_branch.into_iter().enumerate() {
                // The rows of the last branch are the only ones left.
                if branch < last {
                    inputs.push(flag_is(branch));
                }
                inputs.push(expr);
            }
            FunctionCall::new_unchecked(ExprType::Case, inputs, return_type).into()
        })
        .collect();
    LogicalProject::create(plan, exprs)
}

/// Builds the single read of the branches, which read the same base.
///
/// - Branches whose filters no row can pass together (`*_merge_disjoint_union_scans`): each row
///   gives at most one row, that of the first branch whose filter is `TRUE`; the number of that
///   branch is computed from the row, and no copy is made.
/// - Otherwise, an `Expand` makes one copy of the row per branch, numbered by its flag. With
///   `*_merge_union_scans_conditional_copies`, the copy of a branch is only made when its filter
///   is `TRUE`, evaluated once per row below the `Expand`; without, every copy is made and a
///   filter drops those of the branches whose filter is not `TRUE`.
fn merge(members: &[&Branch], for_batch: bool) -> PlanRef {
    let ctx = members[0].plan.ctx();
    let config = ctx.session_ctx().config();
    let (disjoint_enabled, conditional_enabled) = if for_batch {
        (
            config.batch_merge_disjoint_union_scans(),
            config.batch_merge_union_scans_conditional_copies(),
        )
    } else {
        (
            config.streaming_merge_disjoint_union_scans(),
            config.streaming_merge_union_scans_conditional_copies(),
        )
    };
    drop(config);

    // What every branch requires is checked once below, with one of what each branch requires
    // besides; the latter is checked again for the rows of each branch.
    let (common, own) = split_predicates(members);
    let mut below = common;
    if own.iter().all(|conjuncts| !conjuncts.is_empty()) {
        below.push(
            own.iter()
                .map(|conjuncts| and_all(conjuncts.clone()))
                .reduce(or)
                .expect("at least two branches"),
        );
    }
    let disjoint = disjoint_enabled && pairwise_disjoint(members);
    let (input, read) = read_base(members, below);
    let position = |column: usize| position_in(&read, column);
    let width = input.schema().len();
    let types: Vec<DataType> = input
        .schema()
        .fields()
        .iter()
        .map(|field| field.data_type())
        .collect();
    // An expression over the columns of the base, over the columns of the read shifted by
    // `offset`.
    let on_read = |expr: &ExprImpl, offset: usize| {
        map_input_refs(expr, |r| {
            let column = position(r.index());
            InputRef::new(offset + column, types[column].clone()).into()
        })
    };
    // What each branch requires besides, over the columns of the read (`None`: nothing).
    let conditions: Vec<Option<ExprImpl>> = own
        .into_iter()
        .map(|conjuncts| (!conjuncts.is_empty()).then(|| on_read(&and_all(conjuncts), 0)))
        .collect();
    let identity = || -> Vec<ExprImpl> {
        (0..width)
            .map(|column| InputRef::new(column, types[column].clone()).into())
            .collect()
    };

    if disjoint {
        // The number of the branch of a row: the first branch whose condition is `TRUE`. The read
        // only gives rows for which one condition is `TRUE` (the `OR` of the conditions, or a
        // branch without one), so the last branch takes the rest. At most one condition is
        // `TRUE`: the row is that of the branch.
        let last = members.len() - 1;
        let mut inputs = vec![];
        for (branch, condition) in conditions.into_iter().enumerate().take(last) {
            inputs.push(condition.unwrap_or_else(|| ExprImpl::literal_bool(true)));
            inputs.push(literal_flag(branch));
        }
        inputs.push(literal_flag(last));
        let flag: ExprImpl =
            FunctionCall::new_unchecked(ExprType::Case, inputs, DataType::Int64).into();
        let mut exprs = identity();
        exprs.push(flag);
        let flagged = LogicalProject::create(input, exprs);
        return project_branches(members, flagged, width, |expr| on_read(expr, 0));
    }

    if conditional_enabled && conditions.iter().any(Option::is_some) {
        // The condition of each branch, computed once per row, decides which copies are made.
        let mut exprs = identity();
        let mut condition_columns = vec![];
        for condition in conditions {
            condition_columns.push(condition.map(|condition| {
                exprs.push(condition);
                exprs.len() - 1
            }));
        }
        let expand_width = exprs.len();
        let with_conditions = LogicalProject::create(input, exprs);
        let expand: PlanRef = LogicalExpand::new_with_conditions(
            with_conditions,
            vec![(0..expand_width).collect(); members.len()],
            condition_columns,
        )
        .into();
        // The expressions refer to the original columns, in the second half of the output.
        return project_branches(members, expand, 2 * expand_width, |expr| {
            on_read(expr, expand_width)
        });
    }

    // One copy of each row per branch: the copy of the branch `i` has `flag = i`. Every subset
    // keeps every column, so that no column is replaced with `NULL`; the expressions below refer
    // to the original columns, in the second half of the output.
    let expand: PlanRef = LogicalExpand::create(input, vec![(0..width).collect(); members.len()]);
    let flag_is = |branch: usize| -> ExprImpl {
        FunctionCall::new_unchecked(
            ExprType::Equal,
            vec![
                InputRef::new(2 * width, DataType::Int64).into(),
                literal_flag(branch),
            ],
            DataType::Boolean,
        )
        .into()
    };

    // The copy of a branch is kept when what the branch requires besides is true. `CASE`
    // evaluates the condition of a branch on the copies of that branch only.
    let filtered = if conditions.iter().all(Option::is_none) {
        expand
    } else {
        let mut inputs = vec![];
        for (branch, condition) in conditions.into_iter().enumerate() {
            inputs.push(flag_is(branch));
            inputs.push(match condition {
                None => ExprImpl::literal_bool(true),
                // Over the original columns of the copy.
                Some(condition) => map_input_refs(&condition, |r| {
                    InputRef::new(width + r.index(), r.return_type()).into()
                }),
            });
        }
        let predicate: ExprImpl =
            FunctionCall::new_unchecked(ExprType::Case, inputs, DataType::Boolean).into();
        LogicalFilter::create(
            expand,
            Condition {
                conjunctions: vec![predicate],
            },
        )
    };
    project_branches(members, filtered, 2 * width, |expr| on_read(expr, width))
}

/// Whether the scan of a table may be shared by the branches of a union. As for the merged
/// branches, the scan of a table with a watermark is left alone.
fn is_shareable_scan(scan: &LogicalScan) -> bool {
    let table = scan.table();
    scan.as_of().is_none()
        && !matches!(table.table_type(), TableType::Internal)
        && !table.stream_key().is_empty()
        && table.watermark_columns.ones().next().is_none()
}

/// The scans of a plan that may be shared, outside the shared sub-plans, which are already read
/// once.
fn collect_scans(plan: &PlanRef, scans: &mut Vec<PlanRef>) {
    if plan.as_logical_share().is_some() {
        return;
    }
    if let Some(scan) = plan.as_logical_scan() {
        if is_shareable_scan(scan) {
            scans.push(plan.clone());
        }
        return;
    }
    for input in plan.inputs() {
        collect_scans(&input, scans);
    }
}

/// Replaces the scans of a plan, outside the shared sub-plans.
fn replace_scans(plan: &PlanRef, replacements: &HashMap<PlanNodeId, PlanRef>) -> PlanRef {
    if let Some(replacement) = replacements.get(&plan.id()) {
        return replacement.clone();
    }
    if plan.as_logical_share().is_some() {
        return plan.clone();
    }
    let inputs = plan.inputs();
    if inputs.is_empty() {
        return plan.clone();
    }
    let new_inputs: Vec<PlanRef> = inputs
        .iter()
        .map(|input| replace_scans(input, replacements))
        .collect();
    if new_inputs
        .iter()
        .zip_eq_fast(inputs.iter())
        .all(|(new, old)| new.id() == old.id())
    {
        return plan.clone();
    }
    plan.clone_root_with_inputs(&new_inputs)
}

/// Reads once, in a shared scan, the table that several branches of a union read, whatever the
/// branches do with its rows.
///
/// ```text
/// Union                                Union
/// ├─Join(on: a.x = c.k)                ├─Join(on: a.x = c.k)
/// │ ├─Filter(p0)                       │ ├─Filter(p0)
/// │ │ └─Scan(a, [x])              =>   │ │ └─Project(x)
/// │ └─Scan(c)                          │ │   └─Share
/// └─ProjectSet(unnest(a.arr))          │ │     └─Scan(a, [x, arr])
///   └─Scan(a, [arr])                   │ └─Scan(c)
///                                      └─ProjectSet(unnest(arr))
///                                        └─Project(arr)
///                                          └─Share (the same)
/// ```
///
/// Each scan is replaced with a filter and a projection of the shared scan that give its rows:
/// the rows of every branch are unchanged. The table is scanned and backfilled once instead of
/// once per scan. Only the scans of the table in at least two branches are shared, and only
/// outside the shared sub-plans of the branches. Applied after [`UnionScanMergeRule`], which
/// leaves fewer operators when the branches only filter and project the table. Each shared scan
/// adds a fragment: fewer scans and backfills against more actors and exchanges, a trade-off
/// left to its own variable `streaming_share_union_scans`.
pub struct UnionScanShareRule;

impl Rule<Logical> for UnionScanShareRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let union = plan.as_logical_union()?;
        if union.source_col().is_some() {
            return None;
        }
        let inputs = plan.inputs();

        // The scans of each table, with the branch they are in.
        let mut groups: Vec<(TableId, Vec<(usize, PlanRef)>)> = vec![];
        for (branch, input) in inputs.iter().enumerate() {
            let mut scans = vec![];
            collect_scans(input, &mut scans);
            for scan in scans {
                let table_id = scan.as_logical_scan().expect("a scan").table().id();
                match groups.iter_mut().find(|(id, _)| *id == table_id) {
                    Some((_, members)) => {
                        if members.iter().all(|(_, other)| other.id() != scan.id()) {
                            members.push((branch, scan));
                        }
                    }
                    None => groups.push((table_id, vec![(branch, scan)])),
                }
            }
        }

        let mut replacements: HashMap<PlanNodeId, PlanRef> = HashMap::new();
        for (_, members) in &groups {
            let branches: BTreeSet<usize> = members.iter().map(|(branch, _)| *branch).collect();
            if branches.len() < 2 {
                continue;
            }
            let scans: Vec<&LogicalScan> = members
                .iter()
                .map(|(_, scan)| scan.as_logical_scan().expect("a scan"))
                .collect();
            // The shared scan reads every column that one of the scans outputs or filters on.
            let mut columns: BTreeSet<usize> = BTreeSet::new();
            for scan in &scans {
                columns.extend(scan.output_col_idx().iter().copied());
                columns.extend(referred_columns(&scan.predicate().conjunctions));
            }
            let columns: Vec<usize> = columns.into_iter().collect();
            let position = |column: usize| {
                columns
                    .iter()
                    .position(|&other| other == column)
                    .expect("the column is read")
            };
            let shared: PlanRef = LogicalShare::create(
                scans[0]
                    .clone_with_output_indices(columns.clone())
                    .clone_with_predicate(Condition::true_cond())
                    .into(),
            );
            for ((_, member), scan) in members.iter().zip_eq_fast(scans.iter()) {
                // The predicate of a scan refers to the columns of the table.
                let input = if scan.predicate().always_true() {
                    shared.clone()
                } else {
                    let conjunctions = scan
                        .predicate()
                        .conjunctions
                        .iter()
                        .map(|conjunct| {
                            map_input_refs(conjunct, |r| {
                                InputRef::new(position(r.index()), r.return_type()).into()
                            })
                        })
                        .collect();
                    LogicalFilter::create(shared.clone(), Condition { conjunctions })
                };
                let exprs: Vec<ExprImpl> = scan
                    .output_col_idx()
                    .iter()
                    .map(|&column| {
                        InputRef::new(position(column), table_column(scan, column).return_type())
                            .into()
                    })
                    .collect();
                replacements.insert(member.id(), LogicalProject::create(input, exprs));
            }
        }
        if replacements.is_empty() {
            return None;
        }
        let new_inputs: Vec<PlanRef> = inputs
            .iter()
            .map(|input| replace_scans(input, &replacements))
            .collect();
        Some(plan.clone_root_with_inputs(&new_inputs))
    }
}

impl UnionScanShareRule {
    pub fn create() -> BoxedRule {
        Box::new(UnionScanShareRule)
    }
}
