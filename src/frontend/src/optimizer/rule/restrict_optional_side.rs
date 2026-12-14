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

//! Restricts the optional side of a left join to the rows that read it
//! (`streaming_restrict_optional_side`).
//!
//! ```text
//! SELECT p.id, CASE WHEN p.status = 'partial' THEN r.total ELSE p.amount END
//! FROM p LEFT JOIN (SELECT id, sum(x) AS total FROM q, unnest(q.items) AS x GROUP BY id) r
//!   ON p.id = r.id
//! WHERE p.status <> 'partial' OR r.id IS NOT NULL
//!
//! Project(CASE ..)                              Project(CASE ..)
//! └─Filter(status <> 'partial' OR ..)           └─Filter(status <> 'partial' OR ..)
//!   └─Join(LeftOuter, p.id = r.id)                └─Join(LeftOuter, p.id = r.id)
//!     ├─p                                 =>        ├─Share(p)
//!     └─Agg(group by id)                            └─Agg(group by id)
//!       └─ProjectSet(unnest)                          └─ProjectSet(unnest)
//!         └─Scan(q)                                     └─Join(LeftSemi, q.id = k.id)
//!                                                         ├─Scan(q)
//!                                                         └─Project(id) as k
//!                                                           └─Filter(status = 'partial' OR status IS NULL)
//!                                                             └─Share(p)
//! ```
//!
//! # Read condition
//!
//! The chain of projections and filters above the join is read bottom-up. A column is *free*
//! when it reads nothing of the optional side `r`, *raw* when it reads it without a guard, and
//! *guarded* when it reads it only under conditions that were added to the read condition `ρ`:
//!
//! - `CASE WHEN c THEN f(r) .. END` with free conditions and a free `ELSE` (or none) reads `r`
//!   only when the condition of a branch that reads it is `TRUE`: each such `c IS TRUE` is added
//!   to `ρ` (a superset of the rows that reach the branch: restricting to more keys is exact
//!   too);
//! - a conjunct `d OR f(r)` of a filter with a free `d` reads `r` only when `d` is not `TRUE`:
//!   `d IS NOT TRUE` is added to `ρ`.
//!
//! A raw column that leaves the chain, or a raw conjunct, forbids the rewrite. `ρ` is the `OR`
//! of what was added, over the columns of the preserved side `p`.
//!
//! # Correctness
//!
//! The optional side must be an aggregation grouped by exactly the join columns (below
//! projections and filters), so each row of `p` matches at most one row of `r` and the join
//! outputs each row of `p` once with or without its match. For a row of `p` where `ρ` is not
//! `TRUE`, every expression of the chain has the same value whatever the columns of `r` hold:
//! losing its match changes nothing. For a row where `ρ` is `TRUE`, its key is among the keys of
//! `σ_ρ(p)`, so its match is kept. The semi join on the group key commutes with the aggregation
//! (it keeps or drops whole groups), with projections and filters, with a `ProjectSet` (the key
//! is repeated on every row of an input row) and with the preserved side of an inner or left
//! join, so it is pushed below them. `ρ` is deterministic and was already evaluated by the
//! original plan on every row of `p`. Both scans of `p` are one shared sub-plan.
//!
//! # Cost
//!
//! Per row of the restricted input (`w` are widths in bytes, `s` the estimated selectivity of
//! `ρ`):
//!
//! - added: the semi join keeps every row of the restricted input, `w_in`, and the keys of
//!   `σ_ρ(p)`, `s * w_key`;
//! - saved: `(1 - s) * w_saved`, where `w_saved` sums the state of the stateful operators between
//!   the restricted input and the left join, and of the right side of the left join itself: for a
//!   join its input row, for an aggregation its group key and its calls (the input row when a
//!   call keeps its input rows), each counted once per row of the restricted input (no explosion
//!   factor is assumed for a `ProjectSet`, which under-estimates what is saved).
//!
//! The rewrite is done when `s <= max_selectivity` and `(1 - s) * w_saved > w_in + s * w_key`.
//! The decision is frozen with the plan: if the selectivity later grows to 1, the plan does the
//! work of the original one plus the semi join state, `w_in + w_key` per row, and the copy of
//! the keys through one more exchange.

use std::collections::{BTreeSet, HashMap, HashSet};

use risingwave_common::types::DataType;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_expr::aggregate::{AggType, PbAggKind};
use risingwave_pb::plan_common::JoinType;

use super::covered_outer_join_rule::inclusions;
use super::prelude::PlanRef;
use super::self_aggregate_join_rule::estimated_width;
use crate::expr::{ExprImpl, ExprRewriter, ExprType, FunctionCall, InputRef};
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::plan_node::{
    LogicalFilter, LogicalJoin, LogicalProject, LogicalShare, PlanNodeId, PlanTreeNodeBinary,
    PlanTreeNodeUnary,
};
use crate::optimizer::selectivity_estimator::{self, SelectivityEstimate};
use crate::utils::{Condition, Substitute};

/// Bytes assumed for a value of a type without a bound (`jsonb`, arrays...).
const UNBOUNDED_WIDTH: usize = 256;
/// Bytes of the state of an aggregate call that does not keep its input rows.
const AGG_CALL_WIDTH: usize = 16;

/// Applies the rewrite wherever it is exact and estimated to pay. Returns the plan and the
/// number of left joins rewritten.
pub fn restrict_optional_sides(plan: PlanRef) -> (PlanRef, usize) {
    let mut pass = Pass {
        done: HashMap::new(),
        tried: HashSet::new(),
        applied: 0,
    };
    let plan = pass.walk(&plan);
    (plan, pass.applied)
}

struct Pass {
    /// The result for each node visited: a shared node is rewritten once.
    done: HashMap<PlanNodeId, PlanRef>,
    /// The joins already examined, from the top of their chain: not again from inside it.
    tried: HashSet<PlanNodeId>,
    applied: usize,
}

impl Pass {
    fn walk(&mut self, plan: &PlanRef) -> PlanRef {
        if let Some(done) = self.done.get(&plan.id()) {
            return done.clone();
        }
        let result = recursive_walk(self, plan);
        self.done.insert(plan.id(), result.clone());
        result
    }

    fn walk_inputs(&mut self, plan: &PlanRef) -> PlanRef {
        let inputs = plan.inputs();
        let new_inputs: Vec<PlanRef> = inputs.iter().map(|input| self.walk(input)).collect();
        if inputs
            .iter()
            .zip_eq_fast(new_inputs.iter())
            .all(|(a, b)| a.id() == b.id())
        {
            plan.clone()
        } else {
            plan.clone_root_with_inputs(&new_inputs)
        }
    }
}

fn recursive_walk(pass: &mut Pass, plan: &PlanRef) -> PlanRef {
    use risingwave_common::util::recursive::{self, Recurse};
    recursive::tracker!().recurse(|_| {
        // The chain of projections and filters from this node down, top first.
        let mut chain = vec![];
        let mut bottom = plan.clone();
        while bottom.as_logical_project().is_some() || bottom.as_logical_filter().is_some() {
            chain.push(bottom.clone());
            bottom = bottom.inputs()[0].clone();
        }
        if !chain.is_empty()
            && let Some(join) = bottom.as_logical_join()
            && pass.tried.insert(bottom.id())
            && let Some(rewritten) = try_restrict(pass, join, &chain)
        {
            pass.applied += 1;
            // The chain again, above the rewritten join.
            return chain.iter().rev().fold(rewritten, |input, node| {
                node.clone_root_with_inputs(&[input])
            });
        }
        pass.walk_inputs(plan)
    })
}

/// What a column of the chain reads of the optional side.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Class {
    Free,
    Guarded,
    Raw,
}

/// The analysis of the chain: the classes of the columns of the current level, their expression
/// over the output of the join when they are free, and the terms of the read condition.
struct Guards {
    classes: Vec<Class>,
    /// For a free column, its expression over the output columns of the join.
    exprs: Vec<ExprImpl>,
    /// Over the output columns of the join.
    read_condition: Vec<ExprImpl>,
}

impl Guards {
    /// The expression over the output columns of the join, for an expression of the current
    /// level that only reads free columns.
    fn inline(&self, expr: &ExprImpl) -> ExprImpl {
        Substitute {
            mapping: self.exprs.clone(),
        }
        .rewrite_expr(expr.clone())
    }

    fn class_of_refs(&self, expr: &ExprImpl) -> Class {
        let refs = expr.collect_input_refs(self.classes.len());
        let mut class = Class::Free;
        for column in refs.ones() {
            match self.classes[column] {
                Class::Raw => return Class::Raw,
                Class::Guarded => class = Class::Guarded,
                Class::Free => {}
            }
        }
        class
    }

    /// The class of an expression of the current level; adds to the read condition the guards
    /// that it finds.
    fn classify(&mut self, expr: &ExprImpl) -> Class {
        let by_refs = self.class_of_refs(expr);
        if by_refs != Class::Raw {
            return by_refs;
        }
        let Some(call) = expr.as_function_call() else {
            return Class::Raw;
        };
        if call.func_type() != ExprType::Case {
            // Any other function of a raw argument is raw, whatever its other arguments.
            return Class::Raw;
        }
        // `CASE WHEN c1 THEN v1 .. [ELSE e] END`.
        let inputs = call.inputs();
        let branches = inputs.len() / 2;
        if (0..branches).any(|i| self.class_of_refs(&inputs[2 * i]) != Class::Free) {
            return Class::Raw;
        }
        if inputs.len() % 2 == 1 && self.classify(&inputs[inputs.len() - 1]) == Class::Raw {
            return Class::Raw;
        }
        for i in 0..branches {
            if self.classify(&inputs[2 * i + 1]) == Class::Raw {
                let condition = self.inline(&inputs[2 * i]);
                self.read_condition.push(is_true(condition));
            }
        }
        Class::Guarded
    }

    /// A conjunct of a filter: `false` when it reads the optional side without a guard.
    fn conjunct(&mut self, expr: &ExprImpl) -> bool {
        if self.class_of_refs(expr) != Class::Raw {
            return true;
        }
        let disjuncts = disjuncts(expr);
        let (free, others): (Vec<&ExprImpl>, Vec<&ExprImpl>) = disjuncts
            .iter()
            .partition(|d| self.class_of_refs(d) == Class::Free);
        let mut raw = false;
        for other in others {
            raw |= self.classify(other) == Class::Raw;
        }
        if !raw {
            return true;
        }
        if free.is_empty() {
            return false;
        }
        // The raw terms are read when no free term is `TRUE`.
        let free: Vec<ExprImpl> = free.into_iter().map(|d| self.inline(d)).collect();
        let Some(any) = or_all(free) else {
            return false;
        };
        let Ok(not_true) = FunctionCall::new(ExprType::IsNotTrue, vec![any]) else {
            return false;
        };
        self.read_condition.push(not_true.into());
        true
    }
}

fn is_true(expr: ExprImpl) -> ExprImpl {
    match FunctionCall::new(ExprType::IsTrue, vec![expr.clone()]) {
        Ok(call) => call.into(),
        Err(_) => expr,
    }
}

fn disjuncts(expr: &ExprImpl) -> Vec<ExprImpl> {
    match expr.as_function_call() {
        Some(call) if call.func_type() == ExprType::Or => {
            call.inputs().iter().flat_map(disjuncts).collect()
        }
        _ => vec![expr.clone()],
    }
}

fn or_all(exprs: Vec<ExprImpl>) -> Option<ExprImpl> {
    let mut exprs = exprs.into_iter();
    let first = exprs.next()?;
    exprs.try_fold(first, |acc, expr| {
        FunctionCall::new(ExprType::Or, vec![acc, expr])
            .ok()
            .map(Into::into)
    })
}

/// The read condition of the optional side of `join`, over the columns of its left input, when
/// every use of the optional side in the chain is guarded.
fn read_condition(join: &LogicalJoin, chain: &[PlanRef]) -> Option<ExprImpl> {
    let left_len = join.left().schema().len();
    let output_indices = join.output_indices();
    let schema = join.schema();
    let mut guards = Guards {
        classes: output_indices
            .iter()
            .map(|&internal| {
                if internal < left_len {
                    Class::Free
                } else {
                    Class::Raw
                }
            })
            .collect(),
        exprs: (0..output_indices.len())
            .map(|i| InputRef::new(i, schema.fields()[i].data_type()).into())
            .collect(),
        read_condition: vec![],
    };
    for node in chain.iter().rev() {
        if let Some(filter) = node.as_logical_filter() {
            for conjunct in &filter.predicate().conjunctions {
                if !guards.conjunct(conjunct) {
                    return None;
                }
            }
        } else {
            let project = node.as_logical_project()?;
            let mut classes = vec![];
            let mut exprs = vec![];
            for expr in project.exprs() {
                let class = guards.classify(expr);
                // Only a free column is read through its expression.
                exprs.push(if class == Class::Free {
                    guards.inline(expr)
                } else {
                    expr.clone()
                });
                classes.push(class);
            }
            guards.classes = classes;
            guards.exprs = exprs;
        }
    }
    if guards.classes.contains(&Class::Raw) || guards.read_condition.is_empty() {
        return None;
    }
    let condition = or_all(guards.read_condition)?;
    if condition.is_impure() || condition.count_nows() > 0 {
        return None;
    }
    // A free expression reads no column of the right side.
    let refs = condition.collect_input_refs(output_indices.len());
    if refs.ones().any(|output| output_indices[output] >= left_len) {
        return None;
    }
    // From the output columns of the join to the columns of its left input (a placeholder for
    // the columns of the right side, which are not read).
    let mapping: Vec<ExprImpl> = output_indices
        .iter()
        .enumerate()
        .map(|(output, &internal)| {
            let index = if internal < left_len { internal } else { 0 };
            InputRef::new(index, schema.fields()[output].data_type()).into()
        })
        .collect();
    Some(RefMap(mapping).rewrite_expr(condition))
}

/// Replaces each column with the given expression, without the type check of [`Substitute`]
/// (the columns that are not read hold placeholders).
struct RefMap(Vec<ExprImpl>);

impl ExprRewriter for RefMap {
    fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
        self.0[input_ref.index()].clone()
    }
}

/// Bytes of a row of the given types.
fn row_width<'a>(types: impl Iterator<Item = &'a DataType>) -> usize {
    types
        .map(|data_type| estimated_width(data_type).unwrap_or(UNBOUNDED_WIDTH))
        .sum()
}

fn plan_width(plan: &PlanRef) -> usize {
    row_width(plan.schema().fields().iter().map(|field| &field.data_type))
}

/// The restricted plan and the widths of the cost model.
struct Restricted {
    plan: PlanRef,
    /// Bytes of a row of the input that the semi join keeps.
    width_in: usize,
    /// Bytes of state per row of that input in the operators above it, up to `plan`.
    width_saved: usize,
}

/// Pushes the semi join with `keys_plan` (one column per key, in the order of `keys`) on the
/// columns `keys` of `plan` as far down as it commutes, and places it there.
fn restrict(plan: &PlanRef, keys: &[usize], keys_plan: &PlanRef) -> Restricted {
    // The keys in the input of a node that passes them through, if it does.
    let below = |input: PlanRef, input_keys: Option<Vec<usize>>, state: usize| {
        input_keys.map(|input_keys| {
            let inner = restrict(&input, &input_keys, keys_plan);
            (inner, state)
        })
    };
    let pushed: Option<(Restricted, usize)> = if let Some(project) = plan.as_logical_project() {
        let input_keys = keys
            .iter()
            .map(|&k| project.exprs()[k].as_input_ref().map(|r| r.index()))
            .collect();
        below(project.input(), input_keys, 0)
    } else if let Some(filter) = plan.as_logical_filter() {
        below(filter.input(), Some(keys.to_vec()), 0)
    } else if let Some(project_set) = plan.as_logical_project_set() {
        // The first output column is the `projected_row_id`.
        let input_keys = keys
            .iter()
            .map(|&k| {
                k.checked_sub(1)
                    .and_then(|i| project_set.select_list()[i].as_input_ref())
                    .map(|r| r.index())
            })
            .collect();
        below(project_set.input(), input_keys, 0)
    } else if let Some(agg) = plan.as_logical_agg()
        && agg.grouping_sets().is_empty()
    {
        let group_key: Vec<usize> = agg.group_key().indices().collect();
        let input_keys = keys.iter().map(|&k| group_key.get(k).copied()).collect();
        // The state of the aggregation: its group key and its calls; a call that keeps its
        // input rows (`min`, `max`, `string_agg`... over an input that may retract) is counted
        // as one input row.
        let input = agg.input();
        let keeps_rows = agg.agg_calls().iter().any(|call| {
            !matches!(
                call.agg_type,
                AggType::Builtin(PbAggKind::Count | PbAggKind::Sum | PbAggKind::Sum0)
            )
        });
        let state = row_width(
            group_key
                .iter()
                .map(|&c| &input.schema().fields()[c].data_type),
        ) + if keeps_rows {
            plan_width(&input)
        } else {
            AGG_CALL_WIDTH * agg.agg_calls().len()
        };
        below(input, input_keys, state)
    } else if let Some(join) = plan.as_logical_join()
        && matches!(join.join_type(), JoinType::Inner | JoinType::LeftOuter)
    {
        let left_len = join.left().schema().len();
        let internal: Vec<usize> = keys.iter().map(|&k| join.output_indices()[k]).collect();
        let input_keys = internal
            .iter()
            .all(|&c| c < left_len)
            .then(|| internal.clone());
        // The join keeps the rows of its left input.
        let state = plan_width(&join.left());
        match input_keys {
            Some(input_keys) => {
                let inner = restrict(&join.left(), &input_keys, keys_plan);
                Some((
                    Restricted {
                        plan: plan.clone_root_with_inputs(&[inner.plan.clone(), join.right()]),
                        ..inner
                    },
                    state,
                ))
            }
            None => None,
        }
    } else {
        None
    };
    match pushed {
        Some((inner, state)) => Restricted {
            // A join was rebuilt above with both its inputs.
            plan: if plan.as_logical_join().is_some() {
                inner.plan
            } else {
                plan.clone_root_with_inputs(&[inner.plan])
            },
            width_in: inner.width_in,
            width_saved: inner.width_saved + state,
        },
        None => {
            // The semi join, here.
            let offset = plan.schema().len();
            let conjunctions = keys
                .iter()
                .enumerate()
                .filter_map(|(position, &key)| {
                    let data_type = plan.schema().fields()[key].data_type();
                    FunctionCall::new(
                        ExprType::Equal,
                        vec![
                            InputRef::new(key, data_type.clone()).into(),
                            InputRef::new(offset + position, data_type).into(),
                        ],
                    )
                    .ok()
                    .map(Into::into)
                })
                .collect();
            let semi = LogicalJoin::new(
                plan.clone(),
                keys_plan.clone(),
                JoinType::LeftSemi,
                Condition { conjunctions },
            );
            Restricted {
                plan: semi.into(),
                width_in: plan_width(plan),
                width_saved: 0,
            }
        }
    }
}

/// The aggregation grouped by exactly the given columns that `plan` is, below projections of
/// plain columns and filters; and the columns in that aggregation's output.
fn is_unique_aggregation(plan: &PlanRef, keys: &[usize]) -> bool {
    if let Some(project) = plan.as_logical_project() {
        let Some(input_keys) = keys
            .iter()
            .map(|&k| project.exprs()[k].as_input_ref().map(|r| r.index()))
            .collect::<Option<Vec<_>>>()
        else {
            return false;
        };
        return is_unique_aggregation(&project.input(), &input_keys);
    }
    if let Some(filter) = plan.as_logical_filter() {
        return is_unique_aggregation(&filter.input(), keys);
    }
    if let Some(agg) = plan.as_logical_agg() {
        let group = agg.group_key().len();
        let keys: BTreeSet<usize> = keys.iter().copied().collect();
        return agg.grouping_sets().is_empty()
            && group > 0
            && keys.len() == group
            && keys.iter().all(|&k| k < group);
    }
    false
}

/// The estimate of the share of the rows of `left` where `condition` (over its columns) is
/// `TRUE`: the selectivity of the same predicate over the one relation whose columns it reads.
fn estimate(left: &PlanRef, condition: &ExprImpl) -> Option<SelectivityEstimate> {
    let ctx = left.ctx();
    let declared = ctx
        .session_ctx()
        .config()
        .streaming_restrict_optional_side_assumed_selectivity_percent();
    if declared >= 0 {
        return Some(SelectivityEstimate {
            selectivity: (declared as f64 / 100.0).clamp(0.0, 1.0),
            rows: None,
            source: selectivity_estimator::EstimateSource::Declared,
        });
    }
    let refs: Vec<usize> = condition
        .collect_input_refs(left.schema().len())
        .ones()
        .collect();
    // Every row of `left` holds, in the columns read, the values of a row of one relation: the
    // predicate is counted over that relation.
    let within = inclusions(left).within;
    let (table_id, columns) = within.iter().find_map(|inclusion| {
        refs.iter()
            .map(|&column| {
                inclusion
                    .columns
                    .iter()
                    .find(|&&(_, c)| c == column)
                    .map(|&(id, _)| (column, id))
            })
            .collect::<Option<Vec<_>>>()
            .map(|columns| (inclusion.table, columns))
    })?;
    let scan = find_scan(left, table_id)?;
    let scan = scan.as_logical_scan()?;
    let table = scan.table();
    // The condition over the columns of the table, by position.
    let mut mapping: Vec<ExprImpl> = (0..left.schema().len())
        .map(|i| InputRef::new(i, left.schema().fields()[i].data_type()).into())
        .collect();
    for (column, id) in columns {
        let position = table.columns().iter().position(|c| c.column_id() == id)?;
        mapping[column] =
            InputRef::new(position, table.columns()[position].data_type().clone()).into();
    }
    let predicate = Condition::with_expr(RefMap(mapping).rewrite_expr(condition.clone()));
    selectivity_estimator::estimate(&ctx, scan, &predicate, None)
}

fn find_scan(plan: &PlanRef, table_id: risingwave_common::catalog::TableId) -> Option<PlanRef> {
    if plan
        .as_logical_scan()
        .is_some_and(|scan| scan.table().id == table_id)
    {
        return Some(plan.clone());
    }
    plan.inputs()
        .iter()
        .find_map(|input| find_scan(input, table_id))
}

fn try_restrict(pass: &mut Pass, join: &LogicalJoin, chain: &[PlanRef]) -> Option<PlanRef> {
    if join.join_type() != JoinType::LeftOuter {
        return None;
    }
    // The condition: equalities of plain columns of both sides, nothing else.
    let left_len = join.left().schema().len();
    let conjuncts = &join.on().conjunctions;
    let pairs: Vec<(usize, usize)> = conjuncts
        .iter()
        .map(|expr| {
            let (a, b) = expr.as_eq_cond()?;
            match (a.index() < left_len, b.index() < left_len) {
                (true, false) => Some((a.index(), b.index() - left_len)),
                (false, true) => Some((b.index(), a.index() - left_len)),
                _ => None,
            }
        })
        .collect::<Option<_>>()?;
    if pairs.is_empty() {
        return None;
    }
    let (left_keys, right_keys): (Vec<usize>, Vec<usize>) = pairs.into_iter().unzip();
    if !is_unique_aggregation(&join.right(), &right_keys) {
        return None;
    }
    let condition = read_condition(join, chain)?;

    let left = pass.walk(&join.left());
    let right = pass.walk(&join.right());
    let estimate = estimate(&left, &condition)?;
    let config = left.ctx().session_ctx().config().clone();
    let max = config.streaming_restrict_optional_side_max_selectivity_percent() as f64 / 100.0;
    let selectivity = estimate.selectivity;

    // The keys of the rows that read the optional side, from the preserved side shared with
    // the join.
    let shared = LogicalShare::create(left);
    let keys_plan = LogicalProject::create(
        LogicalFilter::create(shared.clone(), Condition::with_expr(condition)),
        left_keys
            .iter()
            .map(|&k| InputRef::new(k, shared.schema().fields()[k].data_type()).into())
            .collect(),
    );
    let restricted = restrict(&right, &right_keys, &keys_plan);
    let width_key = plan_width(&keys_plan) as f64;
    // The right side of the left join keeps the rows of the optional side.
    let saved = (restricted.width_saved + plan_width(&right)) as f64;
    let added = restricted.width_in as f64 + selectivity * width_key;
    let pays = selectivity <= max && (1.0 - selectivity) * saved > added;
    left_ctx_notice(
        &shared,
        format!(
            "streaming_restrict_optional_side: a left join whose optional side is read by an \
             estimated {:.1}% of the rows ({}{}) is {}: state saved {:.0} bytes per restricted \
             row, added {:.0}",
            selectivity * 100.0,
            estimate.source.as_str(),
            estimate
                .rows
                .map_or(String::new(), |rows| format!(", {rows} rows counted")),
            if pays { "restricted" } else { "left as it is" },
            (1.0 - selectivity) * saved,
            added,
        ),
    );
    if !pays {
        return None;
    }
    let (_, _, on, join_type, output_indices) = join.clone().decompose();
    Some(
        LogicalJoin::with_output_indices(shared, restricted.plan, join_type, on, output_indices)
            .into(),
    )
}

fn left_ctx_notice(plan: &PlanRef, notice: String) {
    let ctx = plan.ctx();
    if !ctx.is_stream_prune_baseline() {
        ctx.warn_to_user(notice);
    }
}
