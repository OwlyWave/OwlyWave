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

use std::collections::{BTreeSet, HashMap, HashSet};

use risingwave_common::catalog::{ColumnId, Engine, TableId};
use risingwave_common::types::DataType;
use risingwave_common::util::recursive::{self, Recurse};
use risingwave_pb::plan_common::JoinType;

use super::column_facts_simplify_rule::{column_facts, table_column_is_not_null};
use super::group_key_filter_pushdown::is_infallible;
use super::prelude::{PlanRef, *};
use crate::catalog::TableCatalog;
use crate::catalog::table_catalog::TableType;
use crate::expr::{Expr, ExprImpl, ExprType};
use crate::optimizer::optimizer_context::PlanInclusion;
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::plan_node::{
    LogicalFilter, LogicalJoin, LogicalScan, PlanNodeId, PlanTreeNodeBinary, PlanTreeNodeUnary,
};
use crate::utils::Condition;

/// Turns an outer join that provably pads no row, below a filter on its optional side, into an
/// inner join (a full join into a left or right join), so that the predicate pushdown moves the
/// filter below the join, down to the scan.
///
/// ```text
/// Filter(x.status IS NULL OR x.status <> 'done')      Join(Inner, t.id = x.id)
/// └─Join(LeftOuter, t.id = x.id)                 =>   ├─Scan(t)
///   ├─Scan(t)                                         └─Scan(x, status IS NULL OR status <> 'done')
///   └─Scan(x)
/// ```
///
/// where `x` is a materialized view that holds a row for every row of `t` (built from `t` with
/// left joins and projections, say). The filter accepts the padded rows, so nothing else reduces
/// the join, and it stays above it: the join keeps every row of `x` in its state.
///
/// # Where
///
/// Only an outer join right below a filter with a conjunct that reads nothing but columns of the
/// optional side: the conjunct that the reduction lets through. Every such conjunct must be
/// deterministic and unable to raise an error (see `is_infallible`), since below the join it is
/// also evaluated on the rows of the optional side that match nothing. Other outer joins are
/// left as they are: the rule then changes nothing but the type of this join and the place of
/// these conjuncts.
///
/// # Condition
///
/// The condition of the join holds nothing but equalities `p.a_i = o.c_i` between a column of the
/// preserved side `p` and a column of the optional side `o` (`IS NOT DISTINCT FROM` too), and
/// there is a relation `S` (a table or a materialized view) and columns `k_i` of `S` such that:
///
/// - `p` is *within* `S` on the pairs `(k_i, a_i)`: every row of `p` holds in its columns `a_i`
///   the values of the columns `k_i` of one row of `S`;
/// - `o` *covers* `S` on the pairs `(k_i, c_i)`: every row of `S` has a row of `o` that holds in
///   its columns `c_i` the values of its columns `k_i`;
/// - each `a_i` compared with `=` is never `NULL` in `p` (by the column facts of `p`, or because
///   `p` is within a table on a pair of a `NOT NULL` column of that table and `a_i`), and is not
///   of a composite type (a `NULL` inside a row or an array).
///
/// Both inclusions are derived by [`inclusions`] from the plan, and from the inclusions recorded
/// in the catalog of the materialized views that the plan reads (see
/// `TableCatalog::proven_inclusions`).
///
/// # Correctness
///
/// Take the inputs at a barrier (streaming) or in the snapshot of the query (batch): `p`, `o` and
/// `S` are then read at the same epoch. For a row `l` of `p`, *within* gives a row `s` of `S`
/// with `s.k_i = l.a_i` for every `i`, and *covers* gives a row `r` of `o` with `r.c_i = s.k_i`,
/// compared as values. The values `l.a_i` are not `NULL` (or the comparison is
/// `IS NOT DISTINCT FROM`), so every conjunct of the condition is `TRUE` on `(l, r)`: `l` has a
/// match, and the outer join never pads it. An outer join that pads no row of a side outputs the
/// matched pairs only for that side, which is the join without the padding of the other side
/// (`LEFT` to `INNER`, `FULL` to `RIGHT` when the left rows all match, and so on).
///
/// In a streaming job the two plans may differ between two barriers (a row of `p` that arrives
/// before its match is output padded, then corrected, by the outer join; the inner join waits for
/// the match): the materialized result is the same at every barrier. During the backfill of a new
/// job the inputs are not yet aligned; they are when the backfill ends, and the job is not
/// visible before.
///
/// # What an inclusion relies on
///
/// The relations must change in the same epochs: a scan of another database, a scan
/// `FOR SYSTEM_TIME AS OF`, a table that forgets its rows (`retention_seconds`), that is not
/// stored in Hummock or that is refreshed give no inclusion, and a materialized view created with
/// `EMIT ON WINDOW CLOSE` or refreshed periodically records none.
///
/// The rows of a view whose query was replaced (`ALTER MATERIALIZED VIEW .. AS`) are those of its
/// former query, changed by the new one: no inclusion holds for them. An altered view records
/// none, and a view with recorded inclusions that other objects read is not altered (see
/// `handle_alter_mv`), so neither a running job nor a new one relies on an inclusion that an
/// `ALTER` broke. The chains of inclusions through several views are followed in the catalog when
/// a job is planned, never recorded.
///
/// Used on demand, behind `streaming_reduce_covered_outer_joins` and
/// `batch_reduce_covered_outer_joins`.
pub struct CoveredOuterJoinRule;

impl Rule<Logical> for CoveredOuterJoinRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let filter = plan.as_logical_filter()?;
        let input = filter.input();
        let join = input.as_logical_join()?;
        let (mut padded_left, mut padded_right) = match join.join_type() {
            JoinType::LeftOuter => (false, true),
            JoinType::RightOuter => (true, false),
            JoinType::FullOuter => (true, true),
            _ => return None,
        };
        // The conjuncts that read one side only, which the pushdown moves below the join once
        // that side is no longer padded, by side (left, right).
        let left_len = join.left().schema().len();
        let len = join.output_indices().len();
        let reads_only = |expr: &ExprImpl, left: bool| {
            let read = expr.collect_input_refs(len);
            read.count_ones(..) > 0
                && read
                    .ones()
                    .all(|c| (join.output_indices()[c] < left_len) == left)
        };
        let conjuncts = &filter.predicate().conjunctions;
        // A side worth reducing: a conjunct would move below the join, and each one that would
        // is then evaluated on the rows of that side that match nothing too, so it must be
        // deterministic and unable to raise an error.
        let gains = |left: bool| {
            let mut moved = conjuncts
                .iter()
                .filter(|expr| reads_only(expr, left))
                .peekable();
            moved.peek().is_some()
                && moved
                    .all(|expr| !expr.is_impure() && expr.count_nows() == 0 && is_infallible(expr))
        };
        let mut memo = HashMap::new();
        // The right side is padded for the left rows without a match: none when the right side
        // covers the left one. The same for the left side.
        if padded_right && gains(false) && every_row_matches(join, true, &mut memo) {
            padded_right = false;
        }
        if padded_left && gains(true) && every_row_matches(join, false, &mut memo) {
            padded_left = false;
        }
        let join_type = match (padded_left, padded_right) {
            (true, true) => JoinType::FullOuter,
            (true, false) => JoinType::RightOuter,
            (false, true) => JoinType::LeftOuter,
            (false, false) => JoinType::Inner,
        };
        if join_type == join.join_type() {
            return None;
        }
        let (left, right, on, _, output_indices) = join.clone().decompose();
        let reduced = LogicalJoin::with_output_indices(left, right, join_type, on, output_indices);
        Some(LogicalFilter::create(
            reduced.into(),
            filter.predicate().clone(),
        ))
    }
}

impl CoveredOuterJoinRule {
    pub fn create() -> BoxedRule {
        Box::new(CoveredOuterJoinRule)
    }
}

/// The pairs (column of the left input, column of the right input, null-safe) that the condition
/// of the join compares, when it holds nothing else.
fn compared_columns(join: &LogicalJoin) -> Option<Vec<(usize, usize, bool)>> {
    let left_len = join.left().schema().len();
    let conjuncts = &join.on().conjunctions;
    if conjuncts.is_empty() {
        return None;
    }
    conjuncts
        .iter()
        .map(|expr| {
            let call = expr.as_function_call()?;
            let null_safe = match call.func_type() {
                ExprType::Equal => false,
                ExprType::IsNotDistinctFrom => true,
                _ => return None,
            };
            let [a, b] = call.inputs() else {
                return None;
            };
            let (a, b) = (a.as_input_ref()?, b.as_input_ref()?);
            if a.return_type() != b.return_type() {
                return None;
            }
            let (left, right) = match (a.index() < left_len, b.index() < left_len) {
                (true, false) => (a.index(), b.index() - left_len),
                (false, true) => (b.index(), a.index() - left_len),
                _ => return None,
            };
            Some((left, right, null_safe))
        })
        .collect()
}

/// Whether two values of the type that are the same value always compare `TRUE` with `=` when
/// they are not `NULL`: not the composite types, whose comparison may meet a `NULL` inside.
fn equal_when_same(data_type: &DataType) -> bool {
    !matches!(
        data_type,
        DataType::Struct(_) | DataType::List(_) | DataType::Map(_) | DataType::Vector(_)
    )
}

/// Whether every row of a side of the join (`of_left`: the left one) is proven to match a row of
/// the other side. See [`CoveredOuterJoinRule`].
fn every_row_matches(
    join: &LogicalJoin,
    of_left: bool,
    memo: &mut HashMap<PlanNodeId, Inclusions>,
) -> bool {
    let Some(compared) = compared_columns(join) else {
        return false;
    };
    let (preserved, optional) = if of_left {
        (join.left(), join.right())
    } else {
        (join.right(), join.left())
    };
    if reads_as_of(&join.left()) || reads_as_of(&join.right()) {
        return false;
    }
    // (column of the preserved side, column of the optional side, null-safe)
    let compared: Vec<(usize, usize, bool)> = compared
        .into_iter()
        .map(|(l, r, null_safe)| {
            if of_left {
                (l, r, null_safe)
            } else {
                (r, l, null_safe)
            }
        })
        .collect();
    // The optional side first: it is often a scan, and often covers nothing.
    let covers = inclusions_inner(&optional, memo).covers;
    if covers.is_empty() {
        return false;
    }
    let within = inclusions_inner(&preserved, memo).within;
    // The pairs first: most joins stop here, before the column facts are derived.
    let paired = |within: &Inclusion, covers: &Inclusion| {
        covers.table == within.table
            && compared.iter().all(|&(p, o, _)| {
                within
                    .columns
                    .iter()
                    .any(|&(k, a)| a == p && covers.columns.contains(&(k, o)))
            })
    };
    if !within
        .iter()
        .any(|within| covers.iter().any(|covers| paired(within, covers)))
    {
        return false;
    }
    // A column of the preserved side that holds, in every row, the value that a row of a table
    // holds in a column never `NULL` by its constraints is never `NULL` either: whichever
    // inclusion says so, not only the one that the optional side covers.
    let facts = column_facts(&preserved);
    let schema = preserved.schema();
    let session = join.ctx().session_ctx().clone();
    let reader = session.env().catalog_reader().read_guard();
    let not_null = |p: usize| {
        facts.is_non_null(p)
            || within.iter().any(|within| {
                reader
                    .get_any_table_by_id(within.table)
                    .is_ok_and(|relation| {
                        within
                            .columns
                            .iter()
                            .any(|&(k, a)| a == p && table_column_is_not_null(relation, k))
                    })
            })
    };
    if !compared.iter().all(|&(p, _, null_safe)| {
        null_safe || (equal_when_same(&schema.fields()[p].data_type) && not_null(p))
    }) {
        return false;
    }
    within.iter().any(|within| {
        let relation = reader.get_any_table_by_id(within.table).ok();
        covers.iter().any(|covers| {
            paired(within, covers)
                // The optional side only covers the rows of the relation without `NULL` in
                // these columns: the row that a preserved row corresponds to must be one.
                && covers.not_null.iter().all(|&k| {
                    relation.is_some_and(|relation| table_column_is_not_null(relation, k))
                        || within.columns.iter().any(|&(k2, a)| k2 == k && not_null(a))
                })
        })
    })
}

/// Whether the plan is a scan `FOR SYSTEM_TIME AS OF` below projections and filters: the lookup
/// side of a temporal join, which is not read at the epoch of the other side.
fn reads_as_of(plan: &PlanRef) -> bool {
    if let Some(scan) = plan.as_logical_scan() {
        return scan.as_of().is_some();
    }
    if plan.as_logical_project().is_some()
        || plan.as_logical_filter().is_some()
        || plan.as_logical_share().is_some()
    {
        return plan.inputs().iter().any(reads_as_of);
    }
    false
}

/// An inclusion between the rows of a plan and those of a relation, on pairs (column of the
/// relation, output column of the plan). Two rows correspond when they hold the same values in
/// every pair, `NULL` compared as a value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Inclusion {
    pub table: TableId,
    pub columns: BTreeSet<(ColumnId, usize)>,
    /// For *covers* only: the columns of the relation that must not be `NULL` in a row of the
    /// relation for it to have a corresponding row (the plan filters on `IS NOT NULL` the columns
    /// paired with them). Empty for *within*.
    pub not_null: BTreeSet<ColumnId>,
}

impl Inclusion {
    /// The inclusion on the output columns of a node above: `map` gives the output columns that
    /// hold the value of an input column. An inclusion on fewer pairs is still true; `None`
    /// without any pair left.
    fn map(&self, map: &impl Fn(usize) -> Vec<usize>) -> Option<Self> {
        let columns: BTreeSet<(ColumnId, usize)> = self
            .columns
            .iter()
            .flat_map(|&(k, c)| map(c).into_iter().map(move |c| (k, c)))
            .collect();
        (!columns.is_empty()).then_some(Inclusion {
            table: self.table,
            columns,
            not_null: self.not_null.clone(),
        })
    }

    /// For *covers*, below a filter `c IS NOT NULL` on the output columns `filtered`: the rows of
    /// the relation with a `NULL` in a column paired with one of them lose their corresponding
    /// row. `None` when a filtered column is paired with no column of the relation: the rows
    /// that are lost are then unknown.
    fn filtered_not_null(&self, filtered: &[usize]) -> Option<Self> {
        let mut not_null = self.not_null.clone();
        for &column in filtered {
            let mut paired = self
                .columns
                .iter()
                .filter(|&&(_, c)| c == column)
                .peekable();
            paired.peek()?;
            not_null.extend(paired.map(|&(k, _)| k));
        }
        Some(Inclusion {
            not_null,
            ..self.clone()
        })
    }
}

/// The inclusions proven for the rows of a plan at every barrier (or in the snapshot of a batch
/// query).
///
/// - `covers`: every row of the relation has a corresponding row in the output of the plan.
/// - `within`: every row of the output of the plan has a corresponding row in the relation.
#[derive(Clone, Debug, Default)]
pub(crate) struct Inclusions {
    pub covers: Vec<Inclusion>,
    pub within: Vec<Inclusion>,
}

/// More inclusions than this on a node are dropped (any subset is true).
const MAX_INCLUSIONS: usize = 32;
/// The longest chain of recorded inclusions that is followed in the catalog.
const MAX_CHAIN: usize = 8;

impl Inclusions {
    fn map(&self, map: impl Fn(usize) -> Vec<usize>) -> Self {
        Inclusions {
            covers: self.covers.iter().filter_map(|i| i.map(&map)).collect(),
            within: self.within.iter().filter_map(|i| i.map(&map)).collect(),
        }
    }

    fn truncate(mut self) -> Self {
        self.covers.truncate(MAX_INCLUSIONS);
        self.within.truncate(MAX_INCLUSIONS);
        self
    }
}

/// Derives the [`Inclusions`] of a logical plan. A node that is not listed has none, which is
/// always safe.
///
/// - `Scan` of a table or a materialized view of the database of the session, stored in Hummock,
///   without `retention_seconds` and not `AS OF`: within itself; covers itself without a
///   predicate. Plus, for a materialized view, its recorded inclusions and the chains of them
///   through the catalog (see [`recorded_inclusions`]): *covers* when the scan has no predicate.
/// - `Filter`: within, as its input (it only removes rows). Covers nothing, except with a
///   predicate that only tests columns with `IS NOT NULL` (the scan of a view too): it then
///   covers the rows of the relation without `NULL` in the columns paired with them
///   (`Inclusion::not_null`), which is enough when the preserved side has none there.
/// - `Project`: both, on the output columns that are a column of the input.
/// - `ProjectSet`: within, on its items that are a column of the input. Covers nothing (an input
///   row may produce no row).
/// - `Join`: an inner join is within what its sides are; a left outer, semi or anti join within
///   what its left side is (a padded right side holds `NULL`s). A left outer join covers what
///   its left side covers (every left row is output at least once), a full outer join what both
///   sides cover, and an inner join what a side covers when every row of that side matches (see
///   [`every_row_matches`]: the join that [`CoveredOuterJoinRule`] produced still covers). No
///   inclusion for an as-of join or a temporal join.
/// - `Union`: covers what any input covers; within what every input is within, on the common
///   pairs.
/// - `Agg` without grouping sets, `Dedup`: both on the group key (a group exists when it has a
///   row). `Dedup` is also within on its other columns.
/// - `TopN`, `Limit`: within, as their input. A `TopN` with a group key, without offset and with
///   a limit of at least one covers on its group key.
/// - `Share`, `OverWindow`: both, as their input.
pub(crate) fn inclusions(plan: &PlanRef) -> Inclusions {
    inclusions_inner(plan, &mut HashMap::new())
}

fn inclusions_inner(plan: &PlanRef, memo: &mut HashMap<PlanNodeId, Inclusions>) -> Inclusions {
    if let Some(inclusions) = memo.get(&plan.id()) {
        return inclusions.clone();
    }
    let inclusions = recursive::tracker!()
        .recurse(|_| derive_inclusions(plan, memo))
        .truncate();
    memo.insert(plan.id(), inclusions.clone());
    inclusions
}

fn derive_inclusions(plan: &PlanRef, memo: &mut HashMap<PlanNodeId, Inclusions>) -> Inclusions {
    if let Some(scan) = plan.as_logical_scan() {
        return scan_inclusions(scan);
    }
    if let Some(filter) = plan.as_logical_filter() {
        let mut inclusions = inclusions_inner(&filter.input(), memo);
        inclusions.covers = match not_null_tests(filter.predicate()) {
            Some(filtered) => inclusions
                .covers
                .iter()
                .filter_map(|i| i.filtered_not_null(&filtered))
                .collect(),
            None => vec![],
        };
        return inclusions;
    }
    if let Some(project) = plan.as_logical_project() {
        let input = inclusions_inner(&project.input(), memo);
        let exprs = project.exprs();
        return input.map(|column| positions_of_column(exprs.iter(), column, 0));
    }
    if let Some(project_set) = plan.as_logical_project_set() {
        let mut inclusions = inclusions_inner(&project_set.input(), memo);
        inclusions.covers.clear();
        // The first output column is the `projected_row_id`.
        let select_list = project_set.select_list();
        return inclusions.map(|column| positions_of_column(select_list.iter(), column, 1));
    }
    if let Some(join) = plan.as_logical_join() {
        return join_inclusions(join, memo);
    }
    if plan.as_logical_union().is_some() {
        let inputs: Vec<Inclusions> = plan
            .inputs()
            .iter()
            .map(|input| inclusions_inner(input, memo))
            .collect();
        let Some((first, rest)) = inputs.split_first() else {
            return Inclusions::default();
        };
        // The columns of a union are those of its inputs, by position.
        let covers = inputs.iter().flat_map(|i| i.covers.clone()).collect();
        let within = first
            .within
            .iter()
            .filter_map(|inclusion| {
                let mut columns = inclusion.columns.clone();
                for other in rest {
                    // The largest set of common pairs with an inclusion of the other input.
                    columns = other
                        .within
                        .iter()
                        .filter(|o| o.table == inclusion.table)
                        .map(|o| columns.intersection(&o.columns).copied().collect())
                        .max_by_key(|common: &BTreeSet<_>| common.len())
                        .unwrap_or_default();
                }
                (!columns.is_empty()).then_some(Inclusion {
                    table: inclusion.table,
                    columns,
                    not_null: BTreeSet::new(),
                })
            })
            .collect();
        return Inclusions { covers, within };
    }
    if let Some(agg) = plan.as_logical_agg() {
        if !agg.grouping_sets().is_empty() {
            return Inclusions::default();
        }
        // The output columns are the group key columns, then the aggregate calls.
        let group_key: Vec<usize> = agg.group_key().indices().collect();
        return inclusions_inner(&agg.input(), memo).map(|column| {
            group_key
                .iter()
                .position(|&g| g == column)
                .into_iter()
                .collect()
        });
    }
    if let Some(dedup) = plan.as_logical_dedup() {
        let mut inclusions = inclusions_inner(&dedup.input(), memo);
        let dedup_cols = dedup.dedup_cols();
        inclusions.covers = inclusions
            .covers
            .iter()
            .filter_map(|i| {
                i.map(&|column| {
                    if dedup_cols.contains(&column) {
                        vec![column]
                    } else {
                        vec![]
                    }
                })
            })
            .collect();
        return inclusions;
    }
    if let Some(top_n) = plan.as_logical_top_n() {
        let mut inclusions = inclusions_inner(&top_n.input(), memo);
        let group_key = top_n.group_key();
        if group_key.is_empty() || top_n.offset() != 0 || top_n.limit_attr().limit() == 0 {
            inclusions.covers.clear();
        } else {
            inclusions.covers = inclusions
                .covers
                .iter()
                .filter_map(|i| {
                    i.map(&|column| {
                        if group_key.contains(&column) {
                            vec![column]
                        } else {
                            vec![]
                        }
                    })
                })
                .collect();
        }
        return inclusions;
    }
    if let Some(limit) = plan.as_logical_limit() {
        let mut inclusions = inclusions_inner(&limit.input(), memo);
        inclusions.covers.clear();
        return inclusions;
    }
    if let Some(share) = plan.as_logical_share() {
        return inclusions_inner(&share.input(), memo);
    }
    if let Some(over_window) = plan.as_logical_over_window() {
        // The output columns are those of the input, then the window functions.
        return inclusions_inner(&over_window.input(), memo);
    }
    Inclusions::default()
}

/// The inclusions of the output of a logical plan, for the catalog of a materialized view
/// (`streaming_reduce_covered_outer_joins`): only those with the relations that the plan scans
/// itself. The chains through the materialized views that it reads are followed again when a
/// job that reads the view is planned (see [`recorded_inclusions`]).
pub(crate) fn proven_inclusions(plan: &PlanRef) -> Vec<PlanInclusion> {
    let mut scanned = HashSet::new();
    collect_scanned_tables(plan, &mut scanned, &mut HashSet::new());
    let inclusions = inclusions(plan);
    let mut result: Vec<PlanInclusion> = vec![];
    let kinds = [(&inclusions.covers, true), (&inclusions.within, false)];
    for (list, covers) in kinds {
        // A coverage that holds only for the rows without `NULL` in some columns is not recorded.
        for inclusion in list
            .iter()
            .filter(|i| scanned.contains(&i.table) && i.not_null.is_empty())
        {
            let columns: Vec<(ColumnId, usize)> = inclusion.columns.iter().copied().collect();
            match result
                .iter_mut()
                .find(|r| r.table_id == inclusion.table && r.columns == columns)
            {
                Some(recorded) if covers => recorded.covers = true,
                Some(recorded) => recorded.within = true,
                None => result.push(PlanInclusion {
                    table_id: inclusion.table,
                    columns,
                    covers,
                    within: !covers,
                }),
            }
        }
    }
    result
}

fn collect_scanned_tables(
    plan: &PlanRef,
    tables: &mut HashSet<TableId>,
    visited: &mut HashSet<PlanNodeId>,
) {
    if !visited.insert(plan.id()) {
        return;
    }
    if let Some(scan) = plan.as_logical_scan() {
        tables.insert(scan.table().id);
    }
    for input in plan.inputs() {
        recursive::tracker!().recurse(|_| collect_scanned_tables(&input, tables, visited));
    }
}

/// The columns `c` of a predicate that holds nothing but conjuncts `c IS NOT NULL` (none for a
/// predicate that is always true), or `None` for any other predicate.
fn not_null_tests(predicate: &Condition) -> Option<Vec<usize>> {
    predicate
        .conjunctions
        .iter()
        .map(|expr| {
            let call = expr.as_function_call()?;
            match (call.func_type(), call.inputs()) {
                (ExprType::IsNotNull, [input]) => Some(input.as_input_ref()?.index()),
                _ => None,
            }
        })
        .collect()
}

/// The positions, shifted by `offset`, of the expressions that are exactly the input column.
fn positions_of_column<'a>(
    exprs: impl Iterator<Item = &'a ExprImpl>,
    column: usize,
    offset: usize,
) -> Vec<usize> {
    exprs
        .enumerate()
        .filter(|(_, expr)| {
            expr.as_input_ref()
                .is_some_and(|input_ref| input_ref.index() == column)
        })
        .map(|(position, _)| position + offset)
        .collect()
}

fn join_inclusions(join: &LogicalJoin, memo: &mut HashMap<PlanNodeId, Inclusions>) -> Inclusions {
    let join_type = join.join_type();
    if matches!(join_type, JoinType::AsofInner | JoinType::AsofLeftOuter)
        || reads_as_of(&join.left())
        || reads_as_of(&join.right())
    {
        return Inclusions::default();
    }
    let left_len = join.left().schema().len();
    let left = inclusions_inner(&join.left(), memo);
    // The internal columns of a right semi or anti join are those of the right side only.
    let shift = match join_type {
        JoinType::RightSemi | JoinType::RightAnti => 0,
        _ => left_len,
    };
    let right = inclusions_inner(&join.right(), memo).map(|column| vec![column + shift]);
    // On the internal columns of the join: those of the left side, then of the right side.
    let mut internal = Inclusions::default();
    match join_type {
        JoinType::Inner => {
            if !left.covers.is_empty() && every_row_matches(join, true, memo) {
                internal.covers.extend(left.covers.iter().cloned());
            }
            if !right.covers.is_empty() && every_row_matches(join, false, memo) {
                internal.covers.extend(right.covers.iter().cloned());
            }
            internal.within.extend(left.within);
            internal.within.extend(right.within);
        }
        JoinType::LeftOuter => {
            internal.covers = left.covers;
            internal.within = left.within;
        }
        JoinType::RightOuter => {
            internal.covers = right.covers;
            internal.within = right.within;
        }
        JoinType::FullOuter => {
            internal.covers.extend(left.covers);
            internal.covers.extend(right.covers);
        }
        // The internal columns of a semi or anti join are those of the side that it keeps: the
        // inclusions on the other side map to no output column.
        JoinType::LeftSemi | JoinType::LeftAnti => internal.within = left.within,
        JoinType::RightSemi | JoinType::RightAnti => internal.within = right.within,
        _ => {}
    }
    let output_indices = join.output_indices();
    internal.map(|column| {
        output_indices
            .iter()
            .enumerate()
            .filter(|&(_, &internal)| internal == column)
            .map(|(output, _)| output)
            .collect()
    })
}

/// Whether the rows of a relation can take part in an inclusion: a table or a materialized view
/// whose stored rows are its rows (no expiry, stored in Hummock, not replaced by a refresh).
fn is_reliable(table: &TableCatalog) -> bool {
    matches!(
        table.table_type(),
        TableType::Table | TableType::MaterializedView
    ) && table.retention_seconds.is_none()
        && table.engine() == Engine::Hummock
        && !table.refreshable
}

fn scan_inclusions(scan: &LogicalScan) -> Inclusions {
    let table = scan.table();
    if scan.as_of().is_some() || scan.cross_database() || !is_reliable(table) {
        return Inclusions::default();
    }
    // The output columns of the scan that hold a column of the table.
    let outputs_of = |column_id: ColumnId| -> Vec<usize> {
        scan.output_col_idx()
            .iter()
            .enumerate()
            .filter(|&(_, &column)| table.columns()[column].column_id() == column_id)
            .map(|(output, _)| output)
            .collect()
    };
    let own: BTreeSet<(ColumnId, usize)> = scan
        .output_col_idx()
        .iter()
        .enumerate()
        .map(|(output, &column)| (table.columns()[column].column_id(), output))
        .collect();
    // The columns of the table, by column id, that the predicate of the scan tests with
    // `IS NOT NULL`, when it holds nothing else: the scan still covers, for the rows of a
    // relation without `NULL` in the columns paired with them. No coverage with another
    // predicate, which does not output every row of the table.
    let filtered: Option<Vec<ColumnId>> = not_null_tests(scan.predicate()).map(|columns| {
        columns
            .into_iter()
            .map(|column| table.columns()[column].column_id())
            .collect()
    });
    let mut inclusions = Inclusions::default();
    if !own.is_empty() {
        let own = Inclusion {
            table: table.id,
            columns: own,
            not_null: BTreeSet::new(),
        };
        // The rows that a predicate `c IS NOT NULL` removes are those with a `NULL` in `c`.
        if let Some(filtered) = &filtered {
            inclusions.covers.push(Inclusion {
                not_null: filtered.iter().copied().collect(),
                ..own.clone()
            });
        }
        inclusions.within.push(own);
    }
    for (other, recorded, covers, within) in recorded_inclusions(scan) {
        let columns: BTreeSet<(ColumnId, usize)> = recorded
            .iter()
            .flat_map(|&(of_other, of_table)| {
                outputs_of(of_table).into_iter().map(move |c| (of_other, c))
            })
            .collect();
        if columns.is_empty() {
            continue;
        }
        // The columns of the other relation paired with the columns that the predicate tests:
        // each tested column must be paired with one.
        let not_null: Option<BTreeSet<ColumnId>> = filtered.as_ref().and_then(|filtered| {
            let mut not_null = BTreeSet::new();
            for tested in filtered {
                let mut paired = recorded.iter().filter(|(_, c)| c == tested).peekable();
                paired.peek()?;
                not_null.extend(paired.map(|&(k, _)| k));
            }
            Some(not_null)
        });
        if covers && let Some(not_null) = not_null {
            inclusions.covers.push(Inclusion {
                table: other,
                columns: columns.clone(),
                not_null,
            });
        }
        if within {
            inclusions.within.push(Inclusion {
                table: other,
                columns,
                not_null: BTreeSet::new(),
            });
        }
    }
    inclusions
}

/// An inclusion read from the catalog: the relation, the pairs (column of the relation, column of
/// the view), covers, within.
type RecordedInclusion = (TableId, Vec<(ColumnId, ColumnId)>, bool, bool);

/// The inclusions between the rows of a scanned materialized view and those of other relations,
/// as (relation, pairs (column of the relation, column of the view), covers, within): the ones
/// recorded in the catalog of the view, and the chains of them (the view covers `m`, and `m`
/// records that it covers `s`: the view covers `s`), followed in the catalog as it is now, so
/// that a chain never relies on the former query of a view that was altered.
fn recorded_inclusions(scan: &LogicalScan) -> Vec<RecordedInclusion> {
    let table = scan.table();
    if table.proven_inclusions.is_empty() {
        return vec![];
    }
    let mut result: Vec<RecordedInclusion> = table
        .proven_inclusions
        .iter()
        .map(|i| (i.table_id, i.columns.clone(), i.covers, i.within))
        .collect();
    let session = scan.ctx().session_ctx().clone();
    let reader = session.env().catalog_reader().read_guard();
    let mut seen: HashSet<RecordedInclusion> = result.iter().cloned().collect();
    let mut frontier = result.clone();
    for _ in 0..MAX_CHAIN {
        let mut next = vec![];
        for (middle, columns, covers, within) in &frontier {
            let Ok(middle) = reader.get_any_table_by_id(*middle) else {
                continue;
            };
            if middle.database_id != table.database_id || !is_reliable(middle) {
                continue;
            }
            for recorded in &middle.proven_inclusions {
                // The pairs (column of the far relation, column of the view) through the
                // columns of the middle one.
                let chained: Vec<(ColumnId, ColumnId)> = recorded
                    .columns
                    .iter()
                    .flat_map(|&(of_far, of_middle)| {
                        columns
                            .iter()
                            .filter(move |&&(m, _)| m == of_middle)
                            .map(move |&(_, of_view)| (of_far, of_view))
                    })
                    .collect();
                let entry = (
                    recorded.table_id,
                    chained,
                    *covers && recorded.covers,
                    *within && recorded.within,
                );
                if entry.1.is_empty() || !(entry.2 || entry.3) || !seen.insert(entry.clone()) {
                    continue;
                }
                next.push(entry);
            }
        }
        if next.is_empty() || result.len() + next.len() > 4 * MAX_INCLUSIONS {
            break;
        }
        result.extend(next.iter().cloned());
        frontier = next;
    }
    result
}
