// Copyright 2024 RisingWave Labs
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

use fixedbitset::FixedBitSet;
use itertools::{Either, Itertools};
use risingwave_common::types::{DataType, ScalarImpl};
use risingwave_common::util::column_index_mapping::ColIndexMapping;
use risingwave_expr::aggregate::{AggType, PbAggKind};
use risingwave_pb::plan_common::JoinType;

use super::group_key_filter_pushdown::is_infallible_ext;
use super::prelude::{PlanRef, *};
use crate::expr::{
    CorrelatedId, CorrelatedInputRef, Expr, ExprImpl, ExprRewriter, ExprType, ExprVisitor,
    FunctionCall, InputRef, Literal,
};
use crate::optimizer::plan_expr_visitor::Strong;
use crate::optimizer::plan_node::generic::{Agg, GenericPlanNode, GenericPlanRef};
use crate::optimizer::plan_node::*;
use crate::optimizer::plan_visitor::{PlanCorrelatedIdFinder, PlanVisitor};
use crate::utils::{Condition, IndexSet};

/// Pull up correlated predicates from the right agg side of Apply to the `on` clause of Join.
///
/// Before:
///
/// ```text
///        Filter
///          |
///     LogicalApply
///    /            \
///  LHS          Project
///                 |
///                Agg [group by nothing]
///                 |
///               Project
///                 |
///               Filter [correlated_input_ref(yyy) = xxx]
/// ```
///
/// After:
///
/// ```text
///        Filter
///          |
///     LogicalJoin [yyy = xxx]
///    /            \
///  LHS          Project
///                 |
///                Agg [group by xxx]
///                 |
///               Project
///                 |
///               Filter
/// ```
///
/// The variant for streaming plans (`create_for_stream`) also applies when the result of the
/// aggregation over an empty input is not NULL (`count`, `EXISTS`, `coalesce(array_agg(..), ..)`):
/// a projection above the join gives the value of the empty input to the outer rows that no group
/// matched. It also applies to a scalar subquery still marked as returning at most one row (an
/// aggregation without group key does), and only to a left outer apply, the form of a subquery in
/// a select list or a condition. Nothing in it is specific to streaming: batch plans use it too,
/// behind `batch_simplify_subquery_unnesting`.
///
/// The variant for correlations on expressions (`create_on_expressions`, behind
/// `streaming_subquery_agg_left_join` and `batch_subquery_agg_left_join`) also accepts a
/// correlation `inner_expr = outer_expr`, where `inner_expr` reads only columns of the inner side
/// and `outer_expr` only columns of the outer row (an expression of the outputs of a set-returning
/// function, a jsonb field): the aggregation is grouped by `inner_expr`, and `outer_expr` is
/// computed in a projection of the outer side. Since the aggregation then runs over every inner
/// row, not only over the rows that some outer row correlates, it applies only when nothing it
/// moves can raise an error (`is_infallible_ext`: no cast that may fail, no division) and every
/// aggregate is one that cannot fail either (`agg_cannot_fail`). See the design note
/// `streaming-plan-reduction.md`, section "Correlated aggregating subquery on expressions of the outer row".
pub struct PullUpCorrelatedPredicateAggRule {
    for_stream: bool,
    on_expressions: bool,
}
impl Rule<Logical> for PullUpCorrelatedPredicateAggRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let top_filter = if let Some(top_filter) = plan.as_logical_filter() {
            top_filter.clone()
        } else {
            LogicalFilter::new(plan, Condition::true_cond())
        };
        let top_filter_input = top_filter.input();
        let apply = top_filter_input.as_logical_apply()?;
        let (apply_left, apply_right, apply_on, join_type, correlated_id, _, max_one_row) =
            apply.clone().decompose();

        let on_expressions = self.on_expressions;
        if max_one_row && !self.for_stream {
            return None;
        }
        if self.for_stream && join_type != JoinType::LeftOuter {
            return None;
        }

        let top_project = if let Some(project) = apply_right.as_logical_project() {
            project.clone()
        } else {
            LogicalProject::with_mapping(
                apply_right.clone(),
                ColIndexMapping::identity(apply_right.schema().len()),
            )
        };
        let (top_proj_exprs, _) = top_project.clone().decompose();

        let input = top_project.input();
        let agg: &LogicalAgg = input.as_logical_agg()?;
        let (agg_calls, group_key, grouping_sets, input, _enable_two_phase) =
            agg.clone().decompose();
        // It could be too restrictive to require the group key to be empty. We can relax this in the future if necessary.
        if !group_key.is_empty() {
            return None;
        }
        assert!(grouping_sets.is_empty());
        // The value of every aggregate call over an empty input, for the variant for streaming.
        let empty_values = if self.for_stream {
            agg_calls
                .iter()
                .map(empty_input_value)
                .collect::<Option<Vec<_>>>()?
        } else {
            vec![]
        };
        // Correlations on expressions: only the aggregates that cannot raise an error on any group, with filters that
        // cannot either.
        if on_expressions && !agg_calls.iter().all(agg_cannot_fail) {
            return None;
        }
        // Subqueries with the same correlated filter share it: the variant for streaming looks
        // through the share, the general way would remove it too.
        let input = if self.for_stream {
            skip_share(input)
        } else {
            input
        };
        let bottom_project = if let Some(project) = input.as_logical_project() {
            project.clone()
        } else {
            LogicalProject::with_mapping(
                input.clone(),
                ColIndexMapping::identity(input.schema().len()),
            )
        };
        let (mut bottom_proj_exprs, _) = bottom_project.clone().decompose();
        // Correlations on expressions: the arguments of the aggregates are computed on every inner row.
        if on_expressions
            && !bottom_proj_exprs
                .iter()
                .all(|expr| is_infallible_ext(expr, true) && expr.is_pure())
        {
            return None;
        }
        let bottom_project_input = if self.for_stream {
            skip_share(bottom_project.input())
        } else {
            bottom_project.input()
        };
        let bottom_filter: &LogicalFilter = bottom_project_input.as_logical_filter()?;

        // Split predicates in LogicalFilter into correlated expressions and uncorrelated
        // expressions.
        let (cor_exprs, uncor_exprs): (Vec<ExprImpl>, Vec<ExprImpl>) = bottom_filter
            .predicate()
            .clone()
            .into_iter()
            .partition_map(|expr| {
                if expr.has_correlated_input_ref_by_correlated_id(correlated_id) {
                    Either::Left(expr)
                } else {
                    Either::Right(expr)
                }
            });

        // Ensure all correlated expressions look like [correlated_input_ref = input_ref], or, for
        // correlations on expressions, [outer expression = inner expression]: each pair is (the inner expression, over
        // the input of the filter; the outer expression, over the outer side).
        let mut cor_eq_exprs: Vec<(ExprImpl, ExprImpl)> = vec![];
        for cor_expr in &cor_exprs {
            if let Some((input_ref, cor_input_ref)) = cor_expr.as_eq_correlated_input_ref() {
                if cor_input_ref.correlated_id() == correlated_id {
                    cor_eq_exprs.push((
                        input_ref.into(),
                        InputRef::new(cor_input_ref.index(), cor_input_ref.return_type()).into(),
                    ));
                } else {
                    return None;
                }
            } else if on_expressions
                && let Some(pair) = correlated_expression_pair(cor_expr, correlated_id)
            {
                cor_eq_exprs.push(pair);
            } else {
                return None;
            }
        }
        let cor_eq_exprs_len = cor_eq_exprs.len();

        let filter = LogicalFilter::create(
            bottom_filter.input(),
            Condition {
                conjunctions: uncor_exprs,
            },
        );

        // Append `InputRef`s in the predicate expression to be pulled to the project, so that they
        // are accessible by the expression after it is pulled.
        bottom_proj_exprs.extend(cor_eq_exprs.iter().map(|(inner, _)| inner.clone()));

        let new_bottom_proj: PlanRef = LogicalProject::new(filter, bottom_proj_exprs).into();

        // The variant for streaming: the outputs that are not NULL over an empty input get, for the
        // outer rows that no group matches, the value they have over an empty input.
        let mut empty_outputs: Vec<Option<ExprImpl>> = vec![];
        if self.for_stream {
            let mut null_aggs = FixedBitSet::with_capacity(agg_calls.len());
            for (i, value) in empty_values.iter().enumerate() {
                if value.is_null() {
                    null_aggs.insert(i);
                }
            }
            let mut substitute = EmptyInputRewriter {
                values: &empty_values,
            };
            empty_outputs = top_proj_exprs
                .iter()
                .map(|expr| {
                    (!Strong::is_null(expr, null_aggs.clone()))
                        .then(|| fold_constant(substitute.rewrite_expr(expr.clone())))
                })
                .collect();
            // A condition of the apply could reject a matched group: its row would then be padded
            // with NULLs, not with the values over an empty input.
            if empty_outputs.iter().any(Option::is_some) && !apply_on.always_true() {
                return None;
            }
        }

        // We can apply this rule only if:
        // - For `LeftSemi`/`LeftAnti`, the apply's `on` condition is null for empty input,
        //   since semi and anti joins don't pad a missing row with NULLs.
        // - For other join types:
        //   1. The `group by + proj` returns null for empty input
        //   2. OR the top filter is null for empty input
        if !self.for_stream {
            // When group input is empty, if the agg is not `count` or `approx_count_distinct`, it would return null.
            let null_agg_pos = agg_calls
                .iter()
                .positions(|agg_call| {
                    !matches!(
                        agg_call.agg_type,
                        AggType::Builtin(PbAggKind::Count | PbAggKind::ApproxCountDistinct)
                    )
                })
                .collect_vec();

            // We don't have null args, so the output will never be null. Bail out.
            if null_agg_pos.is_empty() {
                return None;
            }

            // Try to prove that the expression is null-rejected by the top filter when not-count-aggs are null.
            let mut agg_null_bitset = FixedBitSet::with_capacity(agg.base.schema().len());
            for pos in null_agg_pos {
                agg_null_bitset.insert(pos);
            }

            // Shift the top project expressions to the right by apply_left schema len, because it is used to check null-rejected by the top filter.
            let apply_left_schema = apply_left.schema().len();
            let mut top_proj_all_null = true;
            let mut top_proj_null_bitset =
                FixedBitSet::with_capacity(top_project.base.schema().len() + apply_left_schema);
            for (i, expr) in top_proj_exprs.iter().enumerate() {
                if Strong::is_null(expr, agg_null_bitset.clone()) {
                    top_proj_null_bitset.insert(i + apply_left_schema);
                } else {
                    top_proj_all_null = false;
                }
            }

            let top_filter_any_null = top_filter
                .predicate()
                .conjunctions
                .iter()
                .any(|expr| Strong::is_null(expr, top_proj_null_bitset.clone()));
            let can_apply = match join_type {
                JoinType::LeftSemi | JoinType::LeftAnti => apply_on
                    .conjunctions
                    .iter()
                    .any(|expr| Strong::is_null(expr, top_proj_null_bitset.clone())),
                _ => top_proj_all_null || top_filter_any_null,
            };

            if !can_apply {
                return None;
            }
        }

        // New agg with group key extracted from the cor_eq_exprs.
        let new_agg = Agg::new(
            agg_calls,
            IndexSet::from_iter(
                new_bottom_proj.schema().len() - cor_eq_exprs_len..new_bottom_proj.schema().len(),
            ),
            new_bottom_proj,
        );

        let mut shift_input_ref_rewriter = ShiftInputRefRewriter {
            offset: cor_eq_exprs_len,
        };
        // Shift the top project expressions to the right by cor_eq_exprs_len.
        let mut top_proj_exprs = top_proj_exprs
            .into_iter()
            .map(|expr| shift_input_ref_rewriter.rewrite_expr(expr))
            .collect_vec();
        top_proj_exprs.extend((0..new_agg.group_key.len()).map(|i| {
            ExprImpl::InputRef(
                InputRef::new(i, new_agg.schema().fields[i].data_type.clone()).into(),
            )
        }));

        let new_top_proj: PlanRef = LogicalProject::new(new_agg.into(), top_proj_exprs).into();

        // The outer expressions that are not columns are computed by a projection of the outer
        // side (correlations on expressions); `outer_columns[i]` is the column of the new outer side compared with the
        // `i`-th group key column.
        let apply_left_len = apply_left.schema().len();
        let mut outer_exprs: Vec<ExprImpl> = vec![];
        let mut outer_columns = vec![];
        for (_, outer) in &cor_eq_exprs {
            match outer.as_input_ref() {
                Some(input_ref) => outer_columns.push(input_ref.index()),
                None => {
                    outer_columns.push(apply_left_len + outer_exprs.len());
                    outer_exprs.push(outer.clone());
                }
            }
        }
        let new_left: PlanRef = if outer_exprs.is_empty() {
            apply_left
        } else {
            let exprs = apply_left
                .schema()
                .fields()
                .iter()
                .enumerate()
                .map(|(i, field)| InputRef::new(i, field.data_type()).into())
                .chain(outer_exprs.iter().cloned())
                .collect();
            LogicalProject::new(apply_left, exprs).into()
        };
        let new_left_len = new_left.schema().len();

        let cor_eq_exprs = cor_eq_exprs
            .into_iter()
            .enumerate()
            .map(|(i, (inner, outer))| {
                ExprImpl::FunctionCall(
                    FunctionCall::new_unchecked(
                        ExprType::Equal,
                        vec![
                            InputRef::new(outer_columns[i], outer.return_type()).into(),
                            InputRef::new(
                                new_top_proj.schema().len() - cor_eq_exprs_len + i + new_left_len,
                                inner.return_type(),
                            )
                            .into(),
                        ],
                        DataType::Boolean,
                    )
                    .into(),
                )
            })
            .collect_vec();

        // Check whether correlated_input_ref with same correlated_id exists for the join right
        // side. If yes, bail out and leave for general subquery unnesting to deal with
        let mut plan_correlated_id_finder = PlanCorrelatedIdFinder::default();
        plan_correlated_id_finder.visit(new_top_proj.clone());
        if plan_correlated_id_finder.contains(&correlated_id) {
            return None;
        }

        // Merge these expressions with LogicalApply into LogicalJoin. The condition of the apply
        // reads the columns of the inner side after those of the outer side, which the
        // projection of the correlations on expressions moves to the right.
        let apply_on = if new_left_len == apply_left_len {
            apply_on
        } else {
            let mut shift_right = ColIndexMapping::new(
                (0..apply_left_len + apply_right.schema().len())
                    .map(|i| {
                        Some(if i < apply_left_len {
                            i
                        } else {
                            i + new_left_len - apply_left_len
                        })
                    })
                    .collect(),
                new_left_len + new_top_proj.schema().len(),
            );
            apply_on.rewrite_expr(&mut shift_right)
        };
        let on = apply_on.and(Condition {
            conjunctions: cor_eq_exprs,
        });

        let apply_len = apply.schema().len();
        // The output columns of the apply, as columns of the join.
        let apply_outputs = (0..apply_len)
            .map(|i| {
                if i < apply_left_len {
                    i
                } else {
                    i + new_left_len - apply_left_len
                }
            })
            .collect_vec();
        if empty_outputs.iter().any(Option::is_some) {
            // Keep the first group key column: it is NULL exactly when no group matched, because the
            // join compares it with `=`.
            let key_position = new_left_len + new_top_proj.schema().len() - cor_eq_exprs_len;
            let key_type = new_top_proj.schema().fields()
                [new_top_proj.schema().len() - cor_eq_exprs_len]
                .data_type
                .clone();
            let new_join: PlanRef = LogicalJoin::with_output_indices(
                new_left,
                new_top_proj,
                join_type,
                on,
                apply_outputs.into_iter().chain([key_position]).collect(),
            )
            .into();
            let matched: ExprImpl = FunctionCall::new_unchecked(
                ExprType::IsNotNull,
                vec![InputRef::new(apply_len, key_type).into()],
                DataType::Boolean,
            )
            .into();
            let exprs = (0..apply_len)
                .map(|i| {
                    let data_type = new_join.schema().fields()[i].data_type.clone();
                    let column: ExprImpl = InputRef::new(i, data_type.clone()).into();
                    match i
                        .checked_sub(apply_left_len)
                        .and_then(|j| empty_outputs[j].clone())
                    {
                        Some(empty) => FunctionCall::new_unchecked(
                            ExprType::Case,
                            vec![matched.clone(), column, empty],
                            data_type,
                        )
                        .into(),
                        None => column,
                    }
                })
                .collect();
            let project: PlanRef = LogicalProject::new(new_join, exprs).into();
            return Some(if top_filter.predicate().always_true() {
                project
            } else {
                top_filter.clone_with_input(project).into()
            });
        }

        let new_join =
            LogicalJoin::with_output_indices(new_left, new_top_proj, join_type, on, apply_outputs)
                .into();

        if top_filter.predicate().always_true() {
            Some(new_join)
        } else {
            Some(top_filter.clone_with_input(new_join).into())
        }
    }
}

struct ShiftInputRefRewriter {
    offset: usize,
}
impl ExprRewriter for ShiftInputRefRewriter {
    fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
        InputRef::new(input_ref.index() + self.offset, input_ref.return_type()).into()
    }
}

/// Replaces the outputs of the aggregation with their values over an empty input.
struct EmptyInputRewriter<'a> {
    values: &'a [ExprImpl],
}
impl ExprRewriter for EmptyInputRewriter<'_> {
    fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
        self.values[input_ref.index()].clone()
    }
}

fn skip_share(plan: PlanRef) -> PlanRef {
    match plan.as_logical_share() {
        Some(share) => share.input(),
        None => plan,
    }
}

fn fold_constant(expr: ExprImpl) -> ExprImpl {
    match expr.try_fold_const() {
        Some(Ok(datum)) => Literal::new(datum, expr.return_type()).into(),
        _ => expr,
    }
}

/// The value of an aggregate call over an empty input, for the calls whose value is known.
fn empty_input_value(call: &PlanAggCall) -> Option<ExprImpl> {
    let AggType::Builtin(kind) = &call.agg_type else {
        return None;
    };
    let datum = match kind {
        PbAggKind::Count if call.return_type == DataType::Int64 => Some(ScalarImpl::Int64(0)),
        PbAggKind::Sum
        | PbAggKind::Min
        | PbAggKind::Max
        | PbAggKind::Avg
        | PbAggKind::StringAgg
        | PbAggKind::ArrayAgg
        | PbAggKind::FirstValue
        | PbAggKind::LastValue
        | PbAggKind::VarPop
        | PbAggKind::VarSamp
        | PbAggKind::StddevPop
        | PbAggKind::StddevSamp
        | PbAggKind::BitAnd
        | PbAggKind::BitOr
        | PbAggKind::BitXor
        | PbAggKind::BoolAnd
        | PbAggKind::BoolOr
        | PbAggKind::JsonbAgg
        | PbAggKind::JsonbObjectAgg
        | PbAggKind::ArgMin
        | PbAggKind::ArgMax => None,
        _ => return None,
    };
    Some(Literal::new(datum, call.return_type.clone()).into())
}

/// Correlations on expressions: whether an aggregate call cannot raise an error on any group: `min`, `max`, `count`,
/// `first_value`, `last_value`, `array_agg`, `string_agg`, and `sum` and `avg` of integers and
/// floats (integers are summed in a wider type: an overflow needs billions of rows in a group;
/// floats overflow to infinity), with a filter that cannot raise an error either.
fn agg_cannot_fail(call: &PlanAggCall) -> bool {
    let AggType::Builtin(kind) = &call.agg_type else {
        return false;
    };
    let known = match kind {
        PbAggKind::Min
        | PbAggKind::Max
        | PbAggKind::Count
        | PbAggKind::FirstValue
        | PbAggKind::LastValue
        | PbAggKind::ArrayAgg
        | PbAggKind::StringAgg => true,
        PbAggKind::Sum | PbAggKind::Avg => call.inputs.iter().all(|input| {
            matches!(
                input.return_type(),
                DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Float32
                    | DataType::Float64
            )
        }),
        _ => false,
    };
    known
        && call
            .filter
            .conjunctions
            .iter()
            .all(|conjunct| is_infallible_ext(conjunct, true))
}

/// Correlations on expressions: `expr`, an equality of the correlated filter, as (the inner expression, the outer
/// expression over the outer side), when one operand reads only columns of the inner side and the
/// other only columns of the outer row of this apply, both deterministic and unable to raise an
/// error, at least one of them not a plain column (the plain case is the general rule's).
fn correlated_expression_pair(
    expr: &ExprImpl,
    correlated_id: CorrelatedId,
) -> Option<(ExprImpl, ExprImpl)> {
    let call = expr.as_function_call()?;
    if call.func_type() != ExprType::Equal {
        return None;
    }
    let [a, b] = call.inputs() else {
        return None;
    };
    let usable = |e: &ExprImpl| e.is_pure() && !e.has_subquery() && is_infallible_ext(e, true);
    if !usable(a) || !usable(b) {
        return None;
    }
    let inner_only = |e: &ExprImpl| {
        let mut finder = CorrelatedRefFinder::default();
        finder.visit_expr(e);
        !finder.any && e.has_input_ref()
    };
    for (inner, outer) in [(a, b), (b, a)] {
        if inner_only(inner)
            && let Some(outer) = outer_expression(outer, correlated_id)
        {
            return Some((inner.clone(), outer));
        }
    }
    None
}

/// `expr` over the outer side, with its correlated columns replaced by the columns of the outer
/// side, when it reads columns of the outer row of the apply `correlated_id` and nothing else.
fn outer_expression(expr: &ExprImpl, correlated_id: CorrelatedId) -> Option<ExprImpl> {
    struct ToOuter {
        correlated_id: CorrelatedId,
        found: bool,
        other: bool,
    }
    impl ExprRewriter for ToOuter {
        fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
            self.other = true;
            input_ref.into()
        }

        fn rewrite_correlated_input_ref(&mut self, input_ref: CorrelatedInputRef) -> ExprImpl {
            if input_ref.correlated_id() != self.correlated_id {
                self.other = true;
                return input_ref.into();
            }
            self.found = true;
            InputRef::new(input_ref.index(), input_ref.return_type()).into()
        }
    }
    let mut rewriter = ToOuter {
        correlated_id,
        found: false,
        other: false,
    };
    let outer = rewriter.rewrite_expr(expr.clone());
    (rewriter.found && !rewriter.other).then_some(outer)
}

#[derive(Default)]
struct CorrelatedRefFinder {
    any: bool,
}
impl ExprVisitor for CorrelatedRefFinder {
    fn visit_correlated_input_ref(&mut self, _: &CorrelatedInputRef) {
        self.any = true;
    }
}

impl PullUpCorrelatedPredicateAggRule {
    pub fn create() -> BoxedRule {
        Box::new(PullUpCorrelatedPredicateAggRule {
            for_stream: false,
            on_expressions: false,
        })
    }

    /// The variant for streaming plans, see the rule.
    pub fn create_for_stream() -> BoxedRule {
        Box::new(PullUpCorrelatedPredicateAggRule {
            for_stream: true,
            on_expressions: false,
        })
    }

    /// Correlations on expressions (`*_subquery_agg_left_join`): the variant for streaming plans that also accepts
    /// correlations on expressions, see the rule.
    pub fn create_on_expressions() -> BoxedRule {
        Box::new(PullUpCorrelatedPredicateAggRule {
            for_stream: true,
            on_expressions: true,
        })
    }
}
