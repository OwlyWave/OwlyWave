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

//! `streaming_narrow_join_inputs`: a jsonb column of a join input that the projection
//! above the join reads only through fields (`c -> 'a'`, `c -> 'a' ->> 'b'`, `c -> 0`) is
//! replaced, in a projection below the join, by those fields. The join state, and the exchange
//! below the join, then hold the fields instead of the whole document.
//!
//! ```text
//! Project [l.k, l.doc -> 'a' ->> 'b', r.v]          Project [l.k, f, r.v]
//!   Join [l.k = r.k]                          =>      Join [l.k = r.k]
//!     l (k, doc)                                        Project [k, doc -> 'a' ->> 'b' AS f]
//!     r (k, v)                                            l (k, doc)
//!                                                       r (k, v)
//! ```
//!
//! Exact: the accessors are deterministic and never raise an error (a missing key, an index out
//! of range or a value of another kind gives `NULL`), and they are strict, so a row of `NULL`s
//! that an outer join pads gives the same `NULL` fields above and below the join. The fields that
//! replace a column are disjoint parts of the document: when one path is a prefix of another one,
//! only the shorter field (a jsonb value) is computed below the join and the longer one is read
//! from it above; when two paths overlap otherwise (`c ->> 'a'` and `c -> 'a'`), the column is
//! kept. See the design note, section "Join inputs narrowed to the jsonb fields read above".

use std::collections::BTreeMap;

use itertools::Itertools;
use risingwave_common::types::DataType;
use risingwave_pb::plan_common::JoinType;

use super::prelude::{PlanRef, *};
use crate::expr::{Expr, ExprImpl, ExprRewriter, ExprType, ExprVisitor, FunctionCall, InputRef};
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::plan_node::{
    LogicalJoin, LogicalProject, PlanTreeNodeBinary, PlanTreeNodeUnary,
};
use crate::utils::{Condition, Substitute};

/// One step of a path: the key or index literal, and whether the step returns text (`->>`, only
/// as the last step).
type Step = (ExprImpl, bool);

/// The column and the steps of a chain of jsonb accessors over a column, with literal keys.
fn jsonb_path(expr: &ExprImpl) -> Option<(usize, Vec<Step>)> {
    let ExprImpl::FunctionCall(call) = expr else {
        return None;
    };
    let text = match call.func_type() {
        ExprType::JsonbAccess => false,
        ExprType::JsonbAccessStr => true,
        _ => return None,
    };
    let [base, key] = call.inputs() else {
        return None;
    };
    let ExprImpl::Literal(literal) = key else {
        return None;
    };
    if literal.get_data().is_none() {
        return None;
    }
    let (column, mut steps) = match base {
        ExprImpl::InputRef(input_ref) => (input_ref.index(), vec![]),
        _ => {
            let (column, steps) = jsonb_path(base)?;
            // `->>` returns text: only the last step can be one.
            if steps.last().is_some_and(|(_, text)| *text) {
                return None;
            }
            (column, steps)
        }
    };
    steps.push((key.clone(), text));
    Some((column, steps))
}

/// The expression of a path over `base`.
fn path_expr(base: ExprImpl, steps: &[Step]) -> ExprImpl {
    steps.iter().fold(base, |expr, (key, text)| {
        let (func_type, return_type) = if *text {
            (ExprType::JsonbAccessStr, DataType::Varchar)
        } else {
            (ExprType::JsonbAccess, DataType::Jsonb)
        };
        FunctionCall::new_unchecked(func_type, vec![expr, key.clone()], return_type).into()
    })
}

/// How the projection reads each column of the join output: through paths only (`Some`), or
/// directly (`None`).
struct PathCollector {
    uses: BTreeMap<usize, Option<Vec<Vec<Step>>>>,
}

impl ExprVisitor for PathCollector {
    fn visit_expr(&mut self, expr: &ExprImpl) {
        if let Some((column, steps)) = jsonb_path(expr) {
            if let Some(paths) = self.uses.entry(column).or_insert_with(|| Some(vec![]))
                && !paths.contains(&steps)
            {
                paths.push(steps);
            }
            return;
        }
        if let ExprImpl::InputRef(input_ref) = expr {
            self.uses.insert(input_ref.index(), None);
            return;
        }
        crate::expr::default_visit_expr(self, expr);
    }
}

/// The paths to compute below the join, prefix-free and without overlap, or `None` when two of
/// them overlap without one being a jsonb prefix of the other.
fn disjoint_paths(paths: &[Vec<Step>]) -> Option<Vec<Vec<Step>>> {
    let keys = |p: &Vec<Step>| p.iter().map(|(k, _)| k.clone()).collect_vec();
    let mut kept: Vec<Vec<Step>> = vec![];
    for path in paths {
        let mut covered = false;
        for other in paths {
            if other == path {
                continue;
            }
            let (pk, ok) = (keys(path), keys(other));
            if ok.len() <= pk.len() && pk[..ok.len()] == ok[..] {
                // `other` reads a part of the document that holds the part `path` reads.
                if ok.len() < pk.len() && !other.last().unwrap().1 {
                    covered = true;
                } else {
                    return None;
                }
            }
        }
        if !covered {
            kept.push(path.clone());
        }
    }
    Some(kept)
}

pub struct NarrowJoinInputsRule {}

impl Rule<Logical> for NarrowJoinInputsRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let project = plan.as_logical_project()?;
        let input = project.input();
        let join = input.as_logical_join()?;
        if !matches!(
            join.join_type(),
            JoinType::Inner | JoinType::LeftOuter | JoinType::RightOuter | JoinType::FullOuter
        ) || join.eq_indexes().is_empty()
        {
            return None;
        }
        let (left, right) = (join.left(), join.right());
        let left_len = left.schema().len();
        let right_len = right.schema().len();
        let output_indices = join.output_indices().clone();

        let mut collector = PathCollector {
            uses: BTreeMap::new(),
        };
        for expr in project.exprs() {
            collector.visit_expr(expr);
        }
        let on_columns = join.on().collect_input_refs(left_len + right_len);
        let temporal = join.should_be_temporal_join();

        // For each internal column to narrow, the paths computed below the join.
        let mut narrowed: BTreeMap<usize, Vec<Vec<Step>>> = BTreeMap::new();
        for (output, uses) in &collector.uses {
            let Some(paths) = uses else {
                continue;
            };
            let internal = output_indices[*output];
            let (side, column) = if internal < left_len {
                (&left, internal)
            } else {
                if temporal {
                    continue;
                }
                (&right, internal - left_len)
            };
            // Also read by the condition, as another output, or part of the stream key of its
            // side (a projection would add it back): kept.
            if on_columns.contains(internal)
                || output_indices
                    .iter()
                    .enumerate()
                    .any(|(o, &i)| i == internal && o != *output && collector.uses.contains_key(&o))
                || side.stream_key().is_some_and(|key| key.contains(&column))
                || side.schema()[column].data_type != DataType::Jsonb
            {
                continue;
            }
            if let Some(kept) = disjoint_paths(paths) {
                narrowed.insert(internal, kept);
            }
        }
        if narrowed.is_empty() {
            return None;
        }

        // The new sides: the columns that are kept, then the fields. `new_of[i]` is the new
        // internal column of the old internal column `i`, if kept; `field_of[(i, path)]` the new
        // internal column of a field.
        let mut new_of: Vec<Option<usize>> = vec![None; left_len + right_len];
        let mut field_of: BTreeMap<(usize, usize), usize> = BTreeMap::new();
        let mut build_side = |side: &PlanRef, offset: usize, start: usize| -> (PlanRef, usize) {
            let len = side.schema().len();
            let mut exprs: Vec<ExprImpl> = vec![];
            for column in 0..len {
                if !narrowed.contains_key(&(offset + column)) {
                    new_of[offset + column] = Some(start + exprs.len());
                    exprs.push(InputRef::new(column, side.schema()[column].data_type()).into());
                }
            }
            for (&internal, paths) in narrowed.range(offset..offset + len) {
                let base: ExprImpl = InputRef::new(internal - offset, DataType::Jsonb).into();
                for (index, path) in paths.iter().enumerate() {
                    field_of.insert((internal, index), start + exprs.len());
                    exprs.push(path_expr(base.clone(), path));
                }
            }
            let new_len = exprs.len();
            let plan = if new_len == len
                && exprs
                    .iter()
                    .enumerate()
                    .all(|(i, e)| e.as_input_ref().is_some_and(|r| r.index() == i))
            {
                side.clone()
            } else if let Some(below) = side.as_logical_project()
                && below.exprs().iter().all(|expr| expr.is_pure())
            {
                // One projection with the one below: the fields then reach the joins below it.
                // Only for deterministic expressions, which may then be computed more than once.
                let mut substitute = Substitute {
                    mapping: below.exprs().clone(),
                };
                let exprs = exprs
                    .into_iter()
                    .map(|expr| substitute.rewrite_expr(expr))
                    .collect();
                LogicalProject::new(below.input(), exprs).into()
            } else {
                LogicalProject::new(side.clone(), exprs).into()
            };
            (plan, new_len)
        };
        let (new_left, new_left_len) = build_side(&left, 0, 0);
        let (new_right, new_right_len) = build_side(&right, left_len, new_left_len);

        // The condition reads no narrowed column.
        let mut mapping =
            crate::utils::ColIndexMapping::new(new_of.clone(), new_left_len + new_right_len);
        let on: Condition = join.on().clone().rewrite_expr(&mut mapping);

        // The output of the new join: the old outputs that are kept, then every field.
        let mut new_outputs: Vec<usize> = vec![];
        let mut output_of: Vec<Option<usize>> = vec![];
        for &internal in &output_indices {
            match new_of[internal] {
                Some(new) => {
                    output_of.push(Some(new_outputs.len()));
                    new_outputs.push(new);
                }
                None => output_of.push(None),
            }
        }
        let mut field_output: BTreeMap<(usize, usize), usize> = BTreeMap::new();
        for (&key, &new) in &field_of {
            field_output.insert(key, new_outputs.len());
            new_outputs.push(new);
        }
        let new_join: PlanRef = LogicalJoin::with_output_indices(
            new_left,
            new_right,
            join.join_type(),
            on,
            new_outputs,
        )
        .into();

        let mut rewriter = Rewriter {
            output_indices: &output_indices,
            output_of: &output_of,
            narrowed: &narrowed,
            field_output: &field_output,
        };
        let exprs = project
            .exprs()
            .iter()
            .map(|expr| rewriter.rewrite_expr(expr.clone()))
            .collect();
        Some(LogicalProject::new(new_join, exprs).into())
    }
}

struct Rewriter<'a> {
    output_indices: &'a [usize],
    output_of: &'a [Option<usize>],
    narrowed: &'a BTreeMap<usize, Vec<Vec<Step>>>,
    field_output: &'a BTreeMap<(usize, usize), usize>,
}

impl ExprRewriter for Rewriter<'_> {
    fn rewrite_expr(&mut self, expr: ExprImpl) -> ExprImpl {
        if let Some((column, steps)) = jsonb_path(&expr) {
            let internal = self.output_indices[column];
            if let Some(paths) = self.narrowed.get(&internal) {
                // The field computed below whose path is a prefix of this one (or equal).
                for (index, path) in paths.iter().enumerate() {
                    if path.len() <= steps.len() && steps[..path.len()] == path[..] {
                        let field: ExprImpl = InputRef::new(
                            self.field_output[&(internal, index)],
                            path_expr(InputRef::new(0, DataType::Jsonb).into(), path).return_type(),
                        )
                        .into();
                        return path_expr(field, &steps[path.len()..]);
                    }
                }
                unreachable!("every path of a narrowed column has a computed prefix");
            }
        }
        crate::expr::default_rewrite_expr(self, expr)
    }

    fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
        let new =
            self.output_of[input_ref.index()].expect("a narrowed column is read by paths only");
        InputRef::new(new, input_ref.return_type()).into()
    }
}

impl NarrowJoinInputsRule {
    pub fn create() -> BoxedRule {
        Box::new(NarrowJoinInputsRule {})
    }
}
