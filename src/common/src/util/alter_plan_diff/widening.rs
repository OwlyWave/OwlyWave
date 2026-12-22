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

//! In-place conversion of a consumer whose read columns widen losslessly (`docs/fork/
//! alter-view-in-place.md`, « Conversion d'un type élargi »).
//!
//! When a materialized view `A` is replaced by `A'` and a column `x` read by a consumer `C`
//! widens (`SMALLINT` → `INT` → `BIGINT` → `NUMERIC`), `C` planned again on `A'` is the plan in
//! place with wider types: the same operators, the same state tables, column for column, and
//! expressions whose casts between exact numeric types differ. Its state tables are then
//! converted row by row instead of being recomputed, when the values stored are those that the
//! new plan would have computed from the same inputs:
//!
//! - **Static proof**: every operation applied to a widened value gives the same result in the
//!   wider type for every value of the narrow type (comparisons, casts, `min`, `max`, `count`,
//!   group and join keys, pass-through...).
//! - **No evaluation error recorded**: arithmetic (`+`, `-`, `*`, `abs`, `sum`, and `/` or `%`
//!   between integers) gives the same result unless the narrow type went out of range (in
//!   either direction) or lost precision, which a non-strict evaluation turns into NULL. The job
//!   must then have no evaluation error recorded since its creation
//!   (`MaterializeNode.eval_error_record`).
//!
//! Anything else (another operation on a widened value, a state column whose type changes
//! otherwise, an operator outside the supported list, a different plan shape) makes the consumer
//! rebuilt, with the reason. Floating-point types never take part.
//!
//! The comparison is structural: both plans are walked side by side, an identity `Project` that
//! only casts between exact numeric types is transparent on either side, and each operator is
//! compared with its types and constants erased.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use prost::Message;
use risingwave_pb::catalog::PbTable;
use risingwave_pb::data::PbDataType;
use risingwave_pb::data::data_type::TypeName;
use risingwave_pb::expr::agg_call::PbKind as AggKind;
use risingwave_pb::expr::expr_node::{RexNode, Type as ExprType};
use risingwave_pb::expr::{ExprNode, PbAggCall};
use risingwave_pb::meta::list_table_fragments_response::TableFragmentInfo;
use risingwave_pb::stream_plan::stream_node::NodeBody;
use risingwave_pb::stream_plan::{PbStreamFragmentGraph, StreamNode};

use super::canonical::canonical_table;
use crate::types::DataType;
use crate::util::stream_graph_visitor::visit_stream_node_tables_inner;
use crate::util::value_encoding::{deserialize_datum, serialize_datum};
use crate::util::widening::{is_exact_widening, is_float, widen_datum};

/// Role of the table of a `Materialize` node in [`visit_stream_node_tables_inner`].
const MATERIALIZE_ROLE: &str = "Materialize";

/// What a conversion needs, once both plans are found equal modulo the widening.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConversionCheck {
    /// The first operation that is exact only if the narrow type never went out of range or lost
    /// precision, if any: the job must have no evaluation error recorded. `None`: static proof.
    pub needs_no_eval_error: Option<String>,
    /// The output of the consumer (the table of its `Materialize`) changes type.
    pub output_changes: bool,
    /// The state tables whose rows are converted, sorted.
    pub converted_tables: Vec<u32>,
}

/// Why a column read by a consumer, of type `old` in the view in place and `new` in the new
/// view, cannot be converted in place: `None` when both types are equal or `old` widens
/// losslessly to `new`.
pub fn read_column_refusal(name: &str, old: &PbDataType, new: &PbDataType) -> Option<String> {
    let (old_type, new_type) = (DataType::from(old), DataType::from(new));
    if old_type == new_type || is_exact_widening(&old_type, &new_type) {
        return None;
    }
    if is_float(&old_type) || is_float(&new_type) {
        return Some(format!(
            "it reads the column \"{name}\", which changes from {old_type} to {new_type}: \
             floating-point types are always recomputed"
        ));
    }
    Some(format!(
        "it reads the column \"{name}\", which changes from {old_type} to {new_type}, not a \
         lossless widening of an exact numeric type"
    ))
}

fn is_lattice(t: Option<&PbDataType>) -> bool {
    t.is_some_and(|t| {
        matches!(
            t.type_name(),
            TypeName::Int16 | TypeName::Int32 | TypeName::Int64 | TypeName::Decimal
        )
    })
}

/// Erases an exact numeric type (top level only): every such type looks the same.
fn erase_type(t: &mut Option<PbDataType>) {
    if is_lattice(t.as_ref()) {
        *t = Some(PbDataType {
            type_name: TypeName::Decimal as i32,
            is_nullable: true,
            ..Default::default()
        });
    }
}

/// Skips the casts between exact numeric types at the top of `expr`.
fn strip_casts(mut expr: &ExprNode) -> &ExprNode {
    loop {
        match &expr.rex_node {
            Some(RexNode::FuncCall(call))
                if expr.function_type() == ExprType::Cast
                    && call.children.len() == 1
                    && is_lattice(expr.return_type.as_ref())
                    && is_lattice(call.children[0].return_type.as_ref()) =>
            {
                expr = &call.children[0];
            }
            _ => return expr,
        }
    }
}

/// `expr` with its exact numeric types erased, its constants of such types written as
/// `NUMERIC`, and its casts between such types removed.
fn erase_expr(expr: &ExprNode) -> ExprNode {
    let mut e = strip_casts(expr).clone();
    let lattice = is_lattice(e.return_type.as_ref());
    match e.rex_node.as_mut() {
        Some(RexNode::Constant(datum)) if lattice => {
            let ty = DataType::from(e.return_type.as_ref().unwrap());
            if let Ok(value) = deserialize_datum(datum.body.as_slice(), &ty)
                && let Some(value) = widen_datum(value, &DataType::Decimal)
            {
                datum.body = serialize_datum(value);
            }
        }
        Some(RexNode::FuncCall(call)) => {
            call.children = call.children.iter().map(erase_expr).collect();
        }
        _ => {}
    }
    erase_type(&mut e.return_type);
    e
}

fn erase_agg(call: &PbAggCall) -> PbAggCall {
    let mut c = call.clone();
    for arg in &mut c.args {
        erase_type(&mut arg.r#type);
    }
    erase_type(&mut c.return_type);
    c.filter = c.filter.as_ref().map(erase_expr);
    c.scalar = c.scalar.as_ref().map(erase_expr);
    for arg in &mut c.direct_args {
        if is_lattice(arg.r#type.as_ref())
            && let Some(datum) = arg.datum.as_mut()
        {
            let ty = DataType::from(arg.r#type.as_ref().unwrap());
            if let Ok(value) = deserialize_datum(datum.body.as_slice(), &ty)
                && let Some(value) = widen_datum(value, &DataType::Decimal)
            {
                datum.body = serialize_datum(value);
            }
        }
        erase_type(&mut arg.r#type);
    }
    c
}

fn erase_table(table: &PbTable) -> PbTable {
    let mut t = canonical_table(table, true);
    t.id = table.id;
    for column in &mut t.columns {
        if let Some(desc) = column.column_desc.as_mut() {
            erase_type(&mut desc.column_type);
        }
    }
    t
}

/// The operators that the conversion supports. Any other operator makes the consumer rebuilt.
fn supported(body: &NodeBody) -> bool {
    matches!(
        body,
        NodeBody::Project(_)
            | NodeBody::Filter(_)
            | NodeBody::HashAgg(_)
            | NodeBody::SimpleAgg(_)
            | NodeBody::StatelessSimpleAgg(_)
            | NodeBody::HashJoin(_)
            | NodeBody::Materialize(_)
            | NodeBody::StreamScan(_)
            | NodeBody::Merge(_)
            | NodeBody::BatchPlan(_)
            | NodeBody::TopN(_)
            | NodeBody::GroupTopN(_)
            | NodeBody::AppendOnlyTopN(_)
            | NodeBody::AppendOnlyGroupTopN(_)
            | NodeBody::Union(_)
            | NodeBody::NoOp(_)
    )
}

fn body_name(node: &StreamNode) -> String {
    node.node_body
        .as_ref()
        .map_or_else(|| "?".to_owned(), |b| b.to_string())
}

/// Whether `node` is an identity `Project` that only casts between exact numeric types: it is
/// transparent for the comparison, on either side.
fn is_transparent_project(node: &StreamNode) -> bool {
    let Some(NodeBody::Project(p)) = node.node_body.as_ref() else {
        return false;
    };
    let [input] = node.input.as_slice() else {
        return false;
    };
    p.watermark_input_cols.is_empty()
        && p.watermark_output_cols.is_empty()
        && p.select_list.len() == input.fields.len()
        && p.select_list.iter().enumerate().all(|(i, e)| {
            matches!(strip_casts(e).rex_node, Some(RexNode::InputRef(r)) if r as usize == i)
        })
}

fn skip_transparent(mut node: &StreamNode) -> &StreamNode {
    while is_transparent_project(node) {
        node = &node.input[0];
    }
    node
}

/// The tables of `node` (not of its inputs), with their roles, in a deterministic order.
fn tables_of(node: &StreamNode) -> Vec<(String, PbTable)> {
    let mut n = node.clone();
    n.input.clear();
    let mut tables = vec![];
    let with_mv = matches!(
        n.node_body.as_ref(),
        Some(NodeBody::Materialize(m)) if m.table.is_some()
    );
    visit_stream_node_tables_inner(&mut n, !with_mv, false, |t, role| {
        tables.push((role.to_owned(), t.clone()));
    });
    tables
}

/// The canonical encoding of `node` without its inputs, types and constants erased.
fn erased(node: &StreamNode) -> Vec<u8> {
    let mut n = node.clone();
    n.input.clear();
    n.operator_id = Default::default();
    n.identity.clear();
    for field in &mut n.fields {
        field.name.clear();
        erase_type(&mut field.data_type);
    }
    let with_mv = matches!(
        n.node_body.as_ref(),
        Some(NodeBody::Materialize(m)) if m.table.is_some()
    );
    visit_stream_node_tables_inner(&mut n, !with_mv, false, |t, _| {
        *t = erase_table(t);
    });
    match n.node_body.as_mut() {
        Some(NodeBody::Project(p)) => {
            p.select_list = p.select_list.iter().map(erase_expr).collect();
        }
        Some(NodeBody::Filter(f)) => f.search_condition = f.search_condition.as_ref().map(erase_expr),
        Some(NodeBody::HashAgg(a)) => {
            a.agg_calls = a.agg_calls.iter().map(erase_agg).collect();
            // Compared by `check_tables`; the map has no stable encoding order.
            a.distinct_dedup_tables.clear();
        }
        Some(NodeBody::SimpleAgg(a)) => {
            a.agg_calls = a.agg_calls.iter().map(erase_agg).collect();
            a.distinct_dedup_tables.clear();
        }
        Some(NodeBody::StatelessSimpleAgg(a)) => {
            a.agg_calls = a.agg_calls.iter().map(erase_agg).collect()
        }
        Some(NodeBody::HashJoin(j)) => j.condition = j.condition.as_ref().map(erase_expr),
        Some(NodeBody::Merge(m)) => {
            #[expect(deprecated)]
            for field in &mut m.fields {
                field.name.clear();
                erase_type(&mut field.data_type);
            }
        }
        Some(NodeBody::StreamScan(s)) => {
            // Rewritten by the rewiring to the new view.
            s.table_desc = None;
            s.arrangement_table = None;
        }
        Some(NodeBody::Materialize(m)) => {
            // Bookkeeping of the meta service.
            m.eval_error_record = None;
            m.alter_in_place_replacement_intent = None;
            m.alter_in_place_switch_intent = None;
        }
        Some(NodeBody::BatchPlan(b)) => b.table_desc = None,
        _ => {}
    }
    n.encode_to_vec()
}

/// What an operation on a widened value requires.
enum Need {
    NoEvalError(String),
}

fn expr_name(expr: &ExprNode) -> String {
    match &expr.rex_node {
        Some(RexNode::Udf(udf)) => format!("the function {}", udf.name),
        _ => format!("{:?}", expr.function_type()),
    }
}

/// Classifies the operations of `old` and `new`, the same expression modulo the widening:
/// `Err` when one of them may give another result in the wider type.
fn classify_expr(old: &ExprNode, new: &ExprNode, need: &mut Vec<Need>) -> Result<(), String> {
    let (old, new) = (strip_casts(old), strip_casts(new));
    match (&old.rex_node, &new.rex_node) {
        (Some(RexNode::FuncCall(o)), Some(RexNode::FuncCall(n))) => {
            if o.children.len() != n.children.len() {
                return Err(format!("{} has another arity", expr_name(old)));
            }
            let changed = old.return_type != new.return_type
                || o.children
                    .iter()
                    .zip(&n.children)
                    .any(|(a, b)| a.return_type != b.return_type);
            if changed {
                let decimal = n
                    .children
                    .iter()
                    .any(|c| matches!(c.return_type.as_ref().map(|t| t.type_name()), Some(TypeName::Decimal)));
                match old.function_type() {
                    ExprType::Equal
                    | ExprType::NotEqual
                    | ExprType::LessThan
                    | ExprType::LessThanOrEqual
                    | ExprType::GreaterThan
                    | ExprType::GreaterThanOrEqual
                    | ExprType::IsDistinctFrom
                    | ExprType::IsNotDistinctFrom
                    | ExprType::IsNull
                    | ExprType::IsNotNull
                    | ExprType::In
                    | ExprType::Cast
                    | ExprType::Coalesce
                    | ExprType::Case
                    | ExprType::Greatest
                    | ExprType::Least => {}
                    ExprType::Add
                    | ExprType::Subtract
                    | ExprType::Multiply
                    | ExprType::Neg
                    | ExprType::Abs => {
                        need.push(Need::NoEvalError(format!(
                            "{:?} on a widened value",
                            old.function_type()
                        )));
                    }
                    ExprType::Divide | ExprType::Modulus if !decimal => {
                        need.push(Need::NoEvalError(format!(
                            "{:?} on a widened value",
                            old.function_type()
                        )));
                    }
                    ExprType::Divide | ExprType::Modulus => {
                        return Err(format!(
                            "it applies {:?} to a value that becomes numeric: the result differs \
                             from the integer one",
                            old.function_type()
                        ));
                    }
                    _ => {
                        return Err(format!(
                            "it applies {} to a widened value, whose result may differ in the \
                             wider type",
                            expr_name(old)
                        ));
                    }
                }
            }
            for (a, b) in o.children.iter().zip(&n.children) {
                classify_expr(a, b, need)?;
            }
            Ok(())
        }
        (Some(RexNode::Udf(_)), _) if old.return_type != new.return_type => Err(format!(
            "it applies {} to a widened value",
            expr_name(old)
        )),
        _ => Ok(()),
    }
}

fn classify_agg(old: &PbAggCall, new: &PbAggCall, need: &mut Vec<Need>) -> Result<(), String> {
    let changed = old.return_type != new.return_type
        || old.args.len() != new.args.len()
        || old.args.iter().zip(&new.args).any(|(a, b)| a.r#type != b.r#type);
    if changed {
        match old.kind() {
            AggKind::Min | AggKind::Max | AggKind::Count | AggKind::FirstValue | AggKind::LastValue => {}
            AggKind::Sum | AggKind::Sum0 => need.push(Need::NoEvalError(format!(
                "{:?} on a widened value",
                old.kind()
            ))),
            kind => {
                return Err(format!(
                    "it computes the aggregate {kind:?} of a widened value, whose result may \
                     differ in the wider type"
                ));
            }
        }
    }
    if let (Some(a), Some(b)) = (&old.filter, &new.filter) {
        classify_expr(a, b, need)?;
    }
    if let (Some(a), Some(b)) = (&old.scalar, &new.scalar) {
        classify_expr(a, b, need)?;
    }
    Ok(())
}

fn classify_body(old: &StreamNode, new: &StreamNode, need: &mut Vec<Need>) -> Result<(), String> {
    match (old.node_body.as_ref(), new.node_body.as_ref()) {
        (Some(NodeBody::Project(o)), Some(NodeBody::Project(n))) => {
            for (a, b) in o.select_list.iter().zip(&n.select_list) {
                classify_expr(a, b, need)?;
            }
        }
        (Some(NodeBody::Filter(o)), Some(NodeBody::Filter(n))) => {
            if let (Some(a), Some(b)) = (&o.search_condition, &n.search_condition) {
                classify_expr(a, b, need)?;
            }
        }
        (Some(NodeBody::HashJoin(o)), Some(NodeBody::HashJoin(n))) => {
            if let (Some(a), Some(b)) = (&o.condition, &n.condition) {
                classify_expr(a, b, need)?;
            }
        }
        (Some(NodeBody::HashAgg(o)), Some(NodeBody::HashAgg(n))) => {
            for (a, b) in o.agg_calls.iter().zip(&n.agg_calls) {
                classify_agg(a, b, need)?;
            }
        }
        (Some(NodeBody::SimpleAgg(o)), Some(NodeBody::SimpleAgg(n))) => {
            for (a, b) in o.agg_calls.iter().zip(&n.agg_calls) {
                classify_agg(a, b, need)?;
            }
        }
        (Some(NodeBody::StatelessSimpleAgg(o)), Some(NodeBody::StatelessSimpleAgg(n))) => {
            for (a, b) in o.agg_calls.iter().zip(&n.agg_calls) {
                classify_agg(a, b, need)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn column_types(table: &PbTable) -> Vec<Option<PbDataType>> {
    table
        .columns
        .iter()
        .map(|c| c.column_desc.as_ref().and_then(|d| d.column_type.clone()))
        .map(|t| {
            t.map(|mut t| {
                t.is_nullable = true;
                t
            })
        })
        .collect()
}

/// Checks the tables of two paired operators: same tables, each column of the same type or
/// widened losslessly. Returns whether each changes.
fn check_tables(
    old: &StreamNode,
    new: &StreamNode,
    check: &mut ConversionCheck,
) -> Result<(), String> {
    let (old_tables, new_tables) = (tables_of(old), tables_of(new));
    if old_tables.len() != new_tables.len() {
        return Err(format!(
            "its operator {} has {} state tables in the new plan instead of {}",
            body_name(old),
            new_tables.len(),
            old_tables.len()
        ));
    }
    for ((old_role, old_t), (new_role, new_t)) in old_tables.iter().zip(&new_tables) {
        if old_role != new_role || old_t.id != new_t.id || old_t.columns.len() != new_t.columns.len()
        {
            return Err(format!(
                "its state table {} ({old_role}) has another shape in the new plan",
                old_t.id
            ));
        }
        let mut changed = false;
        for (column, (o, n)) in old_t
            .columns
            .iter()
            .zip(column_types(old_t).into_iter().zip(column_types(new_t)))
        {
            if o == n {
                continue;
            }
            let (Some(o), Some(n)) = (o, n) else {
                return Err(format!("its state table {} has a column without type", old_t.id));
            };
            let (o, n) = (DataType::from(&o), DataType::from(&n));
            if !is_exact_widening(&o, &n) {
                return Err(format!(
                    "the column \"{}\" of its state table {} ({old_role}) changes from {o} to \
                     {n}, not a lossless widening",
                    column.column_desc.as_ref().map_or("", |d| d.name.as_str()),
                    old_t.id
                ));
            }
            changed = true;
        }
        if changed {
            if super::canonical::is_cleaned(old_t) {
                return Err(format!(
                    "its state table {} ({old_role}) forgets rows by watermark or TTL",
                    old_t.id
                ));
            }
            if old_t.vnode_col_index.is_some() {
                return Err(format!(
                    "its state table {} ({old_role}) has a vnode column",
                    old_t.id
                ));
            }
            check.converted_tables.push(old_t.id.as_raw_id());
            if old_role == MATERIALIZE_ROLE {
                check.output_changes = true;
            }
        }
    }
    Ok(())
}

/// Compares the node trees `old` and `new` of one fragment, side by side.
fn compare_trees(
    old: &StreamNode,
    new: &StreamNode,
    check: &mut ConversionCheck,
    need: &mut Vec<Need>,
) -> Result<(), String> {
    let (old, new) = (skip_transparent(old), skip_transparent(new));
    let (Some(old_body), Some(new_body)) = (old.node_body.as_ref(), new.node_body.as_ref()) else {
        return Err("a node without body".to_owned());
    };
    if std::mem::discriminant(old_body) != std::mem::discriminant(new_body) {
        return Err(format!(
            "its plan on the new view has another shape ({} instead of {})",
            body_name(new),
            body_name(old)
        ));
    }
    if !supported(old_body) {
        return Err(format!(
            "its operator {} is not supported by the in-place conversion",
            body_name(old)
        ));
    }
    if let (NodeBody::Merge(o), NodeBody::Merge(n)) = (old_body, new_body)
        && o.upstream_fragment_id != n.upstream_fragment_id
    {
        return Err("an input of its plan comes from another fragment".to_owned());
    }
    if erased(old) != erased(new) {
        return Err(format!(
            "its operator {} differs in the new plan by more than the widened types",
            body_name(old)
        ));
    }
    classify_body(old, new, need)?;
    check_tables(old, new, check)?;
    if old.input.len() != new.input.len() {
        return Err(format!(
            "its operator {} has another number of inputs in the new plan",
            body_name(old)
        ));
    }
    for (o, n) in old.input.iter().zip(&new.input) {
        compare_trees(o, n, check, need)?;
    }
    Ok(())
}

/// Checks that `new` (fragment id → new root node, global ids) is `old` (the fragments in place)
/// with widened types, and says what the conversion needs. Used by the frontend after building
/// the new nodes, and by the meta service again on the fragments in place.
pub fn check_conversion(
    old: &BTreeMap<u32, StreamNode>,
    new: &BTreeMap<u32, StreamNode>,
) -> Result<ConversionCheck, String> {
    if old.keys().collect::<Vec<_>>() != new.keys().collect::<Vec<_>>() {
        return Err("its fragments changed".to_owned());
    }
    let mut check = ConversionCheck::default();
    let mut need = vec![];
    for (fragment_id, old_node) in old {
        compare_trees(old_node, &new[fragment_id], &mut check, &mut need)?;
    }
    check.converted_tables.sort_unstable();
    check.converted_tables.dedup();
    check.needs_no_eval_error = need.into_iter().map(|Need::NoEvalError(reason)| reason).next();
    Ok(check)
}

/// Builds the new root node of each fragment of a consumer in place (`old`) from the fragment
/// graph planned for its definition on the new view (`graph`, `new_job_table` its table): the
/// operators, expressions and types of the plan, the identities of the fragments in place (state
/// table ids and catalogs, upstream fragments, operator ids). Then checks the result with
/// [`check_conversion`]. `Err` with the reason when the consumer must be rebuilt.
pub fn plan_conversion(
    old: &TableFragmentInfo,
    graph: &PbStreamFragmentGraph,
    new_job_table: &PbTable,
) -> Result<(BTreeMap<u32, StreamNode>, ConversionCheck), String> {
    let mut old_nodes: BTreeMap<u32, StreamNode> = BTreeMap::new();
    // (upstream fragment, downstream fragment) → (dispatcher type, distribution key).
    let mut old_edges: HashMap<(u32, u32), (i32, Vec<u32>)> = HashMap::new();
    for f in &old.fragments {
        let actor = f
            .actors
            .first()
            .ok_or_else(|| format!("its fragment {} has no actor", f.id))?;
        let node = actor
            .node
            .clone()
            .ok_or_else(|| format!("its fragment {} has no node", f.id))?;
        old_nodes.insert(f.id.as_raw_id(), node);
        for d in &actor.dispatcher {
            old_edges.insert(
                (f.id.as_raw_id(), d.dispatcher_id.as_raw_id()),
                (d.r#type, d.dist_key_indices.clone()),
            );
        }
    }
    let has_mv = |n: &StreamNode| {
        let mut found = false;
        crate::util::stream_graph_visitor::visit_stream_node(n, |n| {
            found |= matches!(n.node_body, Some(NodeBody::Materialize(_)));
        });
        found
    };
    let old_root = old_nodes
        .iter()
        .find(|(_, n)| has_mv(n))
        .map(|(id, _)| *id)
        .ok_or("its table fragment was not found")?;
    let new_root = graph
        .fragments
        .iter()
        .find(|(_, f)| f.node.as_ref().is_some_and(&has_mv))
        .map(|(id, _)| id.as_raw_id())
        .ok_or("the new plan has no table fragment")?;
    // (downstream fragment, link id) → planned edge.
    let planned_edges: HashMap<(u32, u64), _> = graph
        .edges
        .iter()
        .map(|e| ((e.downstream_id.as_raw_id(), e.link_id), e))
        .collect();

    let mut builder = NodeBuilder {
        old_nodes: &old_nodes,
        old_edges: &old_edges,
        planned_edges: &planned_edges,
        new_job_table,
        pending: VecDeque::from([(old_root, new_root)]),
        paired: HashMap::new(),
        next_operator_id: 0,
    };
    builder.paired.insert(old_root, new_root);
    let mut new_nodes = BTreeMap::new();
    while let Some((old_id, new_id)) = builder.pending.pop_front() {
        let planned = graph
            .fragments
            .iter()
            .find(|(id, _)| id.as_raw_id() == new_id)
            .and_then(|(_, f)| f.node.clone())
            .ok_or_else(|| format!("planned fragment {new_id} not found"))?;
        let old_node = &old_nodes[&old_id];
        let mut max_op = 0u64;
        crate::util::stream_graph_visitor::visit_stream_node(old_node, |n| {
            max_op = max_op.max(n.operator_id.as_raw_id());
        });
        builder.next_operator_id = max_op + 1;
        let node = builder.build(old_id, new_id, old_node, &planned)?;
        new_nodes.insert(old_id, node);
    }
    if new_nodes.len() != old_nodes.len() {
        return Err(format!(
            "its plan on the new view has {} fragments matched out of {}",
            new_nodes.len(),
            old_nodes.len()
        ));
    }
    let check = check_conversion(&old_nodes, &new_nodes)?;
    Ok((new_nodes, check))
}

struct NodeBuilder<'a> {
    old_nodes: &'a BTreeMap<u32, StreamNode>,
    old_edges: &'a HashMap<(u32, u32), (i32, Vec<u32>)>,
    planned_edges: &'a HashMap<(u32, u64), &'a risingwave_pb::stream_plan::stream_fragment_graph::StreamFragmentEdge>,
    new_job_table: &'a PbTable,
    pending: VecDeque<(u32, u32)>,
    /// Old fragment → planned fragment.
    paired: HashMap<u32, u32>,
    next_operator_id: u64,
}

/// `old` with the column types of `planned`, column for column.
fn retype_table(old: &PbTable, planned: &PbTable) -> Result<PbTable, String> {
    let visible = |t: &PbTable| -> Vec<usize> {
        (0..t.columns.len())
            .filter(|&i| {
                t.columns[i]
                    .column_desc
                    .as_ref()
                    .is_none_or(|d| d.name != crate::catalog::RW_TIMESTAMP_COLUMN_NAME)
            })
            .collect()
    };
    let (old_cols, planned_cols) = (visible(old), visible(planned));
    if old_cols.len() != planned_cols.len() {
        return Err(format!(
            "its state table {} has {} columns in the new plan instead of {}",
            old.id,
            planned_cols.len(),
            old_cols.len()
        ));
    }
    let mut t = old.clone();
    for (&o, &p) in old_cols.iter().zip(&planned_cols) {
        let planned_type = planned.columns[p]
            .column_desc
            .as_ref()
            .and_then(|d| d.column_type.clone());
        if let Some(desc) = t.columns[o].column_desc.as_mut() {
            desc.column_type = planned_type;
        }
    }
    Ok(t)
}

impl NodeBuilder<'_> {
    fn build(
        &mut self,
        old_fragment: u32,
        new_fragment: u32,
        old: &StreamNode,
        planned: &StreamNode,
    ) -> Result<StreamNode, String> {
        // An identity cast only in the new plan is kept, only in the old plan dropped.
        let old_transparent = is_transparent_project(old);
        let planned_transparent = is_transparent_project(planned);
        if planned_transparent && !old_transparent {
            let mut node = planned.clone();
            node.operator_id = self.next_operator_id.into();
            self.next_operator_id += 1;
            node.input = vec![self.build(old_fragment, new_fragment, old, &planned.input[0])?];
            return Ok(node);
        }
        if old_transparent && !planned_transparent {
            return self.build(old_fragment, new_fragment, &old.input[0], planned);
        }

        match (old.node_body.as_ref(), planned.node_body.as_ref()) {
            (Some(NodeBody::Merge(merge)), Some(NodeBody::Exchange(_))) => {
                let upstream = merge.upstream_fragment_id.as_raw_id();
                let edge = self
                    .planned_edges
                    .get(&(new_fragment, planned.operator_id.as_raw_id()))
                    .ok_or("an exchange of the new plan has no edge")?;
                let strategy = edge.dispatch_strategy.as_ref();
                let old_edge = self.old_edges.get(&(upstream, old_fragment));
                if old_edge
                    != strategy
                        .map(|s| (s.r#type, s.dist_key_indices.clone()))
                        .as_ref()
                {
                    return Err(
                        "an exchange of its plan is distributed otherwise on the new view"
                            .to_owned(),
                    );
                }
                let planned_upstream = edge.upstream_id.as_raw_id();
                match self.paired.get(&upstream) {
                    Some(&p) if p != planned_upstream => {
                        return Err("its plan on the new view has another shape".to_owned());
                    }
                    Some(_) => {}
                    None => {
                        if !self.old_nodes.contains_key(&upstream) {
                            return Err("an input of its plan is not one of its fragments".to_owned());
                        }
                        self.paired.insert(upstream, planned_upstream);
                        self.pending.push_back((upstream, planned_upstream));
                    }
                }
                let mut node = old.clone();
                node.fields = planned.fields.clone();
                if let Some(NodeBody::Merge(m)) = node.node_body.as_mut() {
                    #[expect(deprecated)]
                    {
                        m.fields = planned.fields.clone();
                    }
                }
                Ok(node)
            }
            (Some(NodeBody::StreamScan(_)), Some(NodeBody::StreamScan(_))) => {
                // The scan of the replaced view, with its inputs, as in place: the rewiring
                // makes it read the new view. Only the types of its output change.
                let mut node = old.clone();
                node.fields = planned.fields.clone();
                if node.input.len() == planned.input.len() {
                    for (child, p) in node.input.iter_mut().zip(&planned.input) {
                        if child.fields.len() == p.fields.len() {
                            child.fields = p.fields.clone();
                        }
                    }
                }
                Ok(node)
            }
            (Some(o), Some(p)) if std::mem::discriminant(o) == std::mem::discriminant(p) => {
                let mut node = planned.clone();
                node.operator_id = old.operator_id;
                node.identity = old.identity.clone();
                // The state tables in place, with the column types of the new plan.
                if let (
                    Some(NodeBody::Materialize(m)),
                    Some(NodeBody::Materialize(old_m)),
                ) = (node.node_body.as_mut(), old.node_body.as_ref())
                {
                    let old_table = old_m.table.as_ref().ok_or("its table is not in its node")?;
                    m.table = Some(retype_table(old_table, self.new_job_table)?);
                    m.table_id = old_m.table_id;
                    // Bookkeeping of the meta service, kept as it is.
                    m.eval_error_record = old_m.eval_error_record.clone();
                }
                let old_tables = tables_of(old);
                let mut planned_tables = vec![];
                let mut leaf = node.clone();
                leaf.input.clear();
                let with_mv = matches!(leaf.node_body, Some(NodeBody::Materialize(_)));
                visit_stream_node_tables_inner(&mut leaf, !with_mv, false, |t, role| {
                    planned_tables.push((role.to_owned(), t.clone()));
                });
                if old_tables.len() != planned_tables.len() {
                    return Err(format!(
                        "its operator {} has another number of state tables in the new plan",
                        body_name(old)
                    ));
                }
                let mut retyped = Vec::with_capacity(old_tables.len());
                for ((old_role, old_t), (new_role, new_t)) in old_tables.iter().zip(&planned_tables)
                {
                    if old_role != new_role {
                        return Err(format!(
                            "its operator {} has other state tables in the new plan",
                            body_name(old)
                        ));
                    }
                    retyped.push(if old_role == MATERIALIZE_ROLE {
                        new_t.clone()
                    } else {
                        retype_table(old_t, new_t)?
                    });
                }
                let mut retyped = retyped.into_iter();
                let inputs = std::mem::take(&mut node.input);
                visit_stream_node_tables_inner(&mut node, !with_mv, false, |t, _| {
                    *t = retyped.next().unwrap();
                });
                let old_inputs: Vec<&StreamNode> = old.input.iter().collect();
                let planned_inputs = inputs;
                // Inputs paired after skipping the transparent casts on both sides.
                if old_inputs.len() != planned_inputs.len() {
                    return Err(format!(
                        "its operator {} has another number of inputs in the new plan",
                        body_name(old)
                    ));
                }
                let mut new_inputs = Vec::with_capacity(planned_inputs.len());
                for (o, p) in old_inputs.into_iter().zip(&planned_inputs) {
                    new_inputs.push(self.build(old_fragment, new_fragment, o, p)?);
                }
                node.input = new_inputs;
                Ok(node)
            }
            _ => Err(format!(
                "its plan on the new view has another shape ({} instead of {})",
                body_name(planned),
                body_name(old)
            )),
        }
    }
}

/// The node of a converted fragment for the actors that the install barrier creates: each state
/// table whose column types differ from the same table in `old` carries the old types, so that
/// its state table converts its rows at the first epoch.
pub fn conversion_install_node(new: &StreamNode, old: &StreamNode) -> StreamNode {
    let mut old_tables: HashMap<u32, PbTable> = HashMap::new();
    let mut o = old.clone();
    visit_stream_node_tables_inner(&mut o, false, true, |t, _| {
        old_tables.insert(t.id.as_raw_id(), t.clone());
    });
    let mut node = new.clone();
    visit_stream_node_tables_inner(&mut node, false, true, |t, _| {
        if let Some(old_t) = old_tables.get(&t.id.as_raw_id()) {
            let old_types = column_types(old_t);
            if old_types != column_types(t) {
                t.alter_in_place_conversion =
                    Some(risingwave_pb::catalog::PbAlterInPlaceTableConversion {
                        old_column_types: old_t
                            .columns
                            .iter()
                            .map(|c| {
                                c.column_desc
                                    .as_ref()
                                    .and_then(|d| d.column_type.clone())
                                    .unwrap_or_default()
                            })
                            .collect(),
                    });
            }
        }
    });
    node
}

/// The state tables of the converted fragments whose catalog changes (new column types), from
/// the new nodes: what the catalog transaction writes.
pub fn converted_table_catalogs<'a>(
    nodes: impl IntoIterator<Item = &'a StreamNode>,
    converted: &[u32],
) -> Vec<PbTable> {
    let converted: HashSet<u32> = converted.iter().copied().collect();
    let mut tables = vec![];
    for node in nodes {
        let mut n = node.clone();
        visit_stream_node_tables_inner(&mut n, false, true, |t, _| {
            if converted.contains(&t.id.as_raw_id()) {
                tables.push(t.clone());
            }
        });
    }
    tables
}

