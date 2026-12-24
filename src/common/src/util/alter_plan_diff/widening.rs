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
use crate::catalog::TableId;
use crate::types::DataType;
use crate::util::iter_util::ZipEqFast;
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
    // Disabled by a conversion that widens a prefix column (see `retype_table`).
    t.read_prefix_len_hint = 0;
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
    erased_node(node).encode_to_vec()
}

/// Which part of two nodes differs once erased, for the reason given to the user.
fn erased_difference(old: &StreamNode, new: &StreamNode) -> &'static str {
    let (o, n) = (erased_node(old), erased_node(new));
    if o.fields != n.fields {
        "output fields"
    } else if o.stream_key != n.stream_key {
        "stream key"
    } else if o.stream_kind != n.stream_kind {
        "stream kind"
    } else {
        "parameters"
    }
}

fn erased_node(node: &StreamNode) -> StreamNode {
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
        Some(NodeBody::Filter(f)) => {
            f.search_condition = f.search_condition.as_ref().map(erase_expr)
        }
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
        Some(NodeBody::Merge(m)) =>
        {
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
    n
}

/// What an operation on a widened value requires.
enum Need {
    NoEvalError(String),
}

/// The operation `t` in a sentence.
fn operation_name(t: ExprType) -> String {
    match t {
        ExprType::Add => "the addition".to_owned(),
        ExprType::Subtract => "the subtraction".to_owned(),
        ExprType::Multiply => "the multiplication".to_owned(),
        ExprType::Neg => "the negation".to_owned(),
        ExprType::Abs => "abs".to_owned(),
        ExprType::Divide => "the division".to_owned(),
        ExprType::Modulus => "the modulo".to_owned(),
        other => format!("{other:?}"),
    }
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
                    .zip_eq_fast(&n.children)
                    .any(|(a, b)| a.return_type != b.return_type);
            if changed {
                let decimal = n.children.iter().any(|c| {
                    matches!(
                        c.return_type.as_ref().map(|t| t.type_name()),
                        Some(TypeName::Decimal)
                    )
                });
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
                            "{} of a widened value",
                            operation_name(old.function_type())
                        )));
                    }
                    ExprType::Divide | ExprType::Modulus if !decimal => {
                        need.push(Need::NoEvalError(format!(
                            "{} of a widened value",
                            operation_name(old.function_type())
                        )));
                    }
                    ExprType::Divide | ExprType::Modulus => {
                        return Err(format!(
                            "it applies {} to a value that becomes NUMERIC, whose result \
                             differs from that of an integer type",
                            operation_name(old.function_type())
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
            for (a, b) in o.children.iter().zip_eq_fast(&n.children) {
                classify_expr(a, b, need)?;
            }
            Ok(())
        }
        (Some(RexNode::Udf(_)), _) if old.return_type != new.return_type => {
            Err(format!("it applies {} to a widened value", expr_name(old)))
        }
        _ => Ok(()),
    }
}

fn classify_agg(old: &PbAggCall, new: &PbAggCall, need: &mut Vec<Need>) -> Result<(), String> {
    let changed = old.return_type != new.return_type
        || old.args.len() != new.args.len()
        || old
            .args
            .iter()
            .zip_eq_fast(&new.args)
            .any(|(a, b)| a.r#type != b.r#type);
    if changed {
        match old.kind() {
            AggKind::Min
            | AggKind::Max
            | AggKind::Count
            | AggKind::FirstValue
            | AggKind::LastValue => {}
            AggKind::Sum | AggKind::Sum0 => {
                need.push(Need::NoEvalError("the sum of a widened value".to_owned()))
            }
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
            for (a, b) in o.select_list.iter().zip_eq_fast(&n.select_list) {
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
            for (a, b) in o.agg_calls.iter().zip_eq_fast(&n.agg_calls) {
                classify_agg(a, b, need)?;
            }
        }
        (Some(NodeBody::SimpleAgg(o)), Some(NodeBody::SimpleAgg(n))) => {
            for (a, b) in o.agg_calls.iter().zip_eq_fast(&n.agg_calls) {
                classify_agg(a, b, need)?;
            }
        }
        (Some(NodeBody::StatelessSimpleAgg(o)), Some(NodeBody::StatelessSimpleAgg(n))) => {
            for (a, b) in o.agg_calls.iter().zip_eq_fast(&n.agg_calls) {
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
    for ((old_role, old_t), (new_role, new_t)) in old_tables.iter().zip_eq_fast(&new_tables) {
        if old_role != new_role
            || old_t.id != new_t.id
            || old_t.columns.len() != new_t.columns.len()
        {
            return Err(format!(
                "its state table {} ({old_role}) has another shape in the new plan",
                old_t.id
            ));
        }
        let mut changed = false;
        for (column, (o, n)) in old_t.columns.iter().zip_eq_fast(
            column_types(old_t)
                .into_iter()
                .zip_eq_fast(column_types(new_t)),
        ) {
            if o == n {
                continue;
            }
            let (Some(o), Some(n)) = (o, n) else {
                return Err(format!(
                    "its state table {} has a column without type",
                    old_t.id
                ));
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
            "its operator {} differs in the new plan by more than the widened types ({})",
            body_name(old),
            erased_difference(old, new)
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
    for (o, n) in old.input.iter().zip_eq_fast(&new.input) {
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
    check.needs_no_eval_error = need
        .into_iter()
        .map(|Need::NoEvalError(reason)| reason)
        .next();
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
    planned_edges: &'a HashMap<
        (u32, u64),
        &'a risingwave_pb::stream_plan::stream_fragment_graph::StreamFragmentEdge,
    >,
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
    for (&o, &p) in old_cols.iter().zip_eq_fast(&planned_cols) {
        let planned_type = planned.columns[p]
            .column_desc
            .as_ref()
            .and_then(|d| d.column_type.clone());
        if let Some(desc) = t.columns[o].column_desc.as_mut() {
            desc.column_type = planned_type;
        }
    }
    // The bloom filters of the files written before the catalog changes hash the key prefix
    // encoded with the old types: a prefix column that changes type disables the prefix hint of
    // the table for good, reads then never consult bloom filters (correct with any file).
    let prefix_len = t.read_prefix_len_hint as usize;
    if t.pk.iter().take(prefix_len).any(|order| {
        let i = order.column_index as usize;
        column_types(old).get(i) != column_types(&t).get(i)
    }) {
        t.read_prefix_len_hint = 0;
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
                            return Err(
                                "an input of its plan is not one of its fragments".to_owned()
                            );
                        }
                        self.paired.insert(upstream, planned_upstream);
                        self.pending.push_back((upstream, planned_upstream));
                    }
                }
                let mut node = old.clone();
                node.fields = planned.fields.clone();
                if let Some(NodeBody::Merge(m)) = node.node_body.as_mut() {
                    // Deprecated: only retyped when the node in place fills it.
                    #[expect(deprecated)]
                    if m.fields.len() == planned.fields.len() {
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
                if node.input.len() != planned.input.len() {
                    return Err(format!(
                        "its operator {} has another number of inputs in the new plan",
                        body_name(old)
                    ));
                }
                for (child, p) in node.input.iter_mut().zip_eq_fast(&planned.input) {
                    if child.fields.len() != p.fields.len() {
                        return Err(format!(
                            "an input of its operator {} has another number of columns in the \
                             new plan",
                            body_name(old)
                        ));
                    }
                    child.fields = p.fields.clone();
                }
                Ok(node)
            }
            (Some(o), Some(p)) if std::mem::discriminant(o) == std::mem::discriminant(p) => {
                let mut node = planned.clone();
                node.operator_id = old.operator_id;
                node.identity = old.identity.clone();
                // The state tables in place, with the column types of the new plan.
                if let (Some(NodeBody::Materialize(m)), Some(NodeBody::Materialize(old_m))) =
                    (node.node_body.as_mut(), old.node_body.as_ref())
                {
                    let old_table = old_m.table.as_ref().ok_or("its table is not in its node")?;
                    m.table = Some(retype_table(old_table, self.new_job_table)?);
                    m.table_id = old_m.table_id;
                    // Bookkeeping of the meta service, kept as it is.
                    m.eval_error_record = old_m.eval_error_record;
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
                for ((old_role, old_t), (new_role, new_t)) in
                    old_tables.iter().zip_eq_fast(&planned_tables)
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
                for (o, p) in old_inputs.into_iter().zip_eq_fast(&planned_inputs) {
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
/// its state table converts its rows at the first epoch, and the version of the converted rows
/// (`row_format_versions`, by table id).
pub fn conversion_install_node(
    new: &StreamNode,
    old: &StreamNode,
    row_format_versions: &HashMap<TableId, u32>,
) -> Result<StreamNode, String> {
    let mut old_tables: HashMap<u32, PbTable> = HashMap::new();
    let mut o = old.clone();
    visit_stream_node_tables_inner(&mut o, false, true, |t, _| {
        old_tables.insert(t.id.as_raw_id(), t.clone());
    });
    let mut node = new.clone();
    let mut missing = None;
    visit_stream_node_tables_inner(&mut node, false, true, |t, _| {
        if let Some(old_t) = old_tables.get(&t.id.as_raw_id()) {
            let old_types = column_types(old_t);
            if old_types != column_types(t) {
                let row_format_version = row_format_versions.get(&t.id).copied();
                if row_format_version.is_none() {
                    missing = Some(t.id);
                }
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
                        row_format_version: row_format_version.unwrap_or_default(),
                    });
            }
        }
    });
    match missing {
        Some(id) => Err(format!(
            "its state table {id} is converted without a new row format version"
        )),
        None => Ok(node),
    }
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

#[cfg(test)]
mod tests {
    use risingwave_pb::expr::FunctionCall;
    use risingwave_pb::plan_common::{PbColumnCatalog, PbColumnDesc, PbField};
    use risingwave_pb::stream_plan::{
        PbHashAggNode, PbMaterializeNode, PbMergeNode, PbProjectNode, PbStreamNode,
    };

    use super::*;

    fn ty(type_name: TypeName) -> PbDataType {
        PbDataType {
            type_name: type_name as i32,
            is_nullable: true,
            ..Default::default()
        }
    }

    fn table(id: u32, types: &[TypeName]) -> PbTable {
        PbTable {
            id: id.into(),
            name: format!("t{id}"),
            columns: types
                .iter()
                .enumerate()
                .map(|(i, t)| PbColumnCatalog {
                    column_desc: Some(PbColumnDesc {
                        name: format!("c{i}"),
                        column_id: i as i32,
                        column_type: Some(ty(*t)),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    fn node(body: NodeBody, types: &[TypeName], input: Vec<PbStreamNode>) -> PbStreamNode {
        PbStreamNode {
            node_body: Some(body),
            fields: types
                .iter()
                .map(|t| PbField {
                    data_type: Some(ty(*t)),
                    ..Default::default()
                })
                .collect(),
            input,
            ..Default::default()
        }
    }

    fn merge(v: TypeName) -> PbStreamNode {
        node(
            NodeBody::Merge(Box::new(PbMergeNode {
                upstream_fragment_id: 7.into(),
                ..Default::default()
            })),
            &[TypeName::Int32, v],
            vec![],
        )
    }

    fn input_ref(i: u32, t: TypeName) -> ExprNode {
        ExprNode {
            function_type: ExprType::Unspecified as i32,
            return_type: Some(ty(t)),
            rex_node: Some(RexNode::InputRef(i)),
        }
    }

    fn constant(t: TypeName) -> ExprNode {
        ExprNode {
            function_type: ExprType::Unspecified as i32,
            return_type: Some(ty(t)),
            rex_node: Some(RexNode::Constant(risingwave_pb::data::PbDatum {
                body: serialize_datum(
                    widen_datum(
                        Some(crate::types::ScalarImpl::Int16(7)),
                        &DataType::from(&ty(t)),
                    )
                    .unwrap(),
                ),
            })),
        }
    }

    fn call(f: ExprType, t: TypeName, children: Vec<ExprNode>) -> ExprNode {
        ExprNode {
            function_type: f as i32,
            return_type: Some(ty(t)),
            rex_node: Some(RexNode::FuncCall(FunctionCall { children })),
        }
    }

    /// `SELECT v, count(*) FROM view GROUP BY v`, `v` of type `v`.
    fn group_by(v: TypeName) -> PbStreamNode {
        let agg = node(
            NodeBody::HashAgg(Box::new(PbHashAggNode {
                group_key: vec![1],
                agg_calls: vec![PbAggCall {
                    kind: AggKind::Count as i32,
                    return_type: Some(ty(TypeName::Int64)),
                    ..Default::default()
                }],
                agg_call_states: vec![risingwave_pb::stream_plan::PbAggCallState {
                    inner: Some(
                        risingwave_pb::stream_plan::agg_call_state::Inner::ValueState(
                            Default::default(),
                        ),
                    ),
                }],
                intermediate_state_table: Some(table(2, &[v, TypeName::Int64])),
                ..Default::default()
            })),
            &[v, TypeName::Int64],
            vec![merge(v)],
        );
        node(
            NodeBody::Materialize(Box::new(PbMaterializeNode {
                table: Some(table(3, &[v, TypeName::Int64])),
                ..Default::default()
            })),
            &[v, TypeName::Int64],
            vec![agg],
        )
    }

    /// `SELECT f(v, 7) FROM view`, `v` of type `v`, result of type `r`.
    fn project(f: ExprType, v: TypeName, r: TypeName) -> PbStreamNode {
        let project = node(
            NodeBody::Project(Box::new(PbProjectNode {
                select_list: vec![call(f, r, vec![input_ref(1, v), constant(v)])],
                ..Default::default()
            })),
            &[r],
            vec![merge(v)],
        );
        node(
            NodeBody::Materialize(Box::new(PbMaterializeNode {
                table: Some(table(3, &[r])),
                ..Default::default()
            })),
            &[r],
            vec![project],
        )
    }

    fn conv(old: PbStreamNode, new: PbStreamNode) -> Result<ConversionCheck, String> {
        check_conversion(&BTreeMap::from([(1, old)]), &BTreeMap::from([(1, new)]))
    }

    #[test]
    fn test_group_key_widening_is_proven_statically() {
        let check = conv(group_by(TypeName::Int32), group_by(TypeName::Int64)).unwrap();
        assert_eq!(check.needs_no_eval_error, None);
        assert!(check.output_changes);
        assert_eq!(check.converted_tables, vec![2, 3]);
        let check = check_conversion(
            &BTreeMap::from([(1, group_by(TypeName::Int64))]),
            &BTreeMap::from([(1, group_by(TypeName::Decimal))]),
        )
        .unwrap();
        assert_eq!(check.needs_no_eval_error, None);
    }

    #[test]
    fn test_arithmetic_needs_no_eval_error() {
        let check = conv(
            project(ExprType::Add, TypeName::Int32, TypeName::Int32),
            project(ExprType::Add, TypeName::Int64, TypeName::Int64),
        )
        .unwrap();
        assert_eq!(
            check.needs_no_eval_error.as_deref(),
            Some("the addition of a widened value")
        );
        // Comparisons are exact in both types.
        let check = conv(
            project(ExprType::LessThan, TypeName::Int32, TypeName::Boolean),
            project(ExprType::LessThan, TypeName::Int64, TypeName::Boolean),
        )
        .unwrap();
        assert_eq!(check.needs_no_eval_error, None);
        assert!(!check.output_changes);
        // Integer division in BIGINT, but not in NUMERIC.
        assert!(
            conv(
                project(ExprType::Divide, TypeName::Int32, TypeName::Int32),
                project(ExprType::Divide, TypeName::Int64, TypeName::Int64),
            )
            .unwrap()
            .needs_no_eval_error
            .is_some()
        );
        let reason = conv(
            project(ExprType::Divide, TypeName::Int64, TypeName::Int64),
            project(ExprType::Divide, TypeName::Decimal, TypeName::Decimal),
        )
        .unwrap_err();
        assert!(reason.contains("NUMERIC"), "{reason}");
        // Any other function on a widened value: rebuilt.
        assert!(
            conv(
                project(ExprType::BitwiseAnd, TypeName::Int32, TypeName::Int32),
                project(ExprType::BitwiseAnd, TypeName::Int64, TypeName::Int64),
            )
            .is_err()
        );
    }

    #[test]
    fn test_conversion_refusals() {
        // Floating-point and narrowing changes are not conversions.
        assert!(conv(group_by(TypeName::Float), group_by(TypeName::Double)).is_err());
        assert!(conv(group_by(TypeName::Int64), group_by(TypeName::Int32)).is_err());
        // Another operator.
        assert!(
            conv(
                group_by(TypeName::Int32),
                project(ExprType::Add, TypeName::Int64, TypeName::Int64)
            )
            .is_err()
        );
        // Another fragment set.
        assert!(
            check_conversion(
                &BTreeMap::from([(1, group_by(TypeName::Int32))]),
                &BTreeMap::from([(2, group_by(TypeName::Int64))]),
            )
            .is_err()
        );
        assert!(
            read_column_refusal("x", &ty(TypeName::Float), &ty(TypeName::Double))
                .unwrap()
                .contains("floating-point")
        );
        assert_eq!(
            read_column_refusal("x", &ty(TypeName::Int16), &ty(TypeName::Decimal)),
            None
        );
    }

    #[test]
    fn test_conversion_install_node_carries_old_types() {
        let (old, new) = (group_by(TypeName::Int32), group_by(TypeName::Int64));
        let install =
            conversion_install_node(&new, &old, &HashMap::from([(2.into(), 1), (3.into(), 4)]))
                .unwrap();
        let mut marked = vec![];
        let mut n = install;
        visit_stream_node_tables_inner(&mut n, false, true, |t, _| {
            if let Some(c) = &t.alter_in_place_conversion {
                marked.push((
                    t.id.as_raw_id(),
                    c.old_column_types[0].type_name(),
                    c.row_format_version,
                ));
            }
        });
        marked.sort();
        assert_eq!(
            marked,
            vec![(2, TypeName::Int32, 1), (3, TypeName::Int32, 4)]
        );
        // A converted table without a version would leave the reads unchecked.
        assert!(conversion_install_node(&new, &old, &HashMap::from([(2.into(), 1)])).is_err());
        let tables = converted_table_catalogs([&new], &[2]);
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].id.as_raw_id(), 2);
    }
}
