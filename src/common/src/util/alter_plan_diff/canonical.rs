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

//! Canonical encoding of operators and state tables.
//!
//! The same operator looks different in the graph planned by the frontend and in the fragments
//! stored by the meta service: ids are local or global, names and epochs are filled by the meta
//! service, logical `Exchange` leaves become `Merge` nodes... The canonical encoding clears all
//! of these, so that two operators with the same encoding compute the same thing from the same
//! inputs. Everything that is not known to be volatile is kept: an unknown difference makes the
//! operator recomputed, which is always safe.

use prost::Message;
use risingwave_pb::catalog::PbTable;
use risingwave_pb::stream_plan::stream_node::NodeBody;
use risingwave_pb::stream_plan::{StreamNode, agg_call_state};

use crate::util::stream_graph_visitor::visit_stream_node_tables_inner;

/// Role of the table of a `Materialize` node, as named by the table visitor.
pub(super) const MATERIALIZE_ROLE: &str = "Materialize";

/// A state table of an operator.
#[derive(Clone, Debug)]
pub(super) struct StateTable {
    /// Role of the table in the operator, e.g. `HashJoinLeft`.
    pub role: String,
    pub id: u32,
    /// Canonical encoding of the table format.
    pub format: Vec<u8>,
    /// The table forgets rows by watermark or TTL: it is not a complete copy of its stream.
    pub cleaned: bool,
    /// The original table, as found in the graph.
    pub table: PbTable,
}

/// Canonical form of one operator, without its inputs.
pub(super) struct CanonicalOp {
    /// Canonical encoding of the node (inputs excluded unless embedded) and of the formats of
    /// its state tables.
    pub local: Vec<u8>,
    pub tables: Vec<StateTable>,
}

/// Returns the canonical form of `node`. With `embed_inputs`, the inputs are part of the
/// encoding (used for scans, whose inputs are placeholders filled by the meta service).
pub(super) fn canonicalize(node: &StreamNode, embed_inputs: bool) -> CanonicalOp {
    let mut node = node.clone();
    if embed_inputs {
        node.input = node.input.iter().map(normalize_embedded).collect();
    } else {
        node.input.clear();
    }
    normalize_header(&mut node);

    // Collect and clear the tables. The table of a `Materialize` node is only filled in the
    // fragments in place and in the new graph after the job table is injected.
    let mut tables = Vec::new();
    if let Some(NodeBody::Sink(sink)) = node.node_body.as_mut() {
        // The log store holds what is still to deliver, not a copy of the stream, and whether
        // there is one is a setting of the sink in place, which an alteration keeps.
        sink.table = None;
    }
    // A temporal filter forgets the left rows below the watermark of its bound: its left table
    // is not a complete copy of its left input, although its catalog has no cleaning column.
    let temporal_filter = is_temporal_filter(&node);
    let has_mv_table = matches!(
        node.node_body.as_ref(),
        Some(NodeBody::Materialize(m)) if m.table.is_some()
    );
    visit_stream_node_tables_inner(&mut node, !has_mv_table, false, |table, role| {
        tables.push(StateTable {
            role: role.to_owned(),
            id: table.id.as_raw_id(),
            format: canonical_table(table, role == MATERIALIZE_ROLE).encode_to_vec(),
            cleaned: is_cleaned(table) || (temporal_filter && role == TEMPORAL_FILTER_LEFT_ROLE),
            table: table.clone(),
        });
        *table = PbTable::default();
    });

    normalize_body(&mut node);

    let mut local = node.encode_to_vec();
    for table in &tables {
        // Length-prefix the parts to keep the encoding unambiguous.
        local.extend_from_slice(&(table.role.len() as u32).to_le_bytes());
        local.extend_from_slice(table.role.as_bytes());
        local.extend_from_slice(&(table.format.len() as u32).to_le_bytes());
        local.extend_from_slice(&table.format);
    }

    CanonicalOp { local, tables }
}

/// Clears the fields of a node header that do not change what the operator computes.
fn normalize_header(node: &mut StreamNode) {
    node.operator_id = Default::default();
    node.identity.clear();
    // Operators refer to columns by position: names are not part of the computation.
    for field in &mut node.fields {
        field.name.clear();
    }
    clear_row_format_version(node);
}

/// Clears the version of the row format of the tables that the node reads: it follows from the
/// conversions of the table and not from the plan (absent from the plans of older releases).
fn clear_row_format_version(node: &mut StreamNode) {
    let desc = match node.node_body.as_mut() {
        Some(NodeBody::StreamScan(s)) => s.table_desc.as_mut(),
        Some(NodeBody::BatchPlan(b)) => b.table_desc.as_mut(),
        Some(NodeBody::TemporalJoin(j)) => j.table_desc.as_mut(),
        Some(NodeBody::Lookup(l)) => l
            .arrangement_table_info
            .as_mut()
            .and_then(|info| info.table_desc.as_mut()),
        Some(NodeBody::DeltaIndexJoin(j)) => {
            for info in [&mut j.left_info, &mut j.right_info].into_iter().flatten() {
                if let Some(desc) = info.table_desc.as_mut() {
                    desc.row_format_version = None;
                }
            }
            None
        }
        _ => None,
    };
    if let Some(desc) = desc {
        desc.row_format_version = None;
    }
}

/// Normalizes an input embedded in the encoding of its parent.
fn normalize_embedded(node: &StreamNode) -> StreamNode {
    let mut node = node.clone();
    normalize_header(&mut node);
    if let Some(NodeBody::Merge(merge)) = node.node_body.as_mut() {
        // Filled by the meta service with the upstream fragment of another job.
        merge.upstream_fragment_id = Default::default();
        merge.upstream_dispatcher_type = Default::default();
        #[expect(deprecated)]
        merge.upstream_actor_id.clear();
        #[expect(deprecated)]
        merge.fields.clear();
    }
    node.input = node.input.iter().map(normalize_embedded).collect();
    node
}

/// Clears the fields of a node body that are filled by the meta service or changed at runtime
/// without changing what the operator computes.
fn normalize_body(node: &mut StreamNode) {
    match node.node_body.as_mut() {
        Some(NodeBody::Materialize(m)) => {
            m.table_id = Default::default();
            // Catalog-only state of a switch-over in progress.
            m.alter_in_place_switch_intent = None;
            m.alter_in_place_replacement_intent = None;
            // Bookkeeping of the meta service.
            m.eval_error_record = None;
        }
        Some(NodeBody::StreamScan(s)) => {
            s.snapshot_backfill_epoch = None;
            s.rate_limit = None;
            if let Some(t) = s.arrangement_table.as_mut() {
                // Upstream table catalog captured at planning time.
                *t = canonical_table(t, true);
            }
        }
        Some(NodeBody::Now(n)) => {
            // Filled by the meta service for a job created with snapshot backfill: it only
            // replaces the fake epochs of the snapshot phase.
            n.snapshot_backfill_epoch = None;
        }
        Some(NodeBody::HashAgg(a)) => {
            // Tables already collected in key order; the map has no stable encoding order.
            a.distinct_dedup_tables.clear();
        }
        Some(NodeBody::SimpleAgg(a)) => {
            a.distinct_dedup_tables.clear();
        }
        Some(NodeBody::Source(s)) => {
            if let Some(inner) = s.source_inner.as_mut() {
                inner.rate_limit = None;
            }
        }
        Some(NodeBody::SourceBackfill(s)) => {
            s.rate_limit = None;
        }
        Some(NodeBody::Sink(s)) => {
            // Altering a view that a sink reads never changes the sink: its node in place is kept.
            // Only what is derived from its input decides whether it can stay on the new plan
            // (columns, keys, kind of changes). The settings may differ from what the definition
            // gives today (session variables at its creation, `ALTER SINK`).
            s.rate_limit = None;
            s.log_store_type = Default::default();
            if let Some(desc) = s.sink_desc.as_mut() {
                desc.id = Default::default();
                desc.name.clear();
                desc.definition.clear();
                desc.db_name.clear();
                desc.sink_from_name.clear();
                desc.properties.clear();
                desc.secret_refs.clear();
                desc.format_desc = None;
            }
        }
        _ => {}
    }
}

/// Returns the format of a table: the fields that decide its physical layout and content.
/// With `keep_column_names`, column names are kept (the table of a materialized view, whose
/// columns are visible); otherwise they are cleared (internal tables).
pub(super) fn canonical_table(table: &PbTable, keep_column_names: bool) -> PbTable {
    let mut t = table.clone();
    t.id = Default::default();
    t.schema_id = Default::default();
    t.database_id = Default::default();
    t.name.clear();
    t.owner = Default::default();
    t.fragment_id = Default::default();
    t.dml_fragment_id = None;
    t.definition.clear();
    t.initialized_at_epoch = None;
    t.created_at_epoch = None;
    t.initialized_at_cluster_version = None;
    t.created_at_cluster_version = None;
    t.stream_job_status = Default::default();
    t.create_type = Default::default();
    t.description = None;
    #[expect(deprecated)]
    t.incoming_sinks.clear();
    t.maybe_vnode_count = None;
    t.row_format_version = None;
    t.job_id = None;
    // `ALTER MATERIALIZED VIEW` may change the conflict handling of a view without changing
    // its content.
    t.handle_pk_conflict_behavior = Default::default();
    for column in &mut t.columns {
        if let Some(desc) = column.column_desc.as_mut() {
            desc.description = None;
            if !keep_column_names {
                desc.name.clear();
            }
        }
    }
    t
}

/// Whether the table forgets rows by watermark or TTL.
pub(super) fn is_cleaned(table: &PbTable) -> bool {
    #[expect(deprecated)]
    let deprecated = table.cleaned_by_watermark || table.clean_watermark_index_in_pk.is_some();
    deprecated || !table.clean_watermark_indices.is_empty() || table.retention_seconds.is_some()
}

/// Role of the left table of a dynamic filter, as named by the table visitor.
pub(super) const TEMPORAL_FILTER_LEFT_ROLE: &str = "DynamicFilterLeft";

/// Whether the operator is a temporal filter candidate: a dynamic filter whose bound carries a
/// watermark, so that it forgets its left rows below that watermark (`ts > now() - X`, rows
/// leave the window) or passes them through without storing them (`ts < now()`, rows enter the
/// window later). Whether the bound comes from `now()` is checked on the graph.
pub(super) fn is_temporal_filter(node: &StreamNode) -> bool {
    matches!(node.node_body.as_ref(), Some(NodeBody::DynamicFilter(f)) if f.cleaned_by_watermark)
}

/// Whether the operator is a `Now` that emits the barrier time (`now()`), as opposed to one that
/// generates a series of timestamps (`generate_series(start, now(), step)`).
pub(super) fn is_now_of_barrier_time(node: &StreamNode) -> bool {
    matches!(
        node.node_body.as_ref(),
        Some(NodeBody::Now(now))
            if !matches!(now.mode, Some(risingwave_pb::stream_plan::now_node::Mode::GenerateSeries(_)))
    )
}

/// Whether the operator emits on window close, cleans its state by watermark or depends on the
/// processing time, so that a recomputation would not see the same history. In the recomputed
/// zone, a temporal filter and the `Now` that drives it are accepted anyway (see
/// `propagate::zone_refusal`).
pub(super) fn is_time_dependent(node: &StreamNode) -> bool {
    match node.node_body.as_ref() {
        Some(
            NodeBody::Now(_)
            | NodeBody::WatermarkFilter(_)
            | NodeBody::EowcOverWindow(_)
            | NodeBody::EowcGapFill(_)
            | NodeBody::Sort(_),
        ) => true,
        Some(NodeBody::HashAgg(a)) => a.emit_on_window_close,
        Some(NodeBody::DynamicFilter(f)) => f.cleaned_by_watermark,
        _ => false,
    }
}

/// Role of the state table where `op_name` stores its input `input` in full, if any.
pub(super) fn stored_input_role(op_name: &str, input: usize) -> Option<&'static str> {
    match (op_name, input) {
        ("HashJoin", 0) => Some("HashJoinLeft"),
        ("HashJoin", 1) => Some("HashJoinRight"),
        ("DynamicFilter", 0) => Some("DynamicFilterLeft"),
        ("DynamicFilter", 1) => Some("DynamicFilterRight"),
        ("OverWindow", 0) => Some("OverWindow"),
        ("Materialize", 0) => Some(MATERIALIZE_ROLE),
        _ => None,
    }
}

/// Role of the state table that stores the whole output of the operator, if any: the result
/// table of an aggregation whose calls all keep value states.
pub(super) fn stored_output_role(node: &StreamNode) -> Option<&'static str> {
    let value_states_only = |states: &[risingwave_pb::stream_plan::AggCallState]| {
        states
            .iter()
            .all(|s| matches!(s.inner, Some(agg_call_state::Inner::ValueState(_))))
    };
    match node.node_body.as_ref() {
        Some(NodeBody::HashAgg(a))
            if !a.emit_on_window_close && value_states_only(&a.agg_call_states) =>
        {
            Some("HashAggState")
        }
        Some(NodeBody::SimpleAgg(a)) if value_states_only(&a.agg_call_states) => {
            Some("SimpleAggState")
        }
        _ => None,
    }
}

/// Names of the expression functions whose result changes from one evaluation to another.
const NON_DETERMINISTIC_FUNCTIONS: &[&str] = &[
    "function_type: Proctime",
    "function_type: Random",
    "function_type: GenRandomUuid",
    "function_type: PgSleep",
];

/// Whether the node evaluates a non-deterministic function. Uses the debug representation of
/// the node, which names expression function types.
pub(super) fn has_non_deterministic_function(node: &StreamNode) -> bool {
    let mut node = node.clone();
    node.input.clear();
    let repr = format!("{:?}", node);
    NON_DETERMINISTIC_FUNCTIONS.iter().any(|f| repr.contains(f))
}
