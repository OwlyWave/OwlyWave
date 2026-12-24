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

//! Rewiring of a consumer of a materialized view replaced by a new one whose output signature
//! changed (sections 7.2 and 8 of `docs/fork/alter-view-in-place.md`).
//!
//! A materialized view downstream of the replaced view keeps its identifier, its actors and its
//! state when every column it reads keeps its identifier and type in the new view (the new view
//! gives the same identifier to a column that keeps its name and type), and when both views have
//! the same primary key and distribution. Its scan of the old view is rewritten to read the new
//! one ([`plan_rewire`]), and it receives the diff between the two views projected on the columns
//! it reads: a reconcile fragment on the new edge merges the old table and the new one on these
//! columns, vnode by vnode, at the snapshot of the epoch before the switch barrier, then passes
//! the live stream of the new view through.
//!
//! Only scans with a shuffled backfill (arrangement or snapshot backfill), whose edge from the
//! view is a hash or simple exchange, are rewired: the consumer then merges any number of
//! upstream actors, and the new view and the reconcile fragment need not be placed like the old
//! view. Other consumers are rebuilt by the caller.

use risingwave_pb::catalog::PbTable;
use risingwave_pb::stream_plan::stream_node::NodeBody;
use risingwave_pb::stream_plan::{
    DispatchOutputMapping, DispatchStrategy, DispatcherType, MergeNode, ReconcileNode,
    ReconcileSide, StreamNode, StreamScanNode, StreamScanType,
};

use crate::catalog::TableDesc;
use crate::util::stream_graph_visitor::{visit_stream_node, visit_stream_node_mut};

/// The rewiring of one fragment of a consumer, with the global ids of the meta service.
#[derive(Debug, Clone, PartialEq)]
pub struct RewireCut {
    /// The new root node of the consumer fragment: its scan reads the table of the new view, its
    /// `Merge` the table fragment of the new view.
    pub consumer_node: StreamNode,
    /// Root node of the reconcile fragment, never persisted: a `Reconcile` of the old and the
    /// new table on the columns read by the scan, over a `Merge` from the new table fragment.
    pub reconcile_node: StreamNode,
    /// Edge from the new table fragment to the reconcile fragment, aligned with it.
    pub reconcile_input_strategy: DispatchStrategy,
    /// Edge from the reconcile fragment to the consumer fragment.
    pub reconcile_output_strategy: DispatchStrategy,
    /// Edge from the new table fragment to the consumer fragment, once rewired.
    pub strategy: DispatchStrategy,
}

/// Column id of each column of `table`, in order.
fn column_ids(table: &PbTable) -> Vec<i32> {
    table
        .columns
        .iter()
        .map(|c| c.column_desc.as_ref().map_or(i32::MIN, |d| d.column_id))
        .collect()
}

/// Data type of the column `column_id` of `table`, without nullability.
fn column_type(table: &PbTable, column_id: i32) -> Option<risingwave_pb::data::PbDataType> {
    table
        .columns
        .iter()
        .filter_map(|c| c.column_desc.as_ref())
        .find(|d| d.column_id == column_id)
        .and_then(|d| d.column_type.clone())
        .map(|mut t| {
            t.is_nullable = true;
            t
        })
}

/// The primary key of `table` as (column id, order type) pairs.
fn pk_ids(table: &PbTable) -> Vec<(i32, Option<risingwave_pb::common::PbOrderType>)> {
    let ids = column_ids(table);
    table
        .pk
        .iter()
        .map(|o| {
            (
                ids.get(o.column_index as usize)
                    .copied()
                    .unwrap_or(i32::MIN),
                o.order_type,
            )
        })
        .collect()
}

/// The distribution key of `table` as column ids.
fn dist_key_ids(table: &PbTable) -> Vec<i32> {
    let ids = column_ids(table);
    table
        .distribution_key
        .iter()
        .map(|&i| ids.get(i as usize).copied().unwrap_or(i32::MIN))
        .collect()
}

/// The scans of the table `table_id` in `node`.
fn scans_of(node: &StreamNode, table_id: u32) -> Vec<StreamScanNode> {
    let mut scans = vec![];
    visit_stream_node(node, |n| {
        if let Some(NodeBody::StreamScan(scan)) = n.node_body.as_ref()
            && scan.table_id.as_raw_id() == table_id
        {
            scans.push((**scan).clone());
        }
    });
    scans
}

/// Why the two views cannot be merged for a rewiring, whatever the consumer, if they cannot.
fn views_refusal(old_view: &PbTable, new_view: &PbTable) -> Option<String> {
    if old_view.append_only {
        return Some(format!(
            "\"{}\" is append-only: its consumers may rely on it and cannot receive deletions",
            old_view.name
        ));
    }
    if !old_view.watermark_indices.is_empty() || !new_view.watermark_indices.is_empty() {
        return Some("the views have watermark columns".to_owned());
    }
    if pk_ids(old_view) != pk_ids(new_view) {
        return Some("the primary key of the view changes".to_owned());
    }
    // A column widened losslessly keeps its identifier: a key column must also keep its type,
    // as both copies are merged by key and partitioned the same way.
    for (id, _) in pk_ids(old_view) {
        if column_type(old_view, id) != column_type(new_view, id) {
            return Some("a primary key column of the view changes type".to_owned());
        }
    }
    for id in dist_key_ids(old_view) {
        if column_type(old_view, id) != column_type(new_view, id) {
            return Some("a distribution key column of the view changes type".to_owned());
        }
    }
    if dist_key_ids(old_view) != dist_key_ids(new_view)
        || old_view.vnode_col_index.is_some()
        || new_view.vnode_col_index.is_some()
    {
        return Some("the distribution of the view changes".to_owned());
    }
    use crate::hash::VnodeCountCompat;
    if let (Some(old), Some(new)) = (
        old_view.vnode_count_inner().value_opt(),
        new_view.vnode_count_inner().value_opt(),
    ) && old != new
    {
        return Some(format!(
            "the new view has {new} vnodes, the view in place {old}"
        ));
    }
    None
}

/// Why the scan `scan` of the old view cannot be rewired to the new view, if it cannot. With
/// `allow_widening`, a read column whose type widens losslessly is accepted (its consumer is
/// converted in place) and returned in the list of widened columns.
fn scan_refusal(
    scan: &StreamScanNode,
    old_view: &PbTable,
    new_view: &PbTable,
    allow_widening: bool,
    widened: &mut Vec<String>,
) -> Option<String> {
    let scan_type = scan.stream_scan_type();
    if !matches!(
        scan_type,
        StreamScanType::ArrangementBackfill | StreamScanType::SnapshotBackfill
    ) {
        return Some(format!(
            "its scan of \"{}\" is a {} scan, without shuffled backfill",
            old_view.name,
            scan_type.as_str_name()
        ));
    }
    if scan
        .pk_scan_range
        .as_ref()
        .is_some_and(|range| *range != Default::default())
    {
        return Some(format!(
            "its scan of \"{}\" has a primary key range",
            old_view.name
        ));
    }
    for (id, _) in pk_ids(old_view) {
        if !scan.upstream_column_ids.contains(&id) {
            return Some(format!(
                "its scan of \"{}\" does not read the primary key",
                old_view.name
            ));
        }
    }
    for &id in &scan.upstream_column_ids {
        let old_type = column_type(old_view, id);
        if old_type.is_none() {
            return Some(format!(
                "its scan reads a column {id} that \"{}\" does not have",
                old_view.name
            ));
        }
        let new_type = column_type(new_view, id);
        if new_type != old_type {
            let name = old_view
                .columns
                .iter()
                .filter_map(|c| c.column_desc.as_ref())
                .find(|d| d.column_id == id)
                .map(|d| d.name.clone())
                .unwrap_or_default();
            if allow_widening && let (Some(o), Some(n)) = (&old_type, &new_type) {
                if let Some(reason) = super::widening::read_column_refusal(&name, o, n) {
                    return Some(reason);
                }
                widened.push(format!(
                    "\"{name}\" {} to {}",
                    crate::types::DataType::from(o),
                    crate::types::DataType::from(n)
                ));
                continue;
            }
            return Some(format!(
                "it reads the column \"{name}\", dropped or with another type in the new \
                 definition"
            ));
        }
    }
    None
}

/// Why the fragment `node` of a consumer of `old_view` cannot be rewired to `new_view`, if it
/// cannot. A fragment without scan of the old view is not concerned (`None`). The vnode counts
/// are compared only when both are known (the frontend checks before the new view exists).
pub fn rewire_refusal(old_view: &PbTable, new_view: &PbTable, node: &StreamNode) -> Option<String> {
    let scans = scans_of(node, old_view.id.as_raw_id());
    if scans.is_empty() {
        return None;
    }
    if let Some(reason) = views_refusal(old_view, new_view) {
        return Some(reason);
    }
    if scans.len() > 1 {
        return Some(format!(
            "one of its fragments scans \"{}\" several times",
            old_view.name
        ));
    }
    scan_refusal(&scans[0], old_view, new_view, false, &mut vec![])
}

/// Like [`rewire_refusal`], but a read column whose type widens losslessly is accepted: returns
/// the widened columns read by the fragment (`"x" integer to bigint`), whose consumer must then
/// be converted in place (see `widening.rs`), or the reason why the fragment cannot be rewired
/// even so.
pub fn rewire_widening(
    old_view: &PbTable,
    new_view: &PbTable,
    node: &StreamNode,
) -> Result<Vec<String>, String> {
    let scans = scans_of(node, old_view.id.as_raw_id());
    if scans.is_empty() {
        return Ok(vec![]);
    }
    if let Some(reason) = views_refusal(old_view, new_view) {
        return Err(reason);
    }
    if scans.len() > 1 {
        return Err(format!(
            "one of its fragments scans \"{}\" several times",
            old_view.name
        ));
    }
    let mut widened = vec![];
    match scan_refusal(&scans[0], old_view, new_view, true, &mut widened) {
        Some(reason) => Err(reason),
        None => Ok(widened),
    }
}

/// Positions of the columns `ids` among the columns `in_ids`.
fn positions(ids: &[i32], in_ids: &[i32]) -> Result<Vec<u32>, String> {
    ids.iter()
        .map(|id| {
            in_ids
                .iter()
                .position(|c| c == id)
                .map(|p| p as u32)
                .ok_or_else(|| format!("column {id} not found"))
        })
        .collect()
}

/// One side of the reconcile node: the columns `read_ids` of `table`, the first `output_len`
/// emitted.
fn reconcile_side(
    table: &PbTable,
    read_ids: &[i32],
    output_len: usize,
) -> Result<ReconcileSide, String> {
    let table_desc = TableDesc::from_pb_table(table)
        .try_to_protobuf()
        .map_err(|e| format!("table {}: {e}", table.id))?;
    Ok(ReconcileSide {
        table_desc: Some(table_desc),
        column_ids: read_ids.to_vec(),
        output_indices: (0..output_len as u32).collect(),
    })
}

/// Plans the rewiring of the fragment `node` of a consumer of `old_view` (fed by the table
/// fragment `old_upstream_fragment` through `old_strategy`) to `new_view`, whose table fragment
/// is `new_upstream_fragment`. Refused with the reason when the fragment cannot be rewired.
/// With `allow_widening`, read columns may widen losslessly (the consumer is converted in
/// place): the reconcile fragment then converts the rows of the old view to the new types.
pub fn plan_rewire(
    old_view: &PbTable,
    new_view: &PbTable,
    node: &StreamNode,
    old_upstream_fragment: u32,
    new_upstream_fragment: u32,
    old_strategy: &DispatchStrategy,
    allow_widening: bool,
) -> Result<RewireCut, String> {
    let scans = scans_of(node, old_view.id.as_raw_id());
    let [scan] = scans.as_slice() else {
        return Err(format!(
            "the fragment scans \"{}\" {} times, expected once",
            old_view.name,
            scans.len()
        ));
    };
    let widened = if allow_widening {
        rewire_widening(old_view, new_view, node)?
    } else {
        if let Some(reason) = rewire_refusal(old_view, new_view, node) {
            return Err(reason);
        }
        vec![]
    };
    let upstream_ids = scan.upstream_column_ids.clone();
    let new_ids = column_ids(new_view);
    let mapping = DispatchOutputMapping::simple(positions(&upstream_ids, &new_ids)?);
    let new_dist_positions = positions(&dist_key_ids(new_view), &upstream_ids)
        .map_err(|_| "the scan does not read the distribution key".to_owned())?;
    let (strategy, reconcile_output_strategy) = match old_strategy.r#type() {
        DispatcherType::Hash if !new_view.distribution_key.is_empty() => (
            DispatchStrategy {
                r#type: DispatcherType::Hash as i32,
                dist_key_indices: new_view
                    .distribution_key
                    .iter()
                    .map(|&i| i as u32)
                    .collect(),
                output_mapping: Some(mapping.clone()),
            },
            DispatchStrategy {
                r#type: DispatcherType::Hash as i32,
                dist_key_indices: new_dist_positions,
                output_mapping: Some(DispatchOutputMapping::identical(upstream_ids.len())),
            },
        ),
        DispatcherType::Simple => (
            DispatchStrategy {
                r#type: DispatcherType::Simple as i32,
                dist_key_indices: vec![],
                output_mapping: Some(mapping.clone()),
            },
            DispatchStrategy {
                r#type: DispatcherType::Simple as i32,
                dist_key_indices: vec![],
                output_mapping: Some(DispatchOutputMapping::identical(upstream_ids.len())),
            },
        ),
        other => {
            return Err(format!(
                "the edge from \"{}\" is a {} exchange",
                old_view.name,
                other.as_str_name()
            ));
        }
    };

    // The consumer node, rewritten: the scan and its snapshot read name the new table, the
    // merge reads the new table fragment.
    let mut consumer_node = node.clone();
    let new_desc = TableDesc::from_pb_table(new_view)
        .try_to_protobuf()
        .map_err(|e| format!("table {}: {e}", new_view.id))?;
    let mut merge: Option<StreamNode> = None;
    let mut merges = 0;
    let old_table_id = old_view.id.as_raw_id();
    visit_stream_node_mut(&mut consumer_node, |body| match body {
        NodeBody::StreamScan(scan) if scan.table_id.as_raw_id() == old_table_id => {
            scan.table_id = new_view.id;
            scan.table_desc = Some(new_desc.clone());
            if scan.arrangement_table.is_some() {
                scan.arrangement_table = Some(new_view.clone());
            }
        }
        NodeBody::BatchPlan(batch)
            if batch
                .table_desc
                .as_ref()
                .is_some_and(|d| d.table_id.as_raw_id() == old_table_id) =>
        {
            batch.table_desc = Some(new_desc.clone());
        }
        NodeBody::Merge(m) if m.upstream_fragment_id.as_raw_id() == old_upstream_fragment => {
            m.upstream_fragment_id = new_upstream_fragment.into();
            merges += 1;
        }
        _ => {}
    });
    // The merge node itself, for the reconcile fragment.
    visit_stream_node(&consumer_node, |n| {
        if let Some(NodeBody::Merge(m)) = n.node_body.as_ref()
            && m.upstream_fragment_id.as_raw_id() == new_upstream_fragment
        {
            merge = Some(n.clone());
        }
    });
    let (1, Some(mut merge)) = (merges, merge) else {
        return Err(format!(
            "the fragment has {merges} inputs from the table fragment {old_upstream_fragment}, \
             expected 1"
        ));
    };
    if let Some(NodeBody::Merge(m)) = merge.node_body.as_mut() {
        **m = MergeNode {
            upstream_fragment_id: new_upstream_fragment.into(),
            upstream_dispatcher_type: DispatcherType::NoShuffle as i32,
            ..(**m).clone()
        };
    }

    // The reconcile node: both tables on the columns read by the scan (its primary key
    // included, as the scan reads it), emitted in the order of the scan.
    let reconcile_node = StreamNode {
        operator_id: merge.operator_id,
        identity: "StreamReconcile".to_owned(),
        fields: merge.fields.clone(),
        stream_key: positions(
            &pk_ids(old_view)
                .into_iter()
                .map(|(id, _)| id)
                .collect::<Vec<_>>(),
            &upstream_ids,
        )?,
        stream_kind: merge.stream_kind,
        node_body: Some(NodeBody::Reconcile(Box::new(ReconcileNode {
            old_copy: Some(reconcile_side(old_view, &upstream_ids, upstream_ids.len())?),
            new_copy: Some(reconcile_side(new_view, &upstream_ids, upstream_ids.len())?),
            merge_at_first_barrier: true,
            widen_old_copy: !widened.is_empty(),
            recompute: None,
        }))),
        input: vec![merge],
    };
    Ok(RewireCut {
        consumer_node,
        reconcile_node,
        reconcile_input_strategy: DispatchStrategy {
            r#type: DispatcherType::NoShuffle as i32,
            dist_key_indices: vec![],
            output_mapping: Some(mapping),
        },
        reconcile_output_strategy,
        strategy,
    })
}

#[cfg(test)]
mod tests {
    use risingwave_pb::common::{PbColumnOrder, PbDirection, PbNullsAre, PbOrderType};
    use risingwave_pb::data::PbDataType;
    use risingwave_pb::data::data_type::TypeName;
    use risingwave_pb::plan_common::{PbColumnCatalog, PbColumnDesc, StorageTableDesc};
    use risingwave_pb::stream_plan::BatchPlanNode;

    use super::*;

    fn column(name: &str, id: i32, type_name: TypeName) -> PbColumnCatalog {
        PbColumnCatalog {
            column_desc: Some(PbColumnDesc {
                name: name.to_owned(),
                column_id: id,
                column_type: Some(PbDataType {
                    type_name: type_name as i32,
                    is_nullable: true,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// A view keyed and distributed by its first column.
    fn view(id: u32, columns: Vec<PbColumnCatalog>) -> PbTable {
        PbTable {
            id: id.into(),
            name: format!("v{id}"),
            columns,
            pk: vec![PbColumnOrder {
                column_index: 0,
                order_type: Some(PbOrderType {
                    direction: PbDirection::Ascending as i32,
                    nulls_are: PbNullsAre::Largest as i32,
                }),
            }],
            distribution_key: vec![0],
            maybe_vnode_count: Some(256),
            ..Default::default()
        }
    }

    /// The scan fragment of a consumer: a `StreamScan` of `table_id` reading `upstream_ids`,
    /// fed by the table fragment `upstream_fragment`.
    fn consumer(table_id: u32, upstream_ids: Vec<i32>, upstream_fragment: u32) -> StreamNode {
        let merge = StreamNode {
            identity: "Upstream".to_owned(),
            node_body: Some(NodeBody::Merge(Box::new(MergeNode {
                upstream_fragment_id: upstream_fragment.into(),
                upstream_dispatcher_type: DispatcherType::Hash as i32,
                ..Default::default()
            }))),
            ..Default::default()
        };
        let batch = StreamNode {
            node_body: Some(NodeBody::BatchPlan(Box::new(BatchPlanNode {
                table_desc: Some(StorageTableDesc {
                    table_id: table_id.into(),
                    ..Default::default()
                }),
                column_ids: upstream_ids.clone(),
            }))),
            ..Default::default()
        };
        StreamNode {
            node_body: Some(NodeBody::StreamScan(Box::new(StreamScanNode {
                table_id: table_id.into(),
                upstream_column_ids: upstream_ids,
                stream_scan_type: StreamScanType::SnapshotBackfill as i32,
                table_desc: Some(StorageTableDesc {
                    table_id: table_id.into(),
                    ..Default::default()
                }),
                ..Default::default()
            }))),
            input: vec![merge, batch],
            ..Default::default()
        }
    }

    fn hash_edge() -> DispatchStrategy {
        DispatchStrategy {
            r#type: DispatcherType::Hash as i32,
            dist_key_indices: vec![0],
            output_mapping: Some(DispatchOutputMapping::simple(vec![0, 1])),
        }
    }

    fn old_view() -> PbTable {
        view(
            10,
            vec![
                column("k", 1, TypeName::Int32),
                column("sa", 2, TypeName::Int64),
                column("n", 3, TypeName::Int64),
            ],
        )
    }

    #[test]
    fn test_rewire_column_added_and_unread_dropped() {
        // `n` (3) is dropped, `mb` (4) added before `sa`: the consumer reads `k` and `sa`.
        let new = view(
            20,
            vec![
                column("k", 1, TypeName::Int32),
                column("mb", 4, TypeName::Int32),
                column("sa", 2, TypeName::Int64),
            ],
        );
        let node = consumer(10, vec![1, 2], 100);
        assert_eq!(rewire_refusal(&old_view(), &new, &node), None);
        let cut = plan_rewire(&old_view(), &new, &node, 100, 200, &hash_edge(), false).unwrap();

        // The scan and its snapshot read name the new table, the merge the new fragment.
        let scans = scans_of(&cut.consumer_node, 20);
        assert_eq!(scans.len(), 1);
        assert_eq!(scans[0].upstream_column_ids, vec![1, 2]);
        assert_eq!(
            scans[0].table_desc.as_ref().unwrap().table_id.as_raw_id(),
            20
        );
        assert!(scans_of(&cut.consumer_node, 10).is_empty());
        let mut upstreams = vec![];
        let mut batch_tables = vec![];
        visit_stream_node(&cut.consumer_node, |n| match n.node_body.as_ref() {
            Some(NodeBody::Merge(m)) => upstreams.push(m.upstream_fragment_id.as_raw_id()),
            Some(NodeBody::BatchPlan(b)) => {
                batch_tables.push(b.table_desc.as_ref().unwrap().table_id.as_raw_id())
            }
            _ => {}
        });
        assert_eq!(upstreams, vec![200]);
        assert_eq!(batch_tables, vec![20]);

        // The new edge maps the columns read into the new table; the reconcile fragment emits
        // them in the order of the scan, hashed on the position of the distribution key.
        assert_eq!(cut.strategy.r#type(), DispatcherType::Hash);
        assert_eq!(cut.strategy.dist_key_indices, vec![0]);
        assert_eq!(
            cut.strategy.output_mapping.as_ref().unwrap().indices,
            vec![0, 2]
        );
        assert_eq!(
            cut.reconcile_input_strategy.r#type(),
            DispatcherType::NoShuffle
        );
        assert_eq!(
            cut.reconcile_input_strategy
                .output_mapping
                .as_ref()
                .unwrap()
                .indices,
            vec![0, 2]
        );
        assert_eq!(cut.reconcile_output_strategy.r#type(), DispatcherType::Hash);
        assert_eq!(cut.reconcile_output_strategy.dist_key_indices, vec![0]);
        assert_eq!(
            cut.reconcile_output_strategy
                .output_mapping
                .as_ref()
                .unwrap()
                .indices,
            vec![0, 1]
        );
        let Some(NodeBody::Reconcile(reconcile)) = cut.reconcile_node.node_body.as_ref() else {
            panic!("not a reconcile node");
        };
        for (side, table) in [(&reconcile.old_copy, 10), (&reconcile.new_copy, 20)] {
            let side = side.as_ref().unwrap();
            assert_eq!(
                side.table_desc.as_ref().unwrap().table_id.as_raw_id(),
                table
            );
            assert_eq!(side.column_ids, vec![1, 2]);
            assert_eq!(side.output_indices, vec![0, 1]);
        }
        assert!(reconcile.merge_at_first_barrier);
        assert_eq!(cut.reconcile_node.stream_key, vec![0]);
        let Some(NodeBody::Merge(m)) = cut.reconcile_node.input[0].node_body.as_ref() else {
            panic!("not a merge");
        };
        assert_eq!(m.upstream_fragment_id.as_raw_id(), 200);
        assert_eq!(m.upstream_dispatcher_type(), DispatcherType::NoShuffle);
    }

    #[test]
    fn test_rewire_widening() {
        let node = consumer(10, vec![1, 2], 100);
        // `sa` widens from BIGINT to NUMERIC and keeps its id: not rewirable as it is, but
        // rewirable with a conversion of the consumer.
        let mut widened = old_view();
        widened.id = 20.into();
        widened.columns[1] = column("sa", 2, TypeName::Decimal);
        assert!(rewire_refusal(&old_view(), &widened, &node).is_some());
        assert_eq!(
            rewire_widening(&old_view(), &widened, &node).unwrap(),
            vec!["\"sa\" bigint to numeric".to_owned()]
        );
        let cut = plan_rewire(&old_view(), &widened, &node, 100, 200, &hash_edge(), true).unwrap();
        let Some(NodeBody::Reconcile(reconcile)) = cut.reconcile_node.node_body.as_ref() else {
            panic!("not a reconcile node");
        };
        assert!(reconcile.widen_old_copy);
        assert!(plan_rewire(&old_view(), &widened, &node, 100, 200, &hash_edge(), false).is_err());
        // A floating-point type is always recomputed.
        let mut float = old_view();
        float.id = 20.into();
        float.columns[1] = column("sa", 2, TypeName::Double);
        let reason = rewire_widening(&old_view(), &float, &node).unwrap_err();
        assert!(reason.contains("floating-point"), "{reason}");
        // A narrowing is refused.
        let mut narrowed = old_view();
        narrowed.id = 20.into();
        narrowed.columns[1] = column("sa", 2, TypeName::Int32);
        assert!(rewire_widening(&old_view(), &narrowed, &node).is_err());
        // A key column of the view that changes type refuses the rewiring.
        let mut key = old_view();
        key.id = 20.into();
        key.columns[0] = column("k", 1, TypeName::Int64);
        let reason = rewire_widening(&old_view(), &key, &node).unwrap_err();
        assert!(reason.contains("primary key"), "{reason}");
        // A consumer that does not read the widened column needs no conversion.
        let unread = consumer(10, vec![1, 3], 100);
        assert_eq!(rewire_refusal(&old_view(), &widened, &unread), None);
        assert!(
            rewire_widening(&old_view(), &widened, &unread)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn test_rewire_refusals() {
        let node = consumer(10, vec![1, 2], 100);
        // The column read changes type (it gets a new id in the new view).
        let retyped = view(
            20,
            vec![
                column("k", 1, TypeName::Int32),
                column("sa", 5, TypeName::Decimal),
            ],
        );
        let reason = rewire_refusal(&old_view(), &retyped, &node).unwrap();
        assert!(reason.contains("\"sa\""), "{reason}");
        // Same id with another type (not produced by the frontend, checked anyway).
        let mut same_id = old_view();
        same_id.id = 20.into();
        same_id.columns[1] = column("sa", 2, TypeName::Decimal);
        assert!(rewire_refusal(&old_view(), &same_id, &node).is_some());
        // The primary key changes.
        let mut new = old_view();
        new.id = 20.into();
        new.pk[0].column_index = 1;
        assert!(
            rewire_refusal(&old_view(), &new, &node)
                .unwrap()
                .contains("primary key")
        );
        // The distribution changes.
        let mut new = old_view();
        new.id = 20.into();
        new.distribution_key = vec![1];
        assert!(
            rewire_refusal(&old_view(), &new, &node)
                .unwrap()
                .contains("distribution")
        );
        // Another vnode count.
        let mut new = old_view();
        new.id = 20.into();
        new.maybe_vnode_count = Some(128);
        assert!(rewire_refusal(&old_view(), &new, &node).is_some());
        // An append-only view.
        let mut old = old_view();
        old.append_only = true;
        let mut new = old_view();
        new.id = 20.into();
        assert!(rewire_refusal(&old, &new, &node).is_some());
        // A scan without shuffled backfill.
        let mut no_shuffle = consumer(10, vec![1, 2], 100);
        if let Some(NodeBody::StreamScan(scan)) = no_shuffle.node_body.as_mut() {
            scan.stream_scan_type = StreamScanType::UpstreamOnly as i32;
        }
        assert!(rewire_refusal(&old_view(), &new, &no_shuffle).is_some());
        // A scan that does not read the primary key.
        let node = consumer(10, vec![2], 100);
        assert!(rewire_refusal(&old_view(), &new, &node).is_some());
        // A no-shuffle edge.
        let node = consumer(10, vec![1, 2], 100);
        let no_shuffle_edge = DispatchStrategy {
            r#type: DispatcherType::NoShuffle as i32,
            ..Default::default()
        };
        assert!(plan_rewire(&old_view(), &new, &node, 100, 200, &no_shuffle_edge, false).is_err());
        // The merge comes from another fragment.
        assert!(plan_rewire(&old_view(), &new, &node, 101, 200, &hash_edge(), false).is_err());
        // A fragment without scan of the view is not concerned.
        assert_eq!(
            rewire_refusal(&old_view(), &new, &consumer(11, vec![1], 100)),
            None
        );
    }

    #[test]
    fn test_rewire_vnode_count_unknown() {
        // The frontend checks before the new view exists: an unknown vnode count is not a
        // refusal.
        let mut new = old_view();
        new.id = 20.into();
        new.maybe_vnode_count = Some(0);
        let node = consumer(10, vec![1, 2, 3], 100);
        assert_eq!(rewire_refusal(&old_view(), &new, &node), None);
    }
}
