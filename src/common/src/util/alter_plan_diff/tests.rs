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

//! Tests of fingerprints, matching, propagation and cuts on hand-built fragment graphs.
//!
//! Each test builds the old plan as the frontend would, deploys it with [`deploy_for_test`]
//! (global ids, `Merge` nodes, dispatchers, as the meta service stores it), then compares it
//! with a new plan built the same way.

use std::collections::HashMap;

use risingwave_pb::catalog::PbTable;
use risingwave_pb::catalog::table::PbTableType;
use risingwave_pb::common::{PbColumnOrder, PbDirection, PbOrderType};
use risingwave_pb::data::data_type::TypeName;
use risingwave_pb::data::{PbDataType, PbDatum};
use risingwave_pb::expr::agg_call::PbKind as AggKind;
use risingwave_pb::expr::expr_node::{PbType as ExprType, RexNode};
use risingwave_pb::expr::{PbAggCall, PbExprNode, PbFunctionCall, PbInputRef};
use risingwave_pb::id::{FragmentId, StreamNodeLocalOperatorId, TableId};
use risingwave_pb::plan_common::{PbColumnCatalog, PbColumnDesc, PbField};
use risingwave_pb::stream_plan::stream_fragment_graph::{StreamFragment, StreamFragmentEdge};
use risingwave_pb::stream_plan::stream_node::{NodeBody, StreamKind};
use risingwave_pb::stream_plan::{
    AggCallState, DispatchOutputMapping, DispatchStrategy, DispatcherType, ExchangeNode,
    FilterNode, HashAggNode, HashJoinNode, MaterializeNode, PbStreamFragmentGraph, ProjectNode,
    SourceNode, StreamNode, StreamScanNode, StreamScanType, StreamSource, agg_call_state,
};

use super::canonical::{canonical_table, canonicalize};
use super::*;

const MV_TABLE_ID: u32 = 42;
const T1: u32 = 1;
const T2: u32 = 2;

fn int64() -> PbDataType {
    PbDataType {
        type_name: TypeName::Int64 as i32,
        is_nullable: true,
        ..Default::default()
    }
}

fn fields(n: usize) -> Vec<PbField> {
    (0..n)
        .map(|i| PbField {
            data_type: Some(int64()),
            name: format!("c{i}"),
        })
        .collect()
}

fn input_ref(i: u32) -> PbExprNode {
    PbExprNode {
        function_type: ExprType::Unspecified as i32,
        return_type: Some(int64()),
        rex_node: Some(RexNode::InputRef(i)),
    }
}

fn constant(v: i64) -> PbExprNode {
    PbExprNode {
        function_type: ExprType::Unspecified as i32,
        return_type: Some(int64()),
        rex_node: Some(RexNode::Constant(PbDatum {
            body: v.to_be_bytes().to_vec(),
        })),
    }
}

fn call(ty: ExprType, children: Vec<PbExprNode>) -> PbExprNode {
    PbExprNode {
        function_type: ty as i32,
        return_type: Some(int64()),
        rex_node: Some(RexNode::FuncCall(PbFunctionCall { children })),
    }
}

/// An internal (or materialized view) table with `ncols` int64 columns and the given pk.
fn table(local_id: u32, ncols: usize, pk: &[u32]) -> PbTable {
    PbTable {
        id: TableId::new(local_id),
        name: format!("t{local_id}"),
        columns: (0..ncols)
            .map(|i| PbColumnCatalog {
                column_desc: Some(PbColumnDesc {
                    column_type: Some(int64()),
                    column_id: i as i32,
                    name: format!("c{i}"),
                    ..Default::default()
                }),
                is_hidden: false,
            })
            .collect(),
        pk: pk
            .iter()
            .map(|&i| PbColumnOrder {
                column_index: i,
                order_type: Some(PbOrderType {
                    direction: PbDirection::Ascending as i32,
                    ..Default::default()
                }),
            })
            .collect(),
        table_type: PbTableType::Internal as i32,
        distribution_key: vec![0],
        stream_key: pk.iter().map(|&i| i as i32).collect(),
        value_indices: (0..ncols as i32).collect(),
        ..Default::default()
    }
}

fn mv_table(ncols: usize) -> PbTable {
    PbTable {
        id: TableId::new(MV_TABLE_ID),
        name: "mv".to_owned(),
        table_type: PbTableType::MaterializedView as i32,
        definition: "CREATE MATERIALIZED VIEW mv AS ...".to_owned(),
        ..table(MV_TABLE_ID, ncols, &[0])
    }
}

/// Builds fragment graphs the way the frontend fragmenter does: `Exchange` leaves linked to
/// edges by their operator id.
#[derive(Default)]
struct Builder {
    fragments: Vec<(u32, StreamNode)>,
    edges: Vec<StreamFragmentEdge>,
    next_op: u64,
    next_table: u32,
}

impl Builder {
    fn node(&mut self, body: NodeBody, input: Vec<StreamNode>, ncols: usize) -> StreamNode {
        self.next_op += 1;
        StreamNode {
            operator_id: StreamNodeLocalOperatorId::new(self.next_op),
            input,
            stream_key: vec![0],
            stream_kind: StreamKind::Retract as i32,
            identity: format!("op{}", self.next_op),
            fields: fields(ncols),
            node_body: Some(body),
        }
    }

    fn table(&mut self, ncols: usize, pk: &[u32]) -> PbTable {
        self.next_table += 1;
        table(self.next_table, ncols, pk)
    }

    fn fragment(&mut self, id: u32, root: StreamNode) {
        self.fragments.push((id, root));
    }

    /// An `Exchange` leaf in fragment `downstream` receiving fragment `upstream`.
    fn exchange(
        &mut self,
        upstream: u32,
        downstream: u32,
        ty: DispatcherType,
        ncols: usize,
    ) -> StreamNode {
        let strategy = DispatchStrategy {
            r#type: ty as i32,
            dist_key_indices: if ty == DispatcherType::Hash {
                vec![0]
            } else {
                vec![]
            },
            output_mapping: Some(DispatchOutputMapping::identical(ncols)),
        };
        let node = self.node(
            NodeBody::Exchange(Box::new(ExchangeNode {
                strategy: Some(strategy.clone()),
            })),
            vec![],
            ncols,
        );
        self.edges.push(StreamFragmentEdge {
            dispatch_strategy: Some(strategy),
            link_id: node.operator_id.as_raw_id(),
            upstream_id: FragmentId::new(upstream),
            downstream_id: FragmentId::new(downstream),
        });
        node
    }

    fn scan(&mut self, table_id: u32, ncols: usize) -> StreamNode {
        let state_table = self.table(2, &[0]);
        let merge = self.node(NodeBody::Merge(Box::default()), vec![], ncols);
        let batch = self.node(NodeBody::BatchPlan(Box::default()), vec![], ncols);
        self.node(
            NodeBody::StreamScan(Box::new(StreamScanNode {
                table_id: TableId::new(table_id),
                upstream_column_ids: (0..ncols as i32).collect(),
                output_indices: (0..ncols as u32).collect(),
                stream_scan_type: StreamScanType::ArrangementBackfill as i32,
                state_table: Some(state_table),
                ..Default::default()
            })),
            vec![merge, batch],
            ncols,
        )
    }

    fn filter_gt(&mut self, input: StreamNode, v: i64) -> StreamNode {
        let ncols = input.fields.len();
        self.node(
            NodeBody::Filter(Box::new(FilterNode {
                search_condition: Some(call(
                    ExprType::GreaterThan,
                    vec![input_ref(0), constant(v)],
                )),
            })),
            vec![input],
            ncols,
        )
    }

    fn project(&mut self, input: StreamNode, exprs: Vec<PbExprNode>) -> StreamNode {
        let ncols = exprs.len();
        self.node(
            NodeBody::Project(Box::new(ProjectNode {
                select_list: exprs,
                ..Default::default()
            })),
            vec![input],
            ncols,
        )
    }

    fn hash_join(&mut self, left: StreamNode, right: StreamNode) -> StreamNode {
        let (l, r) = (left.fields.len(), right.fields.len());
        let left_table = self.table(l, &[0]);
        let right_table = self.table(r, &[0]);
        let left_degree_table = self.table(2, &[0]);
        let right_degree_table = self.table(2, &[0]);
        self.node(
            NodeBody::HashJoin(Box::new(HashJoinNode {
                left_key: vec![0],
                right_key: vec![0],
                left_table: Some(left_table),
                right_table: Some(right_table),
                left_degree_table: Some(left_degree_table),
                right_degree_table: Some(right_degree_table),
                output_indices: (0..(l + r) as u32).collect(),
                null_safe: vec![false],
                ..Default::default()
            })),
            vec![left, right],
            l + r,
        )
    }

    /// `SELECT c0, sum(c1) [FILTER (WHERE c1 > filter)] GROUP BY c0`.
    fn hash_agg(&mut self, input: StreamNode, filter: Option<i64>) -> StreamNode {
        let state_table = self.table(2, &[0]);
        self.node(
            NodeBody::HashAgg(Box::new(HashAggNode {
                group_key: vec![0],
                agg_calls: vec![PbAggCall {
                    kind: AggKind::Sum as i32,
                    args: vec![PbInputRef {
                        index: 1,
                        r#type: Some(int64()),
                    }],
                    return_type: Some(int64()),
                    filter: filter
                        .map(|v| call(ExprType::GreaterThan, vec![input_ref(1), constant(v)])),
                    ..Default::default()
                }],
                agg_call_states: vec![AggCallState {
                    inner: Some(agg_call_state::Inner::ValueState(Default::default())),
                }],
                intermediate_state_table: Some(state_table),
                ..Default::default()
            })),
            vec![input],
            2,
        )
    }

    fn materialize(&mut self, input: StreamNode) -> StreamNode {
        let ncols = input.fields.len();
        self.node(
            NodeBody::Materialize(Box::new(MaterializeNode {
                table_id: TableId::new(0),
                column_orders: vec![],
                table: None,
                ..Default::default()
            })),
            vec![input],
            ncols,
        )
    }

    fn source(&mut self, ncols: usize) -> StreamNode {
        let state_table = self.table(2, &[0]);
        self.node(
            NodeBody::Source(Box::new(SourceNode {
                source_inner: Some(StreamSource {
                    source_id: 7.into(),
                    state_table: Some(state_table),
                    source_name: "s".to_owned(),
                    ..Default::default()
                }),
            })),
            vec![],
            ncols,
        )
    }

    fn build(self) -> PbStreamFragmentGraph {
        PbStreamFragmentGraph {
            fragments: self
                .fragments
                .into_iter()
                .map(|(id, node)| {
                    (
                        FragmentId::new(id),
                        StreamFragment {
                            fragment_id: FragmentId::new(id),
                            node: Some(node),
                            ..Default::default()
                        },
                    )
                })
                .collect::<HashMap<_, _>>(),
            edges: self.edges,
            ..Default::default()
        }
    }
}

/// Deploys `old` as the meta service would, then computes the diff with `new`.
fn diff(
    old: &PbStreamFragmentGraph,
    old_mv: &PbTable,
    new: &PbStreamFragmentGraph,
    new_mv: &PbTable,
) -> AlterPlanDiff {
    let deployed = deploy_for_test(old, Some(old_mv), 100, 1000);
    let old = PlanGraph::from_table_fragment_info(&deployed).unwrap();
    let new = PlanGraph::from_fragment_graph(new, Some(new_mv)).unwrap();
    let diff = AlterPlanDiff::compute(&old, &new);
    println!("{}", diff.explain_lines().join("\n"));
    diff
}

fn status(diff: &AlterPlanDiff, new_fragment_id: u32) -> FragmentStatus {
    diff.fragments()
        .iter()
        .find(|f| f.new_fragment_id == new_fragment_id)
        .unwrap()
        .status
        .clone()
}

fn recomputed_names(diff: &AlterPlanDiff) -> Vec<String> {
    let mut names: Vec<_> = diff
        .recomputed_operators()
        .iter()
        .map(|r| r.operator.to_string())
        .collect();
    names.sort();
    names
}

// ---------------------------------------------------------------------------------------------
// Fingerprints
// ---------------------------------------------------------------------------------------------

#[test]
fn test_fingerprint_ignores_ids_and_names() {
    let mut b = Builder::default();
    let scan = b.scan(T1, 2);
    let a = b.filter_gt(scan, 10);

    let mut b2 = Builder {
        next_op: 100,
        next_table: 50,
        ..Default::default()
    };
    let scan2 = b2.scan(T1, 2);
    let mut c = b2.filter_gt(scan2, 10);
    c.fields[0].name = "renamed".to_owned();

    assert_ne!(a.operator_id, c.operator_id);
    assert_eq!(canonicalize(&a, false).local, canonicalize(&c, false).local);
    // The scans embed their placeholder inputs and differ only by ids.
    assert_eq!(
        canonicalize(&a.input[0], true).local,
        canonicalize(&c.input[0], true).local
    );
}

#[test]
fn test_fingerprint_sees_expressions_and_tables() {
    let mut b = Builder::default();
    let scan = b.scan(T1, 2);
    let a = b.filter_gt(scan.clone(), 10);
    let c = b.filter_gt(scan, 20);
    assert_ne!(canonicalize(&a, false).local, canonicalize(&c, false).local);

    // Table formats ignore ids, names, fragment and vnode count, but not the key.
    let t = table(1, 3, &[0]);
    let mut same = t.clone();
    same.id = TableId::new(77);
    same.name = "other".to_owned();
    same.fragment_id = FragmentId::new(5);
    same.maybe_vnode_count = Some(256);
    assert_eq!(canonical_table(&t, false), canonical_table(&same, false));
    let other_key = table(1, 3, &[1]);
    assert_ne!(
        canonical_table(&t, false),
        canonical_table(&other_key, false)
    );
    // Column names matter only for the visible table.
    let mut renamed = t.clone();
    renamed.columns[0].column_desc.as_mut().unwrap().name = "x".to_owned();
    assert_eq!(canonical_table(&t, false), canonical_table(&renamed, false));
    assert_ne!(canonical_table(&t, true), canonical_table(&renamed, true));
}

// ---------------------------------------------------------------------------------------------
// Plans used by several tests
// ---------------------------------------------------------------------------------------------

/// Section 5.4: `mv = (agg over t1) JOIN (filter over t2)`, the filter chained under the join.
///
/// - f0: `Materialize <- HashJoin(Exchange f1, Filter(x > threshold) <- Exchange f2)`
/// - f1: `HashAgg <- Exchange f3`
/// - f2: scan of `t2`
/// - f3: scan of `t1`
fn join_over_filter(threshold: i64) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s1 = b.scan(T1, 2);
    b.fragment(3, s1);
    let x3 = b.exchange(3, 1, DispatcherType::Hash, 2);
    let agg = b.hash_agg(x3, None);
    b.fragment(1, agg);
    let s2 = b.scan(T2, 2);
    b.fragment(2, s2);

    let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
    let x2 = b.exchange(2, 0, DispatcherType::Hash, 2);
    let filter = b.filter_gt(x2, threshold);
    let join = b.hash_join(x1, filter);
    let mat = b.materialize(join);
    b.fragment(0, mat);
    b.build()
}

#[test]
fn test_unchanged_plan_has_empty_zone() {
    let old = join_over_filter(10);
    let new = join_over_filter(10);
    let d = diff(&old, &mv_table(4), &new, &mv_table(4));
    assert!(d.is_unchanged());
    assert!(d.recomputed_operators().is_empty());
    assert!(d.low_cuts().is_empty() && d.high_cuts().is_empty());
    assert!(d.no_shuffle_insertions().is_empty());
    assert!(d.replaced_fragments().is_empty());
    for f in d.fragments() {
        assert_eq!(
            f.status,
            FragmentStatus::Kept {
                old_fragment_id: 100 + f.new_fragment_id,
                absorbs_diff: false
            }
        );
    }
    // All state tables are kept in place.
    assert!(
        d.reused_tables()
            .iter()
            .all(|t| t.reuse == TableReuse::InPlace)
    );
    assert_eq!(d.reused_tables().len(), 1 + 1 + 1 + 4 + 1);
}

/// Section 5.4: the filter under the join changes. Only the filter (and the scan it reads,
/// which backfills `t2`) is recomputed; the high cut is the right input of the join, a
/// `NoShuffle` is inserted below the join; the aggregation over `t1` is untouched.
#[test]
fn test_filter_change_under_hash_join() {
    let old = join_over_filter(10);
    let new = join_over_filter(20);
    let d = diff(&old, &mv_table(4), &new, &mv_table(4));
    assert!(d.is_supported(), "{:?}", d.refusals());

    assert_eq!(
        recomputed_names(&d),
        vec!["Filter@f0/0/1".to_owned(), "StreamScan@f2".to_owned()]
    );
    assert_eq!(
        d.low_cuts(),
        &[LowCut {
            consumer: OperatorRef {
                pos: OperatorPos {
                    fragment_id: 2,
                    path: vec![]
                },
                name: "StreamScan".to_owned()
            },
            input: None,
            source: LowCutSource::UpstreamTable { table_id: T2 },
        }]
    );
    assert_eq!(d.high_cuts().len(), 1);
    let cut = &d.high_cuts()[0];
    assert_eq!(cut.consumer.to_string(), "HashJoin@f0/0");
    assert_eq!(cut.input, 1);
    assert_eq!(cut.producer.to_string(), "Filter@f0/0/1");
    assert!(matches!(
        &cut.stored_copy,
        StoredCopy::ConsumerState { role, .. } if role == "HashJoinRight"
    ));
    assert_eq!(
        d.no_shuffle_insertions(),
        &[NoShuffleInsertion {
            fragment_id: 0,
            consumer_path: vec![0],
            input: 1
        }]
    );
    assert_eq!(
        status(&d, 0),
        FragmentStatus::Split {
            old_fragment_id: Some(100),
            absorbs_diff: true
        }
    );
    assert_eq!(
        status(&d, 1),
        FragmentStatus::Kept {
            old_fragment_id: 101,
            absorbs_diff: false
        }
    );
    assert_eq!(
        status(&d, 2),
        FragmentStatus::Recomputed {
            replaces: Some(102)
        }
    );
    assert_eq!(
        status(&d, 3),
        FragmentStatus::Kept {
            old_fragment_id: 103,
            absorbs_diff: false
        }
    );
    // The join state is kept in place, including the right side that absorbs the diff.
    let join_tables: Vec<_> = d
        .reused_tables()
        .iter()
        .filter(|t| t.operator.name == "HashJoin")
        .collect();
    assert_eq!(join_tables.len(), 4);
    assert!(join_tables.iter().all(|t| t.reuse == TableReuse::InPlace));

    // Applying the insertion moves the filter into a new fragment fed by `NoShuffle`.
    let mut graph = new;
    let inserted = d.apply_no_shuffle_insertions(&mut graph).unwrap();
    assert_eq!(inserted.len(), 1);
    let new_fragment = inserted[0].1;
    assert_eq!(graph.fragments.len(), 5);
    let moved = graph.fragments[&FragmentId::new(new_fragment)]
        .node
        .as_ref()
        .unwrap();
    assert!(matches!(moved.node_body, Some(NodeBody::Filter(_))));
    // The edge from the scan now goes into the new fragment.
    assert!(
        graph
            .edges
            .iter()
            .any(|e| e.upstream_id.as_raw_id() == 2 && e.downstream_id.as_raw_id() == new_fragment)
    );
    assert!(
        graph
            .edges
            .iter()
            .any(|e| e.upstream_id.as_raw_id() == new_fragment
                && e.downstream_id.as_raw_id() == 0
                && e.dispatch_strategy.as_ref().unwrap().r#type
                    == DispatcherType::NoShuffle as i32)
    );
    // The graph is still well formed. Compared with the plan in place, the zone is now exactly
    // the new fragment and the scan, and no further insertion is needed.
    let rebuilt = PlanGraph::from_fragment_graph(&graph, Some(&mv_table(4))).unwrap();
    let deployed = deploy_for_test(&old, Some(&mv_table(4)), 100, 1000);
    let d2 = AlterPlanDiff::compute(
        &PlanGraph::from_table_fragment_info(&deployed).unwrap(),
        &rebuilt,
    );
    println!("{}", d2.explain_lines().join("\n"));
    assert!(d2.is_supported(), "{:?}", d2.refusals());
    assert!(d2.no_shuffle_insertions().is_empty());
    assert_eq!(d2.high_cuts().len(), 1);
    assert_eq!(
        status(&d2, new_fragment),
        FragmentStatus::Recomputed {
            replaces: Some(100)
        }
    );
    assert_eq!(
        status(&d2, 0),
        FragmentStatus::Split {
            old_fragment_id: Some(100),
            absorbs_diff: true
        }
    );
}

/// Section 5.4, last paragraph: the aggregation feeding the join changes
/// (`sum(a)` becomes `sum(a) FILTER (WHERE ...)`). The high cut is the left input of the join;
/// the filter side is untouched.
#[test]
fn test_aggregate_change_under_join() {
    fn plan(agg_filter: Option<i64>) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s1 = b.scan(T1, 2);
        b.fragment(3, s1);
        let x3 = b.exchange(3, 1, DispatcherType::Hash, 2);
        let agg = b.hash_agg(x3, agg_filter);
        b.fragment(1, agg);
        let s2 = b.scan(T2, 2);
        b.fragment(2, s2);
        let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
        let x2 = b.exchange(2, 0, DispatcherType::Hash, 2);
        let filter = b.filter_gt(x2, 10);
        let join = b.hash_join(x1, filter);
        let mat = b.materialize(join);
        b.fragment(0, mat);
        b.build()
    }
    let d = diff(&plan(None), &mv_table(4), &plan(Some(0)), &mv_table(4));
    assert!(d.is_supported(), "{:?}", d.refusals());
    assert_eq!(
        recomputed_names(&d),
        vec!["HashAgg@f1".to_owned(), "StreamScan@f3".to_owned()]
    );
    assert_eq!(d.high_cuts().len(), 1);
    assert_eq!(d.high_cuts()[0].consumer.to_string(), "HashJoin@f0/0");
    assert_eq!(d.high_cuts()[0].input, 0);
    assert!(d.no_shuffle_insertions().is_empty());
    assert_eq!(
        status(&d, 1),
        FragmentStatus::Recomputed {
            replaces: Some(101)
        }
    );
    assert_eq!(
        status(&d, 0),
        FragmentStatus::Kept {
            old_fragment_id: 100,
            absorbs_diff: true
        }
    );
    assert_eq!(
        status(&d, 2),
        FragmentStatus::Kept {
            old_fragment_id: 102,
            absorbs_diff: false
        }
    );
}

/// An aggregation change below a projection: the projection does not store its input, but
/// the aggregation stores its whole output (value states only, same format), so the high cut
/// is on the producer side.
#[test]
fn test_aggregate_change_cut_on_producer_state() {
    fn plan(agg_filter: Option<i64>) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s1 = b.scan(T1, 2);
        b.fragment(1, s1);
        let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
        let agg = b.hash_agg(x1, agg_filter);
        let project = b.project(agg, vec![input_ref(1), input_ref(0)]);
        let mat = b.materialize(project);
        b.fragment(0, mat);
        b.build()
    }
    let d = diff(&plan(None), &mv_table(2), &plan(Some(5)), &mv_table(2));
    assert!(d.is_supported(), "{:?}", d.refusals());
    assert_eq!(d.high_cuts().len(), 1);
    let cut = &d.high_cuts()[0];
    assert_eq!(cut.consumer.to_string(), "Project@f0/0");
    assert!(matches!(
        &cut.stored_copy,
        StoredCopy::ProducerState { role, .. } if role == "HashAggState"
    ));
    assert_eq!(
        d.no_shuffle_insertions(),
        &[NoShuffleInsertion {
            fragment_id: 0,
            consumer_path: vec![0],
            input: 0
        }]
    );
}

/// Section 5.3 within one job: the left input of a join changes its key columns, the right
/// input is a heavy aggregation. The join is recomputed and reads its old right state (low
/// cut, table copied into the shadow); the aggregation above the join is recomputed because
/// the join output is not stored; the high cut is the materialized view table.
#[test]
fn test_key_change_left_of_join_keeps_right_aggregate() {
    fn plan(left_has_extra_column: bool) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        // f4: scan "ventes"; f3: aggregation by region.
        let s_sales = b.scan(T2, 2);
        b.fragment(4, s_sales);
        let x4 = b.exchange(4, 3, DispatcherType::Hash, 2);
        let sales_agg = b.hash_agg(x4, None);
        b.fragment(3, sales_agg);
        // f2: scan "clients" and projection.
        let s_clients = b.scan(T1, 2);
        let exprs = if left_has_extra_column {
            vec![input_ref(0), input_ref(1), input_ref(1)]
        } else {
            vec![input_ref(0), input_ref(1)]
        };
        let project = b.project(s_clients, exprs);
        b.fragment(2, project);
        // f1: join.
        let ncols_left = if left_has_extra_column { 3 } else { 2 };
        let x2 = b.exchange(2, 1, DispatcherType::Hash, ncols_left);
        let x3 = b.exchange(3, 1, DispatcherType::Hash, 2);
        let mut join = b.hash_join(x2, x3);
        // The join outputs the same columns in both versions.
        if let Some(NodeBody::HashJoin(j)) = join.node_body.as_mut() {
            j.output_indices = vec![0, 1];
        }
        join.fields = fields(2);
        b.fragment(1, join);
        // f0: aggregation by segment, then the materialized view.
        let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
        let seg_agg = b.hash_agg(x1, None);
        let mat = b.materialize(seg_agg);
        b.fragment(0, mat);
        b.build()
    }
    let d = diff(&plan(false), &mv_table(2), &plan(true), &mv_table(2));
    assert!(d.is_supported(), "{:?}", d.refusals());
    assert_eq!(
        recomputed_names(&d),
        vec![
            "HashAgg@f0/0".to_owned(),
            "HashJoin@f1".to_owned(),
            "Project@f2".to_owned(),
            "StreamScan@f2/0".to_owned(),
        ]
    );
    // The join reads its old right side instead of recomputing the sales aggregation.
    assert!(d.low_cuts().iter().any(|c| c.consumer.to_string() == "HashJoin@f1"
        && c.input == Some(1)
        && matches!(&c.source, LowCutSource::ConsumerOldState { role, .. } if role == "HashJoinRight")));
    assert!(
        d.reused_tables()
            .iter()
            .any(|t| t.operator.name == "HashJoin"
                && t.role == "HashJoinRight"
                && t.reuse == TableReuse::CopyIntoShadow)
    );
    // The high cut is the table of the view.
    assert_eq!(d.high_cuts().len(), 1);
    assert_eq!(d.high_cuts()[0].consumer.to_string(), "Materialize@f0");
    assert!(matches!(
        &d.high_cuts()[0].stored_copy,
        StoredCopy::ConsumerState { role, .. } if role == "Materialize"
    ));
    assert_eq!(
        d.no_shuffle_insertions(),
        &[NoShuffleInsertion {
            fragment_id: 0,
            consumer_path: vec![],
            input: 0
        }]
    );
    // The sales fragments are not touched.
    assert_eq!(
        status(&d, 3),
        FragmentStatus::Kept {
            old_fragment_id: 103,
            absorbs_diff: false
        }
    );
    assert_eq!(
        status(&d, 4),
        FragmentStatus::Kept {
            old_fragment_id: 104,
            absorbs_diff: false
        }
    );
    assert_eq!(
        status(&d, 0),
        FragmentStatus::Split {
            old_fragment_id: Some(100),
            absorbs_diff: true
        }
    );
}

// ---------------------------------------------------------------------------------------------
// Refusals and warnings
// ---------------------------------------------------------------------------------------------

#[test]
fn test_refuse_output_signature_change() {
    fn plan(extra: bool) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s = b.scan(T1, 2);
        let exprs = if extra {
            vec![input_ref(0), input_ref(1), input_ref(1)]
        } else {
            vec![input_ref(0), input_ref(1)]
        };
        let p = b.project(s, exprs);
        let m = b.materialize(p);
        b.fragment(0, m);
        b.build()
    }
    let d = diff(&plan(false), &mv_table(2), &plan(true), &mv_table(3));
    assert!(!d.is_supported());
    assert!(
        d.refusals()
            .iter()
            .any(|r| r.reason.contains("the output of the job changes")),
        "{:?}",
        d.refusals()
    );
}

#[test]
fn test_refuse_recomputed_source() {
    fn plan(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s = b.source(2);
        b.fragment(1, s);
        let x = b.exchange(1, 0, DispatcherType::Hash, 2);
        let f = b.filter_gt(x, threshold);
        let agg = b.hash_agg(f, None);
        let m = b.materialize(agg);
        b.fragment(0, m);
        b.build()
    }
    let d = diff(&plan(1), &mv_table(2), &plan(2), &mv_table(2));
    assert!(!d.is_supported());
    let refusal = d
        .refusals()
        .iter()
        .find(|r| r.reason.contains("low cut impossible"))
        .expect("refused for the source");
    assert_eq!(refusal.operator.as_ref().unwrap().to_string(), "Source@f1");
}

#[test]
fn test_refuse_recomputed_state_cleaned_by_watermark() {
    fn plan(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s = b.scan(T1, 2);
        b.fragment(1, s);
        let x = b.exchange(1, 0, DispatcherType::Hash, 2);
        let f = b.filter_gt(x, threshold);
        let mut agg = b.hash_agg(f, None);
        if let Some(NodeBody::HashAgg(a)) = agg.node_body.as_mut() {
            a.intermediate_state_table
                .as_mut()
                .unwrap()
                .clean_watermark_indices = vec![0];
        }
        let p = b.project(agg, vec![input_ref(0), input_ref(1)]);
        let m = b.materialize(p);
        b.fragment(0, m);
        b.build()
    }
    let d = diff(&plan(1), &mv_table(2), &plan(2), &mv_table(2));
    assert!(!d.is_supported());
    assert!(
        d.refusals()
            .iter()
            .any(|r| r.reason.contains("cleans its state by watermark")),
        "{:?}",
        d.refusals()
    );
}

#[test]
fn test_refuse_append_only_high_cut_moves_up() {
    // The filter feeds the materialized view through an append-only stream: the view cannot
    // receive deletions, so the zone grows up to the view, whose output then changes.
    fn plan(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let mut s = b.scan(T1, 2);
        s.stream_kind = StreamKind::AppendOnly as i32;
        b.fragment(1, s);
        let mut x = b.exchange(1, 0, DispatcherType::Hash, 2);
        x.stream_kind = StreamKind::AppendOnly as i32;
        let mut f = b.filter_gt(x, threshold);
        f.stream_kind = StreamKind::AppendOnly as i32;
        let mut m = b.materialize(f);
        m.stream_kind = StreamKind::AppendOnly as i32;
        b.fragment(0, m);
        b.build()
    }
    let d = diff(&plan(1), &mv_table(2), &plan(2), &mv_table(2));
    assert!(!d.is_supported());
    assert!(
        d.recomputed_operators()
            .iter()
            .any(|r| r.operator.name == "Materialize" && r.reason.contains("append-only")),
        "{:?}",
        d.recomputed_operators()
    );
}

#[test]
fn test_warn_non_deterministic_function_in_zone() {
    fn plan(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s = b.scan(T1, 2);
        b.fragment(1, s);
        let x = b.exchange(1, 0, DispatcherType::Hash, 2);
        let f = b.filter_gt(x, threshold);
        let p = b.project(f, vec![input_ref(0), call(ExprType::Random, vec![])]);
        let agg = b.hash_agg(p, None);
        let m = b.materialize(agg);
        b.fragment(0, m);
        b.build()
    }
    let d = diff(&plan(1), &mv_table(2), &plan(2), &mv_table(2));
    assert!(d.is_supported(), "{:?}", d.refusals());
    assert!(
        d.warnings().iter().any(|w| w.contains("non-deterministic")),
        "{:?}",
        d.warnings()
    );
}
