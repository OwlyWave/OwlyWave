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
//! Each test builds the old plan as the frontend would, deploys it with [`simulate_deployment`]
//! (global ids, `Merge` nodes, dispatchers, as the meta service stores it), then compares it
//! with a new plan built the same way.

use std::collections::{BTreeSet, HashMap, HashSet};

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
use super::graph::CHAIN_MERGE_IDENTITY;
use super::switch::shape;
use super::*;
use crate::catalog::{FragmentTypeFlag, FragmentTypeMask};
use crate::types::{DataType, Datum, ScalarImpl};
use crate::util::iter_util::ZipEqFast;
use crate::util::value_encoding::DatumFromProtoExt;

const MV_TABLE_ID: u32 = 42;
const T1: u32 = 1;
const T2: u32 = 2;
const T3: u32 = 3;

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
            ..Default::default()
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
                    nulls_are: risingwave_pb::common::PbNullsAre::Largest as i32,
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

    /// A `Now` of the barrier time, or of a generated series with `series`.
    fn now(&mut self, series: bool) -> StreamNode {
        use risingwave_pb::stream_plan::now_node::PbMode;
        let state_table = self.table(1, &[]);
        let mode = if series {
            PbMode::GenerateSeries(risingwave_pb::stream_plan::PbNowModeGenerateSeries::default())
        } else {
            PbMode::UpdateCurrent(Default::default())
        };
        let mut node = self.node(
            NodeBody::Now(Box::new(risingwave_pb::stream_plan::NowNode {
                state_table: Some(state_table),
                mode: Some(mode),
                snapshot_backfill_epoch: None,
            })),
            vec![],
            1,
        );
        node.stream_key = vec![];
        node
    }

    /// `left.c0 > right.c0`, cleaned by the watermark of the bound with `cleaned`.
    fn dynamic_filter(&mut self, left: StreamNode, right: StreamNode, cleaned: bool) -> StreamNode {
        let ncols = left.fields.len();
        let left_table = self.table(ncols, &[0]);
        let right_table = self.table(1, &[]);
        self.node(
            NodeBody::DynamicFilter(Box::new(risingwave_pb::stream_plan::DynamicFilterNode {
                left_key: 0,
                condition: Some(call(
                    ExprType::GreaterThan,
                    vec![input_ref(0), input_ref(ncols as u32)],
                )),
                left_table: Some(left_table),
                right_table: Some(right_table),
                cleaned_by_watermark: cleaned,
                ..Default::default()
            })),
            vec![left, right],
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
    let deployed = simulate_deployment(old, Some(old_mv), 100, 1000);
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

/// The intent of a switch-over in progress, written by the meta service on the staging
/// `Materialize` of a shadow job, is catalog-only state: it does not change the fingerprint, so a
/// shadow holding one is still recognized as the shadow of its definition.
#[test]
fn test_fingerprint_ignores_switch_intent() {
    let mut b = Builder::default();
    let scan = b.scan(T1, 2);
    let a = b.materialize(scan);
    let mut c = a.clone();
    let Some(NodeBody::Materialize(m)) = c.node_body.as_mut() else {
        panic!("not a materialize");
    };
    m.alter_in_place_switch_intent = Some(Default::default());
    assert_eq!(canonicalize(&a, false).local, canonicalize(&c, false).local);
}

/// The version of the row format of the tables read (absent from the plans of older releases)
/// says nothing about the plan.
#[test]
fn test_fingerprint_ignores_row_format_version() {
    fn scan(version: Option<u32>) -> StreamNode {
        let mut node = Builder::default().scan(1, 2);
        let desc = risingwave_pb::plan_common::StorageTableDesc {
            row_format_version: version,
            ..Default::default()
        };
        if let Some(NodeBody::StreamScan(s)) = node.node_body.as_mut() {
            s.table_desc = Some(desc.clone());
            s.arrangement_table = Some(PbTable {
                row_format_version: version,
                ..mv_table(2)
            });
        }
        if let Some(NodeBody::BatchPlan(b)) = node.input[1].node_body.as_mut() {
            b.table_desc = Some(desc);
        }
        node
    }
    let local = |version| canonicalize(&scan(version), true).local;
    assert_eq!(local(None), local(Some(0)));
    assert_eq!(local(None), local(Some(3)));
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
                chained_old_fragments: vec![],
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
            chained_old_fragments: vec![],
            absorbs_diff: true
        }
    );
    assert_eq!(
        status(&d, 1),
        FragmentStatus::Kept {
            old_fragment_id: 101,
            chained_old_fragments: vec![],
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
            chained_old_fragments: vec![],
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
    let deployed = simulate_deployment(&old, Some(&mv_table(4)), 100, 1000);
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
            chained_old_fragments: vec![],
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
            chained_old_fragments: vec![],
            absorbs_diff: true
        }
    );
    assert_eq!(
        status(&d, 2),
        FragmentStatus::Kept {
            old_fragment_id: 102,
            chained_old_fragments: vec![],
            absorbs_diff: false
        }
    );
}

fn agg_cut_on_producer_plan(agg_filter: Option<i64>) -> PbStreamFragmentGraph {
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

/// An aggregation change below a projection: the projection does not store its input, but
/// the aggregation stores its whole output (value states only, same format), so the high cut
/// is on the producer side.
#[test]
fn test_aggregate_change_cut_on_producer_state() {
    let d = diff(
        &agg_cut_on_producer_plan(None),
        &mv_table(2),
        &agg_cut_on_producer_plan(Some(5)),
        &mv_table(2),
    );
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

fn key_change_left_of_join_plan(left_has_extra_column: bool) -> PbStreamFragmentGraph {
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

/// Section 5.3 within one job: the left input of a join changes its key columns, the right
/// input is a heavy aggregation. The join is recomputed and reads its old right state (low
/// cut, table copied into the shadow); the aggregation above the join is recomputed because
/// the join output is not stored; the high cut is the materialized view table.
#[test]
fn test_key_change_left_of_join_keeps_right_aggregate() {
    let d = diff(
        &key_change_left_of_join_plan(false),
        &mv_table(2),
        &key_change_left_of_join_plan(true),
        &mv_table(2),
    );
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
            chained_old_fragments: vec![],
            absorbs_diff: false
        }
    );
    assert_eq!(
        status(&d, 4),
        FragmentStatus::Kept {
            old_fragment_id: 104,
            chained_old_fragments: vec![],
            absorbs_diff: false
        }
    );
    assert_eq!(
        status(&d, 0),
        FragmentStatus::Split {
            old_fragment_id: Some(100),
            chained_old_fragments: vec![],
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
    assert!(d.changes_output());
    assert!(
        d.refusals()
            .iter()
            .any(|r| r.reason.contains("the output of the job changes")),
        "{:?}",
        d.refusals()
    );
    assert!(d.explain_lines()[1].starts_with("Output signature changes"));
    // The same plan keeps the output.
    let same = diff(&plan(false), &mv_table(2), &plan(false), &mv_table(2));
    assert!(!same.changes_output());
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

// ---------------------------------------------------------------------------------------------
// Temporal filters (decision of 2026-12-16)
// ---------------------------------------------------------------------------------------------

/// `SELECT * FROM t1 WHERE c0 > c1_filter AND ts > now() - interval`, laid out as the frontend
/// does: the scan (f1), `Now` and the projection of the bound (f2), and the temporal filter
/// chained under the `Materialize` (f0). `above` adds an aggregation between the temporal filter
/// (then moved to f3) and the view.
#[derive(Clone, Copy)]
struct TemporalPlan {
    interval: i64,
    threshold: i64,
    above: Option<i64>,
    cleaned: bool,
    series: bool,
}

impl Default for TemporalPlan {
    fn default() -> Self {
        Self {
            interval: 10,
            threshold: 0,
            above: None,
            cleaned: true,
            series: false,
        }
    }
}

fn temporal_filter_plan(p: TemporalPlan) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s = b.scan(T1, 2);
    let f = b.filter_gt(s, p.threshold);
    b.fragment(1, f);
    let now = b.now(p.series);
    let bound = b.project(
        now,
        vec![call(
            ExprType::Subtract,
            vec![input_ref(0), constant(p.interval)],
        )],
    );
    b.fragment(2, bound);
    let filter_fragment = if p.above.is_some() { 3 } else { 0 };
    let left = b.exchange(1, filter_fragment, DispatcherType::Hash, 2);
    let right = b.exchange(2, filter_fragment, DispatcherType::Broadcast, 1);
    let df = b.dynamic_filter(left, right, p.cleaned);
    let top = match p.above {
        None => df,
        Some(agg_filter) => {
            b.fragment(3, df);
            let x = b.exchange(3, 0, DispatcherType::Hash, 2);
            b.hash_agg(x, Some(agg_filter))
        }
    };
    let m = b.materialize(top);
    b.fragment(0, m);
    b.build()
}

fn temporal_diff(old: TemporalPlan, new: TemporalPlan) -> AlterPlanDiff {
    diff(
        &temporal_filter_plan(old),
        &mv_table(2),
        &temporal_filter_plan(new),
        &mv_table(2),
    )
}

fn temporal_filter_names(diff: &AlterPlanDiff) -> Vec<String> {
    diff.temporal_filters()
        .iter()
        .map(|op| op.to_string())
        .collect()
}

/// The bound of the temporal filter changes (`now() - 10` to `now() - 20`): the filter cannot
/// absorb a diff on its bound (a lower bound would need the rows it forgot), so it is recomputed
/// together with `Now`, and the view absorbs the diff.
#[test]
fn test_temporal_filter_bound_change_recomputes_the_filter() {
    let d = temporal_diff(
        TemporalPlan::default(),
        TemporalPlan {
            interval: 20,
            ..Default::default()
        },
    );
    assert!(d.is_supported(), "{:?}", d.refusals());
    let names = recomputed_names(&d);
    for op in ["DynamicFilter@f0/0", "Now@f2/0", "Project@f2"] {
        assert!(names.contains(&op.to_owned()), "{op} in {names:?}");
    }
    assert_eq!(temporal_filter_names(&d), vec!["DynamicFilter@f0/0"]);
    let [cut] = d.high_cuts() else {
        panic!("one high cut: {:?}", d.high_cuts())
    };
    assert_eq!(cut.consumer.name, "Materialize");
    assert!(
        d.explain_lines()
            .iter()
            .any(|l| l.starts_with("Temporal filters recomputed with the barrier time")),
        "{:?}",
        d.explain_lines()
    );
    // The left table of the filter forgets rows: never a low cut, never reused in the shadow.
    assert!(
        d.low_cuts()
            .iter()
            .all(|c| !matches!(&c.source, LowCutSource::ConsumerOldState { role, .. } if role == "DynamicFilterLeft")),
        "{:?}",
        d.low_cuts()
    );
    assert!(
        d.reused_tables()
            .iter()
            .all(|t| t.role != "DynamicFilterLeft" || t.reuse == TableReuse::InPlace),
        "{:?}",
        d.reused_tables()
    );
}

/// A filter below the left input of the temporal filter changes (cut below the temporal
/// filter): the temporal filter does not absorb the diff, it is recomputed.
#[test]
fn test_temporal_filter_left_input_change_recomputes_the_filter() {
    let d = temporal_diff(
        TemporalPlan::default(),
        TemporalPlan {
            threshold: 5,
            ..Default::default()
        },
    );
    assert!(d.is_supported(), "{:?}", d.refusals());
    let names = recomputed_names(&d);
    assert!(
        names.contains(&"DynamicFilter@f0/0".to_owned()),
        "{names:?}"
    );
    assert_eq!(temporal_filter_names(&d), vec!["DynamicFilter@f0/0"]);
    // The shadow can be built: `Now` is rebuilt in it, below the low cut on the bound.
    let new = temporal_filter_plan(TemporalPlan {
        threshold: 5,
        ..Default::default()
    });
    let job_table = mv_table(2);
    let shadow = d.build_shadow(new, &shadow_options(&job_table)).unwrap();
    let plan = check_shadow_graph(&shadow);
    assert_eq!(plan.ops.iter().filter(|op| op.name == "Now").count(), 1);
}

/// The aggregation above the temporal filter changes (cut above the temporal filter): the
/// unchanged temporal filter and `Now` are rebuilt in the shadow, since the aggregation needs
/// its input in full and the filter does not store its output.
#[test]
fn test_temporal_filter_rebuilt_below_a_change_above_it() {
    let old = TemporalPlan {
        above: Some(1),
        ..Default::default()
    };
    let new = TemporalPlan {
        above: Some(2),
        ..Default::default()
    };
    let d = temporal_diff(old, new);
    assert!(d.is_supported(), "{:?}", d.refusals());
    let names = recomputed_names(&d);
    for op in ["HashAgg@f0/0", "DynamicFilter@f3"] {
        assert!(names.contains(&op.to_owned()), "{op} in {names:?}");
    }
    assert_eq!(temporal_filter_names(&d), vec!["DynamicFilter@f3"]);
    let job_table = mv_table(2);
    let shadow = d
        .build_shadow(temporal_filter_plan(new), &shadow_options(&job_table))
        .unwrap();
    check_shadow_graph(&shadow);
    // Unchanged plan: nothing to recompute.
    assert!(temporal_diff(old, old).is_unchanged());
}

/// The snapshot epoch that the meta service writes into a `Now` of a job created with snapshot
/// backfill does not change the fingerprint: the shadow job in place still matches its plan.
#[test]
fn test_fingerprint_ignores_now_snapshot_epoch() {
    let mut b = Builder::default();
    let planned = b.now(false);
    let mut deployed = planned.clone();
    if let Some(NodeBody::Now(n)) = deployed.node_body.as_mut() {
        n.snapshot_backfill_epoch = Some(42);
    }
    assert_eq!(
        canonicalize(&planned, false).local,
        canonicalize(&deployed, false).local
    );
}

/// Still refused in the zone: `Now` generating a series, `Now` feeding anything but the bound of
/// a temporal filter, and a dynamic filter cleaned by a watermark that does not come from
/// `now()`.
#[test]
fn test_temporal_filter_refused_shapes() {
    // `generate_series(start, now(), step)`.
    let d = temporal_diff(
        TemporalPlan {
            series: true,
            ..Default::default()
        },
        TemporalPlan {
            series: true,
            interval: 20,
            ..Default::default()
        },
    );
    assert!(!d.is_supported());
    assert!(
        d.refusals()
            .iter()
            .any(|r| r.operator.as_ref().unwrap().name == "Now"),
        "{:?}",
        d.refusals()
    );

    // `Now` feeding a join (`date_trunc('day', ts) = date_trunc('day', now())`).
    fn now_join(shift: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s = b.scan(T1, 2);
        b.fragment(1, s);
        let now = b.now(false);
        let p = b.project(
            now,
            vec![call(
                ExprType::Subtract,
                vec![input_ref(0), constant(shift)],
            )],
        );
        b.fragment(2, p);
        let l = b.exchange(1, 0, DispatcherType::Hash, 2);
        let r = b.exchange(2, 0, DispatcherType::Hash, 1);
        let j = b.hash_join(l, r);
        let p = b.project(j, vec![input_ref(0), input_ref(1)]);
        let m = b.materialize(p);
        b.fragment(0, m);
        b.build()
    }
    let d = diff(&now_join(1), &mv_table(2), &now_join(2), &mv_table(2));
    assert!(!d.is_supported());
    assert!(
        d.refusals().iter().any(|r| r
            .reason
            .contains("now() feeds an operator other than a temporal filter")),
        "{:?}",
        d.refusals()
    );

    // A dynamic filter whose bound carries a watermark that does not come from `now()`.
    fn scan_bound(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s = b.scan(T1, 2);
        let f = b.filter_gt(s, threshold);
        b.fragment(1, f);
        let s2 = b.scan(T2, 1);
        b.fragment(2, s2);
        let l = b.exchange(1, 0, DispatcherType::Hash, 2);
        let r = b.exchange(2, 0, DispatcherType::Broadcast, 1);
        let df = b.dynamic_filter(l, r, true);
        let m = b.materialize(df);
        b.fragment(0, m);
        b.build()
    }
    let d = diff(&scan_bound(0), &mv_table(2), &scan_bound(5), &mv_table(2));
    assert!(!d.is_supported());
    assert!(
        d.refusals()
            .iter()
            .any(|r| r.reason.contains("does not come from now()")),
        "{:?}",
        d.refusals()
    );
}

/// A dynamic filter without watermark cleaning keeps a complete left table: it still absorbs a
/// diff through a high cut on that table, as before.
#[test]
fn test_dynamic_filter_without_cleaning_absorbs_the_diff() {
    let plain = TemporalPlan {
        cleaned: false,
        ..Default::default()
    };
    let d = temporal_diff(
        plain,
        TemporalPlan {
            threshold: 5,
            ..plain
        },
    );
    assert!(d.is_supported(), "{:?}", d.refusals());
    assert!(d.temporal_filters().is_empty());
    let [cut] = d.high_cuts() else {
        panic!("one high cut: {:?}", d.high_cuts())
    };
    assert_eq!(cut.consumer.name, "DynamicFilter");
}

/// Event-time operators stay refused in the zone: watermark filter and emit-on-window-close
/// aggregation. A temporal filter downstream of a change stays refused too.
#[test]
fn test_event_time_operators_still_refused() {
    fn eowc(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s = b.scan(T1, 2);
        b.fragment(1, s);
        let x = b.exchange(1, 0, DispatcherType::Hash, 2);
        let f = b.filter_gt(x, threshold);
        let mut agg = b.hash_agg(f, None);
        if let Some(NodeBody::HashAgg(a)) = agg.node_body.as_mut() {
            a.emit_on_window_close = true;
        }
        let m = b.materialize(agg);
        b.fragment(0, m);
        b.build()
    }
    let d = diff(&eowc(1), &mv_table(2), &eowc(2), &mv_table(2));
    assert!(!d.is_supported());
    assert!(
        d.refusals()
            .iter()
            .any(|r| r.operator.as_ref().unwrap().name == "HashAgg"),
        "{:?}",
        d.refusals()
    );

    fn watermark_filter(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s = b.scan(T1, 2);
        let wm_table = b.table(2, &[0]);
        let w = b.node(
            NodeBody::WatermarkFilter(Box::new(risingwave_pb::stream_plan::WatermarkFilterNode {
                tables: vec![wm_table],
                ..Default::default()
            })),
            vec![s],
            2,
        );
        b.fragment(1, w);
        let x = b.exchange(1, 0, DispatcherType::Hash, 2);
        let f = b.filter_gt(x, threshold);
        let agg = b.hash_agg(f, None);
        let m = b.materialize(agg);
        b.fragment(0, m);
        b.build()
    }
    // The filter changes above the watermark filter, which the zone rebuilds.
    let d = diff(
        &watermark_filter(1),
        &mv_table(2),
        &watermark_filter(2),
        &mv_table(2),
    );
    assert!(!d.is_supported());
    assert!(
        d.refusals()
            .iter()
            .any(|r| r.operator.as_ref().unwrap().name == "WatermarkFilter"),
        "{:?}",
        d.refusals()
    );

    // Downstream of a switch-over, a temporal filter still refuses the diff.
    let mut b = Builder::default();
    let l = b.scan(T1, 2);
    let now = b.now(false);
    let df = b.dynamic_filter(l, now, true);
    assert!(downstream_refusal(&df).is_some());
}

// ---------------------------------------------------------------------------------------------
// Shadow
// ---------------------------------------------------------------------------------------------

fn shadow_options(job_table: &PbTable) -> ShadowOptions<'_> {
    ShadowOptions {
        job_table,
        name: "mv__alter_in_place_shadow".to_owned(),
        definition: "CREATE MATERIALIZED VIEW mv__alter_in_place_shadow AS ...".to_owned(),
        vnode_count: 64,
    }
}

/// Role in the shadow of the fragment `plan_fragment_id` of the new plan (after insertions).
fn shadow_role(shadow: &ShadowPlan, plan_fragment_id: u32) -> Option<ShadowFragmentRole> {
    shadow
        .fragments
        .iter()
        .find(|f| f.plan_fragment_id == Some(plan_fragment_id))
        .map(|f| f.role)
}

fn has_edge(graph: &PbStreamFragmentGraph, upstream: u32, downstream: u32) -> bool {
    graph
        .edges
        .iter()
        .any(|e| e.upstream_id.as_raw_id() == upstream && e.downstream_id.as_raw_id() == downstream)
}

/// Checks that the shadow graph is a well-formed job whose single output is the staging
/// fragment, and returns it as a plan graph.
fn check_shadow_graph(shadow: &ShadowPlan) -> PlanGraph {
    let plan = PlanGraph::from_fragment_graph(&shadow.graph, Some(&shadow.staging_table))
        .expect("the shadow graph is well formed");
    let root = &plan.ops[plan.root];
    assert_eq!(root.pos.fragment_id, shadow.cuts[0].staging_fragment_id);
    assert_eq!(root.name, "Materialize");
    assert_eq!(shadow.graph.fragments.len(), shadow.fragments.len());
    assert_eq!(shadow.graph.max_parallelism, 64);
    // Exactly one fragment writes a table of a materialized view.
    let mviews: Vec<_> = shadow
        .graph
        .fragments
        .values()
        .filter(|f| FragmentTypeMask::from(f.fragment_type_mask).contains(FragmentTypeFlag::Mview))
        .map(|f| f.fragment_id.as_raw_id())
        .collect();
    assert_eq!(mviews, vec![shadow.cuts[0].staging_fragment_id]);
    // Local ids are `0..n`, as the meta service requires.
    let mut ids: Vec<u32> = shadow
        .graph
        .fragments
        .keys()
        .map(|id| id.as_raw_id())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, (0..shadow.fragments.len() as u32).collect::<Vec<_>>());
    let mut table_ids = Vec::new();
    for (id, fragment) in &shadow.graph.fragments {
        assert_eq!(*id, fragment.fragment_id);
        let mut fragment = fragment.clone();
        crate::util::stream_graph_visitor::visit_internal_tables(&mut fragment, |t, _| {
            table_ids.push(t.id.as_raw_id())
        });
    }
    table_ids.sort_unstable();
    assert_eq!(
        table_ids,
        (0..shadow.graph.table_ids_cnt).collect::<Vec<_>>()
    );
    plan
}

/// Section 5.4: the shadow is the new filter and the scan it reads; the staging table has the
/// format of the right side of the join and is fed by a hash exchange on the join key.
#[test]
fn test_shadow_filter_change_under_hash_join() {
    let old = join_over_filter(10);
    let new = join_over_filter(20);
    let job_table = mv_table(4);
    let d = diff(&old, &job_table, &new, &job_table);
    let shadow = d.build_shadow(new, &shadow_options(&job_table)).unwrap();
    println!("{}", shadow.explain_lines().join("\n"));

    // The filter moved into fragment 4 of the new plan by the insertion. In the shadow graph,
    // the scan (f2), the filter (f4) and the staging fragment are renumbered 0, 1, 2.
    assert_eq!(shadow.insertions.len(), 1);
    assert_eq!(shadow.insertions[0].1, 4);
    assert_eq!(shadow.cuts[0].producer_fragment_id, 1);
    assert_eq!(shadow.cuts[0].consumer_fragment_id, 0);
    assert_eq!(shadow.cuts[0].staging_fragment_id, 2);
    assert_eq!(
        shadow.fragments,
        vec![
            ShadowFragment {
                fragment_id: 0,
                plan_fragment_id: Some(2),
                role: ShadowFragmentRole::Recomputed
            },
            ShadowFragment {
                fragment_id: 1,
                plan_fragment_id: Some(4),
                role: ShadowFragmentRole::Recomputed
            },
            ShadowFragment {
                fragment_id: 2,
                plan_fragment_id: None,
                role: ShadowFragmentRole::Staging
            },
        ]
    );
    assert!(has_edge(&shadow.graph, 0, 1));
    assert!(has_edge(&shadow.graph, 1, 2));
    assert_eq!(shadow.graph.edges.len(), 2);
    assert!(shadow.dropped_edges.is_empty());
    let staging_edge = shadow
        .graph
        .edges
        .iter()
        .find(|e| e.downstream_id.as_raw_id() == 2)
        .unwrap();
    let strategy = staging_edge.dispatch_strategy.as_ref().unwrap();
    assert_eq!(strategy.r#type, DispatcherType::Hash as i32);
    assert_eq!(strategy.dist_key_indices, vec![0]);

    // The staging table has the layout of the stored copy (right side of the join).
    let stored = match &shadow.cuts[0].high_cut.stored_copy {
        StoredCopy::ConsumerState { role, .. } => role.clone(),
        other => panic!("unexpected stored copy {other:?}"),
    };
    assert_eq!(stored, "HashJoinRight");
    let staging = &shadow.staging_table;
    let format = &shadow.cuts[0].high_cut.staging_format;
    assert_eq!(staging.pk, format.pk);
    assert_eq!(staging.distribution_key, format.distribution_key);
    assert_eq!(staging.columns.len(), format.columns.len());
    assert_eq!(staging.table_type, PbTableType::MaterializedView as i32);
    assert_eq!(staging.name, "mv__alter_in_place_shadow");
    assert!(staging.id.is_placeholder());
    assert_eq!(staging.maybe_vnode_count, Some(0));
    assert_eq!(
        staging.handle_pk_conflict_behavior,
        risingwave_pb::catalog::PbHandleConflictBehavior::NoCheck as i32
    );

    // The low cut is the scan of `t2`; `t1` is not read by the shadow.
    assert_eq!(
        shadow.low_cut_reads,
        vec![LowCutRead::DirectBranch {
            table_id: T2,
            scan_type: "ARRANGEMENT_BACKFILL".to_owned()
        }]
    );
    let plan = check_shadow_graph(&shadow);
    let scans: Vec<_> = plan
        .ops
        .iter()
        .filter(|op| op.name == "StreamScan")
        .collect();
    assert_eq!(scans.len(), 1);
    // No operator of the kept fragments is in the shadow.
    assert!(
        !plan
            .ops
            .iter()
            .any(|op| op.name == "HashJoin" || op.name == "HashAgg")
    );
}

/// With snapshot backfill, the low cut is read from the change log of the upstream table.
#[test]
fn test_shadow_low_cut_by_snapshot_backfill() {
    fn with_snapshot_backfill(mut graph: PbStreamFragmentGraph) -> PbStreamFragmentGraph {
        for fragment in graph.fragments.values_mut() {
            crate::util::stream_graph_visitor::visit_stream_node_mut(
                fragment.node.as_mut().unwrap(),
                |body| {
                    if let NodeBody::StreamScan(scan) = body {
                        scan.stream_scan_type = StreamScanType::SnapshotBackfill as i32;
                    }
                },
            );
        }
        graph
    }
    let old = with_snapshot_backfill(join_over_filter(10));
    let new = with_snapshot_backfill(join_over_filter(20));
    let job_table = mv_table(4);
    let d = diff(&old, &job_table, &new, &job_table);
    let shadow = d.build_shadow(new, &shadow_options(&job_table)).unwrap();
    assert_eq!(
        shadow.low_cut_reads,
        vec![LowCutRead::SnapshotBackfill { table_id: T2 }]
    );
    check_shadow_graph(&shadow);
}

/// A cut on the producer side: the staging table has the format of the result table of the
/// recomputed aggregation.
#[test]
fn test_shadow_cut_on_producer_state() {
    let job_table = mv_table(2);
    let new = agg_cut_on_producer_plan(Some(5));
    let d = diff(
        &agg_cut_on_producer_plan(None),
        &job_table,
        &new,
        &job_table,
    );
    let shadow = d.build_shadow(new, &shadow_options(&job_table)).unwrap();
    println!("{}", shadow.explain_lines().join("\n"));
    assert!(matches!(
        &shadow.cuts[0].high_cut.stored_copy,
        StoredCopy::ProducerState { role, .. } if role == "HashAggState"
    ));
    // Scan, aggregation (moved by the insertion) and staging.
    assert_eq!(shadow.fragments.len(), 3);
    assert_eq!(
        shadow_role(&shadow, 1),
        Some(ShadowFragmentRole::Recomputed)
    );
    assert_eq!(
        shadow.fragments[shadow.cuts[0].producer_fragment_id as usize].role,
        ShadowFragmentRole::Recomputed
    );
    assert_eq!(shadow_role(&shadow, 0), None);
    assert_eq!(
        shadow.staging_table.pk,
        shadow.cuts[0].high_cut.staging_format.pk
    );
    check_shadow_graph(&shadow);
}

/// Section 5.3 within one job: the join reads its old right side (low cut on an internal state
/// table). Without a change log on internal tables, the shadow rebuilds the sales aggregation
/// and its scan below the cut; the high cut is the table of the view.
#[test]
fn test_shadow_rebuilds_below_internal_low_cut() {
    let job_table = mv_table(2);
    let new = key_change_left_of_join_plan(true);
    let d = diff(
        &key_change_left_of_join_plan(false),
        &job_table,
        &new,
        &job_table,
    );
    let shadow = d.build_shadow(new, &shadow_options(&job_table)).unwrap();
    println!("{}", shadow.explain_lines().join("\n"));
    assert_eq!(
        shadow_role(&shadow, 3),
        Some(ShadowFragmentRole::RebuiltBelowLowCut)
    );
    assert_eq!(
        shadow_role(&shadow, 4),
        Some(ShadowFragmentRole::RebuiltBelowLowCut)
    );
    assert_eq!(
        shadow_role(&shadow, 1),
        Some(ShadowFragmentRole::Recomputed)
    );
    assert_eq!(
        shadow_role(&shadow, 2),
        Some(ShadowFragmentRole::Recomputed)
    );
    // Fragment 0 keeps the `Materialize` of the view; the aggregation moved below it.
    assert_eq!(shadow_role(&shadow, 0), None);
    assert!(shadow.low_cut_reads.iter().any(|r| matches!(
        r,
        LowCutRead::RebuiltBelow { cut } if cut.consumer.to_string() == "HashJoin@f1"
    )));
    // The staging table has the format of the table of the view.
    assert!(matches!(
        &shadow.cuts[0].high_cut.stored_copy,
        StoredCopy::ConsumerState { role, .. } if role == "Materialize"
    ));
    assert_eq!(shadow.staging_table.columns.len(), 2);
    let plan = check_shadow_graph(&shadow);
    assert_eq!(
        plan.ops.iter().filter(|op| op.name == "HashAgg").count(),
        2,
        "both aggregations are in the shadow"
    );
}

/// Two filters chained above the exchanges of a join: both cuts fall inside the fragment of the
/// join. The shadow has one staging fragment per high cut; the switch-over rebuilds the fragment
/// of the join once, with both filters replaced by a `Merge` from their producer.
fn join_over_chained_filters(left: i64, right: i64) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s1 = b.scan(T1, 2);
    b.fragment(1, s1);
    let s2 = b.scan(T2, 2);
    b.fragment(2, s2);
    let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
    let x2 = b.exchange(2, 0, DispatcherType::Hash, 2);
    let f1 = b.filter_gt(x1, left);
    let f2 = b.filter_gt(x2, right);
    let join = b.hash_join(f1, f2);
    let mat = b.materialize(join);
    b.fragment(0, mat);
    b.build()
}

/// Checks the rebuilt join fragment 100 of a switch-over with two high cuts into it: both cuts
/// carry the same node, `Materialize <- HashJoin(Merge, Merge)`, each `Merge` reading the
/// producer of its high cut, with the operators above the cuts as in place.
fn check_join_rebuilt_for_two_cuts(plan: &SwitchPlan, old: &PbStreamFragmentGraph) {
    assert_eq!(plan.cuts.len(), 2);
    assert_eq!(plan.consumer_fragments(), vec![100]);
    assert_eq!(plan.rebuilt_consumers().count(), 1);
    let rebuilt = plan.cuts[0].rebuilt_consumer.as_ref().unwrap();
    assert_eq!(
        plan.cuts[1].rebuilt_consumer.as_ref().unwrap().node,
        rebuilt.node
    );
    assert_eq!(rebuilt.fragment_id, 100);
    assert!(rebuilt.upstream_fragments.is_empty());
    assert_eq!(rebuilt.removed_upstream_fragments, vec![101, 102]);
    assert_eq!(
        shape(&rebuilt.node),
        vec!["Materialize", "HashJoin", "Merge", "Merge"]
    );
    let deployed = simulate_deployment(old, Some(&mv_table(4)), 100, 1000);
    let old_node = deployed.fragments[0].actors[0].node.as_ref().unwrap();
    let join = &rebuilt.node.input[0];
    assert_eq!(join.node_body, old_node.input[0].node_body);
    assert_eq!(rebuilt.node.node_body, old_node.node_body);
    let mut producers = vec![];
    for (side, input) in join.input.iter().enumerate() {
        let Some(NodeBody::Merge(merge)) = input.node_body.as_ref() else {
            panic!("input {side} of the join is not a merge");
        };
        assert_eq!(input.fields, old_node.input[0].input[side].fields);
        producers.push(merge.upstream_fragment_id.as_raw_id());
    }
    let mut expected: Vec<u32> = plan.cuts.iter().map(|c| c.producer_fragment).collect();
    producers.sort_unstable();
    expected.sort_unstable();
    assert_eq!(producers, expected);
    // Both scans of the old plan only fed the subtrees below the cuts: they are replaced.
    assert_eq!(plan.replaced_fragments, vec![101, 102]);
    assert!(plan.kept_fragments.is_empty());
    for cut in &plan.cuts {
        assert_eq!(cut.consumer_fragment, 100);
        assert_eq!(cut.high_cut_strategy.r#type(), DispatcherType::Hash);
    }
}

#[test]
fn test_switch_two_high_cuts_inside_one_fragment() {
    let job_table = mv_table(4);
    let old = join_over_chained_filters(10, 10);
    let new = join_over_chained_filters(20, 20);
    let d = diff(&old, &job_table, &new, &job_table);
    assert!(d.is_supported(), "{:?}", d.refusals());
    assert_eq!(d.high_cuts().len(), 2);
    let shadow = d
        .build_shadow(new.clone(), &shadow_options(&job_table))
        .unwrap();
    assert_eq!(shadow.cuts.len(), 2);
    check_shadow_graph(&shadow);
    let plan = plan_switch(&old, &new, &new).unwrap();
    check_join_rebuilt_for_two_cuts(&plan, &old);
    for cut in &plan.cuts {
        assert_eq!(cut.old_producer_fragment, None);
        // A cut inside the fragment is shuffled like its stored copy, the side of the join.
        assert_eq!(cut.high_cut_strategy.dist_key_indices, vec![0]);
    }
}

/// A filter chained above the left exchange of a join and a filter in the scan fragment of its
/// right side: one high cut inside the fragment of the join, one on its edge in place.
fn join_over_chained_and_scan_filters(left: i64, right: i64) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s1 = b.scan(T1, 2);
    b.fragment(1, s1);
    let s2 = b.scan(T2, 2);
    let f2 = b.filter_gt(s2, right);
    b.fragment(2, f2);
    let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
    let x2 = b.exchange(2, 0, DispatcherType::Hash, 2);
    let f1 = b.filter_gt(x1, left);
    let join = b.hash_join(f1, x2);
    let mat = b.materialize(join);
    b.fragment(0, mat);
    b.build()
}

/// The fragment of the join is rebuilt for the cut inside it, and also receives the high cut
/// on the edge from the right filter fragment: its `Merge` from the old filter fragment becomes
/// a `Merge` from the adopted one, with the edge of the new plan.
#[test]
fn test_switch_rebuilt_fragment_also_receives_an_edge_cut() {
    let old = join_over_chained_and_scan_filters(10, 10);
    let new = join_over_chained_and_scan_filters(20, 20);
    let plan = plan_switch(&old, &new, &new).unwrap();
    check_join_rebuilt_for_two_cuts(&plan, &old);
    let inside = plan
        .cuts
        .iter()
        .find(|c| c.old_producer_fragment.is_none())
        .unwrap();
    let edge = plan
        .cuts
        .iter()
        .find(|c| c.old_producer_fragment.is_some())
        .unwrap();
    assert_eq!(edge.old_producer_fragment, Some(102));
    assert_eq!(inside.high_cut_strategy.dist_key_indices, vec![0]);
    // The edge cut keeps the edge of the new plan.
    let shadow = diff(&old, &mv_table(4), &new, &mv_table(4))
        .build_shadow(new.clone(), &shadow_options(&mv_table(4)))
        .unwrap();
    assert!(
        shadow
            .cuts
            .iter()
            .any(|c| c.high_cut_strategy == edge.high_cut_strategy)
    );
}

/// `Materialize <- HashJoin(Exchange f1, Exchange f2)` with `f1 = Filter(c0 > left) <- scan of
/// t1` and `f2 = Filter(c0 > right) <- scan of t2`: both sides of a join filtered in their scan
/// fragments.
fn join_over_two_scan_filters(left: i64, right: i64) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s1 = b.scan(T1, 2);
    let f1 = b.filter_gt(s1, left);
    b.fragment(1, f1);
    let s2 = b.scan(T2, 2);
    let f2 = b.filter_gt(s2, right);
    b.fragment(2, f2);
    let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
    let x2 = b.exchange(2, 0, DispatcherType::Hash, 2);
    let join = b.hash_join(x1, x2);
    let mat = b.materialize(join);
    b.fragment(0, mat);
    b.build()
}

/// Both sides of a join change: two high cuts into the same kept consumer, each with its own
/// staging table. The first one is the table of the shadow job, the second an internal table
/// written by an `Arrange`.
#[test]
fn test_shadow_two_high_cuts_into_one_join() {
    let job_table = mv_table(4);
    let old = join_over_two_scan_filters(10, 10);
    let new = join_over_two_scan_filters(20, 30);
    let d = diff(&old, &job_table, &new, &job_table);
    assert!(d.is_supported(), "{:?}", d.refusals());
    assert_eq!(d.high_cuts().len(), 2);
    let shadow = d.build_shadow(new, &shadow_options(&job_table)).unwrap();
    println!("{}", shadow.explain_lines().join("\n"));
    let plan = check_shadow_graph(&shadow);

    // f1 and f2 of the new plan (local 0 and 1), then one staging fragment per high cut.
    assert!(shadow.insertions.is_empty());
    assert_eq!(shadow.cuts.len(), 2);
    let roles: Vec<_> = shadow.fragments.iter().map(|f| f.role).collect();
    assert_eq!(
        roles,
        vec![
            ShadowFragmentRole::Recomputed,
            ShadowFragmentRole::Recomputed,
            ShadowFragmentRole::Staging,
            ShadowFragmentRole::Staging,
        ]
    );
    let (first, second) = (&shadow.cuts[0], &shadow.cuts[1]);
    assert_eq!(first.consumer_fragment_id, 0);
    assert_eq!(second.consumer_fragment_id, 0);
    assert_ne!(first.producer_fragment_id, second.producer_fragment_id);
    assert_eq!(first.staging_fragment_id, 2);
    assert_eq!(second.staging_fragment_id, 3);
    assert!(has_edge(&shadow.graph, first.producer_fragment_id, 2));
    assert!(has_edge(&shadow.graph, second.producer_fragment_id, 3));
    assert!(shadow.dropped_edges.is_empty());
    let roles: Vec<String> = shadow
        .cuts
        .iter()
        .map(|c| match &c.high_cut.stored_copy {
            StoredCopy::ConsumerState { role, .. } => role.clone(),
            other => panic!("unexpected stored copy {other:?}"),
        })
        .collect();
    assert_eq!(roles, vec!["HashJoinLeft", "HashJoinRight"]);

    // The first staging table is the table of the job.
    assert_eq!(
        first.staging_table.table_type,
        PbTableType::MaterializedView as i32
    );
    assert_eq!(shadow.staging_table.name, first.staging_table.name);
    // The second one is an internal table of the job, written by an `Arrange`, with the
    // layout of the stored copy and a local id of the shadow graph.
    let staging = &second.staging_table;
    assert_eq!(staging.table_type, PbTableType::Internal as i32);
    assert_eq!(staging.pk, second.high_cut.staging_format.pk);
    assert_eq!(
        staging.distribution_key,
        second.high_cut.staging_format.distribution_key
    );
    assert!(staging.id.as_raw_id() < shadow.graph.table_ids_cnt);
    let arrange = shadow.graph.fragments[&FragmentId::new(3)]
        .node
        .as_ref()
        .unwrap();
    let Some(NodeBody::Arrange(node)) = arrange.node_body.as_ref() else {
        panic!("the second staging fragment is not an Arrange: {arrange:?}");
    };
    assert_eq!(node.table.as_ref(), Some(staging));
    assert_eq!(node.distribution_key, vec![0]);
    // The plan graph of the shadow has its root on the table of the job.
    assert_eq!(plan.ops[plan.root].pos.fragment_id, 2);
}

/// `Materialize <- HashJoin(Exchange f4, Exchange f5)`, with `f4 = HashJoin(f1, f2)`,
/// `f5 = HashJoin(f1, f3)`, `f1 = Filter(c0 > threshold) <- scan of t1` and `f2`, `f3` scans of
/// `t2`, `t3`: one filtered stream read by two joins (a CTE read twice).
fn two_joins_over_one_filter(threshold: i64) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s1 = b.scan(T1, 2);
    let f1 = b.filter_gt(s1, threshold);
    b.fragment(1, f1);
    let s2 = b.scan(T2, 2);
    b.fragment(2, s2);
    let s3 = b.scan(T3, 2);
    b.fragment(3, s3);
    let x14 = b.exchange(1, 4, DispatcherType::Hash, 2);
    let x24 = b.exchange(2, 4, DispatcherType::Hash, 2);
    let j4 = b.hash_join(x14, x24);
    b.fragment(4, j4);
    let x15 = b.exchange(1, 5, DispatcherType::Hash, 2);
    let x35 = b.exchange(3, 5, DispatcherType::Hash, 2);
    let j5 = b.hash_join(x15, x35);
    b.fragment(5, j5);
    let x40 = b.exchange(4, 0, DispatcherType::Hash, 4);
    let x50 = b.exchange(5, 0, DispatcherType::Hash, 4);
    let top = b.hash_join(x40, x50);
    let mat = b.materialize(top);
    b.fragment(0, mat);
    b.build()
}

/// The same as the frontend plans a CTE read twice: the shared filter feeds each join through
/// its own `NoOp` fragment, so the two forwarders have the same operators and the same input.
fn two_joins_over_one_forwarded_filter(threshold: i64) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s1 = b.scan(T1, 2);
    let f1 = b.filter_gt(s1, threshold);
    b.fragment(1, f1);
    let s2 = b.scan(T2, 2);
    b.fragment(2, s2);
    let s3 = b.scan(T3, 2);
    b.fragment(3, s3);
    for forwarder in [6, 7] {
        let x = b.exchange(1, forwarder, DispatcherType::NoShuffle, 2);
        let no_op = b.node(NodeBody::NoOp(Default::default()), vec![x], 2);
        b.fragment(forwarder, no_op);
    }
    let x64 = b.exchange(6, 4, DispatcherType::Hash, 2);
    let x24 = b.exchange(2, 4, DispatcherType::Hash, 2);
    let j4 = b.hash_join(x64, x24);
    b.fragment(4, j4);
    let x75 = b.exchange(7, 5, DispatcherType::Hash, 2);
    let x35 = b.exchange(3, 5, DispatcherType::Hash, 2);
    let j5 = b.hash_join(x75, x35);
    b.fragment(5, j5);
    let x40 = b.exchange(4, 0, DispatcherType::Hash, 4);
    let x50 = b.exchange(5, 0, DispatcherType::Hash, 4);
    let top = b.hash_join(x40, x50);
    let mat = b.materialize(top);
    b.fragment(0, mat);
    b.build()
}

/// Two high cuts from identical forwarders: the shadow job in place is recognised although
/// its two forwarders cannot be told apart by their operators.
#[test]
fn test_switch_two_high_cuts_from_identical_forwarders() {
    let job_table = mv_table(8);
    let old = two_joins_over_one_forwarded_filter(10);
    let new = two_joins_over_one_forwarded_filter(20);
    let plan = plan_switch_with(&old, &new, &new, job_table).unwrap();
    assert_eq!(plan.replaced_fragments, vec![101, 106, 107]);
    assert_eq!(plan.consumer_fragments(), vec![104, 105]);
    assert_eq!(plan.cuts.len(), 2);
}

/// Two high cuts into one join: the join keeps running and absorbs a diff on each side, from
/// two reconcile fragments.
#[test]
fn test_switch_two_high_cuts_into_one_join() {
    let old = join_over_two_scan_filters(10, 10);
    let new = join_over_two_scan_filters(20, 30);
    let plan = plan_switch(&old, &new, &new).unwrap();

    assert_eq!(plan.replaced_fragments, vec![101, 102]);
    assert_eq!(plan.kept_fragments, vec![100]);
    assert_eq!(plan.adopted_fragments, vec![200, 201]);
    assert_eq!(plan.cuts.len(), 2);
    assert_eq!(plan.consumer_fragments(), vec![100]);
    assert_eq!(plan.rebuilt_consumers().count(), 0);
    let olds: Vec<_> = plan.cuts.iter().map(|c| c.old_producer_fragment).collect();
    assert_eq!(olds, vec![Some(101), Some(102)]);
    let producers: Vec<_> = plan.cuts.iter().map(|c| c.producer_fragment).collect();
    assert_eq!(producers, vec![200, 201]);
    let stagings: Vec<_> = plan.cuts.iter().map(|c| c.staging_fragment).collect();
    assert_eq!(stagings, vec![202, 203]);
    assert_eq!(plan.staging_fragment(), 202);
    assert_eq!(plan.cuts[0].staging_table_id, STAGING_TABLE_ID);
    // The second staging table is an internal table of the shadow job.
    let second_staging = plan.cuts[1].staging_table_id;
    assert!((2000..STAGING_TABLE_ID).contains(&second_staging));

    // Each reconcile node merges its side of the join with its staging table.
    let deployed = simulate_deployment(&old, Some(&mv_table(4)), 100, 1000);
    let mat = deployed.fragments[0].actors[0].node.as_ref().unwrap();
    let Some(NodeBody::HashJoin(join)) = mat.input[0].node_body.as_ref() else {
        panic!("the materialize reads the join");
    };
    let sides = [
        join.left_table.as_ref().unwrap().id.as_raw_id(),
        join.right_table.as_ref().unwrap().id.as_raw_id(),
    ];
    for (cut, side) in plan.cuts.iter().zip_eq_fast(sides) {
        assert_eq!(cut.stored_copy_table_id, side);
        let Some(NodeBody::Reconcile(reconcile)) = cut.reconcile_node.node_body.as_ref() else {
            panic!("not a reconcile node");
        };
        let tables = |side: &Option<risingwave_pb::stream_plan::ReconcileSide>| {
            side.as_ref()
                .unwrap()
                .table_desc
                .as_ref()
                .unwrap()
                .table_id
                .as_raw_id()
        };
        assert_eq!(tables(&reconcile.old_copy), side);
        assert_eq!(tables(&reconcile.new_copy), cut.staging_table_id);
        let Some(NodeBody::Merge(merge)) = cut.reconcile_node.input[0].node_body.as_ref() else {
            panic!("the reconcile reads an exchange");
        };
        assert_eq!(
            merge.upstream_fragment_id.as_raw_id(),
            cut.producer_fragment
        );
    }
    // Both staging tables are dropped with the old scan tables.
    assert!(plan.dropped_state_table_ids.contains(&STAGING_TABLE_ID));
    assert!(plan.dropped_state_table_ids.contains(&second_staging));
    assert_eq!(plan.dropped_state_table_ids.len(), 4);
    assert_eq!(plan.adopted_state_table_ids.len(), 2);
}

/// One recomputed producer read by two kept joins: two high cuts from the same adopted
/// producer, whose fragment in place fed both joins and is replaced.
#[test]
fn test_switch_two_high_cuts_from_one_producer() {
    let job_table = mv_table(8);
    let old = two_joins_over_one_filter(10);
    let new = two_joins_over_one_filter(20);
    let d = diff(&old, &job_table, &new, &job_table);
    assert!(d.is_supported(), "{:?}", d.refusals());
    assert_eq!(d.high_cuts().len(), 2);
    let plan = plan_switch_with(&old, &new, &new, job_table).unwrap();

    assert_eq!(plan.replaced_fragments, vec![101]);
    assert_eq!(plan.kept_fragments, vec![100, 102, 103, 104, 105]);
    assert_eq!(plan.adopted_fragments, vec![200]);
    assert_eq!(plan.consumer_fragments(), vec![104, 105]);
    for cut in &plan.cuts {
        assert_eq!(cut.producer_fragment, 200);
        assert_eq!(cut.old_producer_fragment, Some(101));
        assert!(cut.rebuilt_consumer.is_none());
    }
    assert_ne!(plan.cuts[0].staging_fragment, plan.cuts[1].staging_fragment);
}

/// Two high cuts under a join, then a shared producer read by two joins, altered several times
/// in a row: after each switch-over, the fragments in place match the plan of the definition.
#[test]
fn test_successive_alterations_with_several_high_cuts() {
    let switches = alter_successively(
        &[
            join_over_two_scan_filters(10, 10),
            join_over_two_scan_filters(20, 30),
            join_over_two_scan_filters(20, 40),
            join_over_two_scan_filters(5, 5),
        ],
        &mv_table(4),
    );
    assert_eq!(switches[0].cuts.len(), 2);
    assert_eq!(switches[1].cuts.len(), 1);
    assert_eq!(switches[2].cuts.len(), 2);

    let switches = alter_successively(
        &[
            two_joins_over_one_filter(10),
            two_joins_over_one_filter(20),
            two_joins_over_one_filter(5),
        ],
        &mv_table(8),
    );
    assert!(switches.iter().all(|s| s.cuts.len() == 2));
}

/// An unchanged plan has no shadow.
#[test]
fn test_shadow_refuses_unchanged_plan() {
    let job_table = mv_table(4);
    let new = join_over_filter(10);
    let d = diff(&join_over_filter(10), &job_table, &new, &job_table);
    let err = d
        .build_shadow(new, &shadow_options(&job_table))
        .unwrap_err();
    assert!(err.0.contains("nothing to recompute"), "{err}");
}

#[test]
fn test_staging_table_catalog() {
    let job_table = PbTable {
        schema_id: 3.into(),
        database_id: 4.into(),
        owner: 5.into(),
        create_type: risingwave_pb::catalog::PbCreateType::Background as i32,
        ..mv_table(3)
    };
    let mut format = table(9, 3, &[1, 0]);
    format.distribution_key = vec![1];
    format.dist_key_in_pk = vec![0];
    format.read_prefix_len_hint = 1;
    // Internal tables may repeat a column name.
    format.columns[2].column_desc.as_mut().unwrap().name = "c0".to_owned();
    let options = shadow_options(&job_table);

    let staging = staging_table_catalog(&format, &fields(3), &[1], &options).unwrap();
    assert!(staging.id.is_placeholder());
    assert_eq!(staging.name, options.name);
    assert_eq!(staging.definition, options.definition);
    assert_eq!(
        (staging.schema_id, staging.database_id, staging.owner),
        (job_table.schema_id, job_table.database_id, job_table.owner)
    );
    assert_eq!(staging.create_type, job_table.create_type);
    assert_eq!(staging.table_type, PbTableType::MaterializedView as i32);
    assert_eq!(staging.pk, format.pk);
    assert_eq!(staging.distribution_key, vec![1]);
    assert_eq!(staging.dist_key_in_pk, vec![0]);
    assert_eq!(staging.read_prefix_len_hint, 1);
    assert_eq!(staging.value_indices, format.value_indices);
    assert_eq!(staging.stream_key, vec![1]);
    let names: Vec<_> = staging
        .columns
        .iter()
        .map(|c| c.column_desc.as_ref().unwrap().name.clone())
        .collect();
    assert_eq!(names, vec!["c0", "c1", "c0_1"]);
    let ids: Vec<_> = staging
        .columns
        .iter()
        .map(|c| c.column_desc.as_ref().unwrap().column_id)
        .collect();
    assert_eq!(ids, vec![0, 1, 2]);

    // The producer must output the columns of the stored copy.
    let err = staging_table_catalog(&format, &fields(2), &[0], &options).unwrap_err();
    assert!(err.0.contains("3 columns"), "{err}");
    let mut other_types = fields(3);
    other_types[1].data_type = Some(PbDataType {
        type_name: TypeName::Varchar as i32,
        is_nullable: true,
        ..Default::default()
    });
    let err = staging_table_catalog(&format, &other_types, &[0], &options).unwrap_err();
    assert!(err.0.contains("column 1"), "{err}");
}

#[test]
fn test_relocate_after_insertions() {
    let insertions = vec![
        (
            NoShuffleInsertion {
                fragment_id: 0,
                consumer_path: vec![0],
                input: 1,
            },
            7,
        ),
        (
            NoShuffleInsertion {
                fragment_id: 0,
                consumer_path: vec![0, 1, 0],
                input: 0,
            },
            8,
        ),
    ];
    let pos = |fragment_id, path: &[u32]| OperatorPos {
        fragment_id,
        path: path.to_vec(),
    };
    assert_eq!(relocate(&insertions, &pos(0, &[0])), pos(0, &[0]));
    assert_eq!(relocate(&insertions, &pos(0, &[0, 1])), pos(7, &[]));
    assert_eq!(relocate(&insertions, &pos(0, &[0, 1, 0])), pos(7, &[0]));
    assert_eq!(
        relocate(&insertions, &pos(0, &[0, 1, 0, 0, 1])),
        pos(8, &[1])
    );
    assert_eq!(relocate(&insertions, &pos(1, &[0, 1])), pos(1, &[0, 1]));
}

// ---------------------------------------------------------------------------------------------
// Switch-over
// ---------------------------------------------------------------------------------------------

/// The join of section 5.4 with the filter in the scan fragment of `t2`, as the planner builds
/// it: the high cut is the hash exchange from the scan fragment to the join.
///
/// - f0: `Materialize <- HashJoin(Exchange f1, Exchange f2)`
/// - f1: `HashAgg <- Exchange f3`
/// - f2: `Filter(x > threshold) <- scan of t2`
/// - f3: scan of `t1`
fn join_over_scan_filter(threshold: i64) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s1 = b.scan(T1, 2);
    b.fragment(3, s1);
    let x3 = b.exchange(3, 1, DispatcherType::Hash, 2);
    let agg = b.hash_agg(x3, None);
    b.fragment(1, agg);
    let s2 = b.scan(T2, 2);
    let filter = b.filter_gt(s2, threshold);
    b.fragment(2, filter);
    let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
    let x2 = b.exchange(2, 0, DispatcherType::Hash, 2);
    let join = b.hash_join(x1, x2);
    let mat = b.materialize(join);
    b.fragment(0, mat);
    b.build()
}

const SHADOW_FRAGMENT_BASE: u32 = 200;
const STAGING_TABLE_ID: u32 = 2999;

/// Deploys the shadow job as the meta service would: fragments `200 + local id`, internal
/// tables `2000 + local id`, staging table `2999`.
fn deploy_shadow(
    shadow: &ShadowPlan,
) -> risingwave_pb::meta::list_table_fragments_response::TableFragmentInfo {
    let mut staging = shadow.staging_table.clone();
    staging.id = TableId::new(STAGING_TABLE_ID);
    staging.maybe_vnode_count = Some(256);
    simulate_deployment(&shadow.graph, Some(&staging), SHADOW_FRAGMENT_BASE, 2000)
}

/// Plans the switch from `old` to `new`, with a shadow job built from `shadow_of` (normally
/// `new`).
fn plan_switch(
    old: &PbStreamFragmentGraph,
    new: &PbStreamFragmentGraph,
    shadow_of: &PbStreamFragmentGraph,
) -> std::result::Result<SwitchPlan, ShadowRefusal> {
    plan_switch_with(old, new, shadow_of, mv_table(4))
}

/// [`plan_switch`] for a view whose table is `job_table`.
fn plan_switch_with(
    old: &PbStreamFragmentGraph,
    new: &PbStreamFragmentGraph,
    shadow_of: &PbStreamFragmentGraph,
    job_table: PbTable,
) -> std::result::Result<SwitchPlan, ShadowRefusal> {
    let deployed = simulate_deployment(old, Some(&job_table), 100, 1000);
    let shadow_diff = diff(old, &job_table, shadow_of, &job_table);
    let shadow = shadow_diff.build_shadow(shadow_of.clone(), &shadow_options(&job_table))?;
    let shadow_job = deploy_shadow(&shadow);
    let plan = AlterPlanDiff::plan_switch(
        &deployed,
        &shadow_job,
        new.clone(),
        &shadow_options(&job_table),
    );
    if let Ok(plan) = &plan {
        println!("{}", plan.explain_lines().join("\n"));
    }
    plan
}

/// Section 5.4 with the filter in the scan fragment: the scan fragment is replaced by the
/// shadow's, the join and everything else keep running, and the reconcile node merges the right
/// side of the join with the staging table.
#[test]
fn test_switch_filter_change_under_hash_join() {
    let old = join_over_scan_filter(10);
    let new = join_over_scan_filter(20);
    let plan = plan_switch(&old, &new, &new).unwrap();

    assert_eq!(plan.replaced_fragments, vec![102]);
    assert_eq!(plan.kept_fragments, vec![100, 101, 103]);
    assert_eq!(plan.cuts[0].consumer_fragment, 100);
    assert_eq!(plan.cuts[0].old_producer_fragment, Some(102));
    assert!(plan.cuts[0].rebuilt_consumer.is_none());
    // Shadow: the scan and filter (local 0), the staging fragment (local 1).
    assert_eq!(plan.adopted_fragments, vec![200]);
    assert_eq!(plan.cuts[0].producer_fragment, 200);
    assert_eq!(plan.cuts[0].staging_fragment, 201);
    assert_eq!(plan.cuts[0].staging_table_id, STAGING_TABLE_ID);
    assert_eq!(
        plan.cuts[0].high_cut_strategy.r#type(),
        DispatcherType::Hash
    );
    assert_eq!(plan.cuts[0].high_cut_strategy.dist_key_indices, vec![0]);
    assert_eq!(plan.cuts[0].staging_strategy.r#type(), DispatcherType::Hash);
    assert_eq!(plan.cuts[0].staging_strategy.dist_key_indices, vec![0]);

    // The stored copy is the right side of the join in place.
    let deployed = simulate_deployment(&old, Some(&mv_table(4)), 100, 1000);
    let join_node = deployed.fragments[0].actors[0].node.as_ref().unwrap();
    let Some(NodeBody::Materialize(_)) = join_node.node_body.as_ref() else {
        panic!("fragment 100 is the materialize fragment");
    };
    let Some(NodeBody::HashJoin(join)) = join_node.input[0].node_body.as_ref() else {
        panic!("the materialize reads the join");
    };
    let right_table_id = join.right_table.as_ref().unwrap().id.as_raw_id();
    assert_eq!(plan.cuts[0].stored_copy_table_id, right_table_id);

    // The reconcile node reads the exchange from the producer.
    let node = &plan.cuts[0].reconcile_node;
    let Some(NodeBody::Reconcile(reconcile)) = node.node_body.as_ref() else {
        panic!("not a reconcile node: {node:?}");
    };
    assert!(reconcile.merge_at_first_barrier);
    let old_copy = reconcile.old_copy.as_ref().unwrap();
    let new_copy = reconcile.new_copy.as_ref().unwrap();
    assert_eq!(
        old_copy.table_desc.as_ref().unwrap().table_id.as_raw_id(),
        right_table_id
    );
    assert_eq!(
        new_copy.table_desc.as_ref().unwrap().table_id.as_raw_id(),
        STAGING_TABLE_ID
    );
    assert_eq!(old_copy.column_ids, vec![0, 1]);
    assert_eq!(old_copy.output_indices, vec![0, 1]);
    assert_eq!(new_copy.output_indices, vec![0, 1]);
    assert_eq!(node.input.len(), 1);
    let Some(NodeBody::Merge(merge)) = node.input[0].node_body.as_ref() else {
        panic!("the reconcile reads an exchange");
    };
    assert_eq!(
        merge.upstream_fragment_id.as_raw_id(),
        plan.cuts[0].producer_fragment
    );
    assert_eq!(node.fields.len(), 2);

    // The state table of the old scan and the staging table are dropped; the state table of
    // the shadow's scan is adopted.
    let old_scan_table = deployed.fragments[2].actors[0].node.as_ref().unwrap().input[0]
        .node_body
        .as_ref()
        .map(|b| match b {
            NodeBody::StreamScan(scan) => scan.state_table.as_ref().unwrap().id.as_raw_id(),
            other => panic!("unexpected {other:?}"),
        })
        .unwrap();
    assert_eq!(
        plan.dropped_state_table_ids,
        vec![old_scan_table, STAGING_TABLE_ID]
    );
    assert_eq!(plan.adopted_state_table_ids.len(), 1);
    assert!(plan.adopted_state_table_ids[0] >= 2000);
}

/// The switch-over checks that the shadow job in place is the shadow of the definition: a
/// shadow built for another threshold is refused.
#[test]
fn test_switch_refuses_shadow_of_another_definition() {
    let old = join_over_scan_filter(10);
    let err =
        plan_switch(&old, &join_over_scan_filter(30), &join_over_scan_filter(20)).unwrap_err();
    assert!(err.0.contains("not the shadow of this definition"), "{err}");
}

/// The join of section 5.4 with the filter chained in the join fragment: the cut needs a
/// `NoShuffle` insertion in the fragment of the join, whose kept part (join and materialize) is
/// rebuilt with new actors over the same state tables, reading the producer through a hash
/// exchange on the distribution key of the right side of the join.
#[test]
fn test_switch_rebuilds_split_consumer() {
    let old = join_over_filter(10);
    let new = join_over_filter(20);
    let plan = plan_switch(&old, &new, &new).unwrap();

    // f0 (join) is rebuilt, f2 (scan of t2) is replaced, f1 and f3 are kept.
    assert_eq!(plan.cuts[0].consumer_fragment, 100);
    assert_eq!(plan.replaced_fragments, vec![102]);
    assert_eq!(plan.kept_fragments, vec![101, 103]);
    assert_eq!(plan.cuts[0].old_producer_fragment, None);
    let rebuilt = plan.cuts[0].rebuilt_consumer.as_ref().unwrap();
    assert_eq!(rebuilt.fragment_id, 100);
    assert_eq!(rebuilt.upstream_fragments, vec![101]);
    let mut mview = FragmentTypeMask::empty();
    mview.add(FragmentTypeFlag::Mview);
    assert_eq!(rebuilt.fragment_type_mask, u32::from(mview));

    // The cut becomes a hash exchange on the join key of the right side.
    assert_eq!(
        plan.cuts[0].high_cut_strategy.r#type(),
        DispatcherType::Hash
    );
    assert_eq!(plan.cuts[0].high_cut_strategy.dist_key_indices, vec![0]);
    assert_eq!(plan.cuts[0].staging_strategy.dist_key_indices, vec![0]);

    // The rebuilt node: materialize <- join(merge f1, merge producer), same tables as in place.
    let deployed = simulate_deployment(&old, Some(&mv_table(4)), 100, 1000);
    let old_node = deployed.fragments[0].actors[0].node.as_ref().unwrap();
    let node = &rebuilt.node;
    assert_eq!(
        shape(node),
        vec!["Materialize", "HashJoin", "Merge", "Merge"]
    );
    let join = &node.input[0];
    let Some(NodeBody::Merge(right)) = join.input[1].node_body.as_ref() else {
        panic!("the right input of the join is not a merge");
    };
    assert_eq!(
        right.upstream_fragment_id.as_raw_id(),
        plan.cuts[0].producer_fragment
    );
    assert_eq!(right.upstream_dispatcher_type(), DispatcherType::Hash);
    assert_eq!(join.input[1].fields, old_node.input[0].input[1].fields);
    assert_eq!(join.input[0], old_node.input[0].input[0]);
    assert_eq!(join.node_body, old_node.input[0].node_body);
    assert_eq!(node.node_body, old_node.node_body);

    // The stored copy is the right side of the join, which stays; the scan state of the old
    // fragment f2 and the staging table are dropped (the filter had no table).
    let Some(NodeBody::HashJoin(join_body)) = join.node_body.as_ref() else {
        panic!("not a join");
    };
    assert_eq!(
        plan.cuts[0].stored_copy_table_id,
        join_body.right_table.as_ref().unwrap().id.as_raw_id()
    );
    assert_eq!(plan.dropped_state_table_ids.len(), 2);
    assert!(plan.dropped_state_table_ids.contains(&STAGING_TABLE_ID));
}

/// A filter chained directly under the `Materialize`: the materialize fragment is rebuilt, its
/// table is the stored copy and stays.
#[test]
fn test_switch_rebuilds_materialize_over_filter() {
    fn plan(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s = b.scan(T1, 4);
        b.fragment(1, s);
        let x = b.exchange(1, 0, DispatcherType::Hash, 4);
        let filter = b.filter_gt(x, threshold);
        let mat = b.materialize(filter);
        b.fragment(0, mat);
        b.build()
    }
    let switch = plan_switch(&plan(10), &plan(20), &plan(20)).unwrap();
    assert_eq!(switch.cuts[0].consumer_fragment, 100);
    assert_eq!(switch.replaced_fragments, vec![101]);
    assert!(switch.kept_fragments.is_empty());
    let rebuilt = switch.cuts[0].rebuilt_consumer.as_ref().unwrap();
    assert_eq!(shape(&rebuilt.node), vec!["Materialize", "Merge"]);
    assert_eq!(rebuilt.node.input[0].identity, CHAIN_MERGE_IDENTITY);
    assert!(rebuilt.upstream_fragments.is_empty());
    assert_eq!(switch.cuts[0].stored_copy_table_id, MV_TABLE_ID);
    assert_eq!(
        switch.cuts[0].high_cut_strategy.r#type(),
        DispatcherType::Hash
    );
}

/// An aggregation change with its projection chained above it in the materialize fragment:
/// the high cut is the result table of the aggregation (producer side), dropped after the
/// reconciliation; the projection and the materialize are rebuilt.
#[test]
fn test_switch_rebuilds_projection_over_aggregate() {
    let switch = plan_switch_with(
        &agg_cut_on_producer_plan(None),
        &agg_cut_on_producer_plan(Some(5)),
        &agg_cut_on_producer_plan(Some(5)),
        mv_table(2),
    )
    .unwrap();
    assert_eq!(switch.cuts[0].consumer_fragment, 100);
    assert_eq!(switch.replaced_fragments, vec![101]);
    let rebuilt = switch.cuts[0].rebuilt_consumer.as_ref().unwrap();
    assert_eq!(
        shape(&rebuilt.node),
        vec!["Materialize", "Project", "Merge"]
    );
    // The old aggregation result table is the stored copy, dropped with the old scan state
    // and the staging table.
    assert!(
        switch
            .dropped_state_table_ids
            .contains(&switch.cuts[0].stored_copy_table_id)
    );
    assert_eq!(switch.dropped_state_table_ids.len(), 3);
}

/// After a switch-over that rebuilt the materialize fragment, the view in place has a hash
/// exchange, marked as replacing a chain, where the plan chains the filter under the
/// materialize. The same definition is an unchanged plan, and a new filter change can be
/// switched again.
#[test]
fn test_switched_chain_matches_plan() {
    fn chained(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s = b.scan(T1, 4);
        let filter = b.filter_gt(s, threshold);
        let mat = b.materialize(filter);
        b.fragment(0, mat);
        b.build()
    }
    // As left by the switch-over: materialize <- hash exchange <- filter <- scan.
    fn switched(
        threshold: i64,
    ) -> risingwave_pb::meta::list_table_fragments_response::TableFragmentInfo {
        let mut b = Builder::default();
        let s = b.scan(T1, 4);
        let filter = b.filter_gt(s, threshold);
        b.fragment(1, filter);
        let x = b.exchange(1, 0, DispatcherType::Hash, 4);
        let mat = b.materialize(x);
        b.fragment(0, mat);
        let mut deployed = simulate_deployment(&b.build(), Some(&mv_table(4)), 100, 1000);
        for fragment in &mut deployed.fragments {
            for actor in &mut fragment.actors {
                let node = actor.node.as_mut().unwrap();
                if let Some(NodeBody::Materialize(_)) = node.node_body.as_ref() {
                    node.input[0].identity = CHAIN_MERGE_IDENTITY.to_owned();
                }
            }
        }
        deployed
    }
    let in_place = switched(10);
    let old = PlanGraph::from_table_fragment_info(&in_place).unwrap();

    let same = PlanGraph::from_fragment_graph(&chained(10), Some(&mv_table(4))).unwrap();
    let d = AlterPlanDiff::compute(&old, &same);
    assert!(d.is_unchanged(), "{}", d.explain_lines().join("\n"));

    let changed = PlanGraph::from_fragment_graph(&chained(20), Some(&mv_table(4))).unwrap();
    let d = AlterPlanDiff::compute(&old, &changed);
    assert!(d.is_supported(), "{}", d.explain_lines().join("\n"));
    assert_eq!(d.high_cuts().len(), 1);
    assert_eq!(d.high_cuts()[0].consumer.to_string(), "Materialize@f0");

    // Without the mark, the hash exchange differs from the chain: the output of the view
    // changes and the alteration is refused.
    let mut unmarked = in_place.clone();
    for fragment in &mut unmarked.fragments {
        for actor in &mut fragment.actors {
            let node = actor.node.as_mut().unwrap();
            if let Some(NodeBody::Materialize(_)) = node.node_body.as_ref() {
                node.input[0].identity = "MergeExecutor".to_owned();
            }
        }
    }
    let old = PlanGraph::from_table_fragment_info(&unmarked).unwrap();
    assert!(!AlterPlanDiff::compute(&old, &same).is_unchanged());

    // The switch of the new change rebuilds the materialize fragment again, reading the new
    // filter through an exchange marked again.
    let shadow_diff = AlterPlanDiff::compute(
        &PlanGraph::from_table_fragment_info(&in_place).unwrap(),
        &changed,
    );
    let shadow = shadow_diff
        .build_shadow(chained(20), &shadow_options(&mv_table(4)))
        .unwrap();
    let plan = AlterPlanDiff::plan_switch(
        &in_place,
        &deploy_shadow(&shadow),
        chained(20),
        &shadow_options(&mv_table(4)),
    )
    .unwrap();
    assert_eq!(plan.cuts[0].consumer_fragment, 100);
    assert_eq!(plan.cuts[0].old_producer_fragment, Some(101));
    let rebuilt = plan.cuts[0].rebuilt_consumer.as_ref().unwrap();
    assert_eq!(rebuilt.node.input[0].identity, CHAIN_MERGE_IDENTITY);
}

/// An operator that the switch-over cannot recreate (here a `Changelog`) kept above the cut
/// in the rebuilt fragment: refused.
#[test]
fn test_switch_refuses_rebuilding_unsupported_operator() {
    fn plan(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s1 = b.scan(T1, 2);
        b.fragment(1, s1);
        let s2 = b.scan(T2, 2);
        b.fragment(2, s2);
        let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
        let x2 = b.exchange(2, 0, DispatcherType::Hash, 2);
        let filter = b.filter_gt(x2, threshold);
        let join = b.hash_join(x1, filter);
        let changelog = b.node(NodeBody::Changelog(Box::default()), vec![join], 4);
        let mat = b.materialize(changelog);
        b.fragment(0, mat);
        b.build()
    }
    let err = plan_switch(&plan(10), &plan(20), &plan(20)).unwrap_err();
    assert!(err.0.contains("Changelog"), "{err}");
}

/// An aggregation change under a join, with a hash exchange between them: the aggregation and
/// the scan it reads are recomputed, the join absorbs the diff on its left side.
#[test]
fn test_switch_aggregate_change_under_join() {
    fn plan(agg_filter: Option<i64>) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s1 = b.scan(T1, 2);
        b.fragment(3, s1);
        let x3 = b.exchange(3, 1, DispatcherType::Hash, 2);
        let agg = b.hash_agg(x3, agg_filter);
        b.fragment(1, agg);
        let s2 = b.scan(T2, 2);
        let filter = b.filter_gt(s2, 10);
        b.fragment(2, filter);
        let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
        let x2 = b.exchange(2, 0, DispatcherType::Hash, 2);
        let join = b.hash_join(x1, x2);
        let mat = b.materialize(join);
        b.fragment(0, mat);
        b.build()
    }
    let switch = plan_switch(&plan(None), &plan(Some(0)), &plan(Some(0))).unwrap();
    assert_eq!(switch.replaced_fragments, vec![101, 103]);
    assert_eq!(switch.kept_fragments, vec![100, 102]);
    assert_eq!(switch.cuts[0].consumer_fragment, 100);
    assert_eq!(switch.cuts[0].old_producer_fragment, Some(101));
    assert!(switch.cuts[0].rebuilt_consumer.is_none());
    assert_eq!(switch.adopted_fragments.len(), 2);
    assert!(
        switch
            .adopted_fragments
            .contains(&switch.producer_fragment())
    );
    assert!(
        !switch
            .adopted_fragments
            .contains(&switch.staging_fragment())
    );
    // The old aggregation's state, the old scan's state and the staging table are dropped.
    assert_eq!(switch.dropped_state_table_ids.len(), 3);
    assert_eq!(switch.adopted_state_table_ids.len(), 2);
}

/// Operators downstream of the high cut that would hold the switch epoch in memory, or drop
/// corrections, are refused.
#[test]
fn test_downstream_refusal() {
    let mut b = Builder::default();
    let s = b.scan(T1, 2);
    let filter = b.filter_gt(s, 1);
    let join = {
        let x = b.exchange(1, 0, DispatcherType::Hash, 2);
        b.hash_join(x, filter)
    };
    assert_eq!(downstream_refusal(&join), None);

    let mut cleaned = b.table(2, &[0]);
    cleaned.retention_seconds = Some(10);
    let agg = b.node(
        NodeBody::HashAgg(Box::new(HashAggNode {
            group_key: vec![0],
            intermediate_state_table: Some(cleaned),
            ..Default::default()
        })),
        vec![],
        2,
    );
    assert!(downstream_refusal(&agg).unwrap().contains("TTL"));

    let eowc = b.node(
        NodeBody::HashAgg(Box::new(HashAggNode {
            group_key: vec![0],
            emit_on_window_close: true,
            ..Default::default()
        })),
        vec![],
        2,
    );
    assert!(downstream_refusal(&eowc).is_some());

    let sink = |downstream_pk: Vec<u32>,
                force: bool,
                sink_type: risingwave_pb::catalog::PbSinkType| {
        let mut properties = std::collections::BTreeMap::new();
        if force {
            properties.insert("force_compaction".to_owned(), "true".to_owned());
        }
        // A decoupled sink, so that only the reordering decides here (the delivery is
        // checked by `test_sink_delivery`).
        properties.insert("connector".to_owned(), "kafka".to_owned());
        StreamNode {
            stream_key: vec![0],
            node_body: Some(NodeBody::Sink(Box::new(
                risingwave_pb::stream_plan::SinkNode {
                    sink_desc: Some(risingwave_pb::stream_plan::SinkDesc {
                        name: "s".to_owned(),
                        downstream_pk,
                        properties: properties.into_iter().collect(),
                        sink_type: sink_type as i32,
                        ..Default::default()
                    }),
                    log_store_type: risingwave_pb::stream_plan::SinkLogStoreType::KvLogStore as i32,
                    ..Default::default()
                },
            ))),
            ..Default::default()
        }
    };
    use risingwave_pb::catalog::PbSinkType;
    assert_eq!(
        downstream_refusal(&sink(vec![], false, PbSinkType::AppendOnly)),
        None
    );
    assert_eq!(
        downstream_refusal(&sink(vec![0], false, PbSinkType::Upsert)),
        None
    );
    assert!(downstream_refusal(&sink(vec![1], false, PbSinkType::Upsert)).is_some());
    assert!(downstream_refusal(&sink(vec![0], true, PbSinkType::Upsert)).is_some());
    assert!(downstream_refusal(&sink(vec![], false, PbSinkType::Retract)).is_some());
    // An append-only sink that drops deletes buffers the epoch with `force_compaction` only.
    #[expect(deprecated)]
    let force_append_only = PbSinkType::ForceAppendOnly;
    assert_eq!(
        downstream_refusal(&sink(vec![], false, force_append_only)),
        None
    );
    assert!(
        downstream_refusal(&sink(vec![], true, force_append_only))
            .unwrap()
            .contains("force_append_only with force_compaction")
    );
    let mut ignore_delete = sink(vec![], true, PbSinkType::AppendOnly);
    if let Some(NodeBody::Sink(s)) = ignore_delete.node_body.as_mut() {
        s.sink_desc.as_mut().unwrap().raw_ignore_delete = true;
    }
    assert!(downstream_refusal(&ignore_delete).is_some());
    // A real append-only input has nothing to retract: `force_compaction` buffers nothing.
    assert_eq!(
        downstream_refusal(&sink(vec![], true, PbSinkType::AppendOnly)),
        None
    );
}

/// Section 5.3 within one job: the shadow rebuilds the sales aggregation and its scan below the
/// low cut on the right state of the join. The fragments in place of the aggregation and of its
/// scan only fed the old join: they are replaced, and the view adopts the shadow's copies.
#[test]
fn test_switch_adopts_fragments_rebuilt_below_low_cut() {
    let switch = plan_switch_with(
        &key_change_left_of_join_plan(false),
        &key_change_left_of_join_plan(true),
        &key_change_left_of_join_plan(true),
        mv_table(2),
    )
    .unwrap();
    // The join (f1), the clients scan (f2), the sales aggregation (f3) and its scan (f4) are
    // replaced; the materialize fragment is rebuilt above the cut.
    assert_eq!(switch.replaced_fragments, vec![101, 102, 103, 104]);
    assert!(switch.kept_fragments.is_empty());
    assert!(switch.duplicated_fragments.is_empty());
    assert_eq!(switch.cuts[0].consumer_fragment, 100);
    assert!(switch.cuts[0].rebuilt_consumer.is_some());
    // Every fragment of the shadow job but the staging fragment is adopted: the aggregation
    // above the join, the join, the clients scan, and the two rebuilt sales fragments.
    assert_eq!(switch.adopted_fragments.len(), 5);
    assert!(
        !switch
            .adopted_fragments
            .contains(&switch.staging_fragment())
    );
    // The state tables of the replaced fragments, the old aggregation above the join (below
    // the cut, in the rebuilt fragment) and the staging table are dropped.
    assert!(switch.dropped_state_table_ids.contains(&STAGING_TABLE_ID));
    for table in &switch.adopted_state_table_ids {
        assert!(
            *table >= 2000,
            "adopted table {table} is not a shadow table"
        );
        assert!(!switch.dropped_state_table_ids.contains(table));
    }
}

/// The new plan of section 5.3 where the sales aggregation also feeds the outer join of the
/// view: the inner join changes, the outer join absorbs the diff on its left side, and keeps
/// reading the aggregation in place on its right side.
fn shared_aggregate_plan(left_has_extra_column: bool) -> PbStreamFragmentGraph {
    shared_aggregate_plan_with(left_has_extra_column, false)
}

/// [`shared_aggregate_plan`], with a projection chained above the aggregation if
/// `project_over_agg`, as the planner puts it.
fn shared_aggregate_plan_with(
    left_has_extra_column: bool,
    project_over_agg: bool,
) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    // f4: scan "ventes"; f3: aggregation by region, read by both joins.
    let s_sales = b.scan(T2, 2);
    b.fragment(4, s_sales);
    let x4 = b.exchange(4, 3, DispatcherType::Hash, 2);
    let mut sales_agg = b.hash_agg(x4, None);
    if project_over_agg {
        sales_agg = b.project(sales_agg, vec![input_ref(0), input_ref(1)]);
    }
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
    // f1: inner join, with the same output in both versions.
    let ncols_left = if left_has_extra_column { 3 } else { 2 };
    let x2 = b.exchange(2, 1, DispatcherType::Hash, ncols_left);
    let x3 = b.exchange(3, 1, DispatcherType::Hash, 2);
    let mut join = b.hash_join(x2, x3);
    if let Some(NodeBody::HashJoin(j)) = join.node_body.as_mut() {
        j.output_indices = vec![0, 1];
    }
    join.fields = fields(2);
    b.fragment(1, join);
    // f0: outer join of the inner join with the aggregation, then the materialized view.
    let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
    let x3_outer = b.exchange(3, 0, DispatcherType::Hash, 2);
    let outer = b.hash_join(x1, x3_outer);
    let mat = b.materialize(outer);
    b.fragment(0, mat);
    b.build()
}

/// The fragments rebuilt below the low cut also feed a kept fragment (`dropped_edges`): their
/// fragments in place keep running for it, next to the adopted copies, which feed the adopted
/// join.
#[test]
fn test_switch_duplicates_rebuilt_fragments_feeding_kept_ones() {
    let new = shared_aggregate_plan(true);
    let job_table = mv_table(4);
    let d = diff(&shared_aggregate_plan(false), &job_table, &new, &job_table);
    let shadow = d
        .build_shadow(new.clone(), &shadow_options(&job_table))
        .unwrap();
    assert!(!shadow.dropped_edges.is_empty(), "{:?}", shadow.fragments);

    let switch = plan_switch(&shared_aggregate_plan(false), &new, &new).unwrap();
    assert_eq!(switch.replaced_fragments, vec![101, 102]);
    assert_eq!(switch.kept_fragments, vec![100, 103, 104]);
    assert_eq!(switch.duplicated_fragments, vec![103, 104]);
    assert_eq!(switch.cuts[0].consumer_fragment, 100);
    assert_eq!(switch.cuts[0].old_producer_fragment, Some(101));
    assert!(switch.cuts[0].rebuilt_consumer.is_none());
    // The join, the clients scan and the copies of the sales fragments are adopted.
    assert_eq!(switch.adopted_fragments.len(), 4);
}

/// The same with a projection chained above the shared aggregation: the projection is rebuilt
/// for the new join (its output is not stored) and the aggregation below the low cut, so the
/// fragment in place of both is split in the shadow. It also feeds the outer join: it keeps
/// running next to the adopted copies.
#[test]
fn test_switch_duplicates_split_fragment_feeding_kept_ones() {
    let old = shared_aggregate_plan_with(false, true);
    let new = shared_aggregate_plan_with(true, true);
    let switch = plan_switch(&old, &new, &new).unwrap();
    assert_eq!(switch.replaced_fragments, vec![101, 102]);
    assert_eq!(switch.kept_fragments, vec![100, 103, 104]);
    assert_eq!(switch.duplicated_fragments, vec![103, 104]);
    assert_eq!(switch.cuts[0].consumer_fragment, 100);
    assert_eq!(switch.cuts[0].old_producer_fragment, Some(101));
}

/// The dry run plans the switch-over against the shadow job as it would be deployed, and gives
/// the same plan as the switch-over itself, or the same refusal.
#[test]
fn test_check_switch_before_the_shadow_exists() {
    let cases: Vec<(PbStreamFragmentGraph, PbStreamFragmentGraph, PbTable)> = vec![
        (
            join_over_scan_filter(10),
            join_over_scan_filter(20),
            mv_table(4),
        ),
        (join_over_filter(10), join_over_filter(20), mv_table(4)),
        (
            key_change_left_of_join_plan(false),
            key_change_left_of_join_plan(true),
            mv_table(2),
        ),
        (
            shared_aggregate_plan(false),
            shared_aggregate_plan(true),
            mv_table(4),
        ),
        (
            shared_aggregate_plan_with(false, true),
            shared_aggregate_plan_with(true, true),
            mv_table(4),
        ),
        (
            join_over_two_scan_filters(10, 10),
            join_over_two_scan_filters(20, 30),
            mv_table(4),
        ),
        (
            two_joins_over_one_filter(10),
            two_joins_over_one_filter(20),
            mv_table(8),
        ),
        (
            two_joins_over_one_forwarded_filter(10),
            two_joins_over_one_forwarded_filter(20),
            mv_table(8),
        ),
    ];
    // The tables in place have 256 vnodes (`simulate_deployment`), the vnode count of the view.
    fn options(job_table: &PbTable) -> ShadowOptions<'_> {
        ShadowOptions {
            vnode_count: 256,
            ..shadow_options(job_table)
        }
    }
    for (old, new, job_table) in cases {
        let deployed = simulate_deployment(&old, Some(&job_table), 100, 1000);
        let planned = plan_switch_with(&old, &new, &new, job_table.clone()).unwrap();
        let checked =
            AlterPlanDiff::check_switch(&deployed, new.clone(), &options(&job_table)).unwrap();
        assert_eq!(checked.replaced_fragments, planned.replaced_fragments);
        assert_eq!(checked.kept_fragments, planned.kept_fragments);
        assert_eq!(checked.duplicated_fragments, planned.duplicated_fragments);
        assert_eq!(
            checked.cuts[0].consumer_fragment,
            planned.cuts[0].consumer_fragment
        );
        assert_eq!(
            checked.cuts[0].old_producer_fragment,
            planned.cuts[0].old_producer_fragment
        );
        assert_eq!(
            checked.adopted_fragments.len(),
            planned.adopted_fragments.len()
        );
        assert_eq!(
            checked.cuts[0].rebuilt_consumer.clone().map(|r| r.node),
            planned.cuts[0].rebuilt_consumer.clone().map(|r| {
                // The producer has another id in the dry run.
                let mut node = r.node;
                crate::util::stream_graph_visitor::visit_stream_node_mut(&mut node, |body| {
                    if let NodeBody::Merge(m) = body
                        && m.upstream_fragment_id.as_raw_id() == planned.producer_fragment()
                    {
                        m.upstream_fragment_id = FragmentId::new(checked.producer_fragment());
                    }
                });
                node
            })
        );
    }

    // A refusal of the switch-over is a refusal of the dry run.
    fn changelog_plan(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s1 = b.scan(T1, 2);
        b.fragment(1, s1);
        let s2 = b.scan(T2, 2);
        b.fragment(2, s2);
        let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
        let x2 = b.exchange(2, 0, DispatcherType::Hash, 2);
        let filter = b.filter_gt(x2, threshold);
        let join = b.hash_join(x1, filter);
        let changelog = b.node(NodeBody::Changelog(Box::default()), vec![join], 4);
        let mat = b.materialize(changelog);
        b.fragment(0, mat);
        b.build()
    }
    let job_table = mv_table(4);
    let deployed = simulate_deployment(&changelog_plan(10), Some(&job_table), 100, 1000);
    let err = AlterPlanDiff::check_switch(&deployed, changelog_plan(20), &options(&job_table))
        .unwrap_err();
    assert!(err.0.contains("Changelog"), "{err}");
}

/// The fragmenter gives the nodes it adds ids downwards from `u32::MAX - 1`: the ids of the
/// exchanges and nodes added by the alteration must stay unused and within 32 bits.
#[test]
fn test_shadow_operator_ids_fit_in_32_bits() {
    let job_table = mv_table(2);
    let old = key_change_left_of_join_plan(false);
    let mut new = key_change_left_of_join_plan(true);
    let mut high = u32::MAX as u64 - 1;
    // Renumber the operators of the new plan downwards from `u32::MAX - 1`, links included.
    let mut renumbered = HashMap::new();
    fn renumber(node: &mut StreamNode, high: &mut u64, renumbered: &mut HashMap<u64, u64>) {
        let id = *high;
        *high -= 1;
        renumbered.insert(node.operator_id.as_raw_id(), id);
        node.operator_id = StreamNodeLocalOperatorId::new(id);
        for input in &mut node.input {
            renumber(input, high, renumbered);
        }
    }
    for fragment in new.fragments.values_mut() {
        renumber(fragment.node.as_mut().unwrap(), &mut high, &mut renumbered);
    }
    for edge in &mut new.edges {
        edge.link_id = renumbered[&edge.link_id];
    }
    let d = diff(&old, &job_table, &new, &job_table);
    assert!(d.is_supported(), "{:?}", d.refusals());
    let shadow = d.build_shadow(new, &shadow_options(&job_table)).unwrap();
    let mut ids = std::collections::HashSet::new();
    for fragment in shadow.graph.fragments.values() {
        crate::util::stream_graph_visitor::visit_stream_node(
            fragment.node.as_ref().unwrap(),
            |n| {
                let id = n.operator_id.as_raw_id();
                assert!(
                    id <= u32::MAX as u64,
                    "operator id {id} does not fit in 32 bits"
                );
                assert!(
                    ids.insert((fragment.fragment_id, id)),
                    "operator id {id} reused"
                );
            },
        );
    }
    for edge in &shadow.graph.edges {
        assert!(edge.link_id <= u32::MAX as u64);
    }
}

/// A sink downstream of a switch-over must not deliver the switch epoch before its commit: it is
/// decoupled (its reader holds the epoch), commits one transaction per checkpoint, or delivers
/// nothing outside the database. Any other sink is refused, with the way out in the reason.
#[test]
fn test_sink_delivery() {
    use risingwave_pb::catalog::PbSinkType;
    use risingwave_pb::stream_plan::{SinkDesc, SinkLogStoreType, SinkNode};

    let sink = |id: u32,
                connector: Option<&str>,
                log_store_type: SinkLogStoreType,
                target_table: Option<u32>| {
        let mut properties = std::collections::BTreeMap::new();
        if let Some(connector) = connector {
            properties.insert("connector".to_owned(), connector.to_owned());
        }
        StreamNode {
            stream_key: vec![0],
            node_body: Some(NodeBody::Sink(Box::new(SinkNode {
                sink_desc: Some(SinkDesc {
                    id: id.into(),
                    name: format!("s{id}"),
                    properties: properties.into_iter().collect(),
                    sink_type: PbSinkType::AppendOnly as i32,
                    target_table,
                    ..Default::default()
                }),
                log_store_type: log_store_type as i32,
                ..Default::default()
            }))),
            ..Default::default()
        }
    };
    let delivery = |node: &StreamNode| match node.node_body.as_ref() {
        Some(NodeBody::Sink(s)) => sink_delivery(s),
        _ => unreachable!(),
    };
    use SinkLogStoreType::{InMemoryLogStore, KvLogStore, Unspecified};

    // Decoupled: accepted and held until the commit, whatever the connector.
    for connector in ["http", "kafka", "postgres", "iceberg", "snowflake"] {
        let node = sink(1, Some(connector), KvLogStore, None);
        assert_eq!(delivery(&node), SinkDelivery::Decoupled, "{connector}");
        assert_eq!(downstream_refusal(&node), None, "{connector}");
        assert_eq!(
            sinks_held_until_committed(&node),
            vec![risingwave_pb::id::SinkId::from(1u32)]
        );
    }

    // Not decoupled, one transaction per checkpoint: accepted, nothing to hold.
    for connector in ["iceberg", "deltalake", "Iceberg"] {
        let node = sink(2, Some(connector), InMemoryLogStore, None);
        assert_eq!(
            delivery(&node),
            SinkDelivery::CheckpointTransactional,
            "{connector}"
        );
        assert_eq!(downstream_refusal(&node), None, "{connector}");
        assert!(sinks_held_until_committed(&node).is_empty());
    }

    // Nothing leaves the database: accepted, decoupled or not.
    for (connector, log_store_type, target_table) in [
        ("blackhole", InMemoryLogStore, None),
        ("blackhole", Unspecified, None),
        ("blackhole", KvLogStore, None),
        ("table", InMemoryLogStore, Some(7)),
    ] {
        let node = sink(3, Some(connector), log_store_type, target_table);
        assert_eq!(delivery(&node), SinkDelivery::Internal, "{connector}");
        assert_eq!(downstream_refusal(&node), None, "{connector}");
        assert!(sinks_held_until_committed(&node).is_empty());
    }

    // Not decoupled, without a transaction per checkpoint, or unknown: refused, with the way
    // out in the reason.
    for (connector, log_store_type) in [
        (Some("http"), InMemoryLogStore),
        (Some("kafka"), InMemoryLogStore),
        (Some("postgres"), Unspecified),
        (Some("jdbc"), InMemoryLogStore),
        (Some("snowflake"), InMemoryLogStore),
        (Some("redis"), InMemoryLogStore),
        (None, InMemoryLogStore),
    ] {
        let node = sink(4, connector, log_store_type, None);
        assert_eq!(delivery(&node), SinkDelivery::Unsafe, "{connector:?}");
        let reason = downstream_refusal(&node).unwrap();
        assert!(reason.contains("sink s4"), "{reason}");
        assert!(reason.contains("SET sink_decouple = true"), "{reason}");
        assert!(sinks_held_until_committed(&node).is_empty());
    }

    // A sink that reorders its epochs is refused for that first, even when decoupled.
    let mut reorder = sink(5, Some("kafka"), KvLogStore, None);
    if let Some(NodeBody::Sink(s)) = reorder.node_body.as_mut() {
        s.sink_desc.as_mut().unwrap().sink_type = PbSinkType::Upsert as i32;
    }
    assert!(
        downstream_refusal(&reorder)
            .unwrap()
            .contains("reorders each epoch")
    );

    // The held sinks are found below other operators of the fragment.
    let mut b = Builder::default();
    let scan = b.scan(T1, 2);
    let mut node = sink(6, Some("http"), KvLogStore, None);
    node.input = vec![scan];
    assert_eq!(
        sinks_held_until_committed(&node),
        vec![risingwave_pb::id::SinkId::from(6u32)]
    );

    // A synced log store lets the diff trail into later epochs.
    let sync = StreamNode {
        node_body: Some(NodeBody::SyncLogStore(Default::default())),
        ..Default::default()
    };
    assert!(
        downstream_refusal(&sync)
            .unwrap()
            .contains("synced log store")
    );

    // A reader of another database gets the diff from the change log once it is committed: a
    // sink that delivers as it goes is accepted there (a synced log store too, not built here: a
    // real one carries its state tables), the operators that keep an epoch in memory or clean
    // their state are not.
    let unsafe_sink = sink(7, Some("http"), InMemoryLogStore, None);
    assert!(downstream_refusal(&unsafe_sink).is_some());
    assert_eq!(cross_db_downstream_refusal(&unsafe_sink), None);
    assert!(
        cross_db_downstream_refusal(&reorder)
            .unwrap()
            .contains("reorders each epoch")
    );
    let eowc = StreamNode {
        node_body: Some(NodeBody::HashAgg(Box::new(HashAggNode {
            group_key: vec![0],
            emit_on_window_close: true,
            ..Default::default()
        }))),
        ..Default::default()
    };
    assert!(cross_db_downstream_refusal(&eowc).is_some());
    let temporal_join = StreamNode {
        node_body: Some(NodeBody::TemporalJoin(Default::default())),
        ..Default::default()
    };
    assert!(cross_db_downstream_refusal(&temporal_join).is_some());
}

// ---------------------------------------------------------------------------------------------
// Successive alterations
// ---------------------------------------------------------------------------------------------

/// Applies a switch-over to the fragments in place of the view, as the meta service commits it:
/// replaced fragments and the staging fragment removed, adopted fragments added, the consumer
/// rebuilt or reading the producer, the dispatchers following the new edges.
fn apply_switch(
    view: &risingwave_pb::meta::list_table_fragments_response::TableFragmentInfo,
    shadow_job: &risingwave_pb::meta::list_table_fragments_response::TableFragmentInfo,
    plan: &SwitchPlan,
) -> risingwave_pb::meta::list_table_fragments_response::TableFragmentInfo {
    let gone: std::collections::HashSet<u32> = plan
        .replaced_fragments
        .iter()
        .copied()
        .chain(plan.cuts.iter().map(|c| c.staging_fragment))
        .collect();
    let mut fragments: Vec<_> = view
        .fragments
        .iter()
        .filter(|f| !gone.contains(&f.id.as_raw_id()))
        .cloned()
        .collect();
    fragments.extend(
        shadow_job
            .fragments
            .iter()
            .filter(|f| plan.adopted_fragments.contains(&f.id.as_raw_id()))
            .cloned(),
    );
    for fragment in &mut fragments {
        let id = fragment.id.as_raw_id();
        for actor in &mut fragment.actors {
            actor.dispatcher.retain(|d| {
                let to = d.dispatcher_id.as_raw_id();
                !gone.contains(&to)
                    && !plan.cuts.iter().any(|c| {
                        to == c.consumer_fragment
                            && c.rebuilt_consumer
                                .as_ref()
                                .is_some_and(|r| r.removed_upstream_fragments.contains(&id))
                    })
            });
            for cut in &plan.cuts {
                if id == cut.producer_fragment {
                    actor
                        .dispatcher
                        .push(risingwave_pb::stream_plan::Dispatcher {
                            r#type: cut.high_cut_strategy.r#type,
                            dist_key_indices: cut.high_cut_strategy.dist_key_indices.clone(),
                            output_mapping: cut.high_cut_strategy.output_mapping.clone(),
                            dispatcher_id: FragmentId::new(cut.consumer_fragment),
                            ..Default::default()
                        });
                }
                if id == cut.consumer_fragment {
                    let node = actor.node.as_mut().unwrap();
                    match &cut.rebuilt_consumer {
                        Some(rebuilt) => *node = rebuilt.node.clone(),
                        None => {
                            let old_producer = cut.old_producer_fragment.unwrap();
                            let mut replaced = 0;
                            crate::util::stream_graph_visitor::visit_stream_node_mut(
                                node,
                                |body| {
                                    if let NodeBody::Merge(m) = body
                                        && m.upstream_fragment_id.as_raw_id() == old_producer
                                    {
                                        m.upstream_fragment_id =
                                            FragmentId::new(cut.producer_fragment);
                                        replaced += 1;
                                    }
                                },
                            );
                            assert_eq!(replaced, 1);
                        }
                    }
                }
            }
        }
    }
    risingwave_pb::meta::list_table_fragments_response::TableFragmentInfo {
        fragments,
        ctx: view.ctx.clone(),
    }
}

/// Creates the view with `plans[0]`, then alters it in place to each next plan in turn: dry run,
/// shadow, switch-over applied as the meta service does. After each switch-over, the view in place
/// must be the plan of the definition in force (an unchanged diff), so that the next alteration
/// matches it. Returns the switch plans.
fn alter_successively(plans: &[PbStreamFragmentGraph], job_table: &PbTable) -> Vec<SwitchPlan> {
    let options = ShadowOptions {
        vnode_count: 256,
        ..shadow_options(job_table)
    };
    let mut in_place = simulate_deployment(&plans[0], Some(job_table), 100, 1000);
    let mut switches = vec![];
    for (i, new) in plans.iter().enumerate().skip(1) {
        let base = 1000 * (i as u32 + 1);
        let new_graph = PlanGraph::from_fragment_graph(new, Some(job_table)).unwrap();
        let d = AlterPlanDiff::compute(
            &PlanGraph::from_table_fragment_info(&in_place).unwrap(),
            &new_graph,
        );
        println!("alteration {i}:\n{}", d.explain_lines().join("\n"));
        assert!(
            d.is_supported(),
            "alteration {i}: {}",
            d.explain_lines().join("\n")
        );
        AlterPlanDiff::check_switch(&in_place, new.clone(), &options)
            .unwrap_or_else(|e| panic!("dry run of alteration {i}: {e}"));
        let shadow = d.build_shadow(new.clone(), &options).unwrap();
        let mut staging = shadow.staging_table.clone();
        staging.id = TableId::new(base + 999);
        staging.maybe_vnode_count = Some(256);
        let shadow_job = simulate_deployment(&shadow.graph, Some(&staging), base, base);
        let plan = AlterPlanDiff::plan_switch(&in_place, &shadow_job, new.clone(), &options)
            .unwrap_or_else(|e| panic!("switch-over of alteration {i}: {e}"));
        println!("{}", plan.explain_lines().join("\n"));
        in_place = apply_switch(&in_place, &shadow_job, &plan);
        let after = AlterPlanDiff::compute(
            &PlanGraph::from_table_fragment_info(&in_place).unwrap(),
            &new_graph,
        );
        assert!(
            after.is_unchanged(),
            "after alteration {i}: {}",
            after.explain_lines().join("\n")
        );
        switches.push(plan);
    }
    switches
}

/// `Materialize <- Project(c0, c1 * factor, c2, c3) <- HashJoin(f1, f2)`, with
/// `f1 = Filter(c0 > threshold) <- scan of t1` and `f2 = scan of t2`: an expression computed
/// above a join, as the planner puts `SELECT v.k, v.a * 2, u.b FROM v JOIN u`.
fn project_over_join(factor: i64, threshold: i64) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s1 = b.scan(T1, 2);
    let filter = b.filter_gt(s1, threshold);
    b.fragment(1, filter);
    let s2 = b.scan(T2, 2);
    b.fragment(2, s2);
    let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
    let x2 = b.exchange(2, 0, DispatcherType::Hash, 2);
    let join = b.hash_join(x1, x2);
    let project = b.project(
        join,
        vec![
            input_ref(0),
            call(ExprType::Multiply, vec![input_ref(1), constant(factor)]),
            input_ref(2),
            input_ref(3),
        ],
    );
    let mat = b.materialize(project);
    b.fragment(0, mat);
    b.build()
}

/// The case of a join view altered twice: the first alteration changes the expression above the
/// join (the materialize fragment is rebuilt, the projection and the join are adopted from the
/// shadow in another fragment), the second one the filter below the join. The plan chains the
/// materialize, the projection and the join in one fragment, laid out as two fragments in place:
/// both are kept, and the join, in the second one, absorbs the diff without restarting.
#[test]
fn test_successive_alterations_of_a_join() {
    let switches = alter_successively(
        &[
            project_over_join(2, 10),
            project_over_join(3, 10),
            project_over_join(3, 20),
            project_over_join(4, 20),
            project_over_join(4, 30),
        ],
        &mv_table(4),
    );
    // First alteration: the materialize fragment is rebuilt over the adopted projection.
    assert_eq!(switches[0].cuts[0].consumer_fragment, 100);
    assert!(switches[0].cuts[0].rebuilt_consumer.is_some());
    // Second alteration: the join, in a fragment adopted by the first one, absorbs the diff on
    // its left side; the materialize fragment and the join fragment both keep running.
    let second = &switches[1];
    assert!(second.cuts[0].rebuilt_consumer.is_none());
    assert_ne!(second.cuts[0].consumer_fragment, 100);
    assert!(second.kept_fragments.contains(&100));
    assert!(
        second
            .kept_fragments
            .contains(&second.cuts[0].consumer_fragment)
    );
    assert_eq!(second.adopted_fragments.len(), 1);
    // Third alteration: the materialize fragment is rebuilt again.
    assert_eq!(switches[2].cuts[0].consumer_fragment, 100);
    assert!(switches[2].cuts[0].rebuilt_consumer.is_some());
}

/// `[HashAgg <-] Project(c0, c1 * factor, ..) <- HashJoin(HashJoin(f1, f2), f3)`, all under the
/// `Materialize` in one fragment: a view that joins two tables, joined with a third one on the
/// same key. `f1 = Filter(c0 > threshold) <- scan of t1`.
fn project_over_two_joins(factor: i64, threshold: i64, agg: bool) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s1 = b.scan(T1, 2);
    let filter = b.filter_gt(s1, threshold);
    b.fragment(1, filter);
    let s2 = b.scan(T2, 2);
    b.fragment(2, s2);
    let s3 = b.scan(T1, 2);
    b.fragment(3, s3);
    let x1 = b.exchange(1, 0, DispatcherType::Hash, 2);
    let x2 = b.exchange(2, 0, DispatcherType::Hash, 2);
    let x3 = b.exchange(3, 0, DispatcherType::Hash, 2);
    let lower = b.hash_join(x1, x2);
    let upper = b.hash_join(lower, x3);
    let project = b.project(
        upper,
        vec![
            input_ref(0),
            call(ExprType::Multiply, vec![input_ref(1), constant(factor)]),
            input_ref(2),
            input_ref(5),
        ],
    );
    let top = if agg {
        b.hash_agg(project, None)
    } else {
        project
    };
    let mat = b.materialize(top);
    b.fragment(0, mat);
    b.build()
}

/// The expression above two joins of one fragment changes: the upper join is recomputed, and
/// the lower one, unchanged, is below a low cut inside the fragment. The shadow rebuilds it from
/// its scans, so the whole subtree under the materialize is replaced. The next alterations find
/// the parts laid out in several fragments: the lower join is replaced by its copy again when
/// the expression changes, and absorbs the diff without restarting when only the filter does.
#[test]
fn test_successive_alterations_above_two_joins_of_one_fragment() {
    for agg in [false, true] {
        let old = project_over_two_joins(2, 10, agg);
        let job_table = mv_table(if agg { 2 } else { 4 });
        let new = project_over_two_joins(3, 10, agg);
        let d = diff(&old, &job_table, &new, &job_table);
        // What the plan prints is what the switch-over does: nothing below the high cut is
        // reused.
        let lines = d.explain_lines().join("\n");
        assert!(
            lines.contains("f1: unchanged, rebuilt in the shadow"),
            "{lines}"
        );
        assert!(
            !lines
                .lines()
                .any(|l| l.contains("HashJoin") && l.contains("kept in place")),
            "{lines}"
        );

        let switches = alter_successively(
            &[
                old,
                new,
                project_over_two_joins(4, 10, agg),
                project_over_two_joins(4, 20, agg),
                project_over_two_joins(5, 20, agg),
                project_over_two_joins(6, 30, agg),
            ],
            &job_table,
        );
        let first = &switches[0];
        assert_eq!(first.cuts.len(), 1);
        assert_eq!(first.cuts[0].consumer_fragment, 100);
        assert!(first.cuts[0].rebuilt_consumer.is_some());
        assert_eq!(first.replaced_fragments, vec![101, 102, 103]);
        assert!(first.kept_fragments.is_empty());
        // The eight tables of both joins go with them.
        assert!(first.dropped_state_table_ids.len() >= 8);
        // The filter alone: only its fragment is replaced.
        assert_eq!(switches[2].adopted_fragments.len(), 1);
        assert_eq!(switches[2].replaced_fragments.len(), 1);
    }
}

/// `Materialize <- HashJoin(HashAgg [FILTER] <- f3, Filter(c0 > threshold) <- f2)`: an aggregation
/// and a filter chained under the join.
fn join_agg_filter(agg_filter: Option<i64>, threshold: i64) -> PbStreamFragmentGraph {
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
    let filter = b.filter_gt(x2, threshold);
    let join = b.hash_join(x1, filter);
    let mat = b.materialize(join);
    b.fragment(0, mat);
    b.build()
}

/// A cut inside the fragment of the join (the chained filter), then the aggregation, then the
/// filter again, then both.
#[test]
fn test_successive_alterations_inside_a_fragment() {
    let switches = alter_successively(
        &[
            join_agg_filter(None, 10),
            join_agg_filter(None, 20),
            join_agg_filter(Some(0), 20),
            join_agg_filter(Some(0), 30),
            join_agg_filter(Some(0), 40),
        ],
        &mv_table(4),
    );
    assert!(switches[0].cuts[0].rebuilt_consumer.is_some());
    // The aggregation change: the join fragment absorbs the diff without being rebuilt, and the
    // filter fragment laid out apart by the first switch-over keeps running.
    assert!(switches[1].cuts[0].rebuilt_consumer.is_none());
    assert_eq!(switches[1].cuts[0].consumer_fragment, 100);
    assert!(switches[1].kept_fragments.len() >= 3);
    assert!(switches[2].cuts[0].rebuilt_consumer.is_some());
    assert!(switches[3].cuts[0].rebuilt_consumer.is_some());

    alter_successively(
        &[
            join_over_filter(10),
            join_over_filter(20),
            join_over_filter(30),
            join_over_filter(10),
        ],
        &mv_table(4),
    );
}

/// An aggregation change with the projection chained above it, three times; a filter directly
/// under the materialize (a `NoShuffle` cut, rebuilt consumer), three times; a filter in its own
/// fragment under a join (kept consumer), three times.
#[test]
fn test_successive_alterations_of_aggregates_and_filters() {
    alter_successively(
        &[
            agg_cut_on_producer_plan(None),
            agg_cut_on_producer_plan(Some(5)),
            agg_cut_on_producer_plan(Some(7)),
            agg_cut_on_producer_plan(None),
        ],
        &mv_table(2),
    );

    fn filter_under_materialize(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let s = b.scan(T1, 4);
        b.fragment(1, s);
        let x = b.exchange(1, 0, DispatcherType::Hash, 4);
        let filter = b.filter_gt(x, threshold);
        let mat = b.materialize(filter);
        b.fragment(0, mat);
        b.build()
    }
    alter_successively(
        &[
            filter_under_materialize(10),
            filter_under_materialize(20),
            filter_under_materialize(30),
            filter_under_materialize(5),
        ],
        &mv_table(4),
    );

    alter_successively(
        &[
            join_over_scan_filter(10),
            join_over_scan_filter(20),
            join_over_scan_filter(30),
            join_over_scan_filter(5),
        ],
        &mv_table(4),
    );
}

/// Two high cuts inside the fragment of a join, then one, then both again; one cut inside and
/// one on an edge of the same rebuilt fragment, then each alone. After the first switch-over, the
/// filters are laid out in their own fragments behind marked exchanges.
#[test]
fn test_successive_alterations_with_several_cuts_in_one_rebuilt_fragment() {
    let switches = alter_successively(
        &[
            join_over_chained_filters(10, 10),
            join_over_chained_filters(20, 20),
            join_over_chained_filters(30, 20),
            join_over_chained_filters(40, 50),
        ],
        &mv_table(4),
    );
    assert_eq!(switches[0].cuts.len(), 2);
    assert_eq!(switches[0].rebuilt_consumers().count(), 1);
    assert_eq!(switches[1].cuts.len(), 1);
    assert_eq!(switches[2].cuts.len(), 2);

    alter_successively(
        &[
            join_over_chained_and_scan_filters(10, 10),
            join_over_chained_and_scan_filters(20, 20),
            join_over_chained_and_scan_filters(20, 30),
            join_over_chained_and_scan_filters(40, 30),
        ],
        &mv_table(4),
    );
}

/// `Materialize <- Merge(Simple)` in a singleton fragment over `HashJoin(f1, f2)` in a hash
/// fragment, with `f1 = Filter(c0 > threshold) <- scan of t1`: a view whose top fragment is a
/// singleton (a global aggregate over a join, simplified).
fn singleton_over_join(threshold: i64) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s1 = b.scan(T1, 2);
    let filter = b.filter_gt(s1, threshold);
    b.fragment(1, filter);
    let s2 = b.scan(T2, 2);
    b.fragment(2, s2);
    let x1 = b.exchange(1, 3, DispatcherType::Hash, 2);
    let x2 = b.exchange(2, 3, DispatcherType::Hash, 2);
    let join = b.hash_join(x1, x2);
    b.fragment(3, join);
    let x3 = b.exchange(3, 0, DispatcherType::Simple, 4);
    let mat = b.materialize(x3);
    b.fragment(0, mat);
    let mut graph = b.build();
    graph
        .fragments
        .get_mut(&FragmentId::new(0))
        .unwrap()
        .requires_singleton = true;
    graph
}

/// The shadow of a singleton view takes the vnode count of the hash fragments of the job, not
/// that of the table of the view (one vnode): with the latter, its staging table, in a hash
/// fragment, could not be merged with the stored copy, a side of the join.
#[test]
fn test_singleton_view_shadow_takes_the_vnode_count_of_the_job() {
    let mut job_table = mv_table(4);
    job_table.distribution_key = vec![];
    job_table.maybe_vnode_count = Some(1);
    let old = singleton_over_join(10);
    let new = singleton_over_join(20);
    let deployed = simulate_deployment(&old, Some(&job_table), 100, 1000);
    assert_eq!(job_vnode_count(&deployed, 64), 256);

    let options = ShadowOptions {
        vnode_count: job_vnode_count(&deployed, 64),
        ..shadow_options(&job_table)
    };
    let plan = AlterPlanDiff::check_switch(&deployed, new.clone(), &options).unwrap();
    assert_eq!(plan.cuts.len(), 1);
    assert!(plan.cuts[0].rebuilt_consumer.is_none());
    assert_eq!(plan.cuts[0].consumer_fragment, 103);
    let shadow = plan.shadow;
    assert_eq!(shadow.graph.max_parallelism, 256);

    // The vnode count of the table of the view is refused.
    let options = ShadowOptions {
        vnode_count: 1,
        ..shadow_options(&job_table)
    };
    let err = AlterPlanDiff::check_switch(&deployed, new, &options).unwrap_err();
    assert!(err.0.contains("has 1 vnodes but the stored copy"), "{err}");

    // A job without any hash-distributed state table: the default.
    let mut singleton_only = singleton_over_join(10);
    for fragment in singleton_only.fragments.values_mut() {
        fragment.requires_singleton = true;
    }
    let deployed = simulate_deployment(&singleton_only, Some(&job_table), 100, 1000);
    assert_eq!(job_vnode_count(&deployed, 64), 64);
}

// ---------------------------------------------------------------------------------------------
// Sinks that read an altered view directly
// ---------------------------------------------------------------------------------------------

/// Stand-in for the table of the job: a sink has none.
fn sink_table() -> PbTable {
    PbTable {
        id: TableId::new(77),
        name: "s".to_owned(),
        ..Default::default()
    }
}

struct SinkShape {
    sink_type: risingwave_pb::catalog::PbSinkType,
    ignore_delete: bool,
    connector: &'static str,
    log_store_type: risingwave_pb::stream_plan::SinkLogStoreType,
}

impl Default for SinkShape {
    fn default() -> Self {
        Self {
            sink_type: risingwave_pb::catalog::PbSinkType::Upsert,
            ignore_delete: false,
            connector: "jdbc",
            log_store_type: risingwave_pb::stream_plan::SinkLogStoreType::KvLogStore,
        }
    }
}

fn sink_node(b: &mut Builder, input: StreamNode, shape: SinkShape) -> StreamNode {
    use risingwave_pb::stream_plan::{SinkDesc, SinkNode};

    let ncols = input.fields.len();
    let log_store = b.table(ncols + 3, &[0]);
    let mut desc = SinkDesc {
        id: 77.into(),
        name: "s".to_owned(),
        properties: [("connector".to_owned(), shape.connector.to_owned())]
            .into_iter()
            .collect(),
        sink_type: shape.sink_type as i32,
        downstream_pk: vec![0],
        ..Default::default()
    };
    if shape.ignore_delete {
        desc.raw_ignore_delete = true;
    }
    b.node(
        NodeBody::Sink(Box::new(SinkNode {
            sink_desc: Some(desc),
            table: Some(log_store),
            log_store_type: shape.log_store_type as i32,
            ..Default::default()
        })),
        vec![input],
        ncols,
    )
}

/// The scan of `table_id`, with the description of the table.
fn described_scan(b: &mut Builder, table_id: u32, ncols: usize) -> StreamNode {
    use risingwave_pb::plan_common::StorageTableDesc;

    let mut scan = b.scan(table_id, ncols);
    let Some(NodeBody::StreamScan(body)) = scan.node_body.as_mut() else {
        unreachable!()
    };
    let t = table(table_id, ncols, &[0]);
    body.table_desc = Some(StorageTableDesc {
        table_id: t.id,
        columns: t
            .columns
            .into_iter()
            .map(|c| c.column_desc.unwrap())
            .collect(),
        pk: t.pk,
        dist_key_in_pk_indices: vec![0],
        value_indices: (0..ncols as u32).collect(),
        stream_key: vec![0],
        maybe_vnode_count: Some(256),
        ..Default::default()
    });
    scan
}

/// `SELECT c0, c1 + shift FROM t1 WHERE c0 > threshold` into a sink, in one fragment.
fn stateless_sink(threshold: i64, shift: i64, shape: SinkShape) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let scan = described_scan(&mut b, T1, 2);
    let filter = b.filter_gt(scan, threshold);
    let project = b.project(
        filter,
        vec![
            input_ref(0),
            call(ExprType::Add, vec![input_ref(1), constant(shift)]),
        ],
    );
    let sink = sink_node(&mut b, project, shape);
    b.fragment(0, sink);
    b.build()
}

fn sink_diff(old: &PbStreamFragmentGraph, new: &PbStreamFragmentGraph) -> AlterPlanDiff {
    diff(old, &sink_table(), new, &sink_table())
}

/// A sink without any state: both versions of its input are computed again from the upstream
/// table, the staging fragment stores nothing, and the sink is rebuilt over its log store.
#[test]
fn test_switch_stateless_sink_recomputes_the_upstream_table() {
    let old = stateless_sink(10, 1, SinkShape::default());
    let new = stateless_sink(20, 2, SinkShape::default());
    let plan = plan_switch_with(&old, &new, &new, sink_table()).unwrap();

    let [cut] = plan.cuts.as_slice() else {
        panic!("one high cut expected: {:?}", plan.cuts);
    };
    assert!(cut.recomputes_upstream_table());
    assert_eq!(cut.stored_copy_table_id, T1);
    let rebuilt = cut.rebuilt_consumer.as_ref().unwrap();
    assert_eq!(shape(&rebuilt.node), vec!["Sink", "Merge"]);

    let Some(NodeBody::Reconcile(reconcile)) = cut.reconcile_node.node_body.as_ref() else {
        panic!("not a reconcile node");
    };
    assert!(reconcile.merge_at_first_barrier);
    assert!(reconcile.old_copy.is_none() && reconcile.new_copy.is_none());
    let recompute = reconcile.recompute.as_ref().unwrap();
    assert_eq!(recompute.column_ids, vec![0, 1]);
    assert_eq!(recompute.old_chain.as_ref().unwrap().steps.len(), 2);
    assert_ne!(recompute.old_chain, recompute.new_chain);
    // The live input comes straight from the producer, without the filter of the staging table.
    assert_eq!(shape(&cut.reconcile_node), vec!["Reconcile", "Merge"]);

    // The log store of the sink stays, the staging table goes.
    assert!(plan.dropped_state_table_ids.contains(&STAGING_TABLE_ID));
    for table in &rebuilt.state_table_ids {
        assert!(!plan.dropped_state_table_ids.contains(table));
    }
}

/// The staging table of a sink without state must stay empty: its fragment filters every row.
#[test]
fn test_shadow_of_stateless_sink_stores_nothing() {
    let old = stateless_sink(10, 1, SinkShape::default());
    let new = stateless_sink(20, 1, SinkShape::default());
    let job_table = sink_table();
    let shadow = sink_diff(&old, &new)
        .build_shadow(new, &shadow_options(&job_table))
        .unwrap();
    let staging = shadow
        .graph
        .fragments
        .values()
        .filter_map(|f| f.node.as_ref())
        .find(|n| matches!(n.node_body, Some(NodeBody::Materialize(_))))
        .unwrap();
    let Some(NodeBody::Filter(filter)) = staging.input[0].node_body.as_ref() else {
        panic!("the staging table stores the stream of the sink");
    };
    let Some(RexNode::Constant(value)) = &filter.search_condition.as_ref().unwrap().rex_node else {
        panic!("not a constant condition");
    };
    let value = Datum::from_protobuf(value, &DataType::Boolean).unwrap();
    assert_eq!(value, Some(ScalarImpl::Bool(false)));
}

/// A sink above a join absorbs the diff with the stored side of the join.
#[test]
fn test_switch_stateful_sink_cuts_below_its_join() {
    fn plan(threshold: i64) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let left = b.exchange(1, 0, DispatcherType::Hash, 2);
        let right = b.exchange(2, 0, DispatcherType::Hash, 2);
        let join = b.hash_join(left, right);
        let sink = sink_node(&mut b, join, SinkShape::default());
        b.fragment(0, sink);
        let t1 = b.scan(T1, 2);
        b.fragment(1, t1);
        let t2 = b.scan(T2, 2);
        let filter = b.filter_gt(t2, threshold);
        b.fragment(2, filter);
        b.build()
    }
    let (old, new) = (plan(10), plan(20));
    let plan = plan_switch_with(&old, &new, &new, sink_table()).unwrap();
    assert_eq!(plan.replaced_fragments, vec![102]);
    let [cut] = plan.cuts.as_slice() else {
        panic!("one high cut expected");
    };
    assert_eq!(cut.consumer_fragment, 100);
    assert!(!cut.recomputes_upstream_table());
    assert!(cut.rebuilt_consumer.is_none());
}

/// The cases where the two versions of the input of a sink cannot be computed again, each with
/// its reason.
#[test]
fn test_refuse_sink_input_that_cannot_be_recomputed() {
    /// The scan of `table_id` through `edit`, a projection of `exprs`, and the sink.
    fn plan(
        table_id: u32,
        exprs: Vec<PbExprNode>,
        edit: impl FnOnce(&mut StreamNode),
    ) -> PbStreamFragmentGraph {
        let mut b = Builder::default();
        let mut scan = described_scan(&mut b, table_id, 3);
        edit(&mut scan);
        let project = b.project(scan, exprs);
        let sink = sink_node(&mut b, project, SinkShape::default());
        b.fragment(0, sink);
        b.build()
    }
    fn shifted(v: i64) -> PbExprNode {
        call(ExprType::Add, vec![input_ref(1), constant(v)])
    }
    fn scan_body(scan: &mut StreamNode) -> &mut StreamScanNode {
        match scan.node_body.as_mut() {
            Some(NodeBody::StreamScan(scan)) => scan,
            _ => unreachable!(),
        }
    }
    let refused = |old: PbStreamFragmentGraph, new: PbStreamFragmentGraph, reason: &str| {
        let d = sink_diff(&old, &new);
        assert!(!d.is_supported(), "expected a refusal: {reason}");
        let refusals = format!("{:?}", d.refusals());
        assert!(refusals.contains(reason), "{reason} not in {refusals}");
    };
    let keep = |_: &mut StreamNode| {};

    // The reference is accepted.
    let d = sink_diff(
        &plan(T1, vec![input_ref(0), shifted(1)], keep),
        &plan(T1, vec![input_ref(0), shifted(2)], keep),
    );
    assert!(d.is_supported(), "{:?}", d.refusals());

    refused(
        plan(T1, vec![input_ref(0), shifted(1)], keep),
        plan(T2, vec![input_ref(0), shifted(1)], keep),
        "instead of table",
    );
    // The key of the rows changes.
    refused(
        plan(T1, vec![input_ref(0), shifted(1)], keep),
        plan(T1, vec![input_ref(2), shifted(1)], keep),
        "stream key",
    );
    refused(
        plan(T1, vec![input_ref(0), shifted(1)], keep),
        plan(T1, vec![shifted(0), shifted(1)], keep),
        "stream key",
    );
    let upstream_only =
        |s: &mut StreamNode| scan_body(s).stream_scan_type = StreamScanType::UpstreamOnly as i32;
    refused(
        plan(T1, vec![input_ref(0), shifted(1)], upstream_only),
        plan(T1, vec![input_ref(0), shifted(2)], upstream_only),
        "committed snapshot",
    );
    let ttl =
        |s: &mut StreamNode| scan_body(s).table_desc.as_mut().unwrap().retention_seconds = Some(60);
    refused(
        plan(T1, vec![input_ref(0), shifted(1)], ttl),
        plan(T1, vec![input_ref(0), shifted(2)], ttl),
        "forgets rows",
    );
    // The type of a column widened in place: the old expressions would decode it wrongly.
    let widened = |s: &mut StreamNode| {
        let desc = scan_body(s).table_desc.as_mut().unwrap();
        desc.columns[2].column_type = Some(DataType::Decimal.to_protobuf());
    };
    refused(
        plan(T1, vec![input_ref(0), shifted(1)], keep),
        plan(T1, vec![input_ref(0), shifted(2)], widened),
        "changed since the sink was planned",
    );
}

/// The reasons that depend on the sink in place only, whatever the new definition.
#[test]
#[expect(deprecated)]
fn test_direct_sink_refusal() {
    use risingwave_pb::catalog::PbSinkType;

    let deployed = |graph: &PbStreamFragmentGraph| simulate_deployment(graph, None, 100, 1000);
    let refusal = |shape: SinkShape| direct_sink_refusal(&deployed(&stateless_sink(10, 1, shape)));

    assert_eq!(refusal(SinkShape::default()), None);
    assert_eq!(
        refusal(SinkShape {
            sink_type: PbSinkType::Retract,
            ..Default::default()
        }),
        None
    );
    for shape in [
        SinkShape {
            sink_type: PbSinkType::AppendOnly,
            ..Default::default()
        },
        SinkShape {
            sink_type: PbSinkType::ForceAppendOnly,
            ..Default::default()
        },
        SinkShape {
            ignore_delete: true,
            ..Default::default()
        },
    ] {
        let reason = refusal(shape).unwrap();
        assert!(reason.contains("could not be corrected"), "{reason}");
    }

    // `snapshot = false`, seen in the plan even when the options are not known.
    let mut graph = stateless_sink(10, 1, SinkShape::default());
    for fragment in graph.fragments.values_mut() {
        crate::util::stream_graph_visitor::visit_stream_node_mut(
            fragment.node.as_mut().unwrap(),
            |body| {
                if let NodeBody::StreamScan(scan) = body {
                    scan.stream_scan_type = StreamScanType::UpstreamOnly as i32;
                }
            },
        );
    }
    let reason = direct_sink_refusal(&deployed(&graph)).unwrap();
    assert!(reason.contains("snapshot = false"), "{reason}");

    // A job without a sink operator.
    let reason = direct_sink_refusal(&deployed(&join_over_filter(10))).unwrap();
    assert!(reason.contains("no sink operator"), "{reason}");
}

/// The actors of a sink that commits through a coordinator are not replaced; those of a sink
/// that is not decoupled neither.
#[test]
fn test_refuse_rebuilding_some_sinks() {
    use risingwave_pb::stream_plan::SinkLogStoreType;

    let switch = |connector: &'static str, log_store_type: SinkLogStoreType| {
        let shape = || SinkShape {
            connector,
            log_store_type,
            ..Default::default()
        };
        let (old, new) = (
            stateless_sink(10, 1, shape()),
            stateless_sink(20, 1, shape()),
        );
        plan_switch_with(&old, &new, &new, sink_table())
    };
    switch("jdbc", SinkLogStoreType::KvLogStore).unwrap();
    switch("blackhole", SinkLogStoreType::InMemoryLogStore).unwrap();
    let err = switch("iceberg", SinkLogStoreType::KvLogStore).unwrap_err();
    assert!(err.0.contains("coordinator"), "{err}");
    let err = switch("jdbc", SinkLogStoreType::InMemoryLogStore).unwrap_err();
    assert!(err.0.contains("SET sink_decouple = true"), "{err}");
}

/// Fragments deployed with a marked `Merge` in place of each `Exchange` of `marked` (upstream,
/// downstream): nodes by fragment id, and edges.
fn deployed_with_marks(
    graph: &PbStreamFragmentGraph,
    marked: &[(u32, u32)],
) -> (BTreeMap<u32, StreamNode>, Vec<FusionEdge>) {
    fn mark(node: &mut StreamNode, upstream: u32) {
        if let Some(NodeBody::Merge(m)) = node.node_body.as_ref()
            && m.upstream_fragment_id.as_raw_id() == upstream
        {
            node.identity = CHAIN_MERGE_IDENTITY.to_owned();
        }
        for input in &mut node.input {
            mark(input, upstream);
        }
    }
    let deployed = simulate_deployment(graph, Some(&mv_table(4)), 100, 1000);
    let mut nodes: BTreeMap<u32, StreamNode> = deployed
        .fragments
        .iter()
        .map(|f| (f.id.as_raw_id(), f.actors[0].node.clone().unwrap()))
        .collect();
    for (upstream, downstream) in marked {
        mark(nodes.get_mut(&(downstream + 100)).unwrap(), upstream + 100);
    }
    let edges = graph
        .edges
        .iter()
        .map(|e| FusionEdge {
            upstream: e.upstream_id.as_raw_id() + 100,
            downstream: e.downstream_id.as_raw_id() + 100,
            output_mapping: e
                .dispatch_strategy
                .as_ref()
                .unwrap()
                .output_mapping
                .clone()
                .unwrap(),
        })
        .collect();
    (nodes, edges)
}

fn by_ref(nodes: &BTreeMap<u32, StreamNode>) -> BTreeMap<u32, &StreamNode> {
    nodes.iter().map(|(id, node)| (*id, node)).collect()
}

/// materialize <- join <- (filter <- scan, scan), cut under the materialize and above the left
/// filter. `other_reader`: another fragment reads the left filter.
fn cut_twice(other_reader: bool) -> PbStreamFragmentGraph {
    let mut b = Builder::default();
    let s = b.scan(T1, 2);
    let filter = b.filter_gt(s, 10);
    b.fragment(2, filter);
    let s = b.scan(T2, 2);
    b.fragment(3, s);
    let left = b.exchange(2, 1, DispatcherType::Hash, 2);
    let right = b.exchange(3, 1, DispatcherType::Hash, 2);
    let join = b.hash_join(left, right);
    b.fragment(1, join);
    let x = b.exchange(1, 0, DispatcherType::Hash, 4);
    let mat = b.materialize(x);
    b.fragment(0, mat);
    if other_reader {
        let x = b.exchange(2, 4, DispatcherType::Hash, 2);
        let agg = b.hash_agg(x, None);
        b.fragment(4, agg);
    }
    b.build()
}

#[test]
fn test_fuse_fragments_linked_by_marked_exchanges() {
    let (mut nodes, edges) = deployed_with_marks(&cut_twice(false), &[(1, 0), (2, 1)]);
    // The operators of the fragments come from two plans, whose local ids collide.
    let collision = nodes[&100].operator_id;
    nodes.get_mut(&102).unwrap().operator_id = collision;

    let plan = FusionPlan::compute(&by_ref(&nodes), &edges);
    assert!(plan.left.is_empty(), "{:?}", plan.left);
    assert_eq!(
        plan.fusions,
        vec![FragmentFusion {
            root: 100,
            merged: BTreeSet::from([101, 102]),
        }]
    );
    let fused = plan.fusions[0].fused_node(&by_ref(&nodes)).unwrap();
    assert_eq!(
        super::switch::shape(&fused),
        [
            "Materialize",
            "HashJoin",
            "Filter",
            "StreamScan",
            "Merge",
            "BatchPlan",
            "Merge"
        ]
    );
    // The exchange that the plan has stays, and still reads its fragment.
    let Some(NodeBody::Merge(right)) = &fused.input[0].input[1].node_body else {
        panic!("the right input of the join is an exchange");
    };
    assert_eq!(right.upstream_fragment_id.as_raw_id(), 103);
    // Same operators and tables, distinct local ids, every table in the fused fragment.
    let mut ids = HashSet::new();
    crate::util::stream_graph_visitor::visit_stream_node(&fused, |n| {
        assert!(ids.insert(n.operator_id));
    });
    let tables = |node: &StreamNode| {
        let mut tables = BTreeMap::new();
        crate::util::stream_graph_visitor::visit_stream_node_internal_tables(
            &mut node.clone(),
            |table, _| {
                tables.insert(table.id, table.fragment_id.as_raw_id());
            },
        );
        tables
    };
    let before: BTreeSet<_> = [100, 101, 102]
        .iter()
        .flat_map(|id| tables(&nodes[id]).into_keys())
        .collect();
    let after = tables(&fused);
    assert_eq!(after.keys().copied().collect::<BTreeSet<_>>(), before);
    assert!(
        after
            .values()
            .all(|fragment| ![101, 102].contains(fragment))
    );
}

#[test]
fn test_fusion_leaves_other_exchanges() {
    // Without mark, the exchange belongs to the plan.
    let (nodes, edges) = deployed_with_marks(&cut_twice(false), &[]);
    let plan = FusionPlan::compute(&by_ref(&nodes), &edges);
    assert!(plan.fusions.is_empty() && plan.left.is_empty());

    // A fragment with another consumer stays; the other marked exchange still goes.
    let (nodes, edges) = deployed_with_marks(&cut_twice(true), &[(1, 0), (2, 1)]);
    let plan = FusionPlan::compute(&by_ref(&nodes), &edges);
    assert_eq!(plan.fusions.len(), 1);
    assert_eq!(plan.fusions[0].merged, BTreeSet::from([101]));
    assert!(plan.left[0].contains("2 consumers"), "{:?}", plan.left);

    // An exchange that reorders its columns stays.
    let (nodes, mut edges) = deployed_with_marks(&cut_twice(false), &[(1, 0)]);
    let edge = edges.iter_mut().find(|e| e.downstream == 100).unwrap();
    edge.output_mapping.indices.swap(0, 1);
    let plan = FusionPlan::compute(&by_ref(&nodes), &edges);
    assert!(plan.fusions.is_empty());
    assert!(plan.left[0].contains("every column"), "{:?}", plan.left);

    // An upstream fragment that feeds both sides would get two dispatchers to the fused one.
    let (nodes, mut edges) = deployed_with_marks(&cut_twice(false), &[(1, 0)]);
    for downstream in [100, 101] {
        edges.push(FusionEdge {
            upstream: 7,
            downstream,
            output_mapping: DispatchOutputMapping::identical(2),
        });
    }
    let plan = FusionPlan::compute(&by_ref(&nodes), &edges);
    assert!(plan.fusions.is_empty());
    assert!(plan.left[0].contains("feeds several"), "{:?}", plan.left);
}

#[test]
fn test_fusion_leaves_operators_that_are_not_recreated() {
    let mut b = Builder::default();
    let s = b.source(4);
    b.fragment(1, s);
    let x = b.exchange(1, 0, DispatcherType::Hash, 4);
    let mat = b.materialize(x);
    b.fragment(0, mat);
    let (nodes, edges) = deployed_with_marks(&b.build(), &[(1, 0)]);
    let plan = FusionPlan::compute(&by_ref(&nodes), &edges);
    assert!(plan.fusions.is_empty());
    assert!(plan.left[0].contains("Source"), "{:?}", plan.left);
}
