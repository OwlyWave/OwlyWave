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

//! Fork: clean-up of the exchanges added by the switch-overs of in-place alterations
//! (`docs/fork/alter-view-in-place.md`, section on the clean-up).
//!
//! After a switch-over, the fragments linked only by an exchange that it added in place of a
//! chain are fused back into one, over the same state tables, by one checkpoint barrier. The old
//! and the fused graph are both correct over the state committed at any epoch, so nothing has to
//! be persisted beforehand: the catalog transaction below, run once the epoch that the barrier
//! closes is committed and before the barrier is reported complete, decides alone which graph a
//! recovery builds. If it fails, the recovery that follows builds the old graph, and the
//! clean-up is not tried again before the next switch-over of the view.

use std::collections::{BTreeMap, HashMap, HashSet};

use itertools::Itertools;
use risingwave_common::catalog::FragmentTypeMask;
use risingwave_common::id::JobId;
use risingwave_common::util::alter_plan_diff::{FragmentFusion, FusionEdge, FusionPlan};
use risingwave_meta_model::prelude::*;
use risingwave_meta_model::{
    DispatcherType, FragmentId, JobStatus, StreamNode, TableId, fragment, fragment_relation,
    streaming_job, table,
};
use risingwave_pb::meta::object::PbObjectInfo;
use risingwave_pb::meta::subscribe_response::{
    Info as NotificationInfo, Operation as NotificationOperation,
};
use risingwave_pb::meta::{PbObject, PbObjectGroup};
use risingwave_pb::stream_plan::{PbDispatchOutputMapping, PbStreamNode};
use sea_orm::ActiveValue::Set;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, IntoActiveModel, QueryFilter,
    QuerySelect, TransactionTrait,
};
use thiserror_ext::AsReport;

use crate::controller::ObjectModel;
use crate::controller::alter_in_place::test_pause_at;
use crate::controller::catalog::CatalogController;
use crate::model::{DownstreamFragmentRelation, StreamContext, StreamingJobModelContextExt as _};
use crate::{MetaError, MetaResult};

/// Fragments of one job fused into one, as the barrier installs them.
#[derive(Debug, Clone)]
pub struct AlterInPlaceFusedFragment {
    pub job_id: JobId,
    /// The fragment that takes the operators and the state tables of the others. It keeps its
    /// id, workers and vnodes; its actors are replaced.
    pub root: FragmentId,
    pub merged: Vec<FragmentId>,
    pub node: PbStreamNode,
    pub fragment_type_mask: FragmentTypeMask,
    pub state_table_ids: HashSet<TableId>,
    /// Context of the job, for the new actors.
    pub ctx: StreamContext,
}

/// An edge from or to a fused fragment, between the fragments that remain.
#[derive(Debug, Clone)]
pub struct AlterInPlaceFusionEdge {
    pub upstream: FragmentId,
    pub relation: DownstreamFragmentRelation,
    /// The fragment that the edge fed before the fusion: the downstream one, or one merged into
    /// it.
    pub old_downstream: FragmentId,
}

/// The fusions run by one barrier.
#[derive(Debug, Clone, Default)]
pub struct AlterInPlaceFusionPlan {
    pub fused: Vec<AlterInPlaceFusedFragment>,
    /// Every edge from or to a fused fragment, each once.
    pub edges: Vec<AlterInPlaceFusionEdge>,
}

/// Edges after the fusion of fragments into the ones that `root_of` gives (each root included):
/// those inside a fused fragment disappear, the others are attached to the roots.
fn fused_edges(
    root_of: &HashMap<FragmentId, FragmentId>,
    relations: impl IntoIterator<Item = (FragmentId, DownstreamFragmentRelation)>,
) -> Vec<AlterInPlaceFusionEdge> {
    relations
        .into_iter()
        .filter_map(|(source, mut relation)| {
            let old_downstream = relation.downstream_fragment_id;
            let upstream = root_of.get(&source).copied().unwrap_or(source);
            let downstream = root_of
                .get(&old_downstream)
                .copied()
                .unwrap_or(old_downstream);
            if upstream == downstream {
                return None;
            }
            relation.downstream_fragment_id = downstream;
            Some(AlterInPlaceFusionEdge {
                upstream,
                relation,
                old_downstream,
            })
        })
        .collect()
}

fn root_of_fragments<'a>(
    fusions: impl IntoIterator<Item = (FragmentId, &'a [FragmentId])>,
) -> HashMap<FragmentId, FragmentId> {
    fusions
        .into_iter()
        .flat_map(|(root, merged)| {
            merged
                .iter()
                .copied()
                .chain([root])
                .map(move |fragment_id| (fragment_id, root))
        })
        .collect()
}

/// The relations from or to one of `fragments`, each once.
async fn relations_around<C: ConnectionTrait>(
    db: &C,
    fragments: &[FragmentId],
) -> MetaResult<Vec<fragment_relation::Model>> {
    Ok(FragmentRelation::find()
        .filter(
            fragment_relation::Column::SourceFragmentId
                .is_in(fragments.iter().copied())
                .or(fragment_relation::Column::TargetFragmentId.is_in(fragments.iter().copied())),
        )
        .all(db)
        .await?)
}

fn to_relation(model: &fragment_relation::Model) -> (FragmentId, DownstreamFragmentRelation) {
    (
        model.source_fragment_id,
        DownstreamFragmentRelation {
            downstream_fragment_id: model.target_fragment_id,
            dispatcher_type: model.dispatcher_type,
            dist_key_indices: model.dist_key_indices.clone().into_u32_array(),
            output_mapping: PbDispatchOutputMapping {
                indices: model.output_indices.clone().into_u32_array(),
                types: model
                    .output_type_mapping
                    .clone()
                    .unwrap_or_default()
                    .to_protobuf(),
            },
        },
    )
}

/// The catalog of a fused fragment, and the internal tables that change fragment.
struct FusedCatalog {
    node: PbStreamNode,
    fragment_type_mask: FragmentTypeMask,
    state_table_ids: HashSet<TableId>,
    moved_tables: Vec<TableId>,
}

/// Fuses `merged` into `root` in the catalog. The nodes are read here, so that what was recorded
/// in them since the fusion was planned (evaluation errors, rate limits) is kept. Fails, for the
/// caller to roll back, if the fragments do not have the same distribution, vnodes, parallelism
/// and job.
async fn fuse_fragments_in_txn<C: ConnectionTrait>(
    txn: &C,
    job_id: JobId,
    root: FragmentId,
    merged: &[FragmentId],
) -> MetaResult<FusedCatalog> {
    let refuse = |reason: String| MetaError::from(anyhow::anyhow!(reason));
    let models: BTreeMap<FragmentId, fragment::Model> = Fragment::find()
        .filter(
            fragment::Column::FragmentId
                .is_in(merged.iter().copied().chain([root]))
                .and(fragment::Column::JobId.eq(job_id)),
        )
        .all(txn)
        .await?
        .into_iter()
        .map(|model| (model.fragment_id, model))
        .collect();
    if models.len() != merged.len() + 1 {
        return Err(refuse(format!(
            "fragments {merged:?} and {root} are not all fragments of job {job_id}"
        )));
    }
    let root_model = &models[&root];
    if let Some(other) = models.values().find(|model| {
        model.distribution_type != root_model.distribution_type
            || model.vnode_count != root_model.vnode_count
            || model.parallelism != root_model.parallelism
    }) {
        return Err(refuse(format!(
            "fragments {} and {root} do not have the same distribution, vnode count and \
             parallelism",
            other.fragment_id
        )));
    }

    let nodes: BTreeMap<u32, PbStreamNode> = models
        .iter()
        .map(|(id, model)| (id.as_raw_id(), model.stream_node.to_protobuf()))
        .collect();
    let node = FragmentFusion {
        root: root.as_raw_id(),
        merged: merged.iter().map(|id| id.as_raw_id()).collect(),
    }
    .fused_node(&nodes.iter().map(|(id, node)| (*id, node)).collect())
    .map_err(refuse)?;
    let mask = models
        .values()
        .fold(0, |mask, model| mask | model.fragment_type_mask);
    let state_table_ids: Vec<TableId> = models
        .values()
        .flat_map(|model| model.state_table_ids.inner_ref().iter().copied())
        .sorted()
        .dedup()
        .collect();

    Fragment::update(fragment::ActiveModel {
        fragment_id: Set(root),
        stream_node: Set(StreamNode::from(&node)),
        state_table_ids: Set(state_table_ids.clone().into()),
        fragment_type_mask: Set(mask),
        ..Default::default()
    })
    .exec(txn)
    .await?;

    // A table references its fragment: move them before the fragments are deleted.
    let moved_tables: Vec<TableId> = Table::find()
        .select_only()
        .column(table::Column::TableId)
        .filter(table::Column::FragmentId.is_in(merged.iter().copied()))
        .into_tuple()
        .all(txn)
        .await?;
    Table::update_many()
        .col_expr(
            table::Column::FragmentId,
            sea_orm::sea_query::SimpleExpr::from(root),
        )
        .filter(table::Column::FragmentId.is_in(merged.iter().copied()))
        .exec(txn)
        .await?;

    let members: Vec<FragmentId> = models.keys().copied().collect();
    let models = relations_around(txn, &members).await?;
    for model in models {
        let (source, target) = (model.source_fragment_id, model.target_fragment_id);
        if !merged.contains(&source) && !merged.contains(&target) {
            continue;
        }
        FragmentRelation::delete_by_id((source, target))
            .exec(txn)
            .await?;
        // A merged fragment only feeds another member; what feeds it feeds the root.
        if !members.contains(&source) {
            fragment_relation::Model {
                target_fragment_id: root,
                ..model
            }
            .into_active_model()
            .insert(txn)
            .await?;
        }
    }
    Fragment::delete_many()
        .filter(fragment::Column::FragmentId.is_in(merged.iter().copied()))
        .exec(txn)
        .await?;
    Ok(FusedCatalog {
        node,
        fragment_type_mask: mask.into(),
        state_table_ids: state_table_ids.into_iter().collect(),
        moved_tables,
    })
}

impl CatalogController {
    /// Plans the clean-up of the jobs `job_ids`: runs its catalog changes in a transaction that
    /// is rolled back, so that they are known to apply before the barrier. What cannot be
    /// cleaned up safely is left as it is, with a log. The caller holds the reschedule lock.
    pub async fn plan_alter_in_place_cleanup(
        &self,
        job_ids: &[JobId],
    ) -> MetaResult<AlterInPlaceFusionPlan> {
        let inner = self.inner.write().await;
        let mut plan = AlterInPlaceFusionPlan::default();
        let mut relations: HashMap<(FragmentId, FragmentId), DownstreamFragmentRelation> =
            HashMap::new();
        for &job_id in job_ids {
            let Some(job) = streaming_job::Entity::find_by_id(job_id)
                .one(&inner.db)
                .await?
                .filter(|job| job.job_status == JobStatus::Created)
            else {
                continue;
            };
            let nodes: BTreeMap<u32, PbStreamNode> = Fragment::find()
                .select_only()
                .column(fragment::Column::FragmentId)
                .column(fragment::Column::StreamNode)
                .filter(fragment::Column::JobId.eq(job_id))
                .into_tuple::<(FragmentId, StreamNode)>()
                .all(&inner.db)
                .await?
                .into_iter()
                .map(|(id, node)| (id.as_raw_id(), node.to_protobuf()))
                .collect();
            let ids: Vec<FragmentId> = nodes.keys().copied().map(FragmentId::from).collect();
            let around: Vec<_> = relations_around(&inner.db, &ids)
                .await?
                .iter()
                .map(to_relation)
                .collect();
            let edges: Vec<FusionEdge> = around
                .iter()
                .map(|(source, relation)| FusionEdge {
                    upstream: source.as_raw_id(),
                    downstream: relation.downstream_fragment_id.as_raw_id(),
                    output_mapping: relation.output_mapping.clone(),
                })
                .collect();
            let FusionPlan { fusions, left } = FusionPlan::compute(
                &nodes.iter().map(|(id, node)| (*id, node)).collect(),
                &edges,
            );
            for reason in left {
                tracing::info!(%job_id, %reason, "exchange of an in-place alteration left in place");
            }
            for fusion in fusions {
                let root = FragmentId::from(fusion.root);
                let merged: Vec<FragmentId> = fusion
                    .merged
                    .iter()
                    .copied()
                    .map(FragmentId::from)
                    .collect();
                let planned = match self.fusion_actors_refusal(root, &merged, &around) {
                    Some(reason) => Err(MetaError::from(anyhow::anyhow!(reason))),
                    None => {
                        let txn = inner.db.begin().await?;
                        let planned = fuse_fragments_in_txn(&txn, job_id, root, &merged).await;
                        txn.rollback().await?;
                        planned
                    }
                };
                match planned {
                    Ok(fused) => plan.fused.push(AlterInPlaceFusedFragment {
                        job_id,
                        root,
                        merged,
                        node: fused.node,
                        fragment_type_mask: fused.fragment_type_mask,
                        state_table_ids: fused.state_table_ids,
                        ctx: job.stream_context(),
                    }),
                    Err(e) => tracing::info!(
                        %job_id,
                        %root,
                        ?merged,
                        error = %e.as_report(),
                        "exchange of an in-place alteration left in place"
                    ),
                }
            }
            relations.extend(
                around.into_iter().map(|(source, relation)| {
                    ((source, relation.downstream_fragment_id), relation)
                }),
            );
        }
        let root_of = root_of_fragments(plan.fused.iter().map(|f| (f.root, f.merged.as_slice())));
        plan.edges = fused_edges(
            &root_of,
            relations
                .into_iter()
                .filter(|((source, target), _)| {
                    root_of.contains_key(source) || root_of.contains_key(target)
                })
                .map(|((source, _), relation)| (source, relation)),
        );
        Ok(plan)
    }

    /// Why the actors of the root cannot take the place of those of the merged fragments, if they
    /// cannot. The vnodes of the merged fragments may move between actors and workers, as with a
    /// reschedule: the new actors open the state tables once the epoch of the barrier is
    /// committed. A `NoShuffle` edge from a fragment that keeps running does not follow them.
    fn fusion_actors_refusal(
        &self,
        root: FragmentId,
        merged: &[FragmentId],
        relations: &[(FragmentId, DownstreamFragmentRelation)],
    ) -> Option<String> {
        let guard = self.env.shared_actor_infos().read_guard();
        let bitmaps = |fragment_id: FragmentId| {
            guard.get_fragment(fragment_id).map(|info| {
                info.actors
                    .values()
                    .map(|actor| actor.vnode_bitmap.clone())
                    .collect_vec()
            })
        };
        let Some(of_root) = bitmaps(root) else {
            return Some(format!("fragment {root} is not running"));
        };
        merged.iter().find_map(|&fragment_id| {
            let Some(of_merged) = bitmaps(fragment_id) else {
                return Some(format!("fragment {fragment_id} is not running"));
            };
            if of_merged.len() != of_root.len() {
                return Some(format!(
                    "fragments {fragment_id} and {root} do not have the same number of actors"
                ));
            }
            let fed_by_no_shuffle = relations.iter().any(|(source, relation)| {
                relation.downstream_fragment_id == fragment_id
                    && relation.dispatcher_type == DispatcherType::NoShuffle
                    && !merged.contains(source)
            });
            (fed_by_no_shuffle && of_merged.iter().any(|bitmap| !of_root.contains(bitmap))).then(
                || {
                    format!(
                        "fragment {fragment_id} is fed without shuffle and its actors do not have \
                         the vnodes of those of fragment {root}"
                    )
                },
            )
        })
    }

    /// Commits the clean-up in the catalog, in one transaction, and notifies it. Called once
    /// the epoch that its barrier closes is committed, before the barrier is reported complete:
    /// an error fails the barrier, and the recovery builds the graph of the catalog.
    pub async fn commit_alter_in_place_cleanup(
        &self,
        fused: &[(JobId, FragmentId, Vec<FragmentId>)],
    ) -> MetaResult<()> {
        test_pause_at("alter_in_place_before_cleanup_commit").await;
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let mut moved_tables = vec![];
        for (job_id, root, merged) in fused {
            moved_tables.extend(
                fuse_fragments_in_txn(&txn, *job_id, *root, merged)
                    .await?
                    .moved_tables,
            );
        }
        let mut objects = vec![];
        for (table, object) in Table::find()
            .find_also_related(Object)
            .filter(table::Column::TableId.is_in(moved_tables))
            .all(&txn)
            .await?
        {
            let job = streaming_job::Entity::find_by_id(table.job_id())
                .one(&txn)
                .await?;
            objects.push(PbObject {
                object_info: Some(PbObjectInfo::Table(
                    ObjectModel(table, object.expect("a table has an object"), job).into(),
                )),
            });
        }
        txn.commit().await?;
        drop(inner);

        let notification_manager = self.env.notification_manager();
        notification_manager.notify_serving_fragment_mapping_delete(
            fused
                .iter()
                .flat_map(|(_, _, merged)| merged.iter().copied())
                .collect(),
        );
        notification_manager.notify_serving_fragment_mapping_update(
            fused.iter().map(|(_, root, _)| *root).collect(),
        );
        if !objects.is_empty() {
            self.notify_frontend(
                NotificationOperation::Update,
                NotificationInfo::ObjectGroup(PbObjectGroup {
                    objects,
                    dependencies: vec![],
                }),
            )
            .await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn relation(source: u32, target: u32) -> (FragmentId, DownstreamFragmentRelation) {
        (
            source.into(),
            DownstreamFragmentRelation {
                downstream_fragment_id: target.into(),
                dispatcher_type: DispatcherType::Hash,
                dist_key_indices: vec![0],
                output_mapping: PbDispatchOutputMapping::identical(1),
            },
        )
    }

    /// Two fused fragments that feed each other: 1 <- {2, 3} feeds 10 <- {11}, between fragments
    /// that keep running.
    #[test]
    fn test_fused_edges() {
        let root_of = root_of_fragments([
            (1.into(), [2.into(), 3.into()].as_slice()),
            (10.into(), [11.into()].as_slice()),
        ]);
        let edges = fused_edges(
            &root_of,
            [
                relation(3, 2),
                relation(2, 1),
                relation(11, 10),
                relation(20, 3),
                relation(21, 1),
                relation(1, 11),
                relation(1, 22),
                relation(10, 23),
            ],
        );
        let edges: Vec<(u32, u32, u32)> = edges
            .iter()
            .map(|e| {
                (
                    e.upstream.as_raw_id(),
                    e.relation.downstream_fragment_id.as_raw_id(),
                    e.old_downstream.as_raw_id(),
                )
            })
            .collect();
        assert_eq!(
            edges,
            [
                (20, 1, 3),
                (21, 1, 1),
                (1, 10, 11),
                (1, 22, 22),
                (10, 23, 23)
            ]
        );
    }
}
