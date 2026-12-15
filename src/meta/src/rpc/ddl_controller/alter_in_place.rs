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

//! Fork: switch-over of an in-place `ALTER MATERIALIZED VIEW` to its shadow job (lot 3 of
//! `docs/fork/alter-view-in-place.md`, section 6.2).
//!
//! Under the reschedule lock, the impact plan is computed again on the fragments in place as
//! the meta service sees them ([`AlterPlanDiff::plan_switch`]), the fragments that receive the
//! diff are checked, then two barriers run:
//!
//! 1. install (checkpoint `B`): the replaced fragments of the view and the staging fragment of
//!    the shadow job stop, the view adopts the recomputed fragments, and a reconcile fragment
//!    on the edge of the high cut merges the stored copy with the staging table at `B.prev`
//!    and emits the diff to the kept consumer before passing the live stream through;
//! 2. finish (checkpoint `B + 1`): the reconcile fragment is replaced by the direct edge from
//!    the producer to the consumer.
//!
//! The catalog is committed once both barriers are collected, in one transaction. The
//! reconcile fragment is never persisted.

use std::collections::HashSet;

use risingwave_common::catalog::FragmentTypeMask;
use risingwave_common::hash::VnodeCountCompat;
use risingwave_common::id::JobId;
use risingwave_common::util::alter_plan_diff::{
    AlterPlanDiff, PlanGraph, ShadowOptions, downstream_refusal,
};
use risingwave_meta_model::{JobStatus, ObjectId, TableId};
use risingwave_pb::catalog::PbTable;
use risingwave_pb::meta::list_table_fragments_response::{
    ActorInfo, FragmentInfo, TableFragmentInfo,
};
use risingwave_pb::stream_plan::StreamFragmentGraph as StreamFragmentGraphProto;

use super::DdlController;
use crate::barrier::{
    AlterInPlaceRebuiltConsumer, AlterInPlaceSwitchPlan, AlterInPlaceSwitchStep, Command,
};
use crate::controller::alter_in_place::AlterInPlaceCatalogSwitch;
use crate::controller::id::IdCategory;
use crate::manager::NotificationVersion;
use crate::model::{DownstreamFragmentRelation, FragmentId, StreamContext};
use crate::{MetaError, MetaResult};

/// Suffix of the name of the shadow job (`SHADOW_NAME_SUFFIX` in the frontend).
const SHADOW_NAME_SUFFIX: &str = "__alter_in_place_shadow";

fn refused(reason: impl std::fmt::Display) -> MetaError {
    MetaError::invalid_parameter(format!(
        "cannot switch to the new definition in place: {reason}"
    ))
}

impl DdlController {
    /// The fragments of a job in place, in the form returned by `ListTableFragments`.
    async fn alter_in_place_fragment_info(&self, job_id: JobId) -> MetaResult<TableFragmentInfo> {
        let catalog = &self.metadata_manager.catalog_controller;
        let (table_fragments, fragment_actors, _) = catalog.get_job_fragments_by_id(job_id).await?;
        let mut dispatchers = catalog
            .get_fragment_actor_dispatchers(table_fragments.fragment_ids().collect())
            .await?;
        let ctx = table_fragments.ctx.to_protobuf();
        Ok(TableFragmentInfo {
            fragments: table_fragments
                .fragments
                .into_iter()
                .map(|(id, fragment)| FragmentInfo {
                    id,
                    actors: fragment_actors
                        .get(&id)
                        .into_iter()
                        .flatten()
                        .map(|actor| ActorInfo {
                            id: actor.actor_id,
                            node: Some(fragment.nodes.clone()),
                            dispatcher: dispatchers
                                .get_mut(&fragment.fragment_id)
                                .and_then(|dispatchers| dispatchers.remove(&actor.actor_id))
                                .unwrap_or_default(),
                        })
                        .collect(),
                })
                .collect(),
            ctx: Some(ctx),
        })
    }

    /// Updates the definition and the dependencies of the materialized view `view` (its new
    /// catalog), whose new plan `fragment_graph` is identical to the plan in place: nothing to
    /// recompute, no barrier. Refused, with nothing changed, if the plans differ.
    async fn alter_materialized_view_definition_in_place(
        &self,
        view: PbTable,
        fragment_graph: StreamFragmentGraphProto,
        dependencies: HashSet<ObjectId>,
    ) -> MetaResult<NotificationVersion> {
        let catalog = &self.metadata_manager.catalog_controller;
        let view_job_id = view.id.as_job_id();
        // No reschedule nor switch-over may change the fragments between the check and the
        // catalog update.
        let _reschedule_guard = self.stream_manager.reschedule_lock_write_guard().await;
        if catalog.get_streaming_job_status(view_job_id).await? != JobStatus::Created {
            return Err(refused(format!("job {view_job_id} is not created")));
        }
        let view_info = self.alter_in_place_fragment_info(view_job_id).await?;
        let old = PlanGraph::from_table_fragment_info(&view_info)
            .map_err(|e| refused(format!("fragments in place: {}", e.0)))?;
        let new = PlanGraph::from_fragment_graph(&fragment_graph, Some(&view))
            .map_err(|e| refused(format!("new plan: {}", e.0)))?;
        let diff = AlterPlanDiff::compute(&old, &new);
        if !diff.is_unchanged() {
            return Err(refused(format!(
                "the plan of the new definition is not the plan in place:\n{}",
                diff.explain_lines().join("\n")
            )));
        }
        tracing::info!(
            view = %view.name,
            "in-place alteration with an unchanged plan: only the definition is updated"
        );
        catalog
            .alter_in_place_update_definition(view_job_id, view.definition, dependencies)
            .await
    }

    /// Switches the materialized view `view` (its new catalog, as planned for the new
    /// definition) to its shadow job `shadow_job_id`, built by the frontend from
    /// `fragment_graph`. Refused, with nothing changed, when the switch-over cannot be done
    /// safely; the frontend then drops the shadow.
    pub(crate) async fn alter_materialized_view_in_place(
        &self,
        view: PbTable,
        fragment_graph: StreamFragmentGraphProto,
        shadow_job_id: Option<JobId>,
        dependencies: HashSet<ObjectId>,
    ) -> MetaResult<NotificationVersion> {
        let Some(shadow_job_id) = shadow_job_id else {
            return self
                .alter_materialized_view_definition_in_place(view, fragment_graph, dependencies)
                .await;
        };
        let catalog = &self.metadata_manager.catalog_controller;
        let view_job_id = view.id.as_job_id();
        // No reschedule may change the actors between the planning and the barriers.
        let _reschedule_guard = self.stream_manager.reschedule_lock_write_guard().await;

        // The view and the shadow job, as the meta service sees them.
        let view_in_place = catalog.get_table_by_id(view.id).await?;
        let shadow_table = catalog
            .get_table_by_id(shadow_job_id.as_mv_table_id())
            .await?;
        if shadow_table.name != format!("{}{SHADOW_NAME_SUFFIX}", view_in_place.name)
            || shadow_table.schema_id != view_in_place.schema_id
            || shadow_table.database_id != view_in_place.database_id
        {
            return Err(refused(format!(
                "\"{}\" is not the shadow of \"{}\"",
                shadow_table.name, view_in_place.name
            )));
        }
        for job_id in [view_job_id, shadow_job_id] {
            if catalog.get_streaming_job_status(job_id).await? != JobStatus::Created {
                return Err(refused(format!("job {job_id} is not created")));
            }
        }
        let view_info = self.alter_in_place_fragment_info(view_job_id).await?;
        let shadow_info = self.alter_in_place_fragment_info(shadow_job_id).await?;

        // The impact plan, computed again on the fragments in place.
        let options = ShadowOptions {
            job_table: &view,
            name: shadow_table.name.clone(),
            definition: shadow_table.definition.clone(),
            vnode_count: view_in_place.vnode_count() as u32,
        };
        let plan = AlterPlanDiff::plan_switch(&view_info, &shadow_info, fragment_graph, &options)
            .map_err(refused)?;
        tracing::info!(
            view = %view_in_place.name,
            "switch-over of an in-place alteration:\n{}",
            plan.explain_lines().join("\n")
        );

        // The table of the view stays where it is: in a kept fragment, or in the rebuilt
        // fragment, which keeps its id and its state tables.
        let view_table_fragment = view_in_place.fragment_id.as_raw_id();
        let rebuilt_fragment = plan.rebuilt_consumer.as_ref().map(|r| r.fragment_id);
        if !plan.kept_fragments.contains(&view_table_fragment)
            && rebuilt_fragment != Some(view_table_fragment)
        {
            return Err(refused(
                "the fragment of the table of the view is recomputed: not supported yet",
            ));
        }

        // Every fragment that receives the diff must absorb it in one epoch (section 7.3 of the
        // design and audit of section 14.5).
        let downstream = catalog
            .alter_in_place_downstream_fragments(plan.consumer_fragment.into())
            .await?;
        for (fragment_id, job_id, node, status) in &downstream {
            // A rebuilt consumer is checked with its new node: the subtree below the cut goes.
            let node = match &plan.rebuilt_consumer {
                Some(rebuilt) if rebuilt.fragment_id == fragment_id.as_raw_id() => &rebuilt.node,
                _ => node,
            };
            if *status != JobStatus::Created {
                return Err(refused(format!(
                    "job {job_id} downstream of the view is still being created"
                )));
            }
            if let Some(reason) = downstream_refusal(node) {
                return Err(refused(format!(
                    "fragment {fragment_id} of job {job_id} downstream of the change: {reason}"
                )));
            }
        }

        let reconcile_fragment = FragmentId::from(
            self.env
                .id_gen_manager()
                .generate::<{ IdCategory::Fragment }>() as u32,
        );
        let ctx = view_info
            .ctx
            .as_ref()
            .map(StreamContext::from_protobuf)
            .unwrap_or_default();
        let fragment = |id: u32| FragmentId::from(id);
        let fragments = |ids: &[u32]| ids.iter().copied().map(FragmentId::from).collect();

        // A rebuilt consumer keeps its edges with the kept fragments around it.
        let rebuilt_consumer = match &plan.rebuilt_consumer {
            None => None,
            Some(rebuilt) => {
                let consumer = fragment(rebuilt.fragment_id);
                let downstream_relations = catalog
                    .get_fragment_downstream_relations(vec![consumer])
                    .await?
                    .remove(&consumer)
                    .unwrap_or_default();
                let mut upstream_relations = vec![];
                for (upstream, relations) in catalog
                    .get_fragment_downstream_relations(fragments(&rebuilt.upstream_fragments))
                    .await?
                {
                    upstream_relations.extend(
                        relations
                            .into_iter()
                            .filter(|r| r.downstream_fragment_id == consumer)
                            .map(|r| (upstream, r)),
                    );
                }
                let mut found: Vec<u32> = upstream_relations
                    .iter()
                    .map(|(u, _)| u.as_raw_id())
                    .collect();
                found.sort_unstable();
                found.dedup();
                if found != rebuilt.upstream_fragments {
                    return Err(refused(format!(
                        "the edges into fragment {consumer} come from {found:?}, expected {:?}",
                        rebuilt.upstream_fragments
                    )));
                }
                Some(AlterInPlaceRebuiltConsumer {
                    node: rebuilt.node.clone(),
                    fragment_type_mask: FragmentTypeMask::from(rebuilt.fragment_type_mask),
                    state_table_ids: rebuilt
                        .state_table_ids
                        .iter()
                        .copied()
                        .map(TableId::from)
                        .collect(),
                    upstream_relations,
                    downstream_relations,
                })
            }
        };
        let switch = AlterInPlaceSwitchPlan {
            view_job_id,
            shadow_job_id,
            replaced_fragments: fragments(&plan.replaced_fragments),
            adopted_fragments: fragments(&plan.adopted_fragments),
            staging_fragment: fragment(plan.staging_fragment),
            producer_fragment: fragment(plan.producer_fragment),
            consumer_fragment: fragment(plan.consumer_fragment),
            old_producer_fragment: plan.old_producer_fragment.map(fragment),
            rebuilt_consumer,
            reconcile_fragment,
            reconcile_node: plan.reconcile_node.clone(),
            staging_strategy: plan.staging_strategy.clone(),
            high_cut_strategy: plan.high_cut_strategy.clone(),
            ctx,
        };

        let database_id = catalog.get_object_database_id(view_job_id).await?;
        self.stream_manager
            .barrier_scheduler
            .run_multiple_commands(
                database_id,
                vec![
                    Command::AlterInPlaceSwitch(AlterInPlaceSwitchStep::Install(switch.clone())),
                    Command::AlterInPlaceSwitch(AlterInPlaceSwitchStep::Finish(switch)),
                ],
            )
            .await?;

        // Both barriers are collected: commit the catalog.
        let dropped_table_ids: Vec<TableId> = plan
            .dropped_state_table_ids
            .iter()
            .copied()
            .map(TableId::from)
            .collect();
        let version = catalog
            .finish_alter_in_place_switch(AlterInPlaceCatalogSwitch {
                view_job_id,
                shadow_job_id,
                definition: view.definition.clone(),
                dependencies,
                adopted_fragments: fragments(&plan.adopted_fragments),
                adopted_table_ids: plan
                    .adopted_state_table_ids
                    .iter()
                    .copied()
                    .map(TableId::from)
                    .collect(),
                replaced_fragments: fragments(&plan.replaced_fragments),
                staging_fragment: fragment(plan.staging_fragment),
                dropped_table_ids: dropped_table_ids.clone(),
                producer_fragment: fragment(plan.producer_fragment),
                consumer_fragment: fragment(plan.consumer_fragment),
                old_producer_fragment: plan.old_producer_fragment.map(fragment),
                rebuilt_consumer: plan.rebuilt_consumer.as_ref().map(|rebuilt| {
                    (
                        rebuilt.node.clone(),
                        rebuilt
                            .state_table_ids
                            .iter()
                            .copied()
                            .map(TableId::from)
                            .collect(),
                        rebuilt.fragment_type_mask as i32,
                        fragments(&rebuilt.removed_upstream_fragments),
                    )
                }),
                high_cut: DownstreamFragmentRelation::from((
                    fragment(plan.consumer_fragment),
                    plan.high_cut_strategy.clone(),
                )),
            })
            .await?;

        self.stream_manager
            .hummock_manager
            .unregister_table_ids(dropped_table_ids.clone())
            .await?;
        catalog.complete_dropped_tables(dropped_table_ids).await;
        Ok(version)
    }
}
