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

//! Fork: the barrier that fuses fragments back into one after the switch-over of an in-place
//! alteration (see `controller/alter_in_place_cleanup.rs`).
//!
//! The actors of the merged fragments and the old ones of the fused fragment stop at the
//! barrier, after writing the epoch that it closes; the new actors, created by the barrier with
//! the workers and vnodes of the old ones, open the state tables of both once that epoch is
//! committed. No table has two writers in one epoch, and none is created, dropped or copied.

use std::collections::{HashMap, HashSet};

use risingwave_meta_model::DispatcherType;
use risingwave_pb::stream_plan::PbUpdateMutation;
use risingwave_pb::stream_plan::barrier_mutation::Mutation;
use risingwave_pb::stream_plan::update_mutation::PbDispatcherUpdate;

use super::state::{ApplyCommandResult, aligned_fragment, with_workers};
use crate::MetaResult;
use crate::barrier::checkpoint::DatabaseCheckpointControl;
use crate::barrier::command::PostCollectCommand;
use crate::barrier::edge_builder::{EdgeBuilderFragmentInfo, FragmentEdgeBuilder};
use crate::barrier::partial_graph::PartialGraphManager;
use crate::barrier::rpc::to_partial_graph_id;
use crate::controller::alter_in_place_cleanup::AlterInPlaceFusionPlan;
use crate::controller::fragment::InflightFragmentInfo;
use crate::model::{ActorId, FragmentId, StreamActor};

/// The new actors of a fused fragment.
struct Fused {
    root: FragmentId,
    info: InflightFragmentInfo,
    actors: Vec<StreamActor>,
    old_actors: Vec<ActorId>,
}

impl DatabaseCheckpointControl {
    /// Checks, before the barrier is injected, that the graph is the one that was planned on. A
    /// refusal changes nothing.
    pub(super) fn check_alter_in_place_cleanup(
        &self,
        plan: &AlterInPlaceFusionPlan,
    ) -> Result<(), String> {
        let info = &self.database_info;
        if self.state.is_paused() {
            return Err("the streaming graph is paused".to_owned());
        }
        if plan.fused.is_empty() {
            return Err("nothing to fuse".to_owned());
        }
        for fused in &plan.fused {
            for &fragment_id in fused.merged.iter().chain([&fused.root]) {
                if info.fragment_job_status(fragment_id) != Some((fused.job_id, true)) {
                    return Err(format!(
                        "fragment {fragment_id} is not running in the created job {}",
                        fused.job_id
                    ));
                }
            }
            let root = info.fragment(fused.root);
            for &fragment_id in &fused.merged {
                let merged = info.fragment(fragment_id);
                if merged.distribution_type != root.distribution_type
                    || merged.vnode_count != root.vnode_count
                    || merged.actors.len() != root.actors.len()
                {
                    return Err(format!(
                        "fragments {fragment_id} and {} do not have the same distribution and \
                         number of actors",
                        fused.root
                    ));
                }
                // The vnodes may move between actors, but not away from a running actor that
                // feeds them without shuffle.
                let fed_by_no_shuffle = plan.edges.iter().any(|edge| {
                    edge.old_downstream == fragment_id
                        && edge.relation.dispatcher_type == DispatcherType::NoShuffle
                });
                if fed_by_no_shuffle
                    && merged.actors.values().any(|actor| {
                        root.actors
                            .values()
                            .all(|other| other.vnode_bitmap != actor.vnode_bitmap)
                    })
                {
                    return Err(format!(
                        "fragment {fragment_id} is fed without shuffle and its actors do not have \
                         the vnodes of those of fragment {}",
                        fused.root
                    ));
                }
            }
            let in_place: HashSet<_> = fused
                .merged
                .iter()
                .chain([&fused.root])
                .flat_map(|&fragment_id| info.fragment(fragment_id).state_table_ids.iter())
                .copied()
                .collect();
            if in_place != fused.state_table_ids {
                return Err(format!(
                    "the state tables of fragment {} changed since the fusion was planned",
                    fused.root
                ));
            }
        }
        for edge in &plan.edges {
            for fragment_id in [edge.upstream, edge.relation.downstream_fragment_id] {
                match info.fragment_job_status(fragment_id) {
                    Some((_, true)) => {}
                    Some((job_id, false)) => {
                        return Err(format!(
                            "fragment {fragment_id} belongs to job {job_id}, which is being \
                             created"
                        ));
                    }
                    None => return Err(format!("fragment {fragment_id} is not running")),
                }
            }
        }
        Ok(())
    }

    pub(super) fn apply_alter_in_place_cleanup(
        &mut self,
        plan: AlterInPlaceFusionPlan,
        partial_graph_manager: &PartialGraphManager,
    ) -> MetaResult<ApplyCommandResult> {
        let control_stream_manager = partial_graph_manager.control_stream_manager();
        let partial_graph_id = to_partial_graph_id(self.database_info.database_id, None);
        let actor_id_generator = control_stream_manager.env.actor_id_generator();

        let fused: Vec<Fused> = plan
            .fused
            .iter()
            .map(|f| {
                let old = self.database_info.fragment(f.root);
                let (info, actors) = aligned_fragment(
                    old,
                    f.root,
                    f.fragment_type_mask,
                    f.node.clone(),
                    f.state_table_ids.clone(),
                    &f.ctx,
                    actor_id_generator,
                );
                Fused {
                    root: f.root,
                    old_actors: old.actors.keys().copied().collect(),
                    info,
                    actors,
                }
            })
            .collect();
        let fused_of: HashMap<FragmentId, &Fused> = fused.iter().map(|f| (f.root, f)).collect();

        let endpoints: HashSet<FragmentId> = plan
            .edges
            .iter()
            .flat_map(|edge| [edge.upstream, edge.relation.downstream_fragment_id])
            .collect();
        let mut builder = FragmentEdgeBuilder::new(endpoints.into_iter().map(|fragment_id| {
            let info = match fused_of.get(&fragment_id) {
                Some(fused) => &fused.info,
                None => self.database_info.fragment(fragment_id),
            };
            (
                fragment_id,
                EdgeBuilderFragmentInfo::from_inflight(
                    info,
                    partial_graph_id,
                    control_stream_manager,
                ),
            )
        }));
        for edge in &plan.edges {
            let downstream = edge.relation.downstream_fragment_id;
            builder.add_edge(edge.upstream, &edge.relation);
            // A running consumer of a fused fragment reads its new actors.
            if !fused_of.contains_key(&downstream) {
                builder.replace_upstream(downstream, edge.upstream, edge.upstream);
            }
        }
        let mut built = builder.build();

        let mut mutation = PbUpdateMutation::default();
        for f in &fused {
            mutation.dropped_actors.extend(f.old_actors.iter().copied());
        }
        let merged_fragments: Vec<FragmentId> = plan
            .fused
            .iter()
            .flat_map(|f| f.merged.iter().copied())
            .collect();
        for &fragment_id in &merged_fragments {
            mutation.dropped_actors.extend(
                self.database_info
                    .fragment(fragment_id)
                    .actors
                    .keys()
                    .copied(),
            );
        }
        // The running upstream fragments: the dispatcher to the fused fragment itself changes
        // actors; the one to a merged fragment goes with its actors, a new one replaces it.
        for edge in &plan.edges {
            let downstream = edge.relation.downstream_fragment_id;
            let Some(consumer) = fused_of.get(&downstream) else {
                continue;
            };
            if fused_of.contains_key(&edge.upstream) {
                continue;
            }
            let Some(dispatchers) = built.dispatchers.get_mut(&edge.upstream) else {
                continue;
            };
            for (&actor_id, dispatchers) in dispatchers {
                for dispatcher in
                    dispatchers.extract_if(.., |dispatcher| dispatcher.dispatcher_id == downstream)
                {
                    if edge.old_downstream == downstream {
                        mutation.dispatcher_update.push(PbDispatcherUpdate {
                            actor_id,
                            dispatcher_id: dispatcher.dispatcher_id,
                            hash_mapping: dispatcher.hash_mapping,
                            added_downstream_actor_id: dispatcher.downstream_actor_id,
                            removed_downstream_actor_id: consumer.old_actors.clone(),
                        });
                    } else {
                        mutation
                            .actor_new_dispatchers
                            .entry(actor_id)
                            .or_default()
                            .dispatchers
                            .push(dispatcher);
                    }
                }
            }
        }
        mutation.merge_update = built
            .merge_updates
            .drain()
            .flat_map(|(_, updates)| updates)
            .collect();

        let to_create: Vec<_> = fused
            .iter()
            .map(|f| {
                (
                    f.root,
                    &f.info.nodes,
                    with_workers(&f.info, &f.actors),
                    self.database_info
                        .fragment_subscribers(f.root)
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        let actors_to_create = built.collect_actors_to_create(to_create.into_iter().map(
            |(fragment_id, node, actors, subscribers)| {
                (fragment_id, node, actors.into_iter(), subscribers)
            },
        ));

        let mut post_applies = vec![];
        for f in fused {
            self.database_info
                .pre_apply_rebuild_fragment(f.root, f.info.nodes, f.info.actors);
            post_applies.push((
                f.root,
                f.old_actors,
                f.info.state_table_ids,
                f.info.fragment_type_mask,
            ));
        }
        // The stopped actors still collect this barrier, and their tables are committed by it.
        let (table_ids, node_actors) = self.collect_base_info();
        self.database_info
            .post_apply_remove_fragments(merged_fragments);
        for (root, old_actors, state_table_ids, mask) in post_applies {
            self.database_info.post_apply_rebuild_fragment(
                root,
                &old_actors,
                state_table_ids,
                mask,
            );
        }
        Ok((
            Some(Mutation::Update(mutation)),
            table_ids,
            Some(actors_to_create),
            node_actors,
            PostCollectCommand::AlterInPlaceCleanup {
                fused: plan
                    .fused
                    .into_iter()
                    .map(|f| (f.job_id, f.root, f.merged))
                    .collect(),
            },
        ))
    }
}
