// Copyright 2024 RisingWave Labs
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

use std::assert_matches;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::mem::take;
use std::sync::atomic::AtomicU32;

use risingwave_common::bail;
use risingwave_common::bitmap::Bitmap;
use risingwave_common::catalog::{FragmentTypeMask, TableId};
use risingwave_common::hash::VnodeCountCompat;
use risingwave_common::id::JobId;
use risingwave_common::util::epoch::Epoch;
use risingwave_common::util::stream_graph_visitor::{visit_stream_node, visit_stream_node_mut};
use risingwave_meta_model::fragment::DistributionType;
use risingwave_meta_model::{DispatcherType, WorkerId, streaming_job};
use risingwave_pb::common::WorkerNode;
use risingwave_pb::hummock::HummockVersionStats;
use risingwave_pb::id::SubscriberId;
use risingwave_pb::source::{ConnectorSplit, ConnectorSplits};
use risingwave_pb::stream_plan::barrier_mutation::{Mutation, PbMutation};
use risingwave_pb::stream_plan::stream_node::NodeBody;
use risingwave_pb::stream_plan::update_mutation::PbDispatcherUpdate;
use risingwave_pb::stream_plan::{
    AddMutation, PbDispatchers, PbStartFragmentBackfillMutation, PbStreamNode,
    PbSubscriptionUpstreamInfo, PbUpdateMutation, PbUpstreamSinkInfo,
};
use tracing::warn;

use crate::barrier::cdc_progress::CdcTableBackfillTracker;
use crate::barrier::checkpoint::{
    BatchRefreshJobCheckpointControl, BatchRefreshLogicalFragments, CreatingStreamingJobControl,
    DatabaseCheckpointControl, IndependentCheckpointJobControl,
};
use crate::barrier::command::{
    AlterInPlaceRebuiltConsumer, AlterInPlaceRewirePlan, AlterInPlaceSwitchPlan,
    AlterInPlaceSwitchStep, CreateStreamingJobCommandInfo, PostCollectCommand, ReschedulePlan,
    ThrottleConfigMap,
};
use crate::barrier::context::CreateSnapshotBackfillJobCommandInfo;
use crate::barrier::edge_builder::{
    EdgeBuilderFragmentInfo, FragmentEdgeBuildResult, FragmentEdgeBuilder,
};
use crate::barrier::info::{
    BarrierInfo, CreateStreamingJobStatus, InflightDatabaseInfo, InflightStreamingJobInfo,
    SubscriberType,
};
use crate::barrier::notifier::NotifierStarter;
use crate::barrier::partial_graph::{PartialGraphBarrierInfo, PartialGraphManager};
use crate::barrier::rpc::to_partial_graph_id;
use crate::barrier::schedule::PeriodicBarriers;
use crate::barrier::{BarrierKind, Command, CreateStreamingJobType, TracedEpoch};
use crate::controller::fragment::{InflightActorInfo, InflightFragmentInfo};
use crate::controller::scale::{
    ComponentFragmentAligner, EnsembleActorTemplate, LoadedFragment, NoShuffleEnsemble,
    build_no_shuffle_fragment_graph_edges, find_no_shuffle_graphs, fragment_sink_group,
};
use crate::model::{
    ActorId, ActorNewNoShuffle, DownstreamFragmentRelation, FragmentDownstreamRelation, FragmentId,
    StreamActor, StreamContext, StreamJobActorsToCreate, StreamJobFragmentsToCreate,
};
use crate::stream::cdc::parallel_cdc_table_backfill_fragment;
use crate::stream::{
    GlobalActorIdGen, ReplaceJobSplitPlan, SourceManager, SplitAssignment,
    fill_snapshot_backfill_epoch,
};
use crate::{MetaError, MetaResult};

/// The latest state of `GlobalBarrierWorker` after injecting the latest barrier.
pub(in crate::barrier) struct BarrierWorkerState {
    /// The last sent `prev_epoch`
    ///
    /// There's no need to persist this field. On recovery, we will restore this from the latest
    /// committed snapshot in `HummockManager`.
    in_flight_prev_epoch: TracedEpoch,

    /// The `prev_epoch` of pending non checkpoint barriers
    pending_non_checkpoint_barriers: Vec<u64>,

    /// Whether the cluster is paused.
    is_paused: bool,
}

impl BarrierWorkerState {
    pub(super) fn new() -> Self {
        Self {
            in_flight_prev_epoch: TracedEpoch::new(Epoch::now()),
            pending_non_checkpoint_barriers: vec![],
            is_paused: false,
        }
    }

    pub fn recovery(in_flight_prev_epoch: TracedEpoch, is_paused: bool) -> Self {
        Self {
            in_flight_prev_epoch,
            pending_non_checkpoint_barriers: vec![],
            is_paused,
        }
    }

    pub fn is_paused(&self) -> bool {
        self.is_paused
    }

    fn set_is_paused(&mut self, is_paused: bool) {
        if self.is_paused != is_paused {
            tracing::info!(
                currently_paused = self.is_paused,
                newly_paused = is_paused,
                "update paused state"
            );
            self.is_paused = is_paused;
        }
    }

    pub fn in_flight_prev_epoch(&self) -> &TracedEpoch {
        &self.in_flight_prev_epoch
    }

    /// Returns the `BarrierInfo` for the next barrier, and updates the state.
    pub fn next_barrier_info(
        &mut self,
        is_checkpoint: bool,
        curr_epoch: TracedEpoch,
    ) -> BarrierInfo {
        assert!(
            self.in_flight_prev_epoch.value() < curr_epoch.value(),
            "curr epoch regress. {} > {}",
            self.in_flight_prev_epoch.value(),
            curr_epoch.value()
        );
        let prev_epoch = self.in_flight_prev_epoch.clone();
        self.in_flight_prev_epoch = curr_epoch.clone();
        self.pending_non_checkpoint_barriers
            .push(prev_epoch.value().0);
        let kind = if is_checkpoint {
            let epochs = take(&mut self.pending_non_checkpoint_barriers);
            BarrierKind::Checkpoint(epochs)
        } else {
            BarrierKind::Barrier
        };
        BarrierInfo {
            prev_epoch,
            curr_epoch,
            kind,
        }
    }
}

pub(super) struct ApplyCommandInfo {
    pub jobs_to_wait: HashSet<JobId>,
}

/// Result tuple of `apply_command`: mutation, table IDs to commit, actors to create,
/// node actors, and post-collect command.
pub(super) type ApplyCommandResult = (
    Option<Mutation>,
    HashSet<TableId>,
    Option<StreamJobActorsToCreate>,
    HashMap<WorkerId, HashSet<ActorId>>,
    PostCollectCommand,
);

/// Result of actor rendering for a create/replace streaming job.
pub(crate) struct RenderResult {
    /// Rendered actors grouped by fragment.
    pub stream_actors: HashMap<FragmentId, Vec<StreamActor>>,
    /// Worker placement for each actor.
    pub actor_location: HashMap<ActorId, WorkerId>,
}

/// Derive `NoShuffle` edges from fragment downstream relations and resolve ensembles.
///
/// This scans both the internal downstream relations (`fragments.downstreams`) and
/// the cross-boundary upstream-to-new-fragment relations (`upstream_fragment_downstreams`)
/// to find all `NoShuffle` edges. It then runs BFS to find connected components (ensembles)
/// and categorizes them into:
/// - Ensembles whose entry fragments include existing (non-new) fragments
/// - Ensembles whose entry fragments are all newly created
pub(crate) fn resolve_no_shuffle_ensembles(
    fragments: &StreamJobFragmentsToCreate,
    upstream_fragment_downstreams: &FragmentDownstreamRelation,
) -> MetaResult<Vec<NoShuffleEnsemble>> {
    // Derive FragmentNewNoShuffle from the two downstream relation maps.
    let mut new_no_shuffle: HashMap<_, HashSet<_>> = HashMap::new();

    // Internal edges (new → new) and edges from new → existing downstream (replace job).
    for (upstream_fid, relations) in &fragments.downstreams {
        for rel in relations {
            if rel.dispatcher_type == DispatcherType::NoShuffle {
                new_no_shuffle
                    .entry(*upstream_fid)
                    .or_default()
                    .insert(rel.downstream_fragment_id);
            }
        }
    }

    // Cross-boundary edges: existing upstream → new downstream.
    for (upstream_fid, relations) in upstream_fragment_downstreams {
        for rel in relations {
            if rel.dispatcher_type == DispatcherType::NoShuffle {
                new_no_shuffle
                    .entry(*upstream_fid)
                    .or_default()
                    .insert(rel.downstream_fragment_id);
            }
        }
    }

    let mut ensembles = if new_no_shuffle.is_empty() {
        Vec::new()
    } else {
        // Flatten into directed edge pairs for BFS.
        let no_shuffle_edges: Vec<(FragmentId, FragmentId)> = new_no_shuffle
            .iter()
            .flat_map(|(upstream_fid, downstream_fids)| {
                downstream_fids
                    .iter()
                    .map(move |downstream_fid| (*upstream_fid, *downstream_fid))
            })
            .collect();

        let all_fragment_ids: Vec<FragmentId> = no_shuffle_edges
            .iter()
            .flat_map(|(u, d)| [*u, *d])
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        let (fwd, bwd) = build_no_shuffle_fragment_graph_edges(no_shuffle_edges);
        find_no_shuffle_graphs(&all_fragment_ids, &fwd, &bwd)?
    };

    // Add standalone fragments (not covered by any ensemble) as single-fragment ensembles.
    let covered: HashSet<FragmentId> = ensembles
        .iter()
        .flat_map(|e| e.component_fragments())
        .collect();
    for fragment_id in fragments.inner.fragments.keys() {
        if !covered.contains(fragment_id) {
            ensembles.push(NoShuffleEnsemble::singleton(*fragment_id));
        }
    }

    Ok(ensembles)
}

/// Render actors for a create or replace streaming job.
///
/// This determines the parallelism for each no-shuffle ensemble (either from an existing
/// inflight upstream or computed fresh), and produces `StreamActor` instances with worker
/// placements and actor-level no-shuffle mappings.
///
/// The process follows three steps:
/// 1. For each ensemble, resolve `EnsembleActorTemplate` (from existing or fresh).
/// 2. For each new component fragment, allocate actor IDs and compute worker/vnode assignments.
/// 3. Expand the simple assignments into full `StreamActor` structures.
pub(super) fn render_actors(
    fragments: &StreamJobFragmentsToCreate,
    database_info: &InflightDatabaseInfo,
    definition: &str,
    ctx: &StreamContext,
    streaming_job_model: &streaming_job::Model,
    actor_id_counter: &AtomicU32,
    worker_map: &HashMap<WorkerId, WorkerNode>,
    ensembles: &[NoShuffleEnsemble],
    database_resource_group: &str,
) -> MetaResult<RenderResult> {
    // Step 2: Render actors for each ensemble.
    // For each new fragment, produce a simple assignment: actor_id -> (worker_id, vnode_bitmap).
    let mut actor_assignments: HashMap<FragmentId, HashMap<ActorId, (WorkerId, Option<Bitmap>)>> =
        HashMap::new();

    for ensemble in ensembles {
        // Determine the EnsembleActorTemplate for this ensemble.
        //
        // Check if any component fragment in the ensemble already exists (i.e. is inflight).
        // If so, derive the actor assignment from an existing fragment. Otherwise render fresh.
        let existing_fragment_ids: Vec<FragmentId> = ensemble
            .component_fragments()
            .filter(|fragment_id| !fragments.inner.fragments.contains_key(fragment_id))
            .collect();

        let actor_template = if let Some(&first_existing) = existing_fragment_ids.first() {
            let template = EnsembleActorTemplate::from_existing_inflight_fragment(
                database_info.fragment(first_existing),
            );

            // Sanity check: all existing fragments in the same ensemble must be aligned —
            // same actor count and same worker placement per vnode.
            for &other_fragment_id in &existing_fragment_ids[1..] {
                let other = EnsembleActorTemplate::from_existing_inflight_fragment(
                    database_info.fragment(other_fragment_id),
                );
                template.assert_aligned_with(&other, first_existing, other_fragment_id);
            }

            template
        } else {
            // All fragments are new — render from scratch.
            let first_component = ensemble
                .component_fragments()
                .next()
                .expect("ensemble must have at least one component");
            let fragment = &fragments.inner.fragments[&first_component];
            let distribution_type: DistributionType = fragment.distribution_type.into();
            let vnode_count = fragment.vnode_count();

            // Assert all component fragments in this ensemble share the same vnode count.
            for fragment_id in ensemble.component_fragments() {
                let f = &fragments.inner.fragments[&fragment_id];
                assert_eq!(
                    vnode_count,
                    f.vnode_count(),
                    "component fragments {} and {} in the same no-shuffle ensemble have \
                     different vnode counts: {} vs {}",
                    first_component,
                    fragment_id,
                    vnode_count,
                    f.vnode_count(),
                );
            }

            EnsembleActorTemplate::render_new(
                streaming_job_model,
                worker_map,
                None,
                database_resource_group.to_owned(),
                distribution_type,
                vnode_count,
                ensemble
                    .entry_fragments()
                    .find_map(|fragment_id| {
                        fragments
                            .inner
                            .fragments
                            .get(&fragment_id)
                            .and_then(|fragment| fragment_sink_group(&fragment.nodes))
                    })
                    .as_deref(),
            )?
        };

        // Render each new component fragment in this ensemble.
        for fragment_id in ensemble.component_fragments() {
            if !fragments.inner.fragments.contains_key(&fragment_id) {
                continue; // Skip existing fragments.
            }
            let fragment = &fragments.inner.fragments[&fragment_id];
            let distribution_type: DistributionType = fragment.distribution_type.into();
            let aligner =
                ComponentFragmentAligner::new_persistent(&actor_template, actor_id_counter);
            let assignments = aligner.align_component_actor(distribution_type);
            actor_assignments.insert(fragment_id, assignments);
        }
    }

    // Step 3: Expand simple assignments into full StreamActor structures.
    let mut result_stream_actors: HashMap<FragmentId, Vec<StreamActor>> = HashMap::new();
    let mut result_actor_location: HashMap<ActorId, WorkerId> = HashMap::new();

    for (fragment_id, assignments) in &actor_assignments {
        let mut actors = Vec::with_capacity(assignments.len());
        for (&actor_id, (worker_id, vnode_bitmap)) in assignments {
            result_actor_location.insert(actor_id, *worker_id);
            actors.push(StreamActor {
                actor_id,
                fragment_id: *fragment_id,
                vnode_bitmap: vnode_bitmap.clone(),
                mview_definition: definition.to_owned(),
                expr_context: Some(ctx.to_expr_context()),
                config_override: ctx.config_override.clone(),
            });
        }
        result_stream_actors.insert(*fragment_id, actors);
    }

    Ok(RenderResult {
        stream_actors: result_stream_actors,
        actor_location: result_actor_location,
    })
}
impl DatabaseCheckpointControl {
    /// Collect table IDs to commit and actor IDs to collect from current fragment infos.
    pub(super) fn collect_base_info(
        &self,
    ) -> (HashSet<TableId>, HashMap<WorkerId, HashSet<ActorId>>) {
        let table_ids_to_commit = self.database_info.existing_table_ids().collect();
        let node_actors =
            InflightFragmentInfo::actor_ids_to_collect(self.database_info.fragment_infos());
        (table_ids_to_commit, node_actors)
    }

    /// Helper for the simplest command variants: those that only need a
    /// pre-computed mutation and a command name, with no actors to create
    /// and no additional side effects on `self`.
    fn apply_simple_command(
        &self,
        mutation: Option<Mutation>,
        command_name: &'static str,
    ) -> ApplyCommandResult {
        let (table_ids, node_actors) = self.collect_base_info();
        (
            mutation,
            table_ids,
            None,
            node_actors,
            PostCollectCommand::Command(command_name.to_owned()),
        )
    }

    /// Returns the inflight actor infos that have included the newly added actors in the given command. The dropped actors
    /// will be removed from the state after the info get resolved.
    pub(super) fn apply_command(
        &mut self,
        command: Option<Command>,
        notifier: &mut Option<NotifierStarter>,
        barrier_info: BarrierInfo,
        partial_graph_manager: &mut PartialGraphManager,
        periodic_barriers: &mut PeriodicBarriers,
        hummock_version_stats: &HummockVersionStats,
        worker_nodes: &HashMap<WorkerId, WorkerNode>,
    ) -> MetaResult<ApplyCommandInfo> {
        debug_assert!(
            !matches!(
                command,
                Some(Command::RescheduleIntent {
                    reschedule_plan: None,
                    ..
                })
            ),
            "reschedule intent must be resolved before apply"
        );
        if matches!(
            command,
            Some(Command::RescheduleIntent {
                reschedule_plan: None,
                ..
            })
        ) {
            bail!("reschedule intent must be resolved before apply");
        }

        /// Resolve source splits for a create streaming job command.
        ///
        /// Combines source fragment split resolution and backfill split alignment
        /// into one step, looking up existing upstream actor splits from the inflight database info.
        fn resolve_source_splits(
            info: &CreateStreamingJobCommandInfo,
            render_result: &RenderResult,
            actor_no_shuffle: &ActorNewNoShuffle,
            database_info: &InflightDatabaseInfo,
        ) -> MetaResult<SplitAssignment> {
            let fragment_actor_ids: HashMap<FragmentId, Vec<ActorId>> = render_result
                .stream_actors
                .iter()
                .map(|(fragment_id, actors)| {
                    (
                        *fragment_id,
                        actors.iter().map(|a| a.actor_id).collect::<Vec<_>>(),
                    )
                })
                .collect();
            let mut resolved = SourceManager::resolve_fragment_to_actor_splits(
                &info.stream_job_fragments,
                &info.init_split_assignment,
                &fragment_actor_ids,
            )?;
            resolved.extend(SourceManager::resolve_backfill_splits(
                &info.stream_job_fragments,
                actor_no_shuffle,
                |fragment_id, actor_id| {
                    database_info
                        .fragment(fragment_id)
                        .actors
                        .get(&actor_id)
                        .map(|info| info.splits.clone())
                },
            )?);
            Ok(resolved)
        }

        let mut notify_database_graph = command.is_some();
        let is_periodic_barrier = command.is_none();
        let enable_selective_barrier = partial_graph_manager
            .control_stream_manager()
            .env
            .opts
            .enable_selective_barrier;
        // A command barrier wakes every fragment. Compute which ones wake up before the command
        // updates the graph: fragments dropped by the command still receive this barrier.
        let command_selective = (enable_selective_barrier && !is_periodic_barrier).then(|| {
            self.selective.plan_command(
                self.database_info.fragment_infos(),
                barrier_info.kind.is_checkpoint(),
                matches!(command, Some(Command::Flush)),
            )
        });
        let mut throttle_config: Option<ThrottleConfigMap> = None;

        // Each variant handles its own pre-apply, edge building, mutation generation,
        // collect base info, and post-apply. The match produces values consumed by the
        // common snapshot-backfill-merging code that follows.
        let (
            mutation,
            mut table_ids_to_commit,
            mut actors_to_create,
            mut node_actors,
            post_collect_command,
        ) = match command {
            None => self.apply_simple_command(None, "barrier"),
            Some(Command::CreateStreamingJob {
                mut info,
                job_type:
                    CreateStreamingJobType::SnapshotBackfill {
                        mut snapshot_backfill_info,
                        since_epoch,
                    },
                cross_db_snapshot_backfill_info,
            }) => {
                notify_database_graph = false;
                let ensembles = resolve_no_shuffle_ensembles(
                    &info.stream_job_fragments,
                    &info.upstream_fragment_downstreams,
                )?;
                let actors = render_actors(
                    &info.stream_job_fragments,
                    &self.database_info,
                    &info.definition,
                    &info.stream_job_fragments.inner.ctx,
                    &info.streaming_job_model,
                    partial_graph_manager
                        .control_stream_manager()
                        .env
                        .actor_id_generator(),
                    worker_nodes,
                    &ensembles,
                    &info.database_resource_group,
                )?;
                {
                    assert!(!self.state.is_paused());
                    let (snapshot_epoch, since_timestamp_upstream_log_epochs) =
                        if let Some(since_epoch) = &since_epoch {
                            let (snapshot_epoch, log_epochs) =
                                since_epoch.resolved.as_ref().ok_or_else(|| {
                            MetaError::from(anyhow::anyhow!(
                                "since_timestamp epoch has not been resolved for snapshot backfill"
                            ))
                        })?;
                            (
                                *snapshot_epoch,
                                Some((
                                    log_epochs,
                                    to_partial_graph_id(self.database_id, None),
                                    barrier_info.prev_epoch(),
                                )),
                            )
                        } else {
                            (barrier_info.prev_epoch(), None)
                        };
                    // set snapshot epoch of upstream table for snapshot backfill
                    for snapshot_backfill_epoch in snapshot_backfill_info
                        .upstream_mv_table_id_to_backfill_epoch
                        .values_mut()
                    {
                        assert_eq!(
                            snapshot_backfill_epoch.replace(snapshot_epoch),
                            None,
                            "must not set previously"
                        );
                    }
                    for fragment in info.stream_job_fragments.inner.fragments.values_mut() {
                        fill_snapshot_backfill_epoch(
                            &mut fragment.nodes,
                            Some(&snapshot_backfill_info),
                            &cross_db_snapshot_backfill_info,
                        )?;
                    }
                    let job_id = info.stream_job_fragments.stream_job_id();
                    let snapshot_backfill_upstream_tables = snapshot_backfill_info
                        .upstream_mv_table_id_to_backfill_epoch
                        .keys()
                        .cloned()
                        .collect();
                    // Build the independent graph's internal edges first. The no-shuffle mapping
                    // is needed for split resolution, while cross-graph edges are deferred until
                    // the job starts consuming upstream, so that the job cannot back-pressure
                    // the actors of the database graph while it consumes the snapshot and the
                    // log store.
                    let job_partial_graph_id = to_partial_graph_id(self.database_id, Some(job_id));
                    let mut edge_builder =
                        FragmentEdgeBuilder::new(info.stream_job_fragments.fragments.values().map(
                            |fragment| {
                                (
                                    fragment.fragment_id,
                                    EdgeBuilderFragmentInfo::from_fragment(
                                        fragment,
                                        &actors.stream_actors,
                                        &actors.actor_location,
                                        job_partial_graph_id,
                                        partial_graph_manager.control_stream_manager(),
                                    ),
                                )
                            },
                        ));
                    edge_builder.add_relations(&info.stream_job_fragments.downstreams);
                    let mut edges = edge_builder.build();
                    // Phase 2: Resolve source-level DiscoveredSplits to actor-level SplitAssignment
                    let resolved_split_assignment = resolve_source_splits(
                        &info,
                        &actors,
                        edges.actor_new_no_shuffle(),
                        &self.database_info,
                    )?;

                    let Entry::Vacant(entry) =
                        self.independent_checkpoint_job_controls.entry(job_id)
                    else {
                        panic!("duplicated creating snapshot backfill job {job_id}");
                    };

                    let job = CreatingStreamingJobControl::new(
                        entry,
                        CreateSnapshotBackfillJobCommandInfo {
                            info: info.clone(),
                            snapshot_backfill_info: snapshot_backfill_info.clone(),
                            cross_db_snapshot_backfill_info,
                            resolved_split_assignment: resolved_split_assignment.clone(),
                            refresh_interval_sec: None,
                        },
                        notifier.as_mut(),
                        snapshot_backfill_upstream_tables,
                        snapshot_epoch,
                        since_timestamp_upstream_log_epochs,
                        hummock_version_stats,
                        partial_graph_manager,
                        &mut edges,
                        &resolved_split_assignment,
                        &actors,
                    )?;

                    if let Some(fragment_infos) = job.fragment_infos() {
                        self.database_info.shared_actor_infos.upsert(
                            self.database_id,
                            fragment_infos.values().map(|f| (f, job_id)),
                        );
                    }

                    for upstream_mv_table_id in snapshot_backfill_info
                        .upstream_mv_table_id_to_backfill_epoch
                        .keys()
                    {
                        self.database_info.register_subscriber(
                            upstream_mv_table_id.as_job_id(),
                            info.streaming_job.id().as_subscriber_id(),
                            SubscriberType::SnapshotBackfill,
                        );
                    }

                    let mutation = Command::create_streaming_job_to_mutation(
                        &info,
                        &CreateStreamingJobType::SnapshotBackfill {
                            snapshot_backfill_info,
                            since_epoch,
                        },
                        [],
                        self.state.is_paused(),
                        &mut edges,
                        partial_graph_manager.control_stream_manager(),
                        None,
                        &resolved_split_assignment,
                        &actors.stream_actors,
                        &actors.actor_location,
                    )?;

                    let (table_ids, node_actors) = self.collect_base_info();
                    (
                        Some(mutation),
                        table_ids,
                        None,
                        node_actors,
                        PostCollectCommand::barrier(),
                    )
                }
            }
            Some(Command::CreateStreamingJob {
                mut info,
                job_type: CreateStreamingJobType::BatchRefresh(mut batch_refresh_info),
                cross_db_snapshot_backfill_info,
            }) => {
                notify_database_graph = false;
                {
                    if self.state.is_paused() {
                        bail!("cannot create batch refresh job while database barrier is paused");
                    }
                    let snapshot_epoch = barrier_info.prev_epoch();
                    let job_id = info.stream_job_fragments.stream_job_id();
                    let database_id = info.streaming_job.database_id();

                    // 1. Fill snapshot backfill epochs.
                    let snapshot_backfill_info = &mut batch_refresh_info.snapshot_backfill_info;
                    for snapshot_backfill_epoch in snapshot_backfill_info
                        .upstream_mv_table_id_to_backfill_epoch
                        .values_mut()
                    {
                        assert_eq!(
                            snapshot_backfill_epoch.replace(snapshot_epoch),
                            None,
                            "must not set previously"
                        );
                    }
                    for fragment in info.stream_job_fragments.inner.fragments.values_mut() {
                        fill_snapshot_backfill_epoch(
                            &mut fragment.nodes,
                            Some(snapshot_backfill_info),
                            &cross_db_snapshot_backfill_info,
                        )?;
                    }
                    let snapshot_backfill_upstream_tables: HashSet<TableId> =
                        snapshot_backfill_info
                            .upstream_mv_table_id_to_backfill_epoch
                            .keys()
                            .cloned()
                            .collect();

                    // 2. Build BatchRefreshLogicalFragments (after epoch filling).
                    let logical = BatchRefreshLogicalFragments {
                        fragments: info
                            .stream_job_fragments
                            .inner
                            .fragments
                            .iter()
                            .map(|(&fid, fragment)| {
                                (
                                    fid,
                                    LoadedFragment {
                                        fragment_id: fid,
                                        job_id,
                                        fragment_type_mask: fragment.fragment_type_mask,
                                        distribution_type: fragment.distribution_type.into(),
                                        vnode_count: fragment.vnode_count(),
                                        nodes: fragment.nodes.clone(),
                                        state_table_ids: fragment
                                            .state_table_ids
                                            .iter()
                                            .cloned()
                                            .collect(),
                                        parallelism: None,
                                    },
                                )
                            })
                            .collect(),
                        downstreams: info.stream_job_fragments.downstreams.clone(),
                    };

                    // 3. Create BatchRefreshJobCheckpointControl. `new()` handles actor
                    //    rendering, the partial-graph initial barrier, and produces the
                    //    database-graph mutation for the main barrier.
                    assert!(
                        !self
                            .independent_checkpoint_job_controls
                            .contains_key(&job_id),
                        "duplicated creating batch refresh job {job_id}"
                    );

                    let snapshot_backfill_info_clone =
                        batch_refresh_info.snapshot_backfill_info.clone();
                    let refresh_interval_sec = batch_refresh_info.refresh_interval_sec;

                    // Database-graph `Add` mutation: batch refresh has no actors in the
                    // database graph; it only needs to register snapshot-backfill
                    // subscribers on the upstream MV tables.
                    let subscriber_id =
                        info.stream_job_fragments.stream_job_id().as_subscriber_id();
                    let mutation = Mutation::Add(AddMutation {
                        actor_dispatchers: Default::default(),
                        added_actors: Default::default(),
                        actor_splits: Default::default(),
                        pause: false,
                        subscriptions_to_add: snapshot_backfill_info_clone
                            .upstream_mv_table_id_to_backfill_epoch
                            .keys()
                            .map(|table_id| PbSubscriptionUpstreamInfo {
                                subscriber_id,
                                upstream_mv_table_id: *table_id,
                            })
                            .collect(),
                        backfill_nodes_to_pause: Default::default(),
                        actor_cdc_table_snapshot_splits: None,
                        new_upstream_sinks: Default::default(),
                        dropped_actors: Default::default(),
                        sink_log_store_flush: Default::default(),
                    });

                    let job = BatchRefreshJobCheckpointControl::new(
                        database_id,
                        job_id,
                        CreateSnapshotBackfillJobCommandInfo {
                            info: info.clone(),
                            snapshot_backfill_info: snapshot_backfill_info_clone.clone(),
                            cross_db_snapshot_backfill_info,
                            resolved_split_assignment: Default::default(),
                            refresh_interval_sec: Some(refresh_interval_sec),
                        },
                        notifier.as_mut(),
                        snapshot_backfill_upstream_tables,
                        snapshot_epoch,
                        hummock_version_stats,
                        partial_graph_manager,
                        &logical,
                        worker_nodes,
                        refresh_interval_sec,
                    )?;

                    if let Some(fragment_infos) = job.fragment_infos() {
                        self.database_info.shared_actor_infos.upsert(
                            self.database_id,
                            fragment_infos.values().map(|f| (f, job_id)),
                        );
                    }

                    self.independent_checkpoint_job_controls
                        .insert(job_id, IndependentCheckpointJobControl::BatchRefresh(job));

                    // Register permanent subscriber (never unregistered until MV is dropped)
                    for upstream_mv_table_id in snapshot_backfill_info_clone
                        .upstream_mv_table_id_to_backfill_epoch
                        .keys()
                    {
                        self.database_info.register_subscriber(
                            upstream_mv_table_id.as_job_id(),
                            info.streaming_job.id().as_subscriber_id(),
                            SubscriberType::SnapshotBackfill,
                        );
                    }

                    let (table_ids, node_actors) = self.collect_base_info();
                    (
                        Some(mutation),
                        table_ids,
                        None,
                        node_actors,
                        PostCollectCommand::barrier(),
                    )
                }
            }
            Some(Command::CreateStreamingJob {
                mut info,
                job_type,
                cross_db_snapshot_backfill_info,
            }) => {
                let ensembles = resolve_no_shuffle_ensembles(
                    &info.stream_job_fragments,
                    &info.upstream_fragment_downstreams,
                )?;
                let actors = render_actors(
                    &info.stream_job_fragments,
                    &self.database_info,
                    &info.definition,
                    &info.stream_job_fragments.inner.ctx,
                    &info.streaming_job_model,
                    partial_graph_manager
                        .control_stream_manager()
                        .env
                        .actor_id_generator(),
                    worker_nodes,
                    &ensembles,
                    &info.database_resource_group,
                )?;
                for fragment in info.stream_job_fragments.inner.fragments.values_mut() {
                    fill_snapshot_backfill_epoch(
                        &mut fragment.nodes,
                        None,
                        &cross_db_snapshot_backfill_info,
                    )?;
                }

                // Build edges
                let new_upstream_sink =
                    if let CreateStreamingJobType::SinkIntoTable(ref ctx) = job_type {
                        Some(ctx)
                    } else {
                        None
                    };

                let mut edges = self.database_info.build_edge(
                    Some((&info, false)),
                    None,
                    new_upstream_sink,
                    partial_graph_manager.control_stream_manager(),
                    &actors.stream_actors,
                    &actors.actor_location,
                );
                // Phase 2: Resolve source-level DiscoveredSplits to actor-level SplitAssignment
                let resolved_split_assignment = resolve_source_splits(
                    &info,
                    &actors,
                    edges.actor_new_no_shuffle(),
                    &self.database_info,
                )?;

                let old_sink_job_id = info
                    .replace_sink
                    .as_ref()
                    .map(|old_sink_id| old_sink_id.as_job_id());
                if old_sink_job_id.is_some()
                    && matches!(
                        job_type,
                        CreateStreamingJobType::SnapshotBackfill { .. }
                            | CreateStreamingJobType::BatchRefresh(_)
                    )
                {
                    bail!("replace sink must not use snapshot backfill");
                }

                // Pre-apply: add new job and fragments
                let cdc_tracker = if let Some(splits) = &info.cdc_table_snapshot_splits {
                    let (fragment, _) =
                        parallel_cdc_table_backfill_fragment(info.stream_job_fragments.fragments())
                            .expect("should have parallel cdc fragment");
                    Some(CdcTableBackfillTracker::new(
                        fragment.fragment_id,
                        splits.clone(),
                    ))
                } else {
                    None
                };
                self.database_info
                    .pre_apply_new_job(info.streaming_job.id(), cdc_tracker);
                self.database_info.pre_apply_new_fragments(
                    info.stream_job_fragments
                        .new_fragment_info(
                            &actors.stream_actors,
                            &actors.actor_location,
                            &resolved_split_assignment,
                        )
                        .map(|(fragment_id, fragment_infos)| {
                            (fragment_id, info.streaming_job.id(), fragment_infos)
                        }),
                );
                if let CreateStreamingJobType::SinkIntoTable(ref ctx) = job_type {
                    let downstream_fragment_id = ctx.new_sink_downstream.downstream_fragment_id;
                    self.database_info.pre_apply_add_node_upstream(
                        downstream_fragment_id,
                        &PbUpstreamSinkInfo {
                            upstream_fragment_id: ctx.sink_fragment_id,
                            sink_output_schema: ctx.sink_output_fields.clone(),
                            project_exprs: ctx.project_exprs.clone(),
                        },
                    );
                }

                let (table_ids, node_actors) = self.collect_base_info();
                let dropped_actors = if let Some(old_sink_job_id) = old_sink_job_id {
                    let Some(job) = self.database_info.post_apply_remove_job(old_sink_job_id)
                    else {
                        bail!(
                            "old sink job {} not found in barrier state",
                            old_sink_job_id
                        );
                    };
                    job.fragment_infos
                        .values()
                        .flat_map(|fragment| fragment.actors.keys().copied())
                        .collect()
                } else {
                    vec![]
                };

                // Actors to create
                let actors_to_create = Some(Command::create_streaming_job_actors_to_create(
                    &info,
                    &mut edges,
                    &actors.stream_actors,
                    &actors.actor_location,
                ));

                // CDC table snapshot splits
                let actor_cdc_table_snapshot_splits = self
                    .database_info
                    .assign_cdc_backfill_splits(info.stream_job_fragments.stream_job_id())?;

                // Mutation
                let is_currently_paused = self.state.is_paused();
                let mutation = Command::create_streaming_job_to_mutation(
                    &info,
                    &job_type,
                    dropped_actors,
                    is_currently_paused,
                    &mut edges,
                    partial_graph_manager.control_stream_manager(),
                    actor_cdc_table_snapshot_splits,
                    &resolved_split_assignment,
                    &actors.stream_actors,
                    &actors.actor_location,
                )?;

                (
                    Some(mutation),
                    table_ids,
                    actors_to_create,
                    node_actors,
                    PostCollectCommand::CreateStreamingJob {
                        info,
                        job_type,
                        cross_db_snapshot_backfill_info,
                        resolved_split_assignment,
                    },
                )
            }

            Some(Command::Flush) => self.apply_simple_command(None, "Flush"),

            Some(Command::Pause) => {
                let prev_is_paused = self.state.is_paused();
                self.state.set_is_paused(true);
                let mutation = Command::pause_to_mutation(prev_is_paused);
                let (table_ids, node_actors) = self.collect_base_info();
                (
                    mutation,
                    table_ids,
                    None,
                    node_actors,
                    PostCollectCommand::Command("Pause".to_owned()),
                )
            }

            Some(Command::Resume) => {
                let prev_is_paused = self.state.is_paused();
                self.state.set_is_paused(false);
                let mutation = Command::resume_to_mutation(prev_is_paused);
                let (table_ids, node_actors) = self.collect_base_info();
                (
                    mutation,
                    table_ids,
                    None,
                    node_actors,
                    PostCollectCommand::Command("Resume".to_owned()),
                )
            }

            Some(Command::Throttle { mut config }) => {
                let mutation = self.database_info.pre_apply_throttle(&mut config);
                notify_database_graph = mutation.is_some();
                throttle_config = Some(config);
                self.apply_simple_command(mutation, "Throttle")
            }

            Some(Command::DropStreamingJobs {
                streaming_job_ids,
                unregistered_state_table_ids: _,
                dropped_sink_fragment_by_targets,
            }) => {
                // pre_apply: drop node upstream for sink targets
                for (target_fragment, sink_fragments) in &dropped_sink_fragment_by_targets {
                    self.database_info
                        .pre_apply_drop_node_upstream(*target_fragment, sink_fragments);
                }

                let (table_ids, node_actors) = self.collect_base_info();

                let mut actors = Vec::new();
                for job_id in streaming_job_ids {
                    let Some(job) = self.database_info.post_apply_remove_job(job_id) else {
                        warn!(
                            %job_id,
                            "skip drop payload for streaming job that has already been removed from barrier worker"
                        );
                        continue;
                    };

                    for fragment in job.fragment_infos.values() {
                        actors.extend(fragment.actors.keys().copied());
                    }
                }

                let mutation = Some(Command::drop_streaming_jobs_to_mutation(
                    &actors,
                    &dropped_sink_fragment_by_targets,
                ));
                (
                    mutation,
                    table_ids,
                    None,
                    node_actors,
                    PostCollectCommand::DropStreamingJobs,
                )
            }

            Some(Command::RescheduleIntent {
                reschedule_plan, ..
            }) => {
                let ReschedulePlan {
                    reschedules,
                    fragment_actors,
                } = reschedule_plan
                    .as_ref()
                    .expect("reschedule intent should be resolved in global barrier worker");

                // Pre-apply: reschedule fragments
                for (fragment_id, reschedule) in reschedules {
                    self.database_info.pre_apply_reschedule(
                        *fragment_id,
                        reschedule
                            .added_actors
                            .iter()
                            .flat_map(|(node_id, actors): (&WorkerId, &Vec<ActorId>)| {
                                actors.iter().map(|actor_id| {
                                    (
                                        *actor_id,
                                        InflightActorInfo {
                                            worker_id: *node_id,
                                            vnode_bitmap: reschedule
                                                .newly_created_actors
                                                .get(actor_id)
                                                .expect("should exist")
                                                .0
                                                .0
                                                .vnode_bitmap
                                                .clone(),
                                            splits: reschedule
                                                .actor_splits
                                                .get(actor_id)
                                                .cloned()
                                                .unwrap_or_default(),
                                        },
                                    )
                                })
                            })
                            .collect(),
                        reschedule
                            .vnode_bitmap_updates
                            .iter()
                            .filter(|(actor_id, _)| {
                                !reschedule.newly_created_actors.contains_key(*actor_id)
                            })
                            .map(|(actor_id, bitmap)| (*actor_id, bitmap.clone()))
                            .collect(),
                        reschedule.actor_splits.clone(),
                    );
                }

                let (table_ids, node_actors) = self.collect_base_info();

                // Actors to create
                let actors_to_create = Some(Command::reschedule_actors_to_create(
                    reschedules,
                    fragment_actors,
                    &self.database_info,
                    partial_graph_manager.control_stream_manager(),
                ));

                // Post-apply: remove old actors
                self.database_info
                    .post_apply_reschedules(reschedules.iter().map(|(fragment_id, reschedule)| {
                        (
                            *fragment_id,
                            reschedule.removed_actors.iter().cloned().collect(),
                        )
                    }));

                // Mutation
                let mutation = Command::reschedule_to_mutation(
                    reschedules,
                    fragment_actors,
                    partial_graph_manager.control_stream_manager(),
                    &mut self.database_info,
                )?;

                let reschedules = reschedule_plan
                    .expect("reschedule intent should be resolved in global barrier worker")
                    .reschedules;
                (
                    mutation,
                    table_ids,
                    actors_to_create,
                    node_actors,
                    PostCollectCommand::Reschedule { reschedules },
                )
            }

            Some(Command::ReplaceStreamJob(plan)) => {
                let ensembles = resolve_no_shuffle_ensembles(
                    &plan.new_fragments,
                    &plan.upstream_fragment_downstreams,
                )?;
                let mut render_result = render_actors(
                    &plan.new_fragments,
                    &self.database_info,
                    "", // replace jobs don't need mview definition
                    &plan.new_fragments.inner.ctx,
                    &plan.streaming_job_model,
                    partial_graph_manager
                        .control_stream_manager()
                        .env
                        .actor_id_generator(),
                    worker_nodes,
                    &ensembles,
                    &plan.database_resource_group,
                )?;

                // Render actors for auto_refresh_schema_sinks.
                // Each sink's new_fragment inherits parallelism from its original_fragment.
                if let Some(sinks) = &plan.auto_refresh_schema_sinks {
                    let actor_id_counter = partial_graph_manager
                        .control_stream_manager()
                        .env
                        .actor_id_generator();
                    for sink_ctx in sinks {
                        let original_fragment_id = sink_ctx.original_fragment.fragment_id;
                        let original_frag_info = self.database_info.fragment(original_fragment_id);
                        let actor_template = EnsembleActorTemplate::from_existing_inflight_fragment(
                            original_frag_info,
                        );
                        let new_aligner = ComponentFragmentAligner::new_persistent(
                            &actor_template,
                            actor_id_counter,
                        );
                        let distribution_type: DistributionType =
                            sink_ctx.new_fragment.distribution_type.into();
                        let actor_assignments =
                            new_aligner.align_component_actor(distribution_type);
                        let new_fragment_id = sink_ctx.new_fragment.fragment_id;
                        let mut actors = Vec::with_capacity(actor_assignments.len());
                        for (&actor_id, (worker_id, vnode_bitmap)) in &actor_assignments {
                            render_result.actor_location.insert(actor_id, *worker_id);
                            actors.push(StreamActor {
                                actor_id,
                                fragment_id: new_fragment_id,
                                vnode_bitmap: vnode_bitmap.clone(),
                                mview_definition: String::new(),
                                expr_context: Some(sink_ctx.ctx.to_expr_context()),
                                config_override: sink_ctx.ctx.config_override.clone(),
                            });
                        }
                        render_result.stream_actors.insert(new_fragment_id, actors);
                    }
                }

                // Build edges first (needed for no-shuffle mapping used in split resolution)
                let mut edges = self.database_info.build_edge(
                    None,
                    Some(&plan),
                    None,
                    partial_graph_manager.control_stream_manager(),
                    &render_result.stream_actors,
                    &render_result.actor_location,
                );

                // Phase 2: Resolve splits to actor-level assignment.
                let fragment_actor_ids: HashMap<FragmentId, Vec<ActorId>> = render_result
                    .stream_actors
                    .iter()
                    .map(|(fragment_id, actors)| {
                        (
                            *fragment_id,
                            actors.iter().map(|a| a.actor_id).collect::<Vec<_>>(),
                        )
                    })
                    .collect();
                let resolved_split_assignment = match &plan.split_plan {
                    ReplaceJobSplitPlan::Discovered(discovered) => {
                        SourceManager::resolve_fragment_to_actor_splits(
                            &plan.new_fragments,
                            discovered,
                            &fragment_actor_ids,
                        )?
                    }
                    ReplaceJobSplitPlan::AlignFromPrevious => {
                        SourceManager::resolve_replace_source_splits(
                            &plan.new_fragments,
                            &plan.replace_upstream,
                            edges.actor_new_no_shuffle(),
                            |_fragment_id, actor_id| {
                                self.database_info.fragment_infos().find_map(|fragment| {
                                    fragment
                                        .actors
                                        .get(&actor_id)
                                        .map(|info| info.splits.clone())
                                })
                            },
                        )?
                    }
                };

                // Pre-apply: add new fragments and replace upstream
                self.database_info.pre_apply_new_fragments(
                    plan.new_fragments
                        .new_fragment_info(
                            &render_result.stream_actors,
                            &render_result.actor_location,
                            &resolved_split_assignment,
                        )
                        .map(|(fragment_id, new_fragment)| {
                            (fragment_id, plan.streaming_job.id(), new_fragment)
                        }),
                );
                for (fragment_id, replace_map) in &plan.replace_upstream {
                    self.database_info
                        .pre_apply_replace_node_upstream(*fragment_id, replace_map);
                }
                if let Some(sinks) = &plan.auto_refresh_schema_sinks {
                    self.database_info
                        .pre_apply_new_fragments(sinks.iter().map(|sink| {
                            (
                                sink.new_fragment.fragment_id,
                                sink.original_sink.id.as_job_id(),
                                sink.new_fragment_info(
                                    &render_result.stream_actors,
                                    &render_result.actor_location,
                                ),
                            )
                        }));
                }

                let (table_ids, node_actors) = self.collect_base_info();

                // Actors to create
                let actors_to_create = Some(Command::replace_stream_job_actors_to_create(
                    &plan,
                    &mut edges,
                    &self.database_info,
                    &render_result.stream_actors,
                    &render_result.actor_location,
                ));

                // Mutation (must be generated before removing old fragments,
                // because it reads actor info from database_info)
                let mutation = Command::replace_stream_job_to_mutation(
                    &plan,
                    &mut edges,
                    &mut self.database_info,
                    &resolved_split_assignment,
                )?;

                // Post-apply: remove old fragments
                {
                    let mut fragment_ids_to_remove: Vec<_> = plan
                        .old_fragments
                        .fragments
                        .values()
                        .map(|f| f.fragment_id)
                        .collect();
                    if let Some(sinks) = &plan.auto_refresh_schema_sinks {
                        fragment_ids_to_remove
                            .extend(sinks.iter().map(|sink| sink.original_fragment.fragment_id));
                    }
                    self.database_info
                        .post_apply_remove_fragments(fragment_ids_to_remove);
                }

                (
                    mutation,
                    table_ids,
                    actors_to_create,
                    node_actors,
                    PostCollectCommand::ReplaceStreamJob {
                        plan,
                        resolved_split_assignment,
                    },
                )
            }

            Some(Command::SourceChangeSplit(split_state)) => {
                // Pre-apply: split assignments
                self.database_info.pre_apply_split_assignments(
                    split_state
                        .split_assignment
                        .iter()
                        .map(|(&fragment_id, splits)| (fragment_id, splits.clone())),
                );

                let mutation = Some(Command::source_change_split_to_mutation(
                    &split_state.split_assignment,
                ));
                let (table_ids, node_actors) = self.collect_base_info();
                (
                    mutation,
                    table_ids,
                    None,
                    node_actors,
                    PostCollectCommand::SourceChangeSplit {
                        split_assignment: split_state.split_assignment,
                    },
                )
            }

            Some(Command::CreateSubscription {
                subscription_id,
                upstream_mv_table_id,
                retention_second,
            }) => {
                self.database_info.register_subscriber(
                    upstream_mv_table_id.as_job_id(),
                    subscription_id.as_subscriber_id(),
                    SubscriberType::Subscription(retention_second),
                );
                let mutation = Some(Command::create_subscription_to_mutation(
                    upstream_mv_table_id,
                    subscription_id,
                ));
                let (table_ids, node_actors) = self.collect_base_info();
                (
                    mutation,
                    table_ids,
                    None,
                    node_actors,
                    PostCollectCommand::CreateSubscription { subscription_id },
                )
            }

            Some(Command::DropSubscription {
                subscription_id,
                upstream_mv_table_id,
            }) => {
                if self
                    .database_info
                    .unregister_subscriber(
                        upstream_mv_table_id.as_job_id(),
                        subscription_id.as_subscriber_id(),
                    )
                    .is_none()
                {
                    warn!(%subscription_id, %upstream_mv_table_id, "no subscription to drop");
                }
                let mutation = Some(Command::drop_subscription_to_mutation(
                    upstream_mv_table_id,
                    subscription_id,
                ));
                let (table_ids, node_actors) = self.collect_base_info();
                (
                    mutation,
                    table_ids,
                    None,
                    node_actors,
                    PostCollectCommand::Command("DropSubscription".to_owned()),
                )
            }

            Some(Command::AlterSubscriptionRetention {
                subscription_id,
                upstream_mv_table_id,
                retention_second,
            }) => {
                self.database_info.update_subscription_retention(
                    upstream_mv_table_id.as_job_id(),
                    subscription_id.as_subscriber_id(),
                    retention_second,
                );
                self.apply_simple_command(None, "AlterSubscriptionRetention")
            }

            Some(Command::ConnectorPropsChange(config)) => {
                // Fork: the actors that a later reschedule creates are built from these nodes.
                self.database_info.pre_apply_connector_props_change(&config);
                for job in self.independent_checkpoint_job_controls.values_mut() {
                    match job {
                        IndependentCheckpointJobControl::CreatingStreamingJob(job) => {
                            job.pre_apply_connector_props_change(&config)
                        }
                        IndependentCheckpointJobControl::BatchRefresh(job) => {
                            job.pre_apply_connector_props_change(&config)
                        }
                    }
                }
                let mutation = Some(Command::connector_props_change_to_mutation(&config));
                let (table_ids, node_actors) = self.collect_base_info();
                (
                    mutation,
                    table_ids,
                    None,
                    node_actors,
                    PostCollectCommand::ConnectorPropsChange(config),
                )
            }

            Some(Command::Refresh {
                table_id,
                associated_source_id,
            }) => {
                let mutation = Some(Command::refresh_to_mutation(table_id, associated_source_id));
                self.apply_simple_command(mutation, "Refresh")
            }

            Some(Command::ListFinish {
                table_id: _,
                associated_source_id,
            }) => {
                let mutation = Some(Command::list_finish_to_mutation(associated_source_id));
                self.apply_simple_command(mutation, "ListFinish")
            }

            Some(Command::LoadFinish {
                table_id: _,
                associated_source_id,
            }) => {
                let mutation = Some(Command::load_finish_to_mutation(associated_source_id));
                self.apply_simple_command(mutation, "LoadFinish")
            }

            Some(Command::ResetSource { source_id }) => {
                let mutation = Some(Command::reset_source_to_mutation(source_id));
                self.apply_simple_command(mutation, "ResetSource")
            }

            Some(Command::ResumeBackfill { target }) => {
                let mutation = Command::resume_backfill_to_mutation(&target, &self.database_info)?;
                let (table_ids, node_actors) = self.collect_base_info();
                (
                    mutation,
                    table_ids,
                    None,
                    node_actors,
                    PostCollectCommand::ResumeBackfill { target },
                )
            }

            Some(Command::AlterInPlaceSwitch(step)) => {
                if let AlterInPlaceSwitchStep::RewireInstall(plan) = &step {
                    let jobs = plan.no_eval_error_jobs();
                    if !jobs.is_empty() {
                        // Checked again before the commit of the epoch the install barrier
                        // closes: the conversion takes effect in the next one.
                        self.database_info
                            .alter_in_place_no_eval_error_gates
                            .push((barrier_info.prev_epoch(), jobs));
                    }
                    let versions = plan.row_format_versions();
                    if !versions.is_empty() {
                        // The rows are converted in the epoch that the install barrier opens.
                        self.database_info
                            .alter_in_place_row_format_changes
                            .push((barrier_info.curr_epoch(), versions));
                    }
                }
                self.apply_alter_in_place_switch(step, partial_graph_manager)?
            }

            Some(Command::InjectSourceOffsets {
                source_id,
                split_offsets,
            }) => {
                let mutation = Some(Command::inject_source_offsets_to_mutation(
                    source_id,
                    &split_offsets,
                ));
                self.apply_simple_command(mutation, "InjectSourceOffsets")
            }
        };

        // Apply throttle to the independent jobs first. A barrier carries only one mutation, so a
        // job that receives a throttle mutation on this barrier retries its lifecycle transition
        // at the next eligible checkpoint.
        let mut independent_job_throttle_mutations = HashMap::new();
        if let Some(config) = throttle_config.as_mut() {
            for (&job_id, job) in &mut self.independent_checkpoint_job_controls {
                let mutation = match job {
                    IndependentCheckpointJobControl::CreatingStreamingJob(creating_job) => {
                        creating_job.pre_apply_throttle(config)
                    }
                    IndependentCheckpointJobControl::BatchRefresh(batch_refresh_job) => {
                        batch_refresh_job.pre_apply_throttle(config)
                    }
                };
                if let Some(mutation) = mutation {
                    independent_job_throttle_mutations
                        .try_insert(job_id, mutation)
                        .expect("one throttle mutation per independent job");
                }
            }
        }

        let mut finished_snapshot_backfill_jobs = HashSet::new();
        let mut started_consuming_upstream_jobs = HashSet::new();
        let mutation = match mutation {
            Some(mutation) => Some(mutation),
            None => {
                let mut finished_snapshot_backfill_job_info = HashMap::new();
                let mut update_mutation: Option<PbUpdateMutation> = None;
                if barrier_info.kind.is_checkpoint() {
                    for (&job_id, job) in &mut self.independent_checkpoint_job_controls {
                        let IndependentCheckpointJobControl::CreatingStreamingJob(creating_job) =
                            job
                        else {
                            continue;
                        };
                        if independent_job_throttle_mutations.contains_key(&job_id) {
                            continue;
                        }
                        if creating_job.is_consuming_upstream() {
                            // The job has consumed the live upstream for at least one checkpoint
                            // epoch: stop its actors and recreate them in the database graph.
                            let info = creating_job
                                .start_finishing(partial_graph_manager, &barrier_info)?;
                            finished_snapshot_backfill_job_info
                                .try_insert(job_id, info)
                                .expect("non-duplicated");
                        } else if creating_job.should_start_consume_upstream(partial_graph_manager)
                        {
                            // Install the delayed edges from the upstream actors of the database
                            // graph to the actors of the job, which stay in their partial graph.
                            let info = creating_job.start_consume_upstream(&barrier_info);
                            let database_partial_graph_id =
                                to_partial_graph_id(self.database_id, None);
                            let job_partial_graph_id =
                                to_partial_graph_id(self.database_id, Some(job_id));
                            let control_stream_manager =
                                partial_graph_manager.control_stream_manager();
                            let mut edge_builder = FragmentEdgeBuilder::new(
                                info.upstream_fragment_downstreams
                                    .keys()
                                    .map(|upstream_fragment_id| {
                                        (
                                            *upstream_fragment_id,
                                            EdgeBuilderFragmentInfo::from_inflight(
                                                self.database_info.fragment(*upstream_fragment_id),
                                                database_partial_graph_id,
                                                control_stream_manager,
                                            ),
                                        )
                                    })
                                    .chain(info.fragment_infos.values().map(|fragment| {
                                        (
                                            fragment.fragment_id,
                                            EdgeBuilderFragmentInfo::from_inflight(
                                                fragment,
                                                job_partial_graph_id,
                                                control_stream_manager,
                                            ),
                                        )
                                    })),
                            );
                            edge_builder.add_relations(&info.upstream_fragment_downstreams);
                            edge_builder
                                .build()
                                .apply_new_edges_between_existing_actors(
                                    update_mutation.get_or_insert_default(),
                                );
                            started_consuming_upstream_jobs.insert(job_id);
                        }
                    }
                }

                if !finished_snapshot_backfill_job_info.is_empty() {
                    let actors_to_create = actors_to_create.get_or_insert_default();
                    let PbUpdateMutation {
                        subscriptions_to_drop,
                        dispatcher_update,
                        actor_splits,
                        ..
                    } = update_mutation.get_or_insert_default();
                    for (job_id, info) in finished_snapshot_backfill_job_info {
                        finished_snapshot_backfill_jobs.insert(job_id);
                        subscriptions_to_drop.extend(
                            info.snapshot_backfill_upstream_tables.iter().map(
                                |upstream_table_id| PbSubscriptionUpstreamInfo {
                                    subscriber_id: job_id.as_subscriber_id(),
                                    upstream_mv_table_id: *upstream_table_id,
                                },
                            ),
                        );
                        for upstream_mv_table_id in &info.snapshot_backfill_upstream_tables {
                            assert_matches!(
                                self.database_info.unregister_subscriber(
                                    upstream_mv_table_id.as_job_id(),
                                    job_id.as_subscriber_id()
                                ),
                                Some(SubscriberType::SnapshotBackfill)
                            );
                        }

                        table_ids_to_commit.extend(
                            info.fragment_infos
                                .values()
                                .flat_map(|fragment| fragment.state_table_ids.iter())
                                .copied(),
                        );

                        let actor_len = info
                            .fragment_infos
                            .values()
                            .map(|fragment| fragment.actors.len() as u64)
                            .sum();
                        let id_gen = GlobalActorIdGen::new(
                            partial_graph_manager
                                .control_stream_manager()
                                .env
                                .actor_id_generator(),
                            actor_len,
                        );
                        let mut next_local_actor_id = 0;
                        // mapping from old_actor_id to new_actor_id
                        let actor_mapping: HashMap<_, _> = info
                            .fragment_infos
                            .values()
                            .flat_map(|fragment| fragment.actors.keys())
                            .map(|old_actor_id| {
                                let new_actor_id = id_gen.to_global_id(next_local_actor_id);
                                next_local_actor_id += 1;
                                (*old_actor_id, new_actor_id.as_global_id())
                            })
                            .collect();
                        let actor_mapping = &actor_mapping;
                        let new_stream_actors: HashMap<_, _> = info
                            .stream_actors
                            .into_iter()
                            .map(|(old_actor_id, mut actor)| {
                                let new_actor_id = actor_mapping[&old_actor_id];
                                actor.actor_id = new_actor_id;
                                (new_actor_id, actor)
                            })
                            .collect();
                        let new_fragment_info: HashMap<_, _> = info
                            .fragment_infos
                            .into_iter()
                            .map(|(fragment_id, mut fragment)| {
                                let actors = take(&mut fragment.actors);
                                fragment.actors = actors
                                    .into_iter()
                                    .map(|(old_actor_id, actor)| {
                                        let new_actor_id = actor_mapping[&old_actor_id];
                                        (new_actor_id, actor)
                                    })
                                    .collect();
                                (fragment_id, fragment)
                            })
                            .collect();
                        actor_splits.extend(
                            new_fragment_info
                                .values()
                                .flat_map(|fragment| &fragment.actors)
                                .map(|(actor_id, actor)| {
                                    (
                                        *actor_id,
                                        ConnectorSplits {
                                            splits: actor
                                                .splits
                                                .iter()
                                                .map(ConnectorSplit::from)
                                                .collect(),
                                        },
                                    )
                                }),
                        );
                        // new actors belong to the database partial graph
                        let partial_graph_id = to_partial_graph_id(self.database_id, None);
                        let mut edge_builder = FragmentEdgeBuilder::new(
                            info.upstream_fragment_downstreams
                                .keys()
                                .map(|upstream_fragment_id| {
                                    self.database_info.fragment(*upstream_fragment_id)
                                })
                                .chain(new_fragment_info.values())
                                .map(|fragment| {
                                    (
                                        fragment.fragment_id,
                                        EdgeBuilderFragmentInfo::from_inflight(
                                            fragment,
                                            partial_graph_id,
                                            partial_graph_manager.control_stream_manager(),
                                        ),
                                    )
                                }),
                        );
                        edge_builder.add_relations(&info.upstream_fragment_downstreams);
                        edge_builder.add_relations(&info.downstreams);
                        let mut edges = edge_builder.build();
                        let new_actors_to_create = edges.collect_actors_to_create(
                            new_fragment_info.values().map(|fragment| {
                                (
                                    fragment.fragment_id,
                                    &fragment.nodes,
                                    fragment.actors.iter().map(|(actor_id, actor)| {
                                        (&new_stream_actors[actor_id], actor.worker_id)
                                    }),
                                    [], // no initial subscriber for backfilling job
                                )
                            }),
                        );
                        dispatcher_update.extend(
                            info.upstream_fragment_downstreams.keys().flat_map(
                                |upstream_fragment_id| {
                                    let new_actor_dispatchers = edges
                                        .dispatchers
                                        .remove(upstream_fragment_id)
                                        .expect("should exist");
                                    new_actor_dispatchers.into_iter().flat_map(
                                        |(upstream_actor_id, dispatchers)| {
                                            dispatchers.into_iter().map(move |dispatcher| {
                                                PbDispatcherUpdate {
                                                    actor_id: upstream_actor_id,
                                                    dispatcher_id: dispatcher.dispatcher_id,
                                                    hash_mapping: dispatcher.hash_mapping,
                                                    removed_downstream_actor_id: dispatcher
                                                        .downstream_actor_id
                                                        .iter()
                                                        .map(|new_downstream_actor_id| {
                                                            actor_mapping
                                                            .iter()
                                                            .find_map(
                                                                |(old_actor_id, new_actor_id)| {
                                                                    (new_downstream_actor_id
                                                                        == new_actor_id)
                                                                        .then_some(*old_actor_id)
                                                                },
                                                            )
                                                            .expect("should exist")
                                                        })
                                                        .collect(),
                                                    added_downstream_actor_id: dispatcher
                                                        .downstream_actor_id,
                                                }
                                            })
                                        },
                                    )
                                },
                            ),
                        );
                        assert!(edges.is_empty(), "remaining edges: {:?}", edges);
                        for (worker_id, worker_actors) in new_actors_to_create {
                            node_actors.entry(worker_id).or_default().extend(
                                worker_actors.values().flat_map(|(_, actors, _)| {
                                    actors.iter().map(|(actor, _, _)| actor.actor_id)
                                }),
                            );
                            actors_to_create
                                .entry(worker_id)
                                .or_default()
                                .extend(worker_actors);
                        }
                        self.database_info.add_existing(InflightStreamingJobInfo {
                            job_id,
                            fragment_infos: new_fragment_info,
                            subscribers: Default::default(), // no initial subscribers for newly created snapshot backfill
                            status: CreateStreamingJobStatus::Created,
                            cdc_table_backfill_tracker: None, // no cdc table backfill for snapshot backfill
                        });
                    }
                }

                if let Some(update_mutation) = update_mutation {
                    // `merge_update` and `actor_new_dispatchers` are only set for the jobs that
                    // start consuming upstream. No vnode bitmap update, no actor to drop in the
                    // database graph, no cdc table backfill and no sink schema change here.
                    Some(PbMutation::Update(update_mutation))
                } else {
                    let fragment_ids = self.database_info.take_pending_backfill_nodes();
                    if fragment_ids.is_empty() {
                        None
                    } else {
                        Some(PbMutation::StartFragmentBackfill(
                            PbStartFragmentBackfillMutation { fragment_ids },
                        ))
                    }
                }
            }
        };

        // Forward barrier to independent job controls
        for (job_id, job) in &mut self.independent_checkpoint_job_controls {
            match job {
                IndependentCheckpointJobControl::CreatingStreamingJob(creating_job) => {
                    if finished_snapshot_backfill_jobs.contains(job_id) {
                        debug_assert!(!independent_job_throttle_mutations.contains_key(job_id));
                        continue;
                    }
                    let job_mutation = if started_consuming_upstream_jobs.contains(job_id) {
                        debug_assert!(!independent_job_throttle_mutations.contains_key(job_id));
                        // The actors of the job apply the merge updates of the delayed edges
                        // from the same mutation as the upstream actors.
                        Some((
                            mutation
                                .clone()
                                .expect("transition should have an update mutation"),
                            None,
                        ))
                    } else {
                        independent_job_throttle_mutations
                            .remove(job_id)
                            .map(|mutation| (mutation, notifier.as_mut()))
                    };
                    creating_job.on_new_upstream_barrier(
                        partial_graph_manager,
                        &barrier_info,
                        job_mutation,
                    )?;
                }
                IndependentCheckpointJobControl::BatchRefresh(batch_refresh_job) => {
                    let throttle_mutation = independent_job_throttle_mutations
                        .remove(job_id)
                        .map(|mutation| (mutation, notifier.as_mut()));
                    batch_refresh_job.on_new_upstream_barrier(
                        partial_graph_manager,
                        &barrier_info,
                        throttle_mutation,
                    )?;
                }
            }
        }
        debug_assert!(independent_job_throttle_mutations.is_empty());

        let database_notifier = if notify_database_graph {
            notifier.as_mut()
        } else {
            None
        };

        // Selective barriers (see `docs/dev/src/design/selective-barriers.md`): a periodic
        // barrier may be delivered only to the fragments whose inputs may have changed. Once the
        // mode is on, every barrier carries selective information so that fragments that slept
        // know that they wake up. Tables keep being committed all together (`table_ids_to_commit`
        // is unchanged), which publishes sleeping tables at the new epoch without data. A
        // fragment wakes up at any barrier but falls asleep only right after a checkpoint, so a
        // sleeping table never holds unsynced data.
        let mut table_ids_to_sync: HashSet<TableId> =
            InflightFragmentInfo::existing_table_ids(self.database_info.fragment_infos()).collect();
        let mut nodes_to_sync_table: HashSet<WorkerId> =
            InflightFragmentInfo::workers(self.database_info.fragment_infos()).collect();
        let selective = if enable_selective_barrier {
            if is_periodic_barrier {
                let may_sleep = mutation.is_none()
                    && actors_to_create.is_none()
                    && !self.state.is_paused()
                    && self.independent_checkpoint_job_controls.is_empty()
                    && self.database_info.all_jobs_created();
                let fragments: Vec<_> = self.database_info.fragment_infos().collect();
                let barrier_time_ms =
                    risingwave_common::util::epoch::Epoch(barrier_info.curr_epoch())
                        .physical_time();
                let plan = self.selective.plan(
                    &fragments,
                    may_sleep,
                    barrier_info.kind.is_checkpoint(),
                    barrier_time_ms,
                );
                if !plan.full {
                    node_actors = plan.node_actors;
                    table_ids_to_sync = plan.table_ids_to_sync;
                    nodes_to_sync_table = node_actors.keys().copied().collect();
                }
                Some(plan.info)
            } else {
                command_selective
            }
        } else {
            None
        };

        partial_graph_manager.inject_barrier(
            to_partial_graph_id(self.database_id, None),
            mutation,
            None,
            &node_actors,
            table_ids_to_sync.into_iter(),
            nodes_to_sync_table.into_iter(),
            actors_to_create,
            PartialGraphBarrierInfo::new(
                post_collect_command,
                barrier_info,
                database_notifier,
                table_ids_to_commit,
            )
            .with_selective(selective),
        )?;

        // Publish the collection receivers only after all parts of a scheduled command have been
        // dispatched successfully. Periodic barriers do not have a notifier.
        if let Some(notifier) = notifier.take() {
            notifier.started();
        }

        if !started_consuming_upstream_jobs.is_empty() {
            // Finish the jobs that started consuming upstream at the next barrier.
            periodic_barriers.force_checkpoint_in_next_barrier(self.database_id);
        }

        Ok(ApplyCommandInfo {
            jobs_to_wait: finished_snapshot_backfill_jobs,
        })
    }
}

/// Fork: why a step of a switch-over cannot run.
pub(super) enum AlterInPlaceSwitchRefusal {
    /// Nothing ran: the step is refused and changes nothing.
    Refused(String),
    /// The install step ran but the finish step cannot: the barrier fails and a recovery
    /// resolves the switch-over.
    Failed(String),
}

/// Fork: switch-over of an in-place `ALTER MATERIALIZED VIEW` (lot 3 of
/// `docs/fork/alter-view-in-place.md`).
impl DatabaseCheckpointControl {
    /// Checks, before the barrier is injected, that the fragments the step expects are in place.
    pub(super) fn check_alter_in_place_switch(
        &self,
        step: &AlterInPlaceSwitchStep,
    ) -> Result<(), AlterInPlaceSwitchRefusal> {
        match step {
            AlterInPlaceSwitchStep::Install(plans) => {
                for plan in plans {
                    self.check_alter_in_place_switch_step(true, plan)
                        .map_err(AlterInPlaceSwitchRefusal::Refused)?;
                }
                check_alter_in_place_plans_compatible(plans)
                    .map_err(AlterInPlaceSwitchRefusal::Refused)
            }
            AlterInPlaceSwitchStep::Finish(plans) => {
                // Without the reconcile fragments, the install step did not run (refused, or
                // undone by a recovery): nothing to finish. It installs all of them or none.
                let reconcile_fragments: Vec<FragmentId> = plans
                    .iter()
                    .flat_map(|plan| plan.cuts.iter().map(|cut| cut.reconcile_fragment))
                    .collect();
                let running = reconcile_fragments
                    .iter()
                    .filter(|&&fragment_id| {
                        self.database_info
                            .fragment_job_status(fragment_id)
                            .is_some()
                    })
                    .count();
                if running == 0 {
                    return Err(AlterInPlaceSwitchRefusal::Refused(format!(
                        "the reconcile fragments {reconcile_fragments:?} are not running"
                    )));
                }
                if running != reconcile_fragments.len() {
                    return Err(AlterInPlaceSwitchRefusal::Failed(format!(
                        "only {running} of the {} reconcile fragments are running",
                        reconcile_fragments.len()
                    )));
                }
                if plans.iter().any(|plan| plan.fail_finish_for_test) {
                    return Err(AlterInPlaceSwitchRefusal::Failed(
                        "simulated failure of the finish step (alter_in_place_test_failure)"
                            .to_owned(),
                    ));
                }
                for plan in plans {
                    self.check_alter_in_place_switch_step(false, plan)
                        .map_err(AlterInPlaceSwitchRefusal::Failed)?;
                }
                Ok(())
            }
            AlterInPlaceSwitchStep::CleanUp(plan) => self
                .check_alter_in_place_cleanup(plan)
                .map_err(AlterInPlaceSwitchRefusal::Refused),
            AlterInPlaceSwitchStep::RewireInstall(plan) => self
                .check_alter_in_place_rewire_install(plan)
                .map_err(AlterInPlaceSwitchRefusal::Refused),
            AlterInPlaceSwitchStep::RewireFinish(plan) => {
                // Without the reconcile fragments, the install step did not run: nothing to
                // finish. It installs all of them or none.
                let running = plan
                    .cuts
                    .iter()
                    .filter(|cut| {
                        self.database_info
                            .fragment_job_status(cut.reconcile_fragment)
                            .is_some()
                    })
                    .count();
                if running == 0 {
                    return Err(AlterInPlaceSwitchRefusal::Refused(
                        "the reconcile fragments of the rewiring are not running".to_owned(),
                    ));
                }
                if running != plan.cuts.len() {
                    return Err(AlterInPlaceSwitchRefusal::Failed(format!(
                        "only {running} of the {} reconcile fragments of the rewiring are running",
                        plan.cuts.len()
                    )));
                }
                if plan.fail_finish_for_test {
                    return Err(AlterInPlaceSwitchRefusal::Failed(
                        "simulated failure of the finish step (alter_in_place_test_failure)"
                            .to_owned(),
                    ));
                }
                for cut in &plan.cuts {
                    for fragment_id in [
                        cut.reconcile_fragment,
                        cut.new_upstream_fragment,
                        cut.consumer_fragment,
                    ] {
                        if self
                            .database_info
                            .fragment_job_status(fragment_id)
                            .is_none()
                        {
                            return Err(AlterInPlaceSwitchRefusal::Failed(format!(
                                "fragment {fragment_id} of the rewiring is not running"
                            )));
                        }
                    }
                }
                Ok(())
            }
        }
    }

    /// Checks the install step of a rewiring: the replaced jobs are running and created, the new
    /// view is created and none of them is replaced, each consumer reads the old view and is not
    /// replaced, and no reconcile fragment exists yet.
    fn check_alter_in_place_rewire_install(
        &self,
        plan: &AlterInPlaceRewirePlan,
    ) -> Result<(), String> {
        let info = &self.database_info;
        if self.state.is_paused() {
            return Err("the streaming graph is paused".to_owned());
        }
        if plan.cuts.is_empty() {
            return Err("rewiring without consumer".to_owned());
        }
        let dropped: HashSet<JobId> = plan.dropped_jobs.iter().copied().collect();
        if dropped.contains(&plan.new_view_job_id) {
            return Err("inconsistent rewiring plan".to_owned());
        }
        for &job_id in plan.dropped_jobs.iter().chain([&plan.new_view_job_id]) {
            match info.job_is_created(job_id) {
                Some(true) => {}
                Some(false) => return Err(format!("job {job_id} is being created")),
                None => return Err(format!("job {job_id} is not running")),
            }
            if info.job_subscribers(job_id).next().is_some() {
                return Err(format!("job {job_id} has subscribers"));
            }
        }
        // Each converted consumer is a created, kept job, converted whole.
        for conversion in &plan.conversions {
            if dropped.contains(&conversion.job_id) || conversion.job_id == plan.new_view_job_id {
                return Err("inconsistent rewiring plan".to_owned());
            }
            match info.job_is_created(conversion.job_id) {
                Some(true) => {}
                Some(false) => return Err(format!("job {} is being created", conversion.job_id)),
                None => return Err(format!("job {} is not running", conversion.job_id)),
            }
            let running = info.job_fragment_ids(conversion.job_id).unwrap_or_default();
            let planned: HashSet<FragmentId> =
                conversion.fragments.iter().map(|f| f.fragment_id).collect();
            if running != planned {
                return Err(format!(
                    "the fragments of the converted job {} changed",
                    conversion.job_id
                ));
            }
        }
        let mut reconcile_fragments = HashSet::new();
        let mut consumers = HashSet::new();
        for cut in &plan.cuts {
            match info.fragment_job_status(cut.old_upstream_fragment) {
                Some((job_id, true)) if dropped.contains(&job_id) => {}
                _ => {
                    return Err(format!(
                        "fragment {} is not a running fragment of a replaced job",
                        cut.old_upstream_fragment
                    ));
                }
            }
            match info.fragment_job_status(cut.new_upstream_fragment) {
                Some((job_id, true)) if job_id == plan.new_view_job_id => {}
                _ => {
                    return Err(format!(
                        "fragment {} is not a running fragment of the new view {}",
                        cut.new_upstream_fragment, plan.new_view_job_id
                    ));
                }
            }
            match info.fragment_job_status(cut.consumer_fragment) {
                Some((job_id, true)) if !dropped.contains(&job_id) => {}
                _ => {
                    return Err(format!(
                        "fragment {} is not a running fragment of a kept consumer",
                        cut.consumer_fragment
                    ));
                }
            }
            if info.fragment_job_status(cut.reconcile_fragment).is_some()
                || !reconcile_fragments.insert(cut.reconcile_fragment)
                || !consumers.insert(cut.consumer_fragment)
            {
                return Err("inconsistent rewiring plan".to_owned());
            }
            let mut reads_old = false;
            visit_stream_node(&info.fragment(cut.consumer_fragment).nodes, |node| {
                if let Some(NodeBody::Merge(m)) = node.node_body.as_ref()
                    && m.upstream_fragment_id == cut.old_upstream_fragment
                {
                    reads_old = true;
                }
            });
            if !reads_old {
                return Err(format!(
                    "fragment {} does not read fragment {}",
                    cut.consumer_fragment, cut.old_upstream_fragment
                ));
            }
        }
        Ok(())
    }

    /// Checks one plan of the install step (`install`) or of the finish step.
    fn check_alter_in_place_switch_step(
        &self,
        install: bool,
        plan: &AlterInPlaceSwitchPlan,
    ) -> Result<(), String> {
        let info = &self.database_info;
        let job_of = |fragment_id: FragmentId| info.fragment_job_status(fragment_id);
        let expect_in = |fragment_id: FragmentId, job_id: JobId| -> Result<(), String> {
            match job_of(fragment_id) {
                Some((actual, true)) if actual == job_id => Ok(()),
                Some((actual, created)) => Err(format!(
                    "fragment {fragment_id} belongs to job {actual} (created: {created}), not to \
                     job {job_id}"
                )),
                None => Err(format!("fragment {fragment_id} is not running")),
            }
        };
        if plan.cuts.is_empty() {
            return Err("switch-over plan without high cut".to_owned());
        }
        if !install {
            for cut in &plan.cuts {
                for fragment_id in [
                    cut.reconcile_fragment,
                    cut.producer_fragment,
                    cut.consumer_fragment,
                ] {
                    expect_in(fragment_id, plan.view_job_id)?;
                }
            }
            return Ok(());
        }

        if self.state.is_paused() {
            return Err("the streaming graph is paused".to_owned());
        }
        for &fragment_id in plan
            .replaced_fragments
            .iter()
            .chain(plan.cuts.iter().map(|cut| &cut.consumer_fragment))
        {
            expect_in(fragment_id, plan.view_job_id)?;
        }
        let mut shadow_fragments = HashSet::new();
        for &fragment_id in plan
            .adopted_fragments
            .iter()
            .chain(plan.cuts.iter().map(|cut| &cut.staging_fragment))
        {
            expect_in(fragment_id, plan.shadow_job_id)?;
            shadow_fragments.insert(fragment_id);
        }
        if info.job_fragment_ids(plan.shadow_job_id) != Some(shadow_fragments) {
            return Err(format!(
                "the shadow job {} does not have the expected fragments",
                plan.shadow_job_id
            ));
        }
        let mut reconcile_fragments = HashSet::new();
        let mut staging_fragments = HashSet::new();
        let mut cut_edges = HashSet::new();
        for cut in &plan.cuts {
            let old_producer_replaced = cut
                .old_producer_fragment
                .is_some_and(|f| plan.replaced_fragments.contains(&f));
            if !plan.adopted_fragments.contains(&cut.producer_fragment)
                || plan.replaced_fragments.contains(&cut.consumer_fragment)
                || (cut.rebuilt_consumer.is_none() && !old_producer_replaced)
                || (cut.old_producer_fragment.is_some() && !old_producer_replaced)
                || !reconcile_fragments.insert(cut.reconcile_fragment)
                || !staging_fragments.insert(cut.staging_fragment)
                || !cut_edges.insert((cut.producer_fragment, cut.consumer_fragment))
            {
                return Err("inconsistent switch-over plan".to_owned());
            }
            if let Some(rebuilt) = &cut.rebuilt_consumer {
                // A rebuilt fragment gets one new node, which reads every high cut into it: all
                // of them carry that node.
                if plan.cuts.iter().any(|other| {
                    other.consumer_fragment == cut.consumer_fragment
                        && other
                            .rebuilt_consumer
                            .as_ref()
                            .is_none_or(|o| o.node != rebuilt.node)
                }) {
                    return Err(format!(
                        "the high cuts into the rebuilt fragment {} do not carry the same node",
                        cut.consumer_fragment
                    ));
                }
                let consumer = info.fragment(cut.consumer_fragment);
                if !rebuilt.state_table_ids.is_subset(&consumer.state_table_ids) {
                    return Err(format!(
                        "the state tables {:?} of the rebuilt fragment {} are not among its \
                         state tables in place {:?}",
                        rebuilt.state_table_ids, cut.consumer_fragment, consumer.state_table_ids
                    ));
                }
                let singleton = consumer.distribution_type == DistributionType::Single;
                let simple = cut.high_cut_strategy.r#type()
                    == risingwave_pb::stream_plan::DispatcherType::Simple;
                if singleton != simple {
                    return Err(format!(
                        "the rebuilt fragment {} is {:?} but the high cut is a {:?} edge",
                        cut.consumer_fragment,
                        consumer.distribution_type,
                        cut.high_cut_strategy.r#type()
                    ));
                }
                // The fragments around the rebuilt one must be running in created jobs.
                for fragment_id in rebuilt.upstream_relations.iter().map(|(f, _)| *f).chain(
                    rebuilt
                        .downstream_relations
                        .iter()
                        .map(|r| r.downstream_fragment_id),
                ) {
                    match job_of(fragment_id) {
                        Some((_, true)) => {}
                        Some((job_id, false)) => {
                            return Err(format!(
                                "fragment {fragment_id} next to the rebuilt fragment belongs \
                                 to job {job_id}, which is being created"
                            ));
                        }
                        None => return Err(format!("fragment {fragment_id} is not running")),
                    }
                    if plan.replaced_fragments.contains(&fragment_id) {
                        return Err(format!(
                            "fragment {fragment_id} next to the rebuilt fragment is replaced"
                        ));
                    }
                }
            }
            if job_of(cut.reconcile_fragment).is_some() {
                return Err(format!(
                    "fragment {} already exists",
                    cut.reconcile_fragment
                ));
            }
        }
        if info.job_subscribers(plan.shadow_job_id).next().is_some() {
            return Err(format!(
                "the shadow job {} has subscribers",
                plan.shadow_job_id
            ));
        }
        Ok(())
    }

    fn apply_alter_in_place_switch(
        &mut self,
        step: AlterInPlaceSwitchStep,
        partial_graph_manager: &PartialGraphManager,
    ) -> MetaResult<ApplyCommandResult> {
        let control_stream_manager = partial_graph_manager.control_stream_manager();
        let partial_graph_id = to_partial_graph_id(self.database_info.database_id, None);
        match step {
            AlterInPlaceSwitchStep::Install(plans) => {
                // Every plan is pre-applied, then the base info is collected once: the dropped
                // fragments and the old actors of the rebuilt consumers are still collected, and
                // their tables committed. No fragment gets two different treatments from two
                // plans (`check_alter_in_place_plans_compatible`).
                let (mutation, actors_to_create, rebuilt_post_applies) =
                    self.pre_apply_alter_in_place_plans(&plans, partial_graph_manager);
                let dropped_fragments: Vec<FragmentId> = plans
                    .iter()
                    .flat_map(|plan| plan.stopped_fragments())
                    .collect();
                let (table_ids, node_actors) = self.collect_base_info();

                self.database_info
                    .post_apply_remove_fragments(dropped_fragments);
                for (consumer_fragment, (old_actors, state_table_ids, mask)) in rebuilt_post_applies
                {
                    self.database_info.post_apply_rebuild_fragment(
                        consumer_fragment,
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
                    PostCollectCommand::Command("AlterInPlaceSwitchInstall".to_owned()),
                ))
            }
            AlterInPlaceSwitchStep::Finish(plans) => {
                let mut mutation = PbUpdateMutation::default();
                let mut reconcile_fragments = vec![];
                for cut in plans.iter().flat_map(|plan| &plan.cuts) {
                    let edge_info = |fragment_id: FragmentId| {
                        EdgeBuilderFragmentInfo::from_inflight(
                            self.database_info.fragment(fragment_id),
                            partial_graph_id,
                            control_stream_manager,
                        )
                    };
                    let mut builder = FragmentEdgeBuilder::new([
                        (cut.producer_fragment, edge_info(cut.producer_fragment)),
                        (cut.consumer_fragment, edge_info(cut.consumer_fragment)),
                    ]);
                    builder.add_edge(
                        cut.producer_fragment,
                        &DownstreamFragmentRelation::from((
                            cut.consumer_fragment,
                            cut.high_cut_strategy.clone(),
                        )),
                    );
                    builder.replace_upstream(
                        cut.consumer_fragment,
                        cut.reconcile_fragment,
                        cut.producer_fragment,
                    );
                    let mut edges = builder.build();
                    let dropped_actors: Vec<ActorId> = self
                        .database_info
                        .fragment(cut.reconcile_fragment)
                        .actors
                        .keys()
                        .copied()
                        .collect();

                    self.database_info.pre_apply_replace_node_upstream(
                        cut.consumer_fragment,
                        &HashMap::from([(cut.reconcile_fragment, cut.producer_fragment)]),
                    );
                    merge_update_mutation(
                        &mut mutation,
                        alter_in_place_update_mutation(
                            &mut edges,
                            cut.producer_fragment,
                            cut.consumer_fragment,
                            dropped_actors,
                        ),
                    );
                    reconcile_fragments.push(cut.reconcile_fragment);
                }
                let (table_ids, node_actors) = self.collect_base_info();
                self.database_info
                    .post_apply_remove_fragments(reconcile_fragments);

                Ok((
                    Some(Mutation::Update(mutation)),
                    table_ids,
                    None,
                    node_actors,
                    PostCollectCommand::Command("AlterInPlaceSwitchFinish".to_owned()),
                ))
            }
            AlterInPlaceSwitchStep::CleanUp(plan) => {
                self.apply_alter_in_place_cleanup(*plan, partial_graph_manager)
            }
            AlterInPlaceSwitchStep::RewireInstall(plan) => {
                self.apply_alter_in_place_rewire_install(&plan, partial_graph_manager)
            }
            AlterInPlaceSwitchStep::RewireFinish(plan) => {
                let mut mutation = PbUpdateMutation::default();
                let mut reconcile_fragments = vec![];
                for cut in &plan.cuts {
                    let edge_info = |fragment_id: FragmentId| {
                        EdgeBuilderFragmentInfo::from_inflight(
                            self.database_info.fragment(fragment_id),
                            partial_graph_id,
                            control_stream_manager,
                        )
                    };
                    let mut builder = FragmentEdgeBuilder::new([
                        (
                            cut.new_upstream_fragment,
                            edge_info(cut.new_upstream_fragment),
                        ),
                        (cut.consumer_fragment, edge_info(cut.consumer_fragment)),
                    ]);
                    builder.add_edge(
                        cut.new_upstream_fragment,
                        &DownstreamFragmentRelation::from((
                            cut.consumer_fragment,
                            cut.strategy.clone(),
                        )),
                    );
                    builder.replace_upstream(
                        cut.consumer_fragment,
                        cut.reconcile_fragment,
                        cut.new_upstream_fragment,
                    );
                    let mut edges = builder.build();
                    let dropped_actors: Vec<ActorId> = self
                        .database_info
                        .fragment(cut.reconcile_fragment)
                        .actors
                        .keys()
                        .copied()
                        .collect();
                    // The consumer gets its new node: its scan names the new view, its merge
                    // reads the new table fragment.
                    self.database_info.pre_apply_set_fragment_node(
                        cut.consumer_fragment,
                        cut.consumer_node.clone(),
                    );
                    merge_update_mutation(
                        &mut mutation,
                        alter_in_place_update_mutation(
                            &mut edges,
                            cut.new_upstream_fragment,
                            cut.consumer_fragment,
                            dropped_actors,
                        ),
                    );
                    reconcile_fragments.push(cut.reconcile_fragment);
                }
                // The other fragments of the converted consumers get their final node (their
                // actors, created by the install barrier, are kept).
                for fragment in plan.conversions.iter().flat_map(|c| &c.fragments) {
                    if !plan
                        .cuts
                        .iter()
                        .any(|cut| cut.consumer_fragment == fragment.fragment_id)
                    {
                        self.database_info.pre_apply_set_fragment_node(
                            fragment.fragment_id,
                            fragment.final_node.clone(),
                        );
                    }
                }
                let (table_ids, node_actors) = self.collect_base_info();
                self.database_info
                    .post_apply_remove_fragments(reconcile_fragments);
                Ok((
                    Some(Mutation::Update(mutation)),
                    table_ids,
                    None,
                    node_actors,
                    PostCollectCommand::Command("AlterInPlaceRewireFinish".to_owned()),
                ))
            }
        }
    }

    /// Applies the install step of a rewiring: each consumer reads a reconcile fragment aligned
    /// with the new table fragment, which merges the old and the new table at `B.prev` on the
    /// columns it reads, then passes the live stream of the new view through; every replaced
    /// job stops. The replaced jobs are still collected, and their tables committed, by this
    /// barrier.
    fn apply_alter_in_place_rewire_install(
        &mut self,
        plan: &AlterInPlaceRewirePlan,
        partial_graph_manager: &PartialGraphManager,
    ) -> MetaResult<ApplyCommandResult> {
        let control_stream_manager = partial_graph_manager.control_stream_manager();
        let partial_graph_id = to_partial_graph_id(self.database_info.database_id, None);
        let actor_id_generator = control_stream_manager.env.actor_id_generator();
        let mut mutation = PbUpdateMutation::default();
        let mut actors_to_create = StreamJobActorsToCreate::default();
        let edge_info = |info: &InflightFragmentInfo| {
            EdgeBuilderFragmentInfo::from_inflight(info, partial_graph_id, control_stream_manager)
        };
        // The reconcile fragment of each cut runs where the new table fragment runs, with the
        // same vnodes: it reads both tables on these vnodes.
        let mut reconciles = HashMap::new();
        for cut in &plan.cuts {
            let new_upstream = self.database_info.fragment(cut.new_upstream_fragment);
            reconciles.insert(
                cut.reconcile_fragment,
                aligned_fragment(
                    new_upstream,
                    cut.reconcile_fragment,
                    FragmentTypeMask::empty(),
                    cut.reconcile_node.clone(),
                    HashSet::new(),
                    &plan.ctx,
                    actor_id_generator,
                ),
            );
        }
        let reconcile_actors_of =
            |reconciles: &'_ HashMap<FragmentId, (InflightFragmentInfo, Vec<StreamActor>)>,
             fragment_id: FragmentId| {
                let (info, actors) = &reconciles[&fragment_id];
                actors
                    .iter()
                    .map(|actor| (actor.clone(), info.actors[&actor.actor_id].worker_id))
                    .collect::<Vec<_>>()
            };

        // Kept consumers: the consumer reads the reconcile fragment instead of the old view.
        for cut in plan
            .cuts
            .iter()
            .filter(|cut| plan.converted_fragment(cut.consumer_fragment).is_none())
        {
            let (reconcile_info, _) = &reconciles[&cut.reconcile_fragment];
            let mut builder = FragmentEdgeBuilder::new([
                (
                    cut.new_upstream_fragment,
                    edge_info(self.database_info.fragment(cut.new_upstream_fragment)),
                ),
                (cut.reconcile_fragment, edge_info(reconcile_info)),
                (
                    cut.consumer_fragment,
                    edge_info(self.database_info.fragment(cut.consumer_fragment)),
                ),
            ]);
            builder.add_edge(
                cut.new_upstream_fragment,
                &DownstreamFragmentRelation::from((
                    cut.reconcile_fragment,
                    cut.reconcile_input_strategy.clone(),
                )),
            );
            builder.add_edge(
                cut.reconcile_fragment,
                &DownstreamFragmentRelation::from((
                    cut.consumer_fragment,
                    cut.reconcile_output_strategy.clone(),
                )),
            );
            builder.replace_upstream(
                cut.consumer_fragment,
                cut.old_upstream_fragment,
                cut.reconcile_fragment,
            );
            let mut edges = builder.build();
            merge_update_mutation(
                &mut mutation,
                alter_in_place_update_mutation(
                    &mut edges,
                    cut.new_upstream_fragment,
                    cut.consumer_fragment,
                    vec![],
                ),
            );
            let reconcile_actors = reconcile_actors_of(&reconciles, cut.reconcile_fragment);
            let to_create = edges.collect_actors_to_create(
                [(
                    cut.reconcile_fragment,
                    &reconcile_info.nodes,
                    reconcile_actors.iter().map(|(a, w)| (a, *w)),
                    Vec::<SubscriberId>::new(),
                )]
                .into_iter(),
            );
            for (worker_id, fragments) in to_create {
                actors_to_create
                    .entry(worker_id)
                    .or_default()
                    .extend(fragments);
            }
            self.database_info.pre_apply_replace_node_upstream(
                cut.consumer_fragment,
                &HashMap::from([(cut.old_upstream_fragment, cut.reconcile_fragment)]),
            );
        }

        // Converted consumers: every fragment gets new actors placed like the old ones, over the
        // same state tables, which convert their rows at the first epoch.
        let mut rebuilt_post_applies = vec![];
        if !plan.conversions.is_empty() {
            let mut rebuilt: HashMap<
                FragmentId,
                (InflightFragmentInfo, Vec<StreamActor>, Vec<ActorId>),
            > = HashMap::new();
            for conversion in &plan.conversions {
                for fragment in &conversion.fragments {
                    let old = self.database_info.fragment(fragment.fragment_id);
                    let old_actors: Vec<ActorId> = old.actors.keys().copied().collect();
                    let mut node = fragment.install_node.clone();
                    for cut in plan
                        .cuts
                        .iter()
                        .filter(|cut| cut.consumer_fragment == fragment.fragment_id)
                    {
                        visit_stream_node_mut(&mut node, |body| {
                            if let NodeBody::Merge(m) = body
                                && m.upstream_fragment_id == cut.old_upstream_fragment
                            {
                                m.upstream_fragment_id = cut.reconcile_fragment;
                            }
                        });
                    }
                    let (info, actors) = aligned_fragment(
                        old,
                        fragment.fragment_id,
                        fragment.fragment_type_mask,
                        node,
                        fragment.state_table_ids.clone(),
                        &conversion.ctx,
                        actor_id_generator,
                    );
                    rebuilt.insert(fragment.fragment_id, (info, actors, old_actors));
                }
            }
            let converted_cuts: Vec<_> = plan
                .cuts
                .iter()
                .filter(|cut| rebuilt.contains_key(&cut.consumer_fragment))
                .collect();
            // The fragments of the builder: the rebuilt ones, the reconcile fragments and new
            // table fragments of their cuts, and their neighbours in place.
            let mut builder_fragments = vec![];
            let mut seen = HashSet::new();
            for (fragment_id, (info, _, _)) in &rebuilt {
                seen.insert(*fragment_id);
                builder_fragments.push((*fragment_id, edge_info(info)));
            }
            for cut in &converted_cuts {
                if seen.insert(cut.reconcile_fragment) {
                    builder_fragments.push((
                        cut.reconcile_fragment,
                        edge_info(&reconciles[&cut.reconcile_fragment].0),
                    ));
                }
            }
            let mut neighbours = vec![];
            for cut in &converted_cuts {
                neighbours.push(cut.new_upstream_fragment);
            }
            for fragment in plan.conversions.iter().flat_map(|c| &c.fragments) {
                neighbours.extend(fragment.upstream_relations.iter().map(|(f, _)| *f));
                neighbours.extend(
                    fragment
                        .downstream_relations
                        .iter()
                        .map(|r| r.downstream_fragment_id),
                );
            }
            for fragment_id in neighbours {
                if seen.insert(fragment_id) {
                    builder_fragments.push((
                        fragment_id,
                        edge_info(self.database_info.fragment(fragment_id)),
                    ));
                }
            }
            let mut builder = FragmentEdgeBuilder::new(builder_fragments);
            for cut in &converted_cuts {
                builder.add_edge(
                    cut.new_upstream_fragment,
                    &DownstreamFragmentRelation::from((
                        cut.reconcile_fragment,
                        cut.reconcile_input_strategy.clone(),
                    )),
                );
                builder.add_edge(
                    cut.reconcile_fragment,
                    &DownstreamFragmentRelation::from((
                        cut.consumer_fragment,
                        cut.reconcile_output_strategy.clone(),
                    )),
                );
            }
            let mut external_upstreams = HashSet::new();
            let mut external_downstreams = HashSet::new();
            for fragment in plan.conversions.iter().flat_map(|c| &c.fragments) {
                for (upstream, relation) in &fragment.upstream_relations {
                    builder.add_edge(*upstream, relation);
                    if !rebuilt.contains_key(upstream) {
                        external_upstreams.insert(*upstream);
                    }
                }
                for relation in &fragment.downstream_relations {
                    builder.add_edge(fragment.fragment_id, relation);
                    if external_downstreams
                        .insert((relation.downstream_fragment_id, fragment.fragment_id))
                    {
                        builder.replace_upstream(
                            relation.downstream_fragment_id,
                            fragment.fragment_id,
                            fragment.fragment_id,
                        );
                    }
                }
            }
            let mut edges = builder.build();

            // The new table fragments dispatch to the reconcile fragments.
            for cut in &converted_cuts {
                for (actor_id, dispatchers) in edges
                    .dispatchers
                    .remove(&cut.new_upstream_fragment)
                    .unwrap_or_default()
                {
                    mutation
                        .actor_new_dispatchers
                        .entry(actor_id)
                        .or_default()
                        .dispatchers
                        .extend(dispatchers);
                }
            }
            // The fragments in place upstream replace the old actors with the new ones in their
            // dispatchers, those downstream in their merges.
            let old_actors_of: HashMap<u32, Vec<ActorId>> = rebuilt
                .iter()
                .map(|(f, (_, _, old))| (f.as_raw_id(), old.clone()))
                .collect();
            for upstream in external_upstreams {
                for (actor_id, dispatchers) in
                    edges.dispatchers.remove(&upstream).unwrap_or_default()
                {
                    for dispatcher in dispatchers {
                        let removed = old_actors_of
                            .get(&dispatcher.dispatcher_id.as_raw_id())
                            .cloned()
                            .unwrap_or_default();
                        mutation.dispatcher_update.push(PbDispatcherUpdate {
                            actor_id,
                            dispatcher_id: dispatcher.dispatcher_id,
                            hash_mapping: dispatcher.hash_mapping,
                            added_downstream_actor_id: dispatcher.downstream_actor_id,
                            removed_downstream_actor_id: removed,
                        });
                    }
                }
            }
            let downstream_fragments: HashSet<FragmentId> =
                external_downstreams.iter().map(|(d, _)| *d).collect();
            for downstream in downstream_fragments {
                mutation
                    .merge_update
                    .extend(edges.merge_updates.remove(&downstream).unwrap_or_default());
            }
            for (_, _, old_actors) in rebuilt.values() {
                mutation.dropped_actors.extend(old_actors.iter().copied());
            }

            // Actors to create: the reconcile fragments of the converted cuts, and the rebuilt
            // fragments.
            let reconcile_actors: Vec<(FragmentId, Vec<(StreamActor, WorkerId)>)> = converted_cuts
                .iter()
                .map(|cut| {
                    (
                        cut.reconcile_fragment,
                        reconcile_actors_of(&reconciles, cut.reconcile_fragment),
                    )
                })
                .collect();
            let subscribers: HashMap<FragmentId, Vec<SubscriberId>> = rebuilt
                .keys()
                .map(|f| (*f, self.database_info.fragment_subscribers(*f).collect()))
                .collect();
            let mut to_create: Vec<ActorsOfFragment<'_>> = vec![];
            for (fragment_id, actors) in &reconcile_actors {
                to_create.push((
                    *fragment_id,
                    &reconciles[fragment_id].0.nodes,
                    actors.iter().map(|(a, w)| (a, *w)).collect(),
                    vec![],
                ));
            }
            for (fragment_id, (info, actors, _)) in &rebuilt {
                to_create.push((
                    *fragment_id,
                    &info.nodes,
                    actors
                        .iter()
                        .map(|actor| (actor, info.actors[&actor.actor_id].worker_id))
                        .collect(),
                    subscribers[fragment_id].clone(),
                ));
            }
            let created = edges.collect_actors_to_create(to_create.into_iter().map(
                |(fragment_id, node, actors, subscribers)| {
                    (fragment_id, node, actors.into_iter(), subscribers)
                },
            ));
            for (worker_id, fragments) in created {
                actors_to_create
                    .entry(worker_id)
                    .or_default()
                    .extend(fragments);
            }
            for (fragment_id, (info, _, old_actors)) in rebuilt {
                self.database_info
                    .pre_apply_rebuild_fragment(fragment_id, info.nodes, info.actors);
                rebuilt_post_applies.push((
                    fragment_id,
                    old_actors,
                    info.state_table_ids,
                    info.fragment_type_mask,
                ));
            }
        }

        // The new view adopts every reconcile fragment.
        for cut in &plan.cuts {
            let (info, _) = reconciles
                .remove(&cut.reconcile_fragment)
                .expect("one reconcile fragment per cut");
            self.database_info.pre_apply_new_fragments([(
                cut.reconcile_fragment,
                plan.new_view_job_id,
                info,
            )]);
        }
        // The replaced jobs stop.
        for job_id in &plan.dropped_jobs {
            for fragment_id in self
                .database_info
                .job_fragment_ids(*job_id)
                .unwrap_or_default()
            {
                mutation.dropped_actors.extend(
                    self.database_info
                        .fragment(fragment_id)
                        .actors
                        .keys()
                        .copied(),
                );
            }
        }
        let (table_ids, node_actors) = self.collect_base_info();
        for (fragment_id, old_actors, state_table_ids, fragment_type_mask) in rebuilt_post_applies {
            self.database_info.post_apply_rebuild_fragment(
                fragment_id,
                &old_actors,
                state_table_ids,
                fragment_type_mask,
            );
        }
        for job_id in &plan.dropped_jobs {
            self.database_info.post_apply_remove_job(*job_id);
        }
        Ok((
            Some(Mutation::Update(mutation)),
            table_ids,
            Some(actors_to_create),
            node_actors,
            PostCollectCommand::Command("AlterInPlaceRewireInstall".to_owned()),
        ))
    }

    /// Pre-applies every plan of the install step of a switch-over. Returns the update mutation
    /// (the stopped fragments included), the actors to create, and, for each rebuilt consumer,
    /// what to post-apply once the base info is collected.
    ///
    /// The edges of all the plans are built together: in a chain of switched materialized views,
    /// the table fragment of the upstream one may be rebuilt while it feeds fragments that the
    /// plan of the downstream one stops, adopts, rewires or rebuilds.
    fn pre_apply_alter_in_place_plans(
        &mut self,
        plans: &[AlterInPlaceSwitchPlan],
        partial_graph_manager: &PartialGraphManager,
    ) -> (
        PbUpdateMutation,
        StreamJobActorsToCreate,
        Vec<(FragmentId, AlterInPlaceRebuiltPostApply)>,
    ) {
        let control_stream_manager = partial_graph_manager.control_stream_manager();
        let partial_graph_id = to_partial_graph_id(self.database_info.database_id, None);
        let actor_id_generator = control_stream_manager.env.actor_id_generator();

        // The reconcile fragment of each high cut runs where its staging fragment runs, with
        // the same vnodes: it reads the staging table and the stored copy on these vnodes.
        let mut reconciles = vec![];
        // A rebuilt consumer gets new actors placed like its old ones, over the same state
        // tables, and one node for all the high cuts into it, which reads the reconcile
        // fragments during the switch.
        struct Rebuilt {
            fragment_id: FragmentId,
            info: InflightFragmentInfo,
            actors: Vec<StreamActor>,
            old_actors: Vec<ActorId>,
        }
        let mut rebuilts: Vec<Rebuilt> = vec![];
        for plan in plans {
            for cut in &plan.cuts {
                let (info, actors) = aligned_fragment(
                    self.database_info.fragment(cut.staging_fragment),
                    cut.reconcile_fragment,
                    FragmentTypeMask::empty(),
                    cut.reconcile_node.clone(),
                    HashSet::new(),
                    &plan.ctx,
                    actor_id_generator,
                );
                reconciles.push((plan.view_job_id, info, actors));
            }
            for (fragment_id, rebuilt) in plan.rebuilt_consumers() {
                let old = self.database_info.fragment(fragment_id);
                let reconcile_of: HashMap<FragmentId, FragmentId> = plan
                    .cuts
                    .iter()
                    .filter(|cut| cut.consumer_fragment == fragment_id)
                    .map(|cut| (cut.producer_fragment, cut.reconcile_fragment))
                    .collect();
                let mut node = rebuilt.node.clone();
                visit_stream_node_mut(&mut node, |body| {
                    if let NodeBody::Merge(m) = body
                        && let Some(reconcile) = reconcile_of.get(&m.upstream_fragment_id)
                    {
                        m.upstream_fragment_id = *reconcile;
                    }
                });
                let (info, actors) = aligned_fragment(
                    old,
                    fragment_id,
                    rebuilt.fragment_type_mask,
                    node,
                    rebuilt.state_table_ids.clone(),
                    &plan.ctx,
                    actor_id_generator,
                );
                rebuilts.push(Rebuilt {
                    fragment_id,
                    old_actors: old.actors.keys().copied().collect(),
                    info,
                    actors,
                });
            }
        }

        let edges = alter_in_place_install_edges(plans);
        // The fragments whose actors are created: every edge of theirs is part of their creation.
        let created: HashMap<FragmentId, &InflightFragmentInfo> = reconciles
            .iter()
            .map(|(_, info, _)| (info.fragment_id, info))
            .chain(rebuilts.iter().map(|r| (r.fragment_id, &r.info)))
            .collect();
        let old_actors_of: HashMap<FragmentId, &Vec<ActorId>> = rebuilts
            .iter()
            .map(|r| (r.fragment_id, &r.old_actors))
            .collect();
        let endpoints: HashSet<FragmentId> = edges
            .edges
            .iter()
            .flat_map(|(upstream, relation)| [*upstream, relation.downstream_fragment_id])
            .collect();
        let mut builder = FragmentEdgeBuilder::new(endpoints.into_iter().map(|fragment_id| {
            let info = match created.get(&fragment_id) {
                Some(info) => *info,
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
        for (upstream, relation) in &edges.edges {
            builder.add_edge(*upstream, relation);
        }
        for &(fragment_id, old_upstream, new_upstream) in &edges.replaced_upstreams {
            builder.replace_upstream(fragment_id, old_upstream, new_upstream);
        }
        let mut built = builder.build();

        // The update mutation of the running fragments: a new dispatcher on each producer to its
        // reconcile fragment; the new actors of a rebuilt fragment in the dispatchers of its
        // running upstream fragments; the new upstream actors in the merges of the running
        // downstream fragments.
        let mut mutation = PbUpdateMutation::default();
        for plan in plans {
            // The decoupled sinks downstream hold the switch epoch until its commit. A chain may
            // reach a sink from several plans.
            mutation
                .sinks_held_until_committed
                .extend(plan.held_sinks.iter().map(|sink_id| sink_id.as_raw_id()));
            for fragment_id in plan.stopped_fragments() {
                mutation.dropped_actors.extend(
                    self.database_info
                        .fragment(fragment_id)
                        .actors
                        .keys()
                        .copied(),
                );
            }
        }
        mutation.sinks_held_until_committed.sort_unstable();
        mutation.sinks_held_until_committed.dedup();
        for old_actors in old_actors_of.values() {
            mutation.dropped_actors.extend(old_actors.iter().copied());
        }
        let running_upstreams: HashSet<FragmentId> = edges
            .edges
            .iter()
            .map(|(upstream, _)| *upstream)
            .filter(|upstream| !created.contains_key(upstream))
            .collect();
        for upstream in running_upstreams {
            for (actor_id, dispatchers) in built.dispatchers.remove(&upstream).unwrap_or_default() {
                for dispatcher in dispatchers {
                    // The id of a dispatcher is that of its downstream fragment.
                    match old_actors_of.get(&dispatcher.dispatcher_id) {
                        Some(old_actors) => mutation.dispatcher_update.push(PbDispatcherUpdate {
                            actor_id,
                            dispatcher_id: dispatcher.dispatcher_id,
                            hash_mapping: dispatcher.hash_mapping,
                            added_downstream_actor_id: dispatcher.downstream_actor_id,
                            removed_downstream_actor_id: (*old_actors).clone(),
                        }),
                        None => mutation
                            .actor_new_dispatchers
                            .entry(actor_id)
                            .or_default()
                            .dispatchers
                            .push(dispatcher),
                    }
                }
            }
        }
        mutation.merge_update = built
            .merge_updates
            .drain()
            .flat_map(|(_, updates)| updates)
            .collect();

        // Actors to create: the reconcile fragments and the rebuilt consumers.
        let mut to_create: Vec<ActorsOfFragment<'_>> = vec![];
        for (_, info, actors) in &reconciles {
            to_create.push((
                info.fragment_id,
                &info.nodes,
                with_workers(info, actors),
                vec![],
            ));
        }
        for r in &rebuilts {
            to_create.push((
                r.fragment_id,
                &r.info.nodes,
                with_workers(&r.info, &r.actors),
                self.database_info
                    .fragment_subscribers(r.fragment_id)
                    .collect(),
            ));
        }
        let actors_to_create = built.collect_actors_to_create(to_create.into_iter().map(
            |(fragment_id, node, actors, subscribers)| {
                (fragment_id, node, actors.into_iter(), subscribers)
            },
        ));

        // Pre-apply: each view adopts its recomputed fragments and its reconcile fragments, and
        // the consumers read the latter.
        for plan in plans {
            self.database_info.pre_apply_move_fragments_to_job(
                plan.adopted_fragments.iter().copied(),
                plan.view_job_id,
            );
        }
        self.database_info.pre_apply_new_fragments(
            reconciles
                .into_iter()
                .map(|(job_id, info, _)| (info.fragment_id, job_id, info)),
        );
        let mut post_applies = vec![];
        for r in rebuilts {
            self.database_info.pre_apply_rebuild_fragment(
                r.fragment_id,
                r.info.nodes,
                r.info.actors,
            );
            post_applies.push((
                r.fragment_id,
                (
                    r.old_actors,
                    r.info.state_table_ids,
                    r.info.fragment_type_mask,
                ),
            ));
        }
        for cut in plans.iter().flat_map(|plan| &plan.cuts) {
            if cut.rebuilt_consumer.is_none()
                && let Some(old_producer) = cut.old_producer_fragment
            {
                self.database_info.pre_apply_replace_node_upstream(
                    cut.consumer_fragment,
                    &HashMap::from([(old_producer, cut.reconcile_fragment)]),
                );
            }
        }
        (mutation, actors_to_create, post_applies)
    }
}

/// The actors of a new fragment with their worker.
pub(super) fn with_workers<'a>(
    info: &InflightFragmentInfo,
    actors: &'a [StreamActor],
) -> Vec<(&'a StreamActor, WorkerId)> {
    actors
        .iter()
        .map(|actor| (actor, info.actors[&actor.actor_id].worker_id))
        .collect()
}

/// The edges that the install step of a switch-over creates or rebuilds, across its plans.
#[derive(Debug, Default)]
struct AlterInPlaceInstallEdges {
    /// Upstream fragment and edge to its downstream fragment, each once.
    edges: Vec<(FragmentId, DownstreamFragmentRelation)>,
    /// Running fragments whose `Merge` changes: fragment, old upstream, new upstream (the same
    /// as the old one when the upstream is rebuilt: only its actors change).
    replaced_upstreams: Vec<(FragmentId, FragmentId, FragmentId)>,
}

/// Plans the edges of the install step.
///
/// Each high cut gives producer -> reconcile -> consumer. A kept consumer replaces the old
/// producer with the reconcile fragment. A rebuilt consumer keeps its edges with the running
/// fragments around it, which only replace its old actors with the new ones, except that, in a
/// chain of switched materialized views:
/// - its edge to a fragment that another plan stops goes with that fragment;
/// - its edge to a consumer that another plan rebuilds is created once, between the new actors
///   of both, and only if the new node of that consumer still reads it.
fn alter_in_place_install_edges(plans: &[AlterInPlaceSwitchPlan]) -> AlterInPlaceInstallEdges {
    let stopped: HashSet<FragmentId> = plans
        .iter()
        .flat_map(|plan| plan.stopped_fragments())
        .collect();
    let rebuilt_consumers: HashMap<FragmentId, &AlterInPlaceRebuiltConsumer> = plans
        .iter()
        .flat_map(|plan| plan.rebuilt_consumers())
        .collect();
    let mut result = AlterInPlaceInstallEdges::default();
    for plan in plans {
        for cut in &plan.cuts {
            result.edges.push((
                cut.producer_fragment,
                (cut.reconcile_fragment, cut.staging_strategy.clone()).into(),
            ));
            result.edges.push((
                cut.reconcile_fragment,
                (cut.consumer_fragment, cut.high_cut_strategy.clone()).into(),
            ));
            if cut.rebuilt_consumer.is_none()
                && let Some(old_producer) = cut.old_producer_fragment
            {
                result.replaced_upstreams.push((
                    cut.consumer_fragment,
                    old_producer,
                    cut.reconcile_fragment,
                ));
            }
        }
        for (consumer, rebuilt) in plan.rebuilt_consumers() {
            for (upstream, relation) in &rebuilt.upstream_relations {
                result.edges.push((*upstream, relation.clone()));
            }
            for relation in &rebuilt.downstream_relations {
                let downstream = relation.downstream_fragment_id;
                // Created with the upstream edges of a downstream that is rebuilt too.
                if stopped.contains(&downstream) || rebuilt_consumers.contains_key(&downstream) {
                    continue;
                }
                result.edges.push((consumer, relation.clone()));
                if !result
                    .replaced_upstreams
                    .contains(&(downstream, consumer, consumer))
                {
                    result
                        .replaced_upstreams
                        .push((downstream, consumer, consumer));
                }
            }
        }
    }
    result
}

/// What the install step post-applies for a rebuilt consumer: its old actors, state tables and
/// fragment type mask.
type AlterInPlaceRebuiltPostApply = (Vec<ActorId>, HashSet<TableId>, FragmentTypeMask);

/// Adds the update mutation of one high cut of a switch-over to that of the step. Two high cuts
/// may share their producer: its actors get the new dispatchers of both.
fn merge_update_mutation(into: &mut PbUpdateMutation, from: PbUpdateMutation) {
    for (actor_id, dispatchers) in from.actor_new_dispatchers {
        into.actor_new_dispatchers
            .entry(actor_id)
            .or_default()
            .dispatchers
            .extend(dispatchers.dispatchers);
    }
    into.merge_update.extend(from.merge_update);
    into.dispatcher_update.extend(from.dispatcher_update);
    into.dropped_actors.extend(from.dropped_actors);
}

/// Checks that the plans of one step can be applied together: each materialized view and shadow
/// job is switched once, and no plan stops, adopts, rebuilds or rewires a fragment that another
/// plan does. Within a plan, high cuts may share a consumer.
///
/// In a chain of switched materialized views, the plans meet at the table fragment of the
/// upstream one: when it is rebuilt, its downstream fragments may be any fragment of another
/// plan but a reconcile fragment, whereas its upstream fragments, like those of any rebuilt
/// consumer, must keep running: a fragment that keeps running in another plan is the consumer of
/// one of its high cuts.
fn check_alter_in_place_plans_compatible(plans: &[AlterInPlaceSwitchPlan]) -> Result<(), String> {
    let mut jobs = HashSet::new();
    let mut fragments = HashSet::new();
    for plan in plans {
        for job_id in [plan.view_job_id, plan.shadow_job_id] {
            if !jobs.insert(job_id) {
                return Err(format!("job {job_id} is switched twice"));
            }
        }
        let mut plan_fragments: HashSet<FragmentId> = plan
            .stopped_fragments()
            .chain(plan.adopted_fragments.iter().copied())
            .collect();
        for cut in &plan.cuts {
            plan_fragments.extend([cut.consumer_fragment, cut.reconcile_fragment]);
        }
        for fragment_id in plan_fragments {
            if !fragments.insert(fragment_id) {
                return Err(format!(
                    "fragment {fragment_id} is touched by two switch-overs"
                ));
            }
        }
    }
    for (i, plan) in plans.iter().enumerate() {
        for (consumer, rebuilt) in plan.rebuilt_consumers() {
            for (j, other) in plans.iter().enumerate() {
                if i == j {
                    continue;
                }
                if let Some((upstream, _)) = rebuilt.upstream_relations.iter().find(|(f, _)| {
                    other.stopped_fragments().any(|stopped| stopped == *f)
                        || other.adopted_fragments.contains(f)
                }) {
                    return Err(format!(
                        "fragment {upstream}, which feeds the rebuilt fragment {consumer}, is \
                         stopped or adopted by another switch-over"
                    ));
                }
            }
        }
    }
    Ok(())
}

/// The actors of a fragment to create: fragment, node, actors with their worker, subscribers.
type ActorsOfFragment<'a> = (
    FragmentId,
    &'a PbStreamNode,
    Vec<(&'a StreamActor, WorkerId)>,
    Vec<SubscriberId>,
);

/// A new fragment whose actors are placed like those of `template` (same workers, same vnode
/// bitmaps), with fresh actor ids.
pub(super) fn aligned_fragment(
    template: &InflightFragmentInfo,
    fragment_id: FragmentId,
    fragment_type_mask: FragmentTypeMask,
    nodes: PbStreamNode,
    state_table_ids: HashSet<TableId>,
    ctx: &StreamContext,
    actor_id_generator: &AtomicU32,
) -> (InflightFragmentInfo, Vec<StreamActor>) {
    let ensemble = EnsembleActorTemplate::from_existing_inflight_fragment(template);
    let assignments = ComponentFragmentAligner::new_persistent(&ensemble, actor_id_generator)
        .align_component_actor(template.distribution_type);
    let actors = assignments
        .iter()
        .map(|(&actor_id, (_, vnode_bitmap))| StreamActor {
            actor_id,
            fragment_id,
            vnode_bitmap: vnode_bitmap.clone(),
            mview_definition: String::new(),
            expr_context: Some(ctx.to_expr_context()),
            config_override: ctx.config_override.clone(),
        })
        .collect();
    let info = InflightFragmentInfo {
        fragment_id,
        distribution_type: template.distribution_type,
        fragment_type_mask,
        vnode_count: template.vnode_count,
        nodes,
        actors: assignments
            .into_iter()
            .map(|(actor_id, (worker_id, vnode_bitmap))| {
                (
                    actor_id,
                    InflightActorInfo {
                        worker_id,
                        vnode_bitmap,
                        splits: vec![],
                    },
                )
            })
            .collect(),
        state_table_ids,
    };
    (info, actors)
}

/// The update mutation of a switch-over step: new dispatchers on the producer, new upstream for
/// the consumer, and the dropped actors.
fn alter_in_place_update_mutation(
    edges: &mut FragmentEdgeBuildResult,
    producer_fragment: FragmentId,
    consumer_fragment: FragmentId,
    dropped_actors: Vec<ActorId>,
) -> PbUpdateMutation {
    let actor_new_dispatchers = edges
        .dispatchers
        .remove(&producer_fragment)
        .unwrap_or_default()
        .into_iter()
        .map(|(actor_id, dispatchers)| (actor_id, PbDispatchers { dispatchers }))
        .collect();
    let merge_update = edges
        .merge_updates
        .remove(&consumer_fragment)
        .unwrap_or_default();
    PbUpdateMutation {
        actor_new_dispatchers,
        merge_update,
        dropped_actors,
        ..Default::default()
    }
}

#[cfg(test)]
mod alter_in_place_tests {
    use super::*;
    use crate::barrier::AlterInPlaceCutSwitch;

    fn hash() -> risingwave_pb::stream_plan::DispatchStrategy {
        risingwave_pb::stream_plan::DispatchStrategy {
            r#type: risingwave_pb::stream_plan::DispatcherType::Hash as i32,
            dist_key_indices: vec![],
            output_mapping: Some(Default::default()),
        }
    }

    /// A plan whose only consumer is rebuilt, with edges to `downstreams`.
    fn rebuilt_plan(
        view: u32,
        shadow: u32,
        base: u32,
        downstreams: &[u32],
    ) -> AlterInPlaceSwitchPlan {
        let mut plan = plan(view, shadow, base);
        plan.cuts[0].old_producer_fragment = None;
        plan.cuts[0].rebuilt_consumer = Some(AlterInPlaceRebuiltConsumer {
            node: PbStreamNode::default(),
            fragment_type_mask: FragmentTypeMask::empty(),
            state_table_ids: HashSet::new(),
            upstream_relations: vec![],
            downstream_relations: downstreams
                .iter()
                .map(|&f| (FragmentId::from(f), hash()).into())
                .collect(),
        });
        plan
    }

    fn plan(view: u32, shadow: u32, base: u32) -> AlterInPlaceSwitchPlan {
        let f = |offset: u32| FragmentId::from(base + offset);
        AlterInPlaceSwitchPlan {
            view_job_id: JobId::from(view),
            shadow_job_id: JobId::from(shadow),
            replaced_fragments: vec![f(1)],
            adopted_fragments: vec![f(2)],
            cuts: vec![AlterInPlaceCutSwitch {
                staging_fragment: f(3),
                producer_fragment: f(2),
                consumer_fragment: f(4),
                old_producer_fragment: Some(f(1)),
                rebuilt_consumer: None,
                reconcile_fragment: f(5),
                reconcile_node: PbStreamNode::default(),
                staging_strategy: hash(),
                high_cut_strategy: hash(),
            }],
            ctx: StreamContext::default(),
            fail_finish_for_test: false,
            held_sinks: vec![],
        }
    }

    /// Several materialized views switched by the same barriers: no fragment gets two treatments.
    #[test]
    fn test_plans_compatible() {
        assert!(check_alter_in_place_plans_compatible(&[plan(1, 2, 10)]).is_ok());
        assert!(check_alter_in_place_plans_compatible(&[plan(1, 2, 10), plan(3, 4, 20)]).is_ok());
        // The same view twice.
        assert!(check_alter_in_place_plans_compatible(&[plan(1, 2, 10), plan(1, 4, 20)]).is_err());
        // A fragment touched by both.
        assert!(check_alter_in_place_plans_compatible(&[plan(1, 2, 10), plan(3, 4, 13)]).is_err());
        // A chain: the rebuilt table fragment of the upstream view feeds a fragment that the
        // other plan replaces, and one that it adopts.
        let chain = [plan(1, 2, 10), rebuilt_plan(3, 4, 20, &[11, 12])];
        assert!(check_alter_in_place_plans_compatible(&chain).is_ok());
        // A rebuilt consumer fed by a fragment that the other plan stops.
        let mut fed_by_stopped = rebuilt_plan(3, 4, 20, &[]);
        fed_by_stopped.cuts[0]
            .rebuilt_consumer
            .as_mut()
            .unwrap()
            .upstream_relations =
            vec![(FragmentId::from(11), (FragmentId::from(24), hash()).into())];
        assert!(check_alter_in_place_plans_compatible(&[plan(1, 2, 10), fed_by_stopped]).is_err());
        // Two high cuts of one plan into the same kept consumer (both inputs of a join), from
        // two producers.
        let mut two_cuts = plan(1, 2, 10);
        let mut second = two_cuts.cuts[0].clone();
        second.staging_fragment = FragmentId::from(16);
        second.producer_fragment = FragmentId::from(17);
        second.old_producer_fragment = Some(FragmentId::from(18));
        second.reconcile_fragment = FragmentId::from(19);
        two_cuts.cuts.push(second);
        assert!(check_alter_in_place_plans_compatible(&[two_cuts.clone(), plan(3, 4, 20)]).is_ok());
        // Another plan touching the staging fragment of the second high cut.
        assert!(check_alter_in_place_plans_compatible(&[two_cuts, plan(3, 4, 13)]).is_err());
    }

    /// The edges of an install step, as `(upstream, downstream)`, and the replaced upstreams.
    #[expect(clippy::type_complexity)]
    fn install_edges(plans: &[AlterInPlaceSwitchPlan]) -> (Vec<(u32, u32)>, Vec<(u32, u32, u32)>) {
        let AlterInPlaceInstallEdges {
            edges,
            replaced_upstreams,
        } = alter_in_place_install_edges(plans);
        let mut edges: Vec<_> = edges
            .into_iter()
            .map(|(u, r)| (u.as_raw_id(), r.downstream_fragment_id.as_raw_id()))
            .collect();
        edges.sort_unstable();
        let mut replaced: Vec<_> = replaced_upstreams
            .into_iter()
            .map(|(f, old, new)| (f.as_raw_id(), old.as_raw_id(), new.as_raw_id()))
            .collect();
        replaced.sort_unstable();
        (edges, replaced)
    }

    /// A chain where the table fragment of the upstream view (24) is rebuilt: of its downstream
    /// fragments, the one replaced (11) and the staging one (13) of the downstream view get no
    /// edge, the adopted one (12), the kept consumer (14) and one of an unmodified job (99) get
    /// its new actors.
    #[test]
    fn test_install_edges_of_chain_with_rebuilt_upstream() {
        let (edges, replaced) = install_edges(&[
            plan(1, 2, 10),
            rebuilt_plan(3, 4, 20, &[11, 12, 13, 14, 99]),
        ]);
        assert_eq!(
            edges,
            vec![
                (12, 15),
                (15, 14),
                (22, 25),
                (24, 12),
                (24, 14),
                (24, 99),
                (25, 24)
            ]
        );
        assert_eq!(
            replaced,
            vec![(12, 24, 24), (14, 11, 15), (14, 24, 24), (99, 24, 24)]
        );
    }

    /// A chain where both table fragments are rebuilt (14 and 24, 24 upstream): the edge between
    /// them exists once if the new node of the downstream one still reads the upstream one, and
    /// not at all if it was below its high cut.
    #[test]
    fn test_install_edges_of_chain_with_both_rebuilt() {
        let upstream = rebuilt_plan(3, 4, 20, &[11, 14]);
        let mut downstream = rebuilt_plan(1, 2, 10, &[99]);
        let (edges, replaced) = install_edges(&[downstream.clone(), upstream.clone()]);
        assert_eq!(
            edges,
            vec![(12, 15), (14, 99), (15, 14), (22, 25), (25, 24)]
        );
        assert_eq!(replaced, vec![(99, 14, 14)]);

        downstream.cuts[0]
            .rebuilt_consumer
            .as_mut()
            .unwrap()
            .upstream_relations =
            vec![(FragmentId::from(24), (FragmentId::from(14), hash()).into())];
        assert!(
            check_alter_in_place_plans_compatible(&[downstream.clone(), upstream.clone()]).is_ok()
        );
        let (edges, replaced) = install_edges(&[downstream, upstream]);
        assert_eq!(
            edges,
            vec![(12, 15), (14, 99), (15, 14), (22, 25), (24, 14), (25, 24)]
        );
        assert_eq!(replaced, vec![(99, 14, 14)]);
    }

    /// Two high cuts sharing a producer: its actors get the dispatchers of both reconcile
    /// fragments, not only those of the last one.
    #[test]
    fn test_merge_update_mutation_keeps_dispatchers_of_shared_producer() {
        let dispatcher = |id: u32| risingwave_pb::stream_plan::PbDispatcher {
            dispatcher_id: id.into(),
            ..Default::default()
        };
        let one = |id: u32| PbUpdateMutation {
            actor_new_dispatchers: [(
                7.into(),
                PbDispatchers {
                    dispatchers: vec![dispatcher(id)],
                },
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        let mut mutation = PbUpdateMutation::default();
        merge_update_mutation(&mut mutation, one(100));
        merge_update_mutation(&mut mutation, one(101));
        let ids: Vec<u32> = mutation.actor_new_dispatchers[&ActorId::from(7u32)]
            .dispatchers
            .iter()
            .map(|d| d.dispatcher_id.as_raw_id())
            .collect();
        assert_eq!(ids, vec![100, 101]);
    }
}

#[cfg(test)]
mod connector_props_tests {
    use std::collections::BTreeMap;

    use risingwave_common::catalog::DatabaseId;
    use risingwave_connector::WithOptionsSecResolved;
    use risingwave_pb::common::HostAddress;
    use risingwave_pb::secret::PbSecretRef;
    use risingwave_pb::stream_plan::{
        PbSinkDesc, PbSinkNode, PbSourceBackfillNode, PbSourceNode, PbStreamSource,
    };
    use risingwave_pb::stream_service::streaming_control_stream_request::Request;
    use risingwave_pb::stream_service::{InjectBarrierRequest, StreamingControlStreamRequest};
    use tokio::sync::mpsc::UnboundedReceiver;

    use super::*;
    use crate::barrier::Reschedule;
    use crate::barrier::checkpoint::control::DatabaseCheckpointControlMetrics;
    use crate::barrier::rpc::ControlStreamManager;
    use crate::manager::MetaSrvEnv;
    use crate::stream::ConnectorPropsChange;

    const WORKER: u32 = 1;
    const FRAGMENT: u32 = 10;

    fn map<V: Clone>(entries: &[(&str, V)]) -> BTreeMap<String, V> {
        let entries = entries.iter().cloned();
        entries.map(|(k, v)| (k.to_owned(), v)).collect()
    }

    fn props(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        let entries = entries.iter().copied();
        entries.map(|(k, v)| (k.to_owned(), v.to_owned())).collect()
    }

    fn secret(id: u32) -> PbSecretRef {
        PbSecretRef {
            secret_id: id.into(),
            ..Default::default()
        }
    }

    fn actor_info() -> InflightActorInfo {
        InflightActorInfo {
            worker_id: WORKER.into(),
            vnode_bitmap: None,
            splits: vec![],
        }
    }

    /// Applies commands to a database with one job of one fragment, whose actor is 1.
    struct Database {
        control: DatabaseCheckpointControl,
        manager: PartialGraphManager,
        requests: UnboundedReceiver<StreamingControlStreamRequest>,
        epoch: u64,
    }

    impl Database {
        async fn new(node: PbStreamNode) -> Self {
            let env = MetaSrvEnv::for_test().await;
            let database_id = DatabaseId::new(1);
            let job_id = JobId::new(100);
            let fragment = InflightFragmentInfo {
                fragment_id: FRAGMENT.into(),
                distribution_type: DistributionType::Single,
                fragment_type_mask: FragmentTypeMask::empty(),
                vnode_count: 1,
                nodes: node,
                actors: HashMap::from([(ActorId::from(1), actor_info())]),
                state_table_ids: HashSet::new(),
            };
            let info = InflightDatabaseInfo::recover(
                database_id,
                std::iter::once(InflightStreamingJobInfo {
                    job_id,
                    fragment_infos: HashMap::from([(FRAGMENT.into(), fragment)]),
                    subscribers: Default::default(),
                    status: CreateStreamingJobStatus::Created,
                    cdc_table_backfill_tracker: None,
                }),
                env.shared_actor_infos().clone(),
            );
            let worker = WorkerNode {
                id: WORKER.into(),
                host: Some(HostAddress::default()),
                ..Default::default()
            };
            let (streams, requests) = ControlStreamManager::for_test(env, worker);
            let mut manager = PartialGraphManager::for_test(streams);
            manager
                .add_partial_graph(
                    to_partial_graph_id(database_id, None),
                    DatabaseCheckpointControlMetrics::new(database_id),
                )
                .added();
            Self {
                control: DatabaseCheckpointControl::recovery(
                    database_id,
                    BarrierWorkerState::new(),
                    1,
                    info,
                    HashMap::new(),
                ),
                manager,
                requests,
                epoch: 1,
            }
        }

        /// Returns what the worker receives.
        fn apply(&mut self, command: Command) -> InjectBarrierRequest {
            let prev = self.epoch;
            self.epoch += 1;
            let barrier = BarrierInfo {
                prev_epoch: TracedEpoch::new(Epoch(prev)),
                curr_epoch: TracedEpoch::new(Epoch(self.epoch)),
                kind: BarrierKind::Checkpoint(vec![prev]),
            };
            let result = self.control.apply_command(
                Some(command),
                &mut None,
                barrier,
                &mut self.manager,
                &mut PeriodicBarriers::default(),
                &HummockVersionStats::default(),
                &HashMap::new(),
            );
            assert!(result.is_ok());
            loop {
                let request = self.requests.try_recv().unwrap().request.unwrap();
                if let Request::InjectBarrier(request) = request {
                    return request;
                }
            }
        }

        /// Rebuilds the actor `old` as `new`, and returns the node that the new actor is built from.
        fn reschedule(&mut self, old: u32, new: u32) -> PbStreamNode {
            let (old, new) = (ActorId::from(old), ActorId::from(new));
            let actor = StreamActor {
                actor_id: new,
                fragment_id: FRAGMENT.into(),
                vnode_bitmap: None,
                mview_definition: String::new(),
                expr_context: None,
                config_override: "".into(),
            };
            let reschedule = Reschedule {
                added_actors: HashMap::from([(WORKER.into(), vec![new])]),
                removed_actors: HashSet::from([old]),
                vnode_bitmap_updates: HashMap::new(),
                upstream_fragment_dispatcher_ids: vec![],
                upstream_dispatcher_mapping: None,
                downstream_fragment_ids: vec![],
                actor_splits: HashMap::new(),
                newly_created_actors: HashMap::from([(new, ((actor, vec![]), WORKER.into()))]),
            };
            let request = self.apply(Command::RescheduleIntent {
                context: crate::barrier::RescheduleContext::empty(),
                reschedule_plan: Some(ReschedulePlan {
                    reschedules: HashMap::from([(FRAGMENT.into(), reschedule)]),
                    fragment_actors: HashMap::from([(FRAGMENT.into(), HashSet::from([old]))]),
                }),
            });
            let [fragment] = <[_; 1]>::try_from(request.actors_to_build).unwrap();
            assert_eq!(fragment.actors.len(), 1);
            assert_eq!(fragment.actors[0].actor_id, new);
            fragment.node.unwrap()
        }
    }

    fn sink_properties(node: &PbStreamNode) -> BTreeMap<String, String> {
        let Some(NodeBody::Sink(sink)) = &node.node_body else {
            panic!("not a sink")
        };
        sink.sink_desc.as_ref().unwrap().properties.clone()
    }

    #[tokio::test]
    async fn test_actors_rescheduled_after_a_sink_change_use_the_new_target() {
        let mut database = Database::new(PbStreamNode {
            node_body: Some(NodeBody::Sink(Box::new(PbSinkNode {
                sink_desc: Some(PbSinkDesc {
                    id: 7.into(),
                    properties: props(&[("connector", "jdbc"), ("jdbc.url", "old")]),
                    ..Default::default()
                }),
                ..Default::default()
            }))),
            ..Default::default()
        })
        .await;
        let change = |id: u32, url: &str| {
            Command::ConnectorPropsChange(ConnectorPropsChange {
                props: HashMap::from([(
                    id.into(),
                    HashMap::from([("jdbc.url".to_owned(), url.to_owned())]),
                )]),
                sources: HashMap::new(),
            })
        };

        // The running actors receive the change.
        let request = database.apply(change(7, "new"));
        let mutation = request.barrier.unwrap().mutation.unwrap().mutation.unwrap();
        let Mutation::ConnectorPropsChange(mutation) = mutation else {
            panic!("{mutation:?}")
        };
        assert_eq!(
            mutation.connector_props_infos[&7].connector_props_info["jdbc.url"],
            "new"
        );
        let expected = props(&[("connector", "jdbc"), ("jdbc.url", "new")]);
        assert_eq!(sink_properties(&database.reschedule(1, 2)), expected);

        // A change of another sink.
        database.apply(change(8, "other"));
        assert_eq!(sink_properties(&database.reschedule(2, 3)), expected);
    }

    #[tokio::test]
    async fn test_actors_rescheduled_after_a_source_change_use_the_new_properties() {
        // A source and the backfill of another one.
        let source = PbStreamNode {
            node_body: Some(NodeBody::Source(Box::new(PbSourceNode {
                source_inner: Some(PbStreamSource {
                    source_id: 5.into(),
                    with_properties: props(&[("server", "old"), ("removed", "x")]),
                    secret_refs: map(&[("password", secret(1))]),
                    ..Default::default()
                }),
            }))),
            ..Default::default()
        };
        let mut database = Database::new(PbStreamNode {
            node_body: Some(NodeBody::SourceBackfill(Box::new(PbSourceBackfillNode {
                upstream_source_id: 6.into(),
                with_properties: props(&[("server", "untouched")]),
                ..Default::default()
            }))),
            input: vec![source],
            ..Default::default()
        })
        .await;
        database.apply(Command::ConnectorPropsChange(ConnectorPropsChange {
            props: HashMap::from([(
                5.into(),
                HashMap::from([
                    ("server".to_owned(), "new".to_owned()),
                    ("password".to_owned(), "the value of the secret".to_owned()),
                ]),
            )]),
            sources: HashMap::from([(
                5.into(),
                WithOptionsSecResolved::new(
                    props(&[("server", "new")]),
                    map(&[("password", secret(2))]),
                ),
            )]),
        }));

        let node = database.reschedule(1, 2);
        let Some(NodeBody::SourceBackfill(backfill)) = &node.node_body else {
            panic!("not a source backfill")
        };
        assert_eq!(backfill.with_properties, props(&[("server", "untouched")]));
        let Some(NodeBody::Source(source)) = &node.input[0].node_body else {
            panic!("not a source")
        };
        let source = source.source_inner.as_ref().unwrap();
        // The secret stays a reference: its value is not in the plan of the actors.
        assert_eq!(source.with_properties, props(&[("server", "new")]));
        assert_eq!(source.secret_refs, map(&[("password", secret(2))]));
    }
}
