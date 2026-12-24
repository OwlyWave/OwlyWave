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

//! Fork: in-place alteration of a set of simple views and materialized views with
//! `alter_in_place` (lot 5 and section 11 of `docs/fork/alter-view-in-place.md`): `ALTER VIEW ...
//! AS` / `CREATE OR REPLACE VIEW` of one simple view, and the set of a DDL transaction.
//!
//! A simple view is inlined into the materialized views that read it. The frontend replans each
//! of them with the new queries of the views and builds one shadow job per materialized view
//! whose plan changes. The meta service then switches all of them in **one** atomic switch-over:
//! one install barrier and one finish barrier carry the plans of every materialized view, and
//! the new definitions of the simple views travel in the intent of one of the switch-overs, so
//! they are committed with them, in one catalog transaction, by the statement or by a recovery.
//!
//! A switched materialized view may read another one (a chain, section 11.3). Its shadow was
//! built on the content that the upstream one had until the install barrier; during the switch
//! epoch, its reconcile fragments first emit the diff of its own new definition on that content,
//! then read their live input, where the diff of the upstream one arrives once, through the
//! adopted fragments.
//!
//! The crash safety of a single switch-over carries over: since all the plans are switched by the
//! same barriers in one database, the epochs committed in Hummock roll all of them forward or
//! all of them back, and a recovery resolves them together.
//!
//! A streaming job that starts reading an altered simple view after the check of its readers is
//! refused until the catalog commit (`CatalogController::alter_in_place_register_view`).
//!
//! Refused, with nothing changed: a dependent of a simple view that is not a materialized view
//! (sink...), a materialized view still being created, materialized views in different databases,
//! a set whose new definitions read each other in a cycle or reverse a dependency in place, and
//! a materialized view whose output is recomputed (it would be replaced by a new one).

use std::collections::{HashMap, HashSet};

use risingwave_common::id::JobId;
use risingwave_common::util::alter_plan_diff::{
    AlterPlanDiff, PlanGraph, ShadowPlan, downstream_refusal,
};
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_meta_model::{DatabaseId, JobStatus, ObjectId, ViewId};
use risingwave_pb::catalog::{PbTable, PbView};
use risingwave_pb::ddl_service::PbBoundCatalogSnapshot;
use risingwave_pb::stream_plan::{
    PbAlterInPlaceViewColumns, StreamFragmentGraph as StreamFragmentGraphProto,
};
use thiserror_ext::AsReport;

use super::DdlController;
use super::alter_in_place::{ComputedSwitch, TestFailure, refused};
use crate::controller::alter_in_place::test_pause_at;
use crate::controller::alter_view_in_place::{
    AlterInPlaceUnchangedJob, AlterInPlaceViewDependent, alter_in_place_view_updates,
};
use crate::manager::{IGNORED_NOTIFICATION_VERSION, NotificationVersion};
use crate::model::FragmentId;
use crate::stream::cut_deadline::lock_cut_deadline_changes;
use crate::stream::fragment_node_lock::lock_fragment_nodes_for_switch;
use crate::{MetaError, MetaResult};

/// A set of simple views and materialized views altered in place by one operation.
#[derive(Debug, Clone)]
pub struct AlterInPlaceSet {
    pub views: Vec<AlterInPlaceSetView>,
    /// Every materialized view that reads one of `views`, and every materialized view whose own
    /// definition changes.
    pub jobs: Vec<AlterViewInPlaceJob>,
    /// The simple views that read one of `views` and are not in `views`, with their columns and
    /// what they depend on afterwards.
    pub dependent_views: Vec<PbAlterInPlaceViewColumns>,
    /// Checks everything before any shadow is built, and changes nothing.
    pub dry_run: bool,
    /// See `TestFailure`.
    pub test_failure: String,
    /// Leave the exchanges that the switch-over adds (session variable `alter_in_place_cleanup`).
    pub skip_cleanup: bool,
}

/// One simple view of an [`AlterInPlaceSet`].
#[derive(Debug, Clone)]
pub struct AlterInPlaceSetView {
    /// Its new catalog: same id, new query and columns.
    pub view: PbView,
    /// The objects its new query reads.
    pub dependencies: HashSet<ObjectId>,
    /// What the planning of its new query bound.
    pub bound_catalog: Option<PbBoundCatalogSnapshot>,
}

/// One materialized view of an [`AlterInPlaceSet`], or one sink that reads an altered view
/// directly.
#[derive(Debug, Clone)]
pub struct AlterViewInPlaceJob {
    /// Its new catalog, planned with the new queries of the views. For a sink, only the
    /// identifier, name, schema, database and owner, under the form of a table.
    pub table: PbTable,
    pub fragment_graph: StreamFragmentGraphProto,
    /// `None` when its plan does not change, or in a dry run.
    pub shadow_job_id: Option<JobId>,
    pub dependencies: HashSet<ObjectId>,
    /// What the planning of its new plan bound, the altered views recorded with their definitions
    /// in place (see `PbBoundCatalogSnapshot`).
    pub bound_catalog: Option<PbBoundCatalogSnapshot>,
    pub is_sink: bool,
}

/// The kind of a job of the set, for the messages.
fn kind(is_sink: bool) -> &'static str {
    if is_sink { "sink" } else { "materialized view" }
}

impl DdlController {
    /// Gives the simple views of `set` their new query and columns, and switches every
    /// materialized view of `set` whose plan changes to its new plan, in one atomic switch-over.
    /// Refused, with nothing changed, when that cannot be done safely; the frontend then drops
    /// the shadows.
    pub(crate) async fn alter_set_in_place(
        &self,
        set: AlterInPlaceSet,
    ) -> MetaResult<NotificationVersion> {
        let AlterInPlaceSet {
            views,
            jobs,
            dependent_views,
            dry_run,
            test_failure,
            skip_cleanup,
        } = set;
        let test_failure = TestFailure::parse(&test_failure)?;
        let catalog = &self.metadata_manager.catalog_controller;
        if !dry_run {
            test_pause_at("alter_in_place_before_switch").await;
        }
        // No reschedule may change the actors between the planning and the barriers.
        let (_read_guard, _write_guard) = if dry_run {
            let guard = self.stream_manager.reschedule_lock_read_guard().await;
            (Some(guard), None)
        } else {
            let guard = self.stream_manager.reschedule_lock_write_guard().await;
            (None, Some(guard))
        };
        // Nor may anything change the nodes of the fragments (see `fragment_node_lock`).
        let _fragment_nodes_guard = if dry_run {
            None
        } else {
            Some(lock_fragment_nodes_for_switch().await)
        };
        // The nodes of the rebuilt sinks are planned below with their properties and rate limits
        // in place, and run from the finish barrier on: no `ALTER SINK` nor expiry of a temporary
        // rate limit may change them in between.
        let _sink_guard = if !dry_run && jobs.iter().any(|job| job.is_sink) {
            Some(lock_cut_deadline_changes().await)
        } else {
            None
        };

        // From here to the catalog commit, no streaming job may start reading the views: it
        // would be planned with the old definitions and not switched.
        let mut view_guards = vec![];
        for v in &views {
            view_guards.push(catalog.alter_in_place_register_view(v.view.id).await?);
        }
        let database_id = self
            .check_alter_in_place_set(&views, &jobs, &dependent_views)
            .await?;
        // The new queries of the views and the new plan of every materialized view were planned
        // against the catalog of the frontend: refused if what they bound changed since, such as
        // another view that a materialized view reads, altered by another session. The shadows
        // were checked at their creation; this also covers the materialized views without a
        // shadow (unchanged plan) and what changed while the shadows were built. The views
        // themselves are recorded with their definitions in place, which they keep until the
        // catalog commit, and the lock held until then keeps the check true (see
        // `check_alteration_bound_catalogs`).
        {
            let plans: Vec<_> = views
                .iter()
                .map(|v| {
                    (
                        v.view.name.as_str(),
                        &v.dependencies,
                        v.bound_catalog.as_ref(),
                    )
                })
                .chain(jobs.iter().map(|job| {
                    (
                        job.table.name.as_str(),
                        &job.dependencies,
                        job.bound_catalog.as_ref(),
                    )
                }))
                .collect();
            catalog.check_alteration_bound_catalogs(&plans).await?;
        }
        let order = SetOrder::new(
            catalog.alter_in_place_object_dependencies().await?,
            views
                .iter()
                .map(|v| (v.view.id.as_object_id(), &v.dependencies))
                .chain(
                    jobs.iter()
                        .map(|job| (job.table.id.as_object_id(), &job.dependencies)),
                ),
        );
        order.check().map_err(refused)?;

        // Plan every materialized view, on the fragments in place.
        let of_job = |is_sink: bool, name: &str, e: MetaError| {
            MetaError::invalid_parameter(format!("{} \"{name}\": {}", kind(is_sink), e.as_report()))
        };
        let mut unchanged = vec![];
        let mut computed: Vec<(ComputedSwitch, Option<JobId>, HashSet<ObjectId>)> = vec![];
        for job in jobs {
            let name = job.table.name.clone();
            let is_sink = job.is_sink;
            let unchanged_plan = match job.shadow_job_id {
                Some(_) => false,
                None => {
                    let diff = self
                        .alter_in_place_diff(&job.table, &job.fragment_graph)
                        .await?;
                    if !diff.is_unchanged() && !dry_run {
                        return Err(refused(format!(
                            "the plan of {} \"{name}\" is not the plan in place:\n{}",
                            kind(is_sink),
                            diff.explain_lines().join("\n")
                        )));
                    }
                    diff.is_unchanged()
                }
            };
            if unchanged_plan {
                unchanged.push(AlterInPlaceUnchangedJob {
                    job_id: job.table.id.as_job_id(),
                    // The definition of a sink names the view: it does not change.
                    definition: (!is_sink).then_some(job.table.definition),
                    dependencies: job.dependencies,
                });
                continue;
            }
            let switch = self
                .compute_alter_in_place_switch(
                    job.table,
                    is_sink,
                    job.fragment_graph,
                    job.shadow_job_id,
                )
                .await
                .map_err(|e| of_job(is_sink, &name, e))?;
            computed.push((switch, job.shadow_job_id, job.dependencies));
        }
        // The fragments that receive the diff of a switch-over may belong to another one: those
        // it stops never receive it, those it rebuilds are checked there with their new node.
        let own: Vec<HashSet<FragmentId>> = computed
            .iter()
            .map(|(c, ..)| {
                c.plan
                    .replaced_fragments
                    .iter()
                    .copied()
                    .chain(c.plan.rebuilt_consumers().map(|r| r.fragment_id))
                    .map(FragmentId::from)
                    .collect()
            })
            .collect();
        let elsewhere: Vec<HashSet<FragmentId>> = (0..own.len())
            .map(|i| {
                own.iter()
                    .enumerate()
                    .filter(|(j, _)| *j != i)
                    .flat_map(|(_, fragments)| fragments.iter().copied())
                    .collect()
            })
            .collect();

        if dry_run {
            for ((c, ..), elsewhere) in computed.iter().zip_eq_fast(&elsewhere) {
                let name = &c.view_in_place.name;
                self.check_alter_in_place_switch_targets(&c.plan, &c.view_in_place, elsewhere)
                    .await
                    .map_err(|e| of_job(c.is_sink, name, e))?;
                for rebuilt in c.plan.rebuilt_consumers() {
                    self.alter_in_place_rebuilt_consumer(rebuilt)
                        .await
                        .map_err(|e| of_job(c.is_sink, name, e))?;
                }
                // The recomputed fragments that will receive the diff of another switch-over do
                // not run yet: they are checked in the plan of the shadow.
                let reads_change = |table: ObjectId| {
                    computed.iter().any(|(other, ..)| {
                        let other = other.view.id.as_object_id();
                        other == table || order.reads(table, other)
                    })
                };
                if let Some(reason) = recomputed_refusal(&c.plan.shadow, reads_change) {
                    return Err(of_job(c.is_sink, name, refused(reason)));
                }
            }
            tracing::info!(
                views = ?views.iter().map(|v| &v.view.name).collect::<Vec<_>>(),
                switched = ?computed.iter().map(|(c, ..)| &c.view.name).collect::<Vec<_>>(),
                unchanged = ?unchanged.iter().map(|u| u.job_id).collect::<Vec<_>>(),
                "dry run of the switch-over of a set of in-place alterations accepted"
            );
            return Ok(IGNORED_NOTIFICATION_VERSION);
        }

        let view_updates = alter_in_place_view_updates(
            views
                .into_iter()
                .map(|v| (v.view, v.dependencies))
                .collect(),
            unchanged,
            dependent_views,
        );
        let mut planned = vec![];
        for ((c, shadow_job_id, dependencies), elsewhere) in
            computed.into_iter().zip_eq_fast(&elsewhere)
        {
            let name = c.view_in_place.name.clone();
            let is_sink = c.is_sink;
            let shadow_job_id = shadow_job_id
                .ok_or_else(|| refused(format!("{} \"{name}\" has no shadow", kind(is_sink))))?;
            planned.push(
                self.plan_alter_in_place_switch(
                    c,
                    shadow_job_id,
                    dependencies,
                    test_failure,
                    elsewhere,
                )
                .await
                .map_err(|e| of_job(is_sink, &name, e))?,
            );
        }
        let Some(first) = planned.first_mut() else {
            tracing::info!("in-place alteration with no materialized view to switch");
            return catalog.alter_in_place_update_views(&view_updates).await;
        };
        first.catalog_switch.view_updates = view_updates;
        let switched_jobs: Vec<JobId> = planned.iter().map(|p| p.switch.view_job_id).collect();
        tracing::info!(
            jobs = ?switched_jobs,
            "atomic switch-over of a set of materialized views"
        );
        let version = self
            .run_alter_in_place_switches(database_id, planned, test_failure)
            .await?;
        if !skip_cleanup {
            self.clean_up_after_alter_in_place(database_id, &switched_jobs)
                .await;
        }
        Ok(version)
    }

    /// Checks the set against the catalog, and returns its database: every altered simple view is
    /// still there, with the same name; every materialized view that reads one of them is in the
    /// set, and nothing else reads them; every materialized view of the set reads one of them or
    /// has a new definition.
    async fn check_alter_in_place_set(
        &self,
        views: &[AlterInPlaceSetView],
        jobs: &[AlterViewInPlaceJob],
        dependent_views: &[PbAlterInPlaceViewColumns],
    ) -> MetaResult<DatabaseId> {
        let catalog = &self.metadata_manager.catalog_controller;
        // The shadow jobs of the set read the views too.
        let shadow_jobs: HashSet<JobId> = jobs.iter().filter_map(|j| j.shadow_job_id).collect();
        let requested: HashMap<JobId, &AlterViewInPlaceJob> = jobs
            .iter()
            .map(|job| (job.table.id.as_job_id(), job))
            .collect();
        if requested.len() != jobs.len() {
            return Err(refused("a materialized view or a sink is listed twice"));
        }
        let altered_views: HashSet<ViewId> = views.iter().map(|v| v.view.id).collect();
        if altered_views.len() != views.len() {
            return Err(refused("a view is listed twice"));
        }
        let mut database_id = None;
        let mut check_database = |id: DatabaseId, what: String| match database_id.replace(id) {
            Some(other) if other != id => Err(refused(format!(
                "{what} is in another database than the other altered objects"
            ))),
            _ => Ok(()),
        };
        let mut found = HashSet::new();
        // The simple views that read an altered view and are not altered themselves: they were all
        // bound again by the frontend, for their columns and what they depend on. (Binding a view
        // records every view it goes through: the dependents are all the readers.)
        let mut views_to_bind = HashSet::new();
        for AlterInPlaceSetView { view, .. } in views {
            // The view in place: only its query and columns change.
            let view_in_place = catalog.alter_in_place_get_view(view.id).await?;
            if view_in_place.name != view.name
                || view_in_place.schema_id != view.schema_id
                || view_in_place.database_id != view.database_id
            {
                return Err(refused(format!(
                    "the view \"{}\" changed during the alteration",
                    view_in_place.name
                )));
            }
            check_database(view.database_id, format!("the view \"{}\"", view.name))?;
            for dependent in catalog.alter_in_place_view_dependents(view.id).await? {
                match dependent {
                    AlterInPlaceViewDependent::View(oid) => {
                        let reader = oid.as_view_id();
                        if !altered_views.contains(&reader) {
                            views_to_bind.insert(reader);
                        }
                    }
                    AlterInPlaceViewDependent::MaterializedView(job_id, _)
                        if shadow_jobs.contains(&job_id) => {}
                    AlterInPlaceViewDependent::MaterializedView(job_id, status)
                    | AlterInPlaceViewDependent::Sink(job_id, status) => {
                        let is_sink = matches!(dependent, AlterInPlaceViewDependent::Sink(..));
                        if requested.get(&job_id).is_none_or(|j| j.is_sink != is_sink) {
                            return Err(refused(format!(
                                "the {} {job_id} reads the view and is not part of the \
                                 alteration (created meanwhile?)",
                                kind(is_sink)
                            )));
                        }
                        if status != JobStatus::Created {
                            return Err(refused(format!(
                                "the {} {job_id} that reads the view is still being created",
                                kind(is_sink)
                            )));
                        }
                        found.insert(job_id);
                    }
                    AlterInPlaceViewDependent::Other(oid, kind) => {
                        return Err(refused(format!(
                            "object {oid} ({kind}) reads the view: only materialized views, \
                             sinks and simple views are supported"
                        )));
                    }
                }
            }
        }
        if let Some(change) = dependent_views.iter().find(|change| {
            !change
                .view
                .as_ref()
                .is_some_and(|view| views_to_bind.contains(&view.id))
        }) {
            return Err(refused(format!(
                "the columns of the view {:?} cannot change: it reads no altered view",
                change.view.as_ref().map(|view| &view.name)
            )));
        }
        catalog
            .check_dependent_view_columns(&views_to_bind, dependent_views)
            .await?;
        for (job_id, job) in &requested {
            check_database(
                catalog.get_object_database_id(*job_id).await?,
                format!("the {} \"{}\"", kind(job.is_sink), job.table.name),
            )?;
            if !found.contains(job_id) && job.is_sink {
                return Err(refused(format!(
                    "the sink {job_id} does not read an altered view"
                )));
            }
            if !found.contains(job_id)
                && catalog.get_table_by_id(job.table.id).await?.definition == job.table.definition
            {
                return Err(refused(format!(
                    "the materialized view {job_id} neither has a new definition nor reads an \
                     altered view"
                )));
            }
        }
        database_id.ok_or_else(|| refused("nothing to alter"))
    }

    /// The impact plan of the new plan `fragment_graph` of a created materialized view.
    async fn alter_in_place_diff(
        &self,
        table: &PbTable,
        fragment_graph: &StreamFragmentGraphProto,
    ) -> MetaResult<AlterPlanDiff> {
        let catalog = &self.metadata_manager.catalog_controller;
        let job_id = table.id.as_job_id();
        if catalog.get_streaming_job_status(job_id).await? != JobStatus::Created {
            return Err(refused(format!("job {job_id} is not created")));
        }
        catalog
            .check_alteration_row_formats(&table.name, fragment_graph)
            .await?;
        let info = self.alter_in_place_fragment_info(job_id).await?;
        let old = PlanGraph::from_table_fragment_info(&info)
            .map_err(|e| refused(format!("fragments in place: {}", e.0)))?;
        let new = PlanGraph::from_fragment_graph(fragment_graph, Some(table))
            .map_err(|e| refused(format!("new plan: {}", e.0)))?;
        Ok(AlterPlanDiff::compute(&old, &new))
    }
}

/// Why a recomputed fragment of the shadow could not absorb the diff that another switch-over of
/// the statement sends through a table that `reads_change`: the same check as for the fragments
/// in place downstream of a switch-over, on the fragments reached from the scans of such tables.
fn recomputed_refusal(
    shadow: &ShadowPlan,
    reads_change: impl Fn(ObjectId) -> bool,
) -> Option<String> {
    use risingwave_common::util::stream_graph_visitor::visit_stream_node;
    use risingwave_pb::stream_plan::stream_node::NodeBody;

    let graph = &shadow.graph;
    let staging: HashSet<u32> = shadow.cuts.iter().map(|c| c.staging_fragment_id).collect();
    let mut queue = vec![];
    for (id, fragment) in &graph.fragments {
        let mut reached = false;
        if let Some(node) = &fragment.node {
            visit_stream_node(node, |n| {
                if let Some(NodeBody::StreamScan(scan)) = &n.node_body {
                    reached |= reads_change(scan.table_id.as_object_id());
                }
            });
        }
        if reached {
            queue.push(id.as_raw_id());
        }
    }
    let mut seen: HashSet<u32> = queue.iter().copied().collect();
    while let Some(id) = queue.pop() {
        // The staging fragments stop at the install barrier.
        if staging.contains(&id) {
            continue;
        }
        let node = graph
            .fragments
            .iter()
            .find(|(f, _)| f.as_raw_id() == id)
            .and_then(|(_, f)| f.node.as_ref());
        if let Some(reason) = node.and_then(downstream_refusal) {
            return Some(format!(
                "a recomputed fragment reads a materialized view changed by the same \
                 alteration, directly or not, and would receive its diff: {reason}"
            ));
        }
        for edge in &graph.edges {
            if edge.upstream_id.as_raw_id() == id && seen.insert(edge.downstream_id.as_raw_id()) {
                queue.push(edge.downstream_id.as_raw_id());
            }
        }
    }
    None
}

/// Which object reads which, before the alteration of a set and after it.
struct SetOrder {
    before: HashMap<ObjectId, Vec<ObjectId>>,
    after: HashMap<ObjectId, Vec<ObjectId>>,
    altered: Vec<ObjectId>,
}

impl SetOrder {
    /// `before` gives the objects that each object reads, `altered` those that each altered
    /// object reads afterwards.
    fn new<'a>(
        before: HashMap<ObjectId, Vec<ObjectId>>,
        altered: impl Iterator<Item = (ObjectId, &'a HashSet<ObjectId>)>,
    ) -> Self {
        let mut after = before.clone();
        let mut altered_ids = vec![];
        for (oid, dependencies) in altered {
            altered_ids.push(oid);
            after.insert(oid, dependencies.iter().copied().collect());
        }
        Self {
            before,
            after,
            altered: altered_ids,
        }
    }

    fn reaches(graph: &HashMap<ObjectId, Vec<ObjectId>>, from: ObjectId, to: ObjectId) -> bool {
        let mut seen = HashSet::new();
        let mut queue = vec![from];
        while let Some(oid) = queue.pop() {
            for &read in graph.get(&oid).into_iter().flatten() {
                if read == to {
                    return true;
                }
                if seen.insert(read) {
                    queue.push(read);
                }
            }
        }
        false
    }

    /// Whether `reader` reads `read`, directly or not, after the alteration.
    fn reads(&self, reader: ObjectId, read: ObjectId) -> bool {
        Self::reaches(&self.after, reader, read)
    }

    /// The diffs of a set flow along the new edges while the shadows were built along the old
    /// ones: both must agree on which altered object is upstream. Refuses a cycle in the new
    /// definitions, and a new definition that reads an object which reads it in place.
    fn check(&self) -> Result<(), String> {
        for &a in &self.altered {
            if self.reads(a, a) {
                return Err(format!(
                    "the new definitions form a cycle: object {a} would read itself"
                ));
            }
            for &b in &self.altered {
                if self.reads(a, b) && Self::reaches(&self.before, b, a) {
                    return Err(format!(
                        "the new definition of object {a} reads object {b}, directly or not, \
                         which reads {a} before the alteration: reversing a dependency in one \
                         alteration is not supported"
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(before: &[(u32, &[u32])], altered: &[(u32, &[u32])]) -> SetOrder {
        let ids = |reads: &[u32]| {
            reads
                .iter()
                .copied()
                .map(ObjectId::from)
                .collect::<Vec<_>>()
        };
        let altered: Vec<(ObjectId, HashSet<ObjectId>)> = altered
            .iter()
            .map(|(o, r)| (ObjectId::from(*o), ids(r).into_iter().collect()))
            .collect();
        SetOrder::new(
            before
                .iter()
                .map(|(o, r)| (ObjectId::from(*o), ids(r)))
                .collect(),
            altered.iter().map(|(o, r)| (*o, r)),
        )
    }

    /// Table 1; 2 reads 1; 3 reads 2; 4 reads 3 and 1.
    const CHAIN: &[(u32, &[u32])] = &[(2, &[1]), (3, &[2]), (4, &[3, 1])];

    #[test]
    fn test_set_order() {
        let id = ObjectId::from;
        // Both ends of the chain, the middle unmodified.
        let o = order(CHAIN, &[(2, &[1]), (4, &[3])]);
        assert!(o.check().is_ok());
        assert!(o.reads(id(4), id(2)));
        assert!(!o.reads(id(2), id(4)));
        // The downstream one no longer reads the upstream one.
        let o = order(CHAIN, &[(2, &[1]), (4, &[1])]);
        assert!(o.check().is_ok());
        assert!(!o.reads(id(4), id(2)));
        // An independent object starts reading an altered one.
        assert!(
            order(&[(2, &[1]), (5, &[1])], &[(2, &[1]), (5, &[2])])
                .check()
                .is_ok()
        );
    }

    #[test]
    fn test_set_order_refusals() {
        // 2 and 5, independent before, read each other.
        let e = order(&[(2, &[1]), (5, &[1])], &[(2, &[5]), (5, &[2])]);
        assert!(e.check().unwrap_err().contains("form a cycle"));
        // Through an unmodified object.
        assert!(
            order(CHAIN, &[(2, &[4])])
                .check()
                .unwrap_err()
                .contains("form a cycle")
        );
        // 4 read 2, now 2 reads 4.
        let e = order(CHAIN, &[(2, &[4]), (4, &[1]), (3, &[1])]);
        assert!(e.check().unwrap_err().contains("reversing a dependency"));
    }
}
