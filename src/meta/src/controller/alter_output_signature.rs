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

//! Fork: catalog side of an in-place `ALTER MATERIALIZED VIEW ... AS` whose output signature
//! changes (section 8 of `docs/fork/alter-view-in-place.md`).
//!
//! The frontend builds a complete new materialized view under the name
//! `<view>__alter_in_place_shadow`, the same for each materialized view downstream of it (planned
//! on the new views), and a shadow of each of their indexes. Then one catalog transaction ([`CatalogController::commit_alter_in_place_replacement`]) makes each
//! shadow take the place of the object it replaces:
//!
//! - the privileges, the owner and the comments of the replaced object move to its shadow;
//! - the simple views that read the replaced view now depend on the new one (their query names
//!   the view, which keeps its name);
//! - the replaced objects are deleted, then each shadow gets the name of the object it replaces
//!   (and its internal tables the matching names).
//!
//! No barrier takes part in the commit: both jobs run side by side until then, each consistent
//! at every committed epoch. A crash before the commit leaves everything unchanged (the shadows
//! stay, to be dropped); a crash after it leaves the new shape, and the recovery, which loads
//! the catalog, never restarts the deleted jobs. The caller stops their actors afterwards, as
//! for a `DROP`.

use std::collections::{BTreeSet, HashMap, HashSet};

use risingwave_common::id::JobId;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_common::util::stream_graph_visitor::visit_stream_node;
use risingwave_meta_model::object::ObjectType;
use risingwave_meta_model::prelude::*;
use risingwave_meta_model::table::{TableType, cardinality_with_row_format_version};
use risingwave_meta_model::{
    DatabaseId, FragmentId, JobStatus, ObjectId, SourceId, StreamNode, TableId, UserId, fragment,
    fragment_relation, index, object, object_dependency, streaming_job, subscription, table,
    user_privilege,
};
use risingwave_pb::ddl_service::PbBoundCatalogSnapshot;
use risingwave_pb::meta::object::PbObjectInfo;
use risingwave_pb::meta::subscribe_response::{
    Info as NotificationInfo, Operation as NotificationOperation,
};
use risingwave_pb::meta::{ObjectDependency as PbObjectDependency, PbObject, PbObjectGroup};
use risingwave_pb::stream_plan::alter_in_place_replacement_intent::conversion::Fragment as PbIntentConversionFragment;
use risingwave_pb::stream_plan::alter_in_place_replacement_intent::{
    Conversion as PbIntentConversion, Pair as PbIntentPair, Rewire as PbIntentRewire,
};
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use risingwave_pb::stream_plan::{
    PbAlterInPlaceReplacementIntent, PbAlterInPlaceViewColumns, PbDispatchStrategy, PbStreamNode,
};
use risingwave_pb::user::PbUserInfo;
use sea_orm::ActiveValue::Set;
use sea_orm::sea_query::Expr;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    PaginatorTrait, QueryFilter, QuerySelect, TransactionTrait,
};
use thiserror_ext::AsReport;
use tokio::sync::RwLockWriteGuard;

use crate::controller::alter_in_place::{
    AlterInPlaceSwitchDecision, AlterInPlaceSwitchOutcome, SHADOW_NAME_SUFFIX,
};
use crate::controller::alter_in_place_guard::{
    BoundCatalogSubject, check_bound_catalog_snapshot_of,
};
use crate::controller::alter_in_place_settings::{
    job_backfill_rate_limit_in_txn, set_job_backfill_rate_limit_in_txn,
};
use crate::controller::alter_view_columns::{
    check_readers_of_altered_views, check_view_columns_as_planned, store_view_columns,
};
use crate::controller::catalog::{CatalogController, CatalogControllerInner, load_object_models};
use crate::controller::utils::{
    PartialObject, build_object_group_for_delete, get_belong_objects_by_ids,
    get_fragments_for_jobs, get_referring_objects, insert_fragment_relations,
    list_object_dependencies_by_object_id, list_user_info_by_ids, rename_relation,
    rename_relation_refer,
};
use crate::hummock::HummockManager;
use crate::manager::NotificationVersion;
use crate::model::{DownstreamFragmentRelation, FragmentDownstreamRelation};
use crate::{MetaError, MetaResult};

/// What the caller releases once the replaced objects are deleted from the catalog: their
/// actors stop and their state tables are unregistered, as for a `DROP`.
#[derive(Debug, Default)]
pub struct ReplacementRelease {
    pub database_id: DatabaseId,
    pub job_ids: Vec<JobId>,
    pub state_table_ids: Vec<TableId>,
    pub source_fragments: HashMap<SourceId, BTreeSet<FragmentId>>,
    pub fragments: HashSet<FragmentId>,
}

fn refused(reason: impl std::fmt::Display) -> MetaError {
    MetaError::invalid_parameter(format!(
        "cannot replace the materialized view by its new definition: {reason}"
    ))
}

/// The name of the internal table `name` of the job `job_name` once the job is named
/// `new_job_name` (`__internal_<job>_<fragment>_<type>_<id>`), if it has the expected form.
pub fn renamed_internal_table(name: &str, job_name: &str, new_job_name: &str) -> Option<String> {
    let prefix = format!("__internal_{job_name}_");
    let rest = name.strip_prefix(&prefix)?;
    Some(format!("__internal_{new_job_name}_{rest}"))
}

/// Copies the comments of the columns of `old` to the columns of `new` with the same name.
pub fn copy_column_comments(
    old: &[risingwave_pb::plan_common::PbColumnCatalog],
    new: &mut [risingwave_pb::plan_common::PbColumnCatalog],
) {
    let comments: HashMap<&str, &Option<String>> = old
        .iter()
        .filter_map(|c| c.column_desc.as_ref())
        .map(|d| (d.name.as_str(), &d.description))
        .collect();
    for column in new {
        if let Some(desc) = column.column_desc.as_mut()
            && let Some(comment) = comments.get(desc.name.as_str())
        {
            desc.description = (*comment).clone();
        }
    }
}

/// A consumer rewired onto the new view, catalog side (`AlterInPlaceReplacementIntent.Rewire`).
#[derive(Debug, Clone, PartialEq)]
pub struct ReplacementRewire {
    pub consumer_job_id: JobId,
    pub consumer_fragment: FragmentId,
    pub old_upstream_fragment: FragmentId,
    pub new_upstream_fragment: FragmentId,
    pub consumer_node: PbStreamNode,
    pub strategy: PbDispatchStrategy,
}

/// A consumer converted in place to widened column types, catalog side
/// (`AlterInPlaceReplacementIntent.Conversion`): the final node of each of its fragments, from
/// which the catalogs of its converted state tables are taken.
#[derive(Debug, Clone, PartialEq)]
pub struct ReplacementConversion {
    pub job_id: JobId,
    pub fragments: Vec<(FragmentId, PbStreamNode)>,
}

/// The catalog commit of a replacement whose compatible consumers are rewired onto the new view,
/// persisted as an intent on the table fragment of the altered view before the first barrier of
/// the rewiring ([`CatalogController::begin_alter_in_place_replacement`]).
#[derive(Debug, Clone, PartialEq)]
pub struct ReplacementIntent {
    /// Each object replaced by its shadow, the altered view first.
    pub replacements: Vec<(ObjectId, ObjectId)>,
    pub rewires: Vec<ReplacementRewire>,
    pub conversions: Vec<ReplacementConversion>,
    /// The simple views whose columns change with the replacement.
    pub views: Vec<PbAlterInPlaceViewColumns>,
}

impl ReplacementIntent {
    /// The altered view, whose table fragment holds the intent.
    pub fn view_id(&self) -> ObjectId {
        self.replacements[0].0
    }

    /// The new view.
    pub fn new_view_id(&self) -> ObjectId {
        self.replacements[0].1
    }

    pub fn to_pb(&self) -> PbAlterInPlaceReplacementIntent {
        PbAlterInPlaceReplacementIntent {
            replacements: self
                .replacements
                .iter()
                .map(|(old, new)| PbIntentPair {
                    old_object_id: old.as_raw_id(),
                    new_object_id: new.as_raw_id(),
                })
                .collect(),
            rewires: self
                .rewires
                .iter()
                .map(|r| PbIntentRewire {
                    consumer_job_id: r.consumer_job_id.as_raw_id(),
                    consumer_fragment: r.consumer_fragment.as_raw_id(),
                    old_upstream_fragment: r.old_upstream_fragment.as_raw_id(),
                    new_upstream_fragment: r.new_upstream_fragment.as_raw_id(),
                    consumer_node: prost::Message::encode_to_vec(&r.consumer_node),
                    strategy: Some(r.strategy.clone()),
                })
                .collect(),
            conversions: self
                .conversions
                .iter()
                .map(|c| PbIntentConversion {
                    job_id: c.job_id.as_raw_id(),
                    fragments: c
                        .fragments
                        .iter()
                        .map(|(fragment_id, node)| PbIntentConversionFragment {
                            fragment_id: fragment_id.as_raw_id(),
                            node: prost::Message::encode_to_vec(node),
                        })
                        .collect(),
                })
                .collect(),
            views: self.views.clone(),
        }
    }

    pub fn from_pb(pb: &PbAlterInPlaceReplacementIntent) -> MetaResult<Self> {
        if pb.replacements.is_empty() {
            return Err(MetaError::from(anyhow::anyhow!(
                "the intent of a replacement has no pair"
            )));
        }
        let mut rewires = Vec::with_capacity(pb.rewires.len());
        for r in &pb.rewires {
            rewires.push(ReplacementRewire {
                consumer_job_id: JobId::from(r.consumer_job_id),
                consumer_fragment: FragmentId::from(r.consumer_fragment),
                old_upstream_fragment: FragmentId::from(r.old_upstream_fragment),
                new_upstream_fragment: FragmentId::from(r.new_upstream_fragment),
                consumer_node: <PbStreamNode as prost::Message>::decode(r.consumer_node.as_slice())
                    .map_err(|e| {
                        MetaError::from(anyhow::anyhow!(
                            "cannot decode the node of a rewired consumer: {e}"
                        ))
                    })?,
                strategy: r.strategy.clone().ok_or_else(|| {
                    MetaError::from(anyhow::anyhow!(
                        "the intent of a rewiring has no edge strategy"
                    ))
                })?,
            });
        }
        let mut conversions = Vec::with_capacity(pb.conversions.len());
        for c in &pb.conversions {
            let mut fragments = Vec::with_capacity(c.fragments.len());
            for f in &c.fragments {
                fragments.push((
                    FragmentId::from(f.fragment_id),
                    <PbStreamNode as prost::Message>::decode(f.node.as_slice()).map_err(|e| {
                        MetaError::from(anyhow::anyhow!(
                            "cannot decode the node of a converted consumer: {e}"
                        ))
                    })?,
                ));
            }
            conversions.push(ReplacementConversion {
                job_id: JobId::from(c.job_id),
                fragments,
            });
        }
        Ok(Self {
            replacements: pb
                .replacements
                .iter()
                .map(|p| {
                    (
                        ObjectId::from(p.old_object_id),
                        ObjectId::from(p.new_object_id),
                    )
                })
                .collect(),
            rewires,
            conversions,
            views: pb.views.clone(),
        })
    }
}

/// The table fragment of the materialized view `view_id` and its node, if any.
async fn load_view_node<C: ConnectionTrait>(
    db: &C,
    view_id: ObjectId,
) -> MetaResult<Option<(FragmentId, PbStreamNode)>> {
    let fragment_id: Option<Option<FragmentId>> = Table::find_by_id(view_id.as_table_id())
        .select_only()
        .column(table::Column::FragmentId)
        .into_tuple()
        .one(db)
        .await?;
    let Some(Some(fragment_id)) = fragment_id else {
        return Ok(None);
    };
    let node: Option<StreamNode> = Fragment::find_by_id(fragment_id)
        .select_only()
        .column(fragment::Column::StreamNode)
        .into_tuple()
        .one(db)
        .await?;
    Ok(node.map(|node| (fragment_id, node.to_protobuf())))
}

async fn store_node<C: ConnectionTrait>(
    db: &C,
    fragment_id: FragmentId,
    node: &PbStreamNode,
) -> MetaResult<()> {
    Fragment::update(fragment::ActiveModel {
        fragment_id: Set(fragment_id),
        stream_node: Set(StreamNode::from(node)),
        ..Default::default()
    })
    .exec(db)
    .await?;
    Ok(())
}

/// The intent of a rewiring held by the table fragment of the view `view_id`, if any.
async fn load_intent<C: ConnectionTrait>(
    db: &C,
    view_id: ObjectId,
) -> MetaResult<Option<ReplacementIntent>> {
    let Some((_, node)) = load_view_node(db, view_id).await? else {
        return Ok(None);
    };
    match &node.node_body {
        Some(PbNodeBody::Materialize(m)) => m
            .alter_in_place_replacement_intent
            .as_ref()
            .map(ReplacementIntent::from_pb)
            .transpose(),
        _ => Ok(None),
    }
}

/// Removes the intent of a rewiring held by the table fragment of the view `view_id`, and
/// returns it, if any.
async fn clear_intent<C: ConnectionTrait>(
    db: &C,
    view_id: ObjectId,
) -> MetaResult<Option<ReplacementIntent>> {
    let Some((fragment_id, mut node)) = load_view_node(db, view_id).await? else {
        return Ok(None);
    };
    let Some(PbNodeBody::Materialize(m)) = node.node_body.as_mut() else {
        return Ok(None);
    };
    let Some(intent) = m.alter_in_place_replacement_intent.take() else {
        return Ok(None);
    };
    store_node(db, fragment_id, &node).await?;
    Ok(Some(ReplacementIntent::from_pb(&intent)?))
}

/// Decides the fate of a rewiring found in progress by a recovery, from the epochs committed in
/// Hummock for the table of the old view (`old_view`) and that of the new view (`new_view`):
/// `None` when the table is not in Hummock.
///
/// Both views are written by every checkpoint until the install barrier `B` of the rewiring,
/// which stops the replaced jobs: their tables are committed one last time with the epoch that
/// `B` closes. The first commit of the epoch that `B` opens, which holds the diff absorbed by the
/// rewired consumers, therefore advances the new view past the old one: from then on only the new
/// shape is consistent. Before, both are committed up to the same epoch and the old shape is
/// entirely consistent at it.
///
/// Any other state is unexpected. It is rolled back when the table of the old view is in Hummock
/// and nothing proves that the switch epoch was committed; the recovery fails, and says why, when
/// the table of the old view is missing (the old shape cannot be restarted).
pub fn decide_alter_in_place_replacement(
    old_view: Option<u64>,
    new_view: Option<u64>,
) -> AlterInPlaceSwitchDecision {
    use AlterInPlaceSwitchDecision::*;
    use AlterInPlaceSwitchOutcome::*;
    match (old_view, new_view) {
        (Some(old), Some(new)) if new > old => Proven(RollForward),
        (Some(old), Some(new)) if new == old => Proven(RollBack),
        (Some(old), Some(new)) => RollBackAnyway {
            reason: format!(
                "the table of the new view (epoch {new}) is behind the table of the view (epoch \
                 {old})"
            ),
            forced: false,
        },
        (Some(old), None) => RollBackAnyway {
            reason: format!(
                "the table of the new view is not in Hummock (table of the view at epoch {old})"
            ),
            forced: false,
        },
        (None, new) => Unresolvable {
            reason: format!(
                "the table of the view is not in Hummock (table of the new view at epoch \
                 {new:?}): the old shape cannot be restarted"
            ),
        },
    }
}

/// One object replaced by its shadow, loaded in the transaction.
struct Replacement {
    old: object::Model,
    new: object::Model,
    old_name: String,
    new_name: String,
}

async fn relation_name(
    txn: &DatabaseTransaction,
    obj: &object::Model,
) -> MetaResult<Option<String>> {
    Ok(match obj.obj_type {
        ObjectType::Table => Table::find_by_id(obj.oid.as_table_id())
            .one(txn)
            .await?
            .map(|t| t.name),
        ObjectType::Index => Index::find_by_id(obj.oid.as_index_id())
            .one(txn)
            .await?
            .map(|i| i.name),
        _ => None,
    })
}

async fn job_status(txn: &DatabaseTransaction, oid: ObjectId) -> MetaResult<Option<JobStatus>> {
    Ok(StreamingJob::find_by_id(oid.as_job_id())
        .select_only()
        .column(streaming_job::Column::JobStatus)
        .into_tuple()
        .one(txn)
        .await?)
}

/// Loads and checks one pair: same kind (materialized view or index), same schema, the new one
/// named after the old one, both jobs created.
async fn load_replacement(
    txn: &DatabaseTransaction,
    old_id: ObjectId,
    new_id: ObjectId,
) -> MetaResult<Replacement> {
    let load = |oid: ObjectId| async move {
        Object::find_by_id(oid)
            .one(txn)
            .await?
            .ok_or_else(|| refused(format!("object {oid} not found")))
    };
    let old = load(old_id).await?;
    let new = load(new_id).await?;
    if old.obj_type != new.obj_type {
        return Err(refused(format!(
            "objects {old_id} and {new_id} are not of the same kind"
        )));
    }
    match old.obj_type {
        ObjectType::Table => {
            for oid in [old_id, new_id] {
                let table_type: Option<TableType> = Table::find_by_id(oid.as_table_id())
                    .select_only()
                    .column(table::Column::TableType)
                    .into_tuple()
                    .one(txn)
                    .await?;
                if table_type != Some(TableType::MaterializedView) {
                    return Err(refused(format!("object {oid} is not a materialized view")));
                }
            }
        }
        ObjectType::Index => {}
        other => {
            return Err(refused(format!(
                "object {old_id} is a {}: only materialized views and indexes are replaced",
                other.as_str()
            )));
        }
    }
    let (Some(old_name), Some(new_name)) = (
        relation_name(txn, &old).await?,
        relation_name(txn, &new).await?,
    ) else {
        return Err(refused(format!("objects {old_id} or {new_id} not found")));
    };
    if new_name != format!("{old_name}{SHADOW_NAME_SUFFIX}")
        || old.schema_id != new.schema_id
        || old.database_id != new.database_id
    {
        return Err(refused(format!(
            "\"{new_name}\" is not the shadow of \"{old_name}\""
        )));
    }
    for (oid, name) in [(old_id, &old_name), (new_id, &new_name)] {
        if job_status(txn, oid).await? != Some(JobStatus::Created) {
            return Err(refused(format!("\"{name}\" is not created")));
        }
    }
    Ok(Replacement {
        old,
        new,
        old_name,
        new_name,
    })
}

/// The version of the row format of a converted table changes in Hummock, with its rows, and in
/// the catalog: with one and not the other, every read of the table would be refused.
fn check_converted_tables(
    converted: &HashSet<TableId>,
    in_catalog: &HashSet<TableId>,
) -> MetaResult<()> {
    if converted == in_catalog {
        return Ok(());
    }
    let mut differing: Vec<_> = converted.symmetric_difference(in_catalog).collect();
    differing.sort_unstable();
    Err(refused(format!(
        "the column types of the state tables {differing:?} of a converted consumer do not change \
         both in the storage and in the catalog"
    )))
}

/// Everything the transaction of a replacement prepared, notified once it is committed.
struct StagedReplacement {
    release: ReplacementRelease,
    removed_objects: Vec<object::Model>,
    removed_catalog_models: Vec<PbObjectInfo>,
    updated_infos: Vec<PbObjectInfo>,
    dependencies: Vec<PbObjectDependency>,
    user_infos: Vec<PbUserInfo>,
    /// The state tables of the converted consumers whose catalog changed (widened column
    /// types): the compute nodes and compactors take their new key schema.
    converted_table_ids: HashSet<TableId>,
}

/// The catalog changes of a replacement, in `txn`: each object of `replacements` (old, new) is
/// replaced by its shadow, and each consumer of `rewires` reads the new view (the new object of
/// the first pair). The simple views of `views` get their new columns; the caller checks them
/// first (`check_view_columns_as_planned`), before anything else changes. Refused, with nothing changed once the transaction is dropped, if an object
/// is not what the frontend planned, or if anything but a simple view, a replaced object or a
/// rewired consumer of the altered view reads a replaced object, directly or through simple
/// views.
async fn stage_replacement(
    txn: &DatabaseTransaction,
    replacements: &[(ObjectId, ObjectId)],
    bound_catalogs: &HashMap<ObjectId, PbBoundCatalogSnapshot>,
    rewires: &[ReplacementRewire],
    conversions: &[ReplacementConversion],
    views: &[PbAlterInPlaceViewColumns],
) -> MetaResult<StagedReplacement> {
    let mut pairs = Vec::with_capacity(replacements.len());
    for &(old_id, new_id) in replacements {
        pairs.push(load_replacement(txn, old_id, new_id).await?);
    }
    let olds: HashSet<ObjectId> = pairs.iter().map(|p| p.old.oid).collect();
    let news: HashSet<ObjectId> = pairs.iter().map(|p| p.new.oid).collect();
    if olds.len() != pairs.len() || news.len() != pairs.len() || !olds.is_disjoint(&news) {
        return Err(refused("an object is replaced twice"));
    }
    let Some(database_id) = pairs.first().and_then(|p| p.old.database_id) else {
        return Err(refused("nothing to replace"));
    };
    // Each shadow was planned against the catalog of the frontend, checked at its creation;
    // checked again in this transaction, for what changed while the shadows were built,
    // before anything is replaced (the shadows read the objects they replace).
    for pair in &pairs {
        let Some(snapshot) = bound_catalogs.get(&pair.new.oid) else {
            continue;
        };
        let read: HashSet<ObjectId> = ObjectDependency::find()
            .select_only()
            .column(object_dependency::Column::Oid)
            .filter(object_dependency::Column::UsedBy.eq(pair.new.oid))
            .into_tuple::<ObjectId>()
            .all(txn)
            .await?
            .into_iter()
            .collect();
        check_bound_catalog_snapshot_of(
            txn,
            &read,
            Some(snapshot),
            BoundCatalogSubject::Alteration(&pair.old_name),
        )
        .await?;
    }

    // Who reads the replaced objects: simple views (kept, retargeted) and the replaced
    // objects themselves only. Nobody reads a shadow but another shadow.
    let mut retargeted_views: Vec<(ObjectId, ObjectId, ObjectId)> = vec![];
    // The consumers rewired onto the new view: materialized views that read the altered view
    // (the first pair) and nothing else that is replaced.
    let rewired_jobs: HashSet<ObjectId> = rewires
        .iter()
        .map(|r| r.consumer_job_id.as_object_id())
        .collect();
    if rewired_jobs
        .iter()
        .any(|job| olds.contains(job) || news.contains(job))
    {
        return Err(refused("a rewired consumer is also replaced"));
    }
    let view_oid = pairs[0].old.oid;
    for pair in &pairs {
        for reader in get_referring_objects(pair.old.oid, txn).await? {
            if olds.contains(&reader.oid) || news.contains(&reader.oid) {
                continue;
            }
            if pair.old.oid == view_oid && rewired_jobs.contains(&reader.oid) {
                continue;
            }
            if reader.obj_type == ObjectType::View {
                retargeted_views.push((reader.oid, pair.old.oid, pair.new.oid));
                continue;
            }
            return Err(refused(format!(
                "\"{}\" is read by the {} {}, which would have to be replaced too: not \
                 supported yet",
                pair.old_name,
                reader.obj_type.as_str(),
                reader.oid
            )));
        }
        for reader in get_referring_objects(pair.new.oid, txn).await? {
            if !news.contains(&reader.oid) {
                return Err(refused(format!(
                    "the shadow \"{}\" is read by the {} {}",
                    pair.new_name,
                    reader.obj_type.as_str(),
                    reader.oid
                )));
            }
        }
        let indexes: Vec<ObjectId> = Index::find()
            .select_only()
            .column(index::Column::IndexId)
            .filter(index::Column::PrimaryTableId.eq(pair.old.oid))
            .into_tuple()
            .all(txn)
            .await?;
        if let Some(index) = indexes.iter().find(|i| !olds.contains(*i)) {
            return Err(refused(format!(
                "the index {index} of \"{}\" has no shadow",
                pair.old_name
            )));
        }
        let subscriptions = Subscription::find()
            .filter(subscription::Column::DependentTableId.eq(pair.old.oid))
            .count(txn)
            .await?;
        if subscriptions != 0 {
            return Err(refused(format!(
                "\"{}\" has a subscription, whose change log would change schema",
                pair.old_name
            )));
        }
    }

    // A job that reads a replaced view through simple views reads it after the switch by
    // name, through the views that stay: it must be replaced too, or rewired. (The binder
    // records the tables read through a view as dependencies, so this only guards the
    // frontend's walk.) The walk stops at the jobs: those that read a replaced or rewired job
    // are checked above, or keep reading it.
    let mut to_visit: Vec<ObjectId> = retargeted_views
        .iter()
        .map(|(view, ..)| *view)
        .chain(
            // The readers of a simple view with a new query are replaced too.
            views
                .iter()
                .filter(|c| c.new_query.is_some())
                .filter_map(|c| c.view.as_ref().map(|v| v.id.as_object_id())),
        )
        .collect();
    let mut visited: HashSet<ObjectId> = to_visit.iter().copied().collect();
    while let Some(view) = to_visit.pop() {
        for reader in get_referring_objects(view, txn).await? {
            if reader.obj_type == ObjectType::View {
                if visited.insert(reader.oid) {
                    to_visit.push(reader.oid);
                }
                continue;
            }
            if !olds.contains(&reader.oid)
                && !news.contains(&reader.oid)
                && !rewired_jobs.contains(&reader.oid)
            {
                return Err(refused(format!(
                    "the {} {} reads a replaced or altered view through the view {view}, and is \
                     neither replaced nor rewired",
                    reader.obj_type.as_str(),
                    reader.oid
                )));
            }
        }
    }

    // Privileges: those of the replaced object move to its shadow, which loses its own.
    let all_ids: Vec<ObjectId> = olds.iter().chain(news.iter()).copied().collect();
    let updated_user_ids: Vec<UserId> = UserPrivilege::find()
        .select_only()
        .distinct()
        .column(user_privilege::Column::UserId)
        .filter(user_privilege::Column::Oid.is_in(all_ids))
        .into_tuple()
        .all(txn)
        .await?;
    for pair in &pairs {
        UserPrivilege::delete_many()
            .filter(user_privilege::Column::Oid.eq(pair.new.oid))
            .exec(txn)
            .await?;
        UserPrivilege::update_many()
            .col_expr(user_privilege::Column::Oid, Expr::value(pair.new.oid))
            .filter(user_privilege::Column::Oid.eq(pair.old.oid))
            .exec(txn)
            .await?;
    }

    // Owner (of the shadow and of everything that belongs to it) and comments.
    for pair in &pairs {
        let mut owned: Vec<ObjectId> = get_belong_objects_by_ids(txn, [pair.new.oid])
            .await?
            .into_iter()
            .map(|o| o.oid)
            .collect();
        owned.push(pair.new.oid);
        Object::update_many()
            .col_expr(object::Column::OwnerId, Expr::value(pair.old.owner_id))
            .filter(object::Column::Oid.is_in(owned))
            .exec(txn)
            .await?;
        // The table of a materialized view, or of an index, has the id of its object.
        let old_table = Table::find_by_id(pair.old.oid.as_table_id())
            .one(txn)
            .await?;
        let new_table = Table::find_by_id(pair.new.oid.as_table_id())
            .one(txn)
            .await?;
        if let (Some(old_table), Some(new_table)) = (old_table, new_table) {
            let mut columns = new_table.columns.to_protobuf();
            copy_column_comments(&old_table.columns.to_protobuf(), &mut columns);
            table::ActiveModel {
                table_id: Set(new_table.table_id),
                description: Set(old_table.description.clone()),
                columns: Set(columns.into()),
                ..Default::default()
            }
            .update(txn)
            .await?;
        }
    }

    // What the caller releases, read before the deletion cascades.
    let old_objects: Vec<object::Model> = pairs.iter().map(|p| p.old.clone()).collect();
    let belonging = get_belong_objects_by_ids(txn, olds.iter().copied()).await?;
    let mut removed_objects = old_objects.clone();
    removed_objects.extend(belonging);
    let removed_catalog_models = load_object_models(txn, &removed_objects).await?;
    let removed_ids: Vec<ObjectId> = removed_objects.iter().map(|o| o.oid).collect();
    let state_table_ids: Vec<TableId> = removed_objects
        .iter()
        .filter(|o| o.obj_type == ObjectType::Table || o.obj_type == ObjectType::Index)
        .map(|o| o.oid.as_table_id())
        .collect();
    let job_ids: Vec<JobId> = StreamingJob::find()
        .select_only()
        .column(streaming_job::Column::JobId)
        .filter(streaming_job::Column::JobId.is_in(removed_ids))
        .into_tuple()
        .all(txn)
        .await?;
    let (source_fragments, _sink_fragments, fragments) =
        get_fragments_for_jobs(txn, job_ids.clone()).await?;

    // Each shadow takes the name of the object it replaces (names are unique by check, not
    // by constraint, so the replaced objects may still exist here). The definitions of the
    // shadows of the indexes name the shadow of the view: they now name the view. This runs
    // before the simple views are retargeted, so that their definitions are not rewritten.
    for pair in &pairs {
        rename_relation(txn, pair.new.obj_type, pair.new.oid, &pair.old_name).await?;
    }
    for pair in &pairs {
        if pair.new.obj_type == ObjectType::Table {
            rename_relation_refer(
                txn,
                ObjectType::Table,
                pair.new.oid,
                &pair.old_name,
                &pair.new_name,
            )
            .await?;
        }
        let internal_tables = Table::find()
            .filter(table::Column::BelongsToJobId.eq(pair.new.oid.as_job_id()))
            .filter(table::Column::TableType.eq(TableType::Internal))
            .all(txn)
            .await?;
        for internal in internal_tables {
            if let Some(name) =
                renamed_internal_table(&internal.name, &pair.new_name, &pair.old_name)
            {
                table::ActiveModel {
                    table_id: Set(internal.table_id),
                    name: Set(name),
                    ..Default::default()
                }
                .update(txn)
                .await?;
            }
        }
    }

    // The simple views that read a replaced view read its shadow now.
    let mut view_ids = HashSet::new();
    for &(view, old, new) in &retargeted_views {
        object_dependency::Entity::update_many()
            .col_expr(object_dependency::Column::Oid, Expr::value(new))
            .filter(object_dependency::Column::Oid.eq(old))
            .filter(object_dependency::Column::UsedBy.eq(view))
            .exec(txn)
            .await?;
        view_ids.insert(view);
    }
    let shadow_of: HashMap<ObjectId, ObjectId> =
        pairs.iter().map(|p| (p.old.oid, p.new.oid)).collect();
    // The columns of those whose `SELECT *` gives other columns now, the new queries (DDL
    // transaction), and what these make the simple views read: the shadow of each replaced
    // object instead of this object.
    view_ids.extend(
        store_view_columns(txn, views, &shadow_of, &HashSet::new())
            .await?
            .into_iter()
            .map(|view| view.as_object_id()),
    );
    // Each rewired consumer reads the new view: its scan fragment gets its new node and the
    // edge from the new table fragment, its dependency on the view moves to the new view.
    let mut rewire_relations = FragmentDownstreamRelation::new();
    for rewire in rewires {
        let (job_id, node): (JobId, StreamNode) = Fragment::find_by_id(rewire.consumer_fragment)
            .select_only()
            .columns([fragment::Column::JobId, fragment::Column::StreamNode])
            .into_tuple()
            .one(txn)
            .await?
            .ok_or_else(|| {
                refused(format!(
                    "fragment {} of a rewired consumer not found",
                    rewire.consumer_fragment
                ))
            })?;
        let mut reads_old = false;
        visit_stream_node(&node.to_protobuf(), |n| {
            if let Some(PbNodeBody::Merge(m)) = n.node_body.as_ref()
                && m.upstream_fragment_id == rewire.old_upstream_fragment
            {
                reads_old = true;
            }
        });
        if job_id != rewire.consumer_job_id || !reads_old {
            return Err(refused(format!(
                "fragment {} is not a fragment of job {} that reads the altered view",
                rewire.consumer_fragment, rewire.consumer_job_id
            )));
        }
        // The evaluation error record in place is kept: it may have changed since the plan.
        let mut consumer_node = rewire.consumer_node.clone();
        let stored = node.to_protobuf();
        if let (Some(PbNodeBody::Materialize(stored)), Some(PbNodeBody::Materialize(m))) =
            (stored.node_body.as_ref(), consumer_node.node_body.as_mut())
        {
            m.eval_error_record = stored.eval_error_record;
        }
        Fragment::update(fragment::ActiveModel {
            fragment_id: Set(rewire.consumer_fragment),
            stream_node: Set(StreamNode::from(&consumer_node)),
            ..Default::default()
        })
        .exec(txn)
        .await?;
        FragmentRelation::delete_many()
            .filter(fragment_relation::Column::SourceFragmentId.eq(rewire.old_upstream_fragment))
            .filter(fragment_relation::Column::TargetFragmentId.eq(rewire.consumer_fragment))
            .exec(txn)
            .await?;
        rewire_relations
            .entry(rewire.new_upstream_fragment)
            .or_default()
            .push(DownstreamFragmentRelation::from((
                rewire.consumer_fragment,
                rewire.strategy.clone(),
            )));
    }
    insert_fragment_relations(txn, &rewire_relations).await?;
    // Each converted consumer: every fragment gets its final node (the evaluation error record
    // in place is kept, it may have changed since the plan), and each state table whose column
    // types changed gets them.
    let mut converted_jobs = vec![];
    let mut converted_table_ids = HashSet::new();
    for conversion in conversions {
        let mut tables: HashMap<TableId, risingwave_pb::catalog::PbTable> = HashMap::new();
        for (fragment_id, final_node) in &conversion.fragments {
            let (job_id, node): (JobId, StreamNode) = Fragment::find_by_id(*fragment_id)
                .select_only()
                .columns([fragment::Column::JobId, fragment::Column::StreamNode])
                .into_tuple()
                .one(txn)
                .await?
                .ok_or_else(|| {
                    refused(format!(
                        "fragment {fragment_id} of a converted consumer not found"
                    ))
                })?;
            if job_id != conversion.job_id {
                return Err(refused(format!(
                    "fragment {fragment_id} is not a fragment of job {}",
                    conversion.job_id
                )));
            }
            let mut final_node = final_node.clone();
            let stored = node.to_protobuf();
            if let (Some(PbNodeBody::Materialize(stored)), Some(PbNodeBody::Materialize(m))) =
                (stored.node_body.as_ref(), final_node.node_body.as_mut())
            {
                m.eval_error_record = stored.eval_error_record;
            }
            let mut n = final_node.clone();
            risingwave_common::util::stream_graph_visitor::visit_stream_node_tables_inner(
                &mut n,
                false,
                true,
                |t, _| {
                    tables.insert(t.id, t.clone());
                },
            );
            Fragment::update(fragment::ActiveModel {
                fragment_id: Set(*fragment_id),
                stream_node: Set(StreamNode::from(&final_node)),
                ..Default::default()
            })
            .exec(txn)
            .await?;
        }
        for (table_id, pb_table) in tables {
            let Some(model) = Table::find_by_id(table_id).one(txn).await? else {
                continue;
            };
            let column_types = |columns: &[risingwave_pb::plan_common::PbColumnCatalog]| {
                columns
                    .iter()
                    .map(|c| c.column_desc.as_ref().and_then(|d| d.column_type.clone()))
                    .collect::<Vec<_>>()
            };
            let stored_columns = model.columns.to_protobuf();
            if stored_columns.len() != pb_table.columns.len()
                || column_types(&stored_columns) == column_types(&pb_table.columns)
            {
                continue;
            }
            // A widened prefix column disables the bloom filters of the table (see
            // `retype_table` in `alter_plan_diff`).
            let read_prefix_len_hint = pb_table.read_prefix_len_hint as i32;
            // Only the types change: names, ids and comments stay those in place. The version of
            // the row format is the one committed with the converted rows
            // (`AlterInPlaceConversion::row_format_versions`): nothing else changes it.
            let mut columns = stored_columns;
            for (column, new) in columns.iter_mut().zip_eq_fast(&pb_table.columns) {
                if let (Some(desc), Some(new_desc)) =
                    (column.column_desc.as_mut(), new.column_desc.as_ref())
                {
                    desc.column_type = new_desc.column_type.clone();
                }
            }
            table::ActiveModel {
                table_id: Set(table_id),
                columns: Set(columns.into()),
                read_prefix_len_hint: Set(read_prefix_len_hint),
                cardinality: Set(cardinality_with_row_format_version(
                    model.cardinality.as_ref().map(|c| c.to_protobuf()),
                    model.row_format_version() + 1,
                )),
                ..Default::default()
            }
            .update(txn)
            .await?;
            converted_table_ids.insert(table_id);
        }
        converted_jobs.push(conversion.job_id.as_object_id());
    }
    let new_view_oid = pairs[0].new.oid;
    for &job in &rewired_jobs {
        object_dependency::Entity::update_many()
            .col_expr(object_dependency::Column::Oid, Expr::value(new_view_oid))
            .filter(object_dependency::Column::Oid.eq(view_oid))
            .filter(object_dependency::Column::UsedBy.eq(job))
            .exec(txn)
            .await?;
    }

    // Each new job takes the backfill rate limit of the job it replaces, read before the
    // deletion below (see `alter_in_place_settings`).
    for pair in &pairs {
        if let Some(rate_limit) =
            job_backfill_rate_limit_in_txn(txn, pair.old.oid.as_job_id()).await?
        {
            set_job_backfill_rate_limit_in_txn(txn, pair.new.oid.as_job_id(), rate_limit).await?;
        }
    }

    // The replaced objects go last: the self foreign key cascades to their internal
    // tables, fragments, remaining dependencies (the retargeted ones are kept) and
    // privileges.
    Object::delete_many()
        .filter(object::Column::Oid.is_in(olds.iter().copied()))
        .exec(txn)
        .await?;

    let mut dependencies = vec![];
    for object in view_ids.iter().chain(rewired_jobs.iter()) {
        dependencies.extend(list_object_dependencies_by_object_id(txn, *object).await?);
    }

    // The new state of the shadows, their internal tables and the retargeted views.
    let mut updated_objects: Vec<object::Model> = Object::find()
        .filter(object::Column::Oid.is_in(news.iter().copied()))
        .all(txn)
        .await?;
    updated_objects.extend(get_belong_objects_by_ids(txn, news.iter().copied()).await?);
    // The converted consumers and their internal tables, whose column types changed.
    if !converted_jobs.is_empty() {
        updated_objects.extend(
            Object::find()
                .filter(object::Column::Oid.is_in(converted_jobs.iter().copied()))
                .all(txn)
                .await?,
        );
        updated_objects
            .extend(get_belong_objects_by_ids(txn, converted_jobs.iter().copied()).await?);
    }
    updated_objects.extend(
        Object::find()
            .filter(object::Column::Oid.is_in(view_ids.iter().copied()))
            .all(txn)
            .await?,
    );
    let mut updated_infos = load_object_models(txn, &updated_objects).await?;
    for view in View::find()
        .find_also_related(Object)
        .filter(
            risingwave_meta_model::view::Column::ViewId
                .is_in(view_ids.iter().map(|v| v.as_view_id())),
        )
        .all(txn)
        .await?
    {
        let (view, obj) = view;
        updated_infos.push(risingwave_pb::meta::object::PbObjectInfo::View(
            crate::controller::ObjectModel(view, obj.unwrap(), None).into(),
        ));
    }
    let user_infos = list_user_info_by_ids(updated_user_ids, txn).await?;

    Ok(StagedReplacement {
        release: ReplacementRelease {
            database_id,
            job_ids,
            state_table_ids,
            source_fragments,
            fragments,
        },
        removed_objects,
        removed_catalog_models,
        updated_infos,
        dependencies,
        user_infos,
        converted_table_ids,
    })
}

impl CatalogController {
    /// Replaces each object of `replacements` (old, new) by its shadow in one transaction, then
    /// notifies the frontends: the altered view, the materialized views downstream of it and
    /// their indexes switch together. Refused, with nothing changed, if an object is not what the
    /// frontend planned, or if anything but a simple view or a replaced object reads a replaced
    /// object, directly or through simple views. The returned version is the one of a catalog notification.
    ///
    /// For tests (`error_after_catalog_commit`), `notification_delay` sends the notifications
    /// that long after the commit, in the background, as a frontend that lost its connection to
    /// the meta service would see them; the returned version is then not to be waited for.
    pub async fn commit_alter_in_place_replacement(
        &self,
        replacements: &[(ObjectId, ObjectId)],
        bound_catalogs: &HashMap<ObjectId, PbBoundCatalogSnapshot>,
        views: &[PbAlterInPlaceViewColumns],
        notification_delay: Option<std::time::Duration>,
    ) -> MetaResult<(ReplacementRelease, NotificationVersion)> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        check_view_columns_as_planned(&txn, views).await?;
        check_readers_of_altered_views(&txn, views).await?;
        // The new queries of the simple views were planned against the catalog of the frontend,
        // before the shadows were built.
        for change in views.iter().filter(|c| c.new_query.is_some()) {
            let Some(view) = &change.view else { continue };
            let read = change
                .new_dependencies
                .iter()
                .copied()
                .map(ObjectId::from)
                .collect();
            check_bound_catalog_snapshot_of(
                &txn,
                &read,
                bound_catalogs.get(&view.id.as_object_id()),
                BoundCatalogSubject::Alteration(&view.name),
            )
            .await?;
        }
        let staged = stage_replacement(&txn, replacements, bound_catalogs, &[], &[], views).await?;
        txn.commit().await?;
        Ok(self
            .notify_replacement(inner, staged, notification_delay)
            .await)
    }

    /// Persists the intent of a replacement whose consumers are rewired on the table fragment of
    /// the altered view (the old one of the first pair), before the first barrier of the
    /// rewiring. The whole catalog commit is first checked against the bound catalogs of the
    /// frontend, in a transaction rolled back. Refused if that check fails, if it does not change
    /// the version of the row format of exactly the tables `converted_tables` (those whose rows
    /// the install barrier converts), if that fragment is not a `Materialize` or if it already
    /// holds an intent.
    pub async fn begin_alter_in_place_replacement(
        &self,
        intent: &ReplacementIntent,
        bound_catalogs: &HashMap<ObjectId, PbBoundCatalogSnapshot>,
        converted_tables: &HashSet<TableId>,
    ) -> MetaResult<()> {
        let inner = self.inner.write().await;
        let dry_run = inner.db.begin().await?;
        check_view_columns_as_planned(&dry_run, &intent.views).await?;
        let staged = stage_replacement(
            &dry_run,
            &intent.replacements,
            bound_catalogs,
            &intent.rewires,
            &intent.conversions,
            &intent.views,
        )
        .await?;
        dry_run.rollback().await?;
        check_converted_tables(converted_tables, &staged.converted_table_ids)?;
        let txn = inner.db.begin().await?;
        let (fragment_id, mut node) = load_view_node(&txn, intent.view_id())
            .await?
            .ok_or_else(|| refused("the altered view has no table fragment"))?;
        match node.node_body.as_mut() {
            Some(PbNodeBody::Materialize(m)) if m.alter_in_place_replacement_intent.is_none() => {
                m.alter_in_place_replacement_intent = Some(intent.to_pb());
            }
            Some(PbNodeBody::Materialize(_)) => {
                return Err(refused("a rewiring of this view is already in progress"));
            }
            _ => {
                return Err(refused(
                    "the table fragment of the view is not a materialize",
                ));
            }
        }
        store_node(&txn, fragment_id, &node).await?;
        txn.commit().await?;
        Ok(())
    }

    /// Removes the intent of a rewiring of the view `view_id`: the catalog keeps the old shape.
    /// Returns false, with nothing changed, when there is no intent (already resolved).
    pub async fn abort_alter_in_place_replacement(&self, view_id: ObjectId) -> MetaResult<bool> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let cleared = clear_intent(&txn, view_id).await?.is_some();
        txn.commit().await?;
        Ok(cleared)
    }

    /// Commits a replacement whose consumers are rewired, once the barriers of the rewiring are
    /// committed in Hummock, from the intent held by the table fragment of the view `view_id`
    /// (deleted with the view, which removes the intent). Returns `None`, with nothing changed,
    /// when there is no intent: a recovery resolved it already. The bound catalogs were checked
    /// before the intent was written, under the lock held until here.
    pub async fn finish_alter_in_place_replacement(
        &self,
        view_id: ObjectId,
    ) -> MetaResult<Option<(ReplacementRelease, NotificationVersion)>> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let Some(intent) = load_intent(&txn, view_id).await? else {
            return Ok(None);
        };
        let staged = stage_replacement(
            &txn,
            &intent.replacements,
            &HashMap::new(),
            &intent.rewires,
            &intent.conversions,
            &intent.views,
        )
        .await?;
        txn.commit().await?;
        Ok(Some(self.notify_replacement(inner, staged, None).await))
    }

    /// The rewirings in progress, in one database or in all: the altered views whose table
    /// fragment holds an intent, with the intent. Found from the shadows (by name), each paired
    /// with the view of the same schema whose name it extends.
    pub async fn list_alter_in_place_replacements(
        &self,
        database_id: Option<DatabaseId>,
    ) -> MetaResult<Vec<ReplacementIntent>> {
        let inner = self.inner.read().await;
        let mut query = Table::find()
            .find_also_related(Object)
            .filter(table::Column::TableType.eq(TableType::MaterializedView))
            .filter(table::Column::Name.like(format!("%{SHADOW_NAME_SUFFIX}")));
        if let Some(database_id) = database_id {
            query = query.filter(object::Column::DatabaseId.eq(database_id));
        }
        let mut result = vec![];
        for (shadow, shadow_obj) in query.all(&inner.db).await? {
            let (Some(view_name), Some(schema_id)) = (
                shadow.name.strip_suffix(SHADOW_NAME_SUFFIX),
                shadow_obj.and_then(|o| o.schema_id),
            ) else {
                continue;
            };
            let views = Table::find()
                .find_also_related(Object)
                .filter(table::Column::Name.eq(view_name))
                .filter(table::Column::TableType.eq(TableType::MaterializedView))
                .filter(object::Column::SchemaId.eq(schema_id))
                .all(&inner.db)
                .await?;
            for (view, _) in views {
                if let Some(intent) = load_intent(&inner.db, view.table_id.as_object_id()).await?
                    && intent.new_view_id() == shadow.table_id.as_object_id()
                {
                    result.push(intent);
                }
            }
        }
        Ok(result)
    }

    /// Rolls back, during a recovery, a rewiring found in progress: removes its intent and marks
    /// every shadow of the replacement as `Initial`, in one transaction, so that the cleaning of
    /// dirty jobs that follows in the same recovery drops them, with their tables in Hummock,
    /// before the recovery loads the catalog. A shadow that something outside the replacement
    /// depends on is kept (logged), with the shadows it depends on.
    pub async fn roll_back_alter_in_place_replacement_in_recovery(
        &self,
        view_id: ObjectId,
    ) -> MetaResult<()> {
        let inner = self.inner.write().await;
        let txn = inner.db.begin().await?;
        let Some(intent) = clear_intent(&txn, view_id).await? else {
            return Ok(());
        };
        let shadows: HashSet<ObjectId> = intent.replacements.iter().map(|(_, new)| *new).collect();
        let olds: HashSet<ObjectId> = intent.replacements.iter().map(|(old, _)| *old).collect();
        let mut kept = false;
        for &shadow in &shadows {
            for reader in get_referring_objects(shadow, &txn).await? {
                if !shadows.contains(&reader.oid) && !olds.contains(&reader.oid) {
                    kept = true;
                }
            }
        }
        if kept {
            tracing::warn!(
                %view_id,
                "the shadows of a rolled back replacement have other dependents: they are kept"
            );
        } else {
            for &shadow in &shadows {
                if job_status(&txn, shadow).await?.is_some() {
                    StreamingJob::update(streaming_job::ActiveModel {
                        job_id: Set(shadow.as_job_id()),
                        job_status: Set(JobStatus::Initial),
                        ..Default::default()
                    })
                    .exec(&txn)
                    .await?;
                }
            }
        }
        txn.commit().await?;
        Ok(())
    }

    /// Resolves, during a recovery, the rewirings in progress in one database or in all: each is
    /// rolled forward or back according to [`decide_alter_in_place_replacement`]. Must run before
    /// the recovery loads the catalog, while no epoch of the database can be committed.
    pub async fn resolve_alter_in_place_replacements(
        &self,
        hummock_manager: &HummockManager,
        database_id: Option<DatabaseId>,
    ) -> MetaResult<()> {
        for intent in self.list_alter_in_place_replacements(database_id).await? {
            let (view_id, new_view_id) = (intent.view_id(), intent.new_view_id());
            let (old_epoch, new_epoch) = hummock_manager
                .on_current_version(|version| {
                    let info = version.state_table_info.info();
                    let epoch =
                        |id: ObjectId| info.get(&id.as_table_id()).map(|i| i.committed_epoch);
                    (epoch(view_id), epoch(new_view_id))
                })
                .await;
            let decision = decide_alter_in_place_replacement(old_epoch, new_epoch);
            match &decision {
                AlterInPlaceSwitchDecision::Proven(_) => tracing::warn!(
                    %view_id,
                    %new_view_id,
                    ?old_epoch,
                    ?new_epoch,
                    ?decision,
                    "resolve the rewiring of an in-place replacement interrupted by a recovery"
                ),
                _ => tracing::error!(
                    %view_id,
                    %new_view_id,
                    ?old_epoch,
                    ?new_epoch,
                    ?decision,
                    "unexpected state of the rewiring of an in-place replacement interrupted by \
                     a recovery"
                ),
            }
            match decision {
                AlterInPlaceSwitchDecision::Proven(AlterInPlaceSwitchOutcome::RollForward) => {
                    match self.finish_alter_in_place_replacement(view_id).await {
                        Ok(Some((release, _))) => {
                            self.env
                                .notification_manager()
                                .notify_serving_fragment_mapping_delete(
                                    release.fragments.iter().copied().collect(),
                                );
                            hummock_manager
                                .unregister_table_ids(release.state_table_ids.iter().copied())
                                .await?;
                            self.complete_dropped_tables(release.state_table_ids).await;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            return Err(MetaError::from(anyhow::anyhow!(
                                "cannot roll forward the rewiring of the replacement of the \
                                 materialized view {view_id} by {new_view_id}: its catalog commit \
                                 failed: {}",
                                e.as_report()
                            )));
                        }
                    }
                }
                AlterInPlaceSwitchDecision::Proven(AlterInPlaceSwitchOutcome::RollBack)
                | AlterInPlaceSwitchDecision::RollBackAnyway { .. } => {
                    self.roll_back_alter_in_place_replacement_in_recovery(view_id)
                        .await?;
                }
                AlterInPlaceSwitchDecision::Unresolvable { reason } => {
                    return Err(MetaError::from(anyhow::anyhow!(
                        "cannot decide the rewiring in progress of the replacement of the \
                         materialized view {view_id} by {new_view_id}: {reason}"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Sends the notifications of a committed replacement, releases the catalog lock, and
    /// returns what the caller releases with the version of the catalog notification.
    async fn notify_replacement(
        &self,
        mut inner: RwLockWriteGuard<'_, CatalogControllerInner>,
        staged: StagedReplacement,
        notification_delay: Option<std::time::Duration>,
    ) -> (ReplacementRelease, NotificationVersion) {
        let StagedReplacement {
            release,
            removed_objects,
            removed_catalog_models,
            updated_infos,
            dependencies,
            user_infos,
            converted_table_ids,
        } = staged;
        let converted_tables: Vec<PbObject> = updated_infos
            .iter()
            .filter(|info| {
                matches!(info, PbObjectInfo::Table(t) if converted_table_ids.contains(&t.id))
            })
            .map(|info| PbObject {
                object_info: Some(info.clone()),
            })
            .collect();
        inner
            .dropped_tables
            .extend(
                removed_catalog_models
                    .into_iter()
                    .filter_map(|info| match info {
                        risingwave_pb::meta::object::PbObjectInfo::Table(t) => Some((t.id, t)),
                        _ => None,
                    }),
            );
        drop(inner);

        if !converted_tables.is_empty() {
            // The key schema of the converted tables changed: the filter key extractors of the
            // compute nodes and compactors follow (their prefix hint may be disabled).
            let group = NotificationInfo::ObjectGroup(PbObjectGroup {
                objects: converted_tables,
                dependencies: vec![],
            });
            let notification_manager = self.env.notification_manager();
            notification_manager
                .notify_hummock(NotificationOperation::Update, group.clone())
                .await;
            notification_manager
                .notify_compactor(NotificationOperation::Update, group)
                .await;
        }
        let env = self.env.clone();
        let notify = async move {
            let notification_manager = env.notification_manager();
            // Deletions first: a frontend never sees two relations with the same name.
            notification_manager
                .notify_frontend(
                    NotificationOperation::Delete,
                    build_object_group_for_delete(
                        removed_objects
                            .into_iter()
                            .map(PartialObject::from)
                            .collect(),
                    ),
                )
                .await;
            for info in user_infos {
                notification_manager
                    .notify_frontend(NotificationOperation::Update, NotificationInfo::User(info))
                    .await;
            }
            notification_manager
                .notify_frontend(
                    NotificationOperation::Update,
                    NotificationInfo::ObjectGroup(PbObjectGroup {
                        objects: updated_infos
                            .into_iter()
                            .map(|info| PbObject {
                                object_info: Some(info),
                            })
                            .collect(),
                        dependencies,
                    }),
                )
                .await
        };
        let version = match notification_delay {
            None => notify.await,
            Some(delay) => {
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    notify.await;
                });
                crate::manager::IGNORED_NOTIFICATION_VERSION
            }
        };

        (release, version)
    }
}

#[cfg(test)]
mod tests {
    use risingwave_pb::plan_common::{PbColumnCatalog, PbColumnDesc};

    use super::*;

    #[test]
    fn test_check_converted_tables() {
        let tables = |ids: &[u32]| ids.iter().map(|id| TableId::new(*id)).collect();
        assert!(check_converted_tables(&tables(&[1, 2]), &tables(&[2, 1])).is_ok());
        assert!(check_converted_tables(&tables(&[1, 2]), &tables(&[1])).is_err());
        assert!(check_converted_tables(&tables(&[]), &tables(&[1])).is_err());
    }

    #[test]
    fn test_renamed_internal_table() {
        assert_eq!(
            renamed_internal_table(
                "__internal_mv__alter_in_place_shadow_12_hashaggstate_34",
                "mv__alter_in_place_shadow",
                "mv"
            )
            .as_deref(),
            Some("__internal_mv_12_hashaggstate_34")
        );
        assert_eq!(
            renamed_internal_table(
                "__internal_other_12_x_34",
                "mv__alter_in_place_shadow",
                "mv"
            ),
            None
        );
    }

    /// The intent persisted before the first barrier of a rewiring carries the new columns of the
    /// simple views, and an intent written before they existed is read with none.
    #[test]
    fn test_replacement_intent_round_trip() {
        let intent = ReplacementIntent {
            replacements: vec![(ObjectId::from(1), ObjectId::from(2))],
            rewires: vec![],
            conversions: vec![],
            views: vec![PbAlterInPlaceViewColumns {
                view: Some(risingwave_pb::catalog::PbView {
                    id: 3.into(),
                    sql: "SELECT * FROM a".to_owned(),
                    ..Default::default()
                }),
                old_columns: vec![Default::default()],
                dependencies: vec![1],
                new_query: Some("SELECT 1".to_owned()),
                new_dependencies: vec![2],
            }],
        };
        let round_trip = |pb: PbAlterInPlaceReplacementIntent| {
            let bytes = prost::Message::encode_to_vec(&pb);
            ReplacementIntent::from_pb(&prost::Message::decode(bytes.as_slice()).unwrap()).unwrap()
        };
        assert_eq!(round_trip(intent.to_pb()), intent);
        let mut old = intent.to_pb();
        old.views.clear();
        assert!(round_trip(old).views.is_empty());
    }

    #[test]
    fn test_copy_column_comments() {
        let column = |name: &str, description: Option<&str>| PbColumnCatalog {
            column_desc: Some(PbColumnDesc {
                name: name.to_owned(),
                description: description.map(str::to_owned),
                ..Default::default()
            }),
            ..Default::default()
        };
        let old = vec![column("a", Some("first")), column("b", Some("second"))];
        let mut new = vec![column("b", None), column("c", Some("kept"))];
        copy_column_comments(&old, &mut new);
        assert_eq!(
            new[0].column_desc.as_ref().unwrap().description.as_deref(),
            Some("second")
        );
        assert_eq!(
            new[1].column_desc.as_ref().unwrap().description.as_deref(),
            Some("kept")
        );
    }
}
