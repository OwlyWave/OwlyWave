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

//! Fork: the per-job settings that an in-place alteration carries from a replaced job to the job
//! that replaces it (`docs/fork/alter-view-in-place.md`, "Réglages des jobs").
//!
//! - At creation, a job built by an alteration (the shadow of a materialized view, a replacing
//!   materialized view, a rebuilt one downstream, the shadow of an index) takes the parallelism,
//!   the adaptive parallelism strategy, the max parallelism, the resource group and the streaming
//!   config override of the job it replaces ([`CatalogController::alter_in_place_job_settings`],
//!   applied by the ddl controller).
//! - At the catalog commit, the backfill rate limit of the replaced job is written on the backfill
//!   nodes of its replacement ([`job_backfill_rate_limit_in_txn`] and
//!   [`set_job_backfill_rate_limit_in_txn`]). The new jobs backfill with the rate limit of the
//!   session, like any new job; once caught up, the value only shows in the catalog
//!   (`rw_rate_limit`) and would only apply to a backfill, which a created job never runs again.
//! - At the catalog commit, a rebuilt fragment keeps the connection properties and the rate limits
//!   that its sinks and sources have in the catalog ([`keep_connector_settings`]).

use std::collections::{BTreeSet, HashMap};

use risingwave_common::catalog::{FragmentTypeFlag, FragmentTypeMask};
use risingwave_common::id::JobId;
use risingwave_common::util::stream_graph_visitor::{
    visit_stream_node_body, visit_stream_node_mut,
};
use risingwave_meta_model::prelude::*;
use risingwave_meta_model::{FragmentId, StreamNode, fragment, streaming_job};
use risingwave_pb::stream_plan::PbStreamNode;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use sea_orm::ActiveValue::Set;
use sea_orm::{ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QuerySelect};

use crate::controller::catalog::CatalogController;
use crate::controller::fragment::FragmentTypeMaskExt;
use crate::{MetaError, MetaResult};

impl CatalogController {
    /// The streaming job `job_id`, whose settings a job built by an in-place alteration takes.
    pub async fn alter_in_place_job_settings(
        &self,
        job_id: JobId,
    ) -> MetaResult<streaming_job::Model> {
        let inner = self.inner.read().await;
        StreamingJob::find_by_id(job_id)
            .one(&inner.db)
            .await?
            .ok_or_else(|| MetaError::catalog_id_not_found("streaming job", job_id))
    }
}

/// The backfill rate limit of a node, if it is a backfill node, with the same nodes as
/// `ALTER ... SET BACKFILL_RATE_LIMIT` (`update_backfill_rate_limit_by_job_id`).
fn backfill_rate_limit_mut(body: &mut PbNodeBody) -> Option<&mut Option<u32>> {
    match body {
        PbNodeBody::StreamCdcScan(node) => Some(&mut node.rate_limit),
        PbNodeBody::StreamScan(node) => Some(&mut node.rate_limit),
        PbNodeBody::SourceBackfill(node) => Some(&mut node.rate_limit),
        _ => None,
    }
}

fn backfill_rate_limit(body: &PbNodeBody) -> Option<Option<u32>> {
    match body {
        PbNodeBody::StreamCdcScan(node) => Some(node.rate_limit),
        PbNodeBody::StreamScan(node) => Some(node.rate_limit),
        PbNodeBody::SourceBackfill(node) => Some(node.rate_limit),
        _ => None,
    }
}

async fn backfill_fragments<C: ConnectionTrait>(
    db: &C,
    job_id: JobId,
) -> MetaResult<Vec<(FragmentId, PbStreamNode)>> {
    let fragments: Vec<(FragmentId, i32, StreamNode)> = Fragment::find()
        .select_only()
        .columns([
            fragment::Column::FragmentId,
            fragment::Column::FragmentTypeMask,
            fragment::Column::StreamNode,
        ])
        .filter(fragment::Column::JobId.eq(job_id))
        .filter(FragmentTypeMask::intersects_any(
            FragmentTypeFlag::backfill_rate_limit_fragments(),
        ))
        .into_tuple()
        .all(db)
        .await?;
    Ok(fragments
        .into_iter()
        .map(|(id, _, node)| (id, node.to_protobuf()))
        .collect())
}

/// The backfill rate limit of the job `job_id`: `Some` when all its backfill nodes carry the same
/// one (`ALTER ... SET BACKFILL_RATE_LIMIT` sets them all), `None` when it has no backfill node
/// or several values (rate limits set fragment by fragment, which are not carried over: the
/// fragments of the new job do not correspond one to one to the replaced ones).
pub async fn job_backfill_rate_limit_in_txn<C: ConnectionTrait>(
    db: &C,
    job_id: JobId,
) -> MetaResult<Option<Option<u32>>> {
    let mut values = BTreeSet::new();
    for (_, node) in backfill_fragments(db, job_id).await? {
        visit_stream_node_body(&node, |body| {
            if let Some(rate_limit) = backfill_rate_limit(body) {
                values.insert(rate_limit);
            }
        });
    }
    Ok(if values.len() == 1 {
        values.pop_first()
    } else {
        if values.len() > 1 {
            tracing::info!(
                %job_id,
                ?values,
                "the backfill rate limits of a replaced job differ between its fragments: \
                 not carried over by the in-place alteration"
            );
        }
        None
    })
}

/// Writes `rate_limit` on every backfill node of the job `job_id`, in the catalog only: for jobs
/// whose backfill is finished, on which it has no effect until the next backfill, which a
/// created job never runs again.
pub async fn set_job_backfill_rate_limit_in_txn<C: ConnectionTrait>(
    db: &C,
    job_id: JobId,
    rate_limit: Option<u32>,
) -> MetaResult<()> {
    for (fragment_id, mut node) in backfill_fragments(db, job_id).await? {
        let mut changed = false;
        visit_stream_node_mut(&mut node, |body| {
            if let Some(value) = backfill_rate_limit_mut(body)
                && *value != rate_limit
            {
                *value = rate_limit;
                changed = true;
            }
        });
        if changed {
            Fragment::update(fragment::ActiveModel {
                fragment_id: Set(fragment_id),
                stream_node: Set(StreamNode::from(&node)),
                ..Default::default()
            })
            .exec(db)
            .await?;
        }
    }
    Ok(())
}

/// Gives the sinks and the sources of `new`, the node of a rebuilt fragment, the connection
/// properties and the rate limits that they have in `stored`, the node of this fragment in the
/// catalog. An alteration changes none of them, and `new` was planned before the switch-over: the
/// catalog may have changed since, in particular in a restored environment clone, whose overrides
/// (another target, a paused sink) are written on the fragments but not in the persisted intent
/// from which its first recovery finishes the switch-over.
pub fn keep_connector_settings(stored: &PbStreamNode, new: &mut PbStreamNode) {
    let mut sinks = HashMap::new();
    let mut sources = HashMap::new();
    let mut fetches = HashMap::new();
    visit_stream_node_body(stored, |body| match body {
        PbNodeBody::Sink(node) => {
            if let Some(desc) = &node.sink_desc {
                sinks.insert(desc.id, node.clone());
            }
        }
        PbNodeBody::Source(node) => {
            if let Some(inner) = &node.source_inner {
                sources.insert(inner.source_id, inner.clone());
            }
        }
        PbNodeBody::StreamFsFetch(node) => {
            if let Some(inner) = &node.node_inner {
                fetches.insert(inner.source_id, inner.clone());
            }
        }
        _ => {}
    });
    visit_stream_node_mut(new, |body| match body {
        PbNodeBody::Sink(node) => {
            if let Some(desc) = node.sink_desc.as_mut()
                && let Some(stored) = sinks.get(&desc.id)
                && let Some(stored_desc) = &stored.sink_desc
            {
                desc.properties = stored_desc.properties.clone();
                desc.secret_refs = stored_desc.secret_refs.clone();
                node.rate_limit = stored.rate_limit;
                node.rate_limit_deadline = stored.rate_limit_deadline;
            }
        }
        PbNodeBody::Source(node) => {
            if let Some(inner) = node.source_inner.as_mut()
                && let Some(stored) = sources.get(&inner.source_id)
            {
                inner.with_properties = stored.with_properties.clone();
                inner.secret_refs = stored.secret_refs.clone();
                inner.rate_limit = stored.rate_limit;
            }
        }
        PbNodeBody::StreamFsFetch(node) => {
            if let Some(inner) = node.node_inner.as_mut()
                && let Some(stored) = fetches.get(&inner.source_id)
            {
                inner.with_properties = stored.with_properties.clone();
                inner.secret_refs = stored.secret_refs.clone();
                inner.rate_limit = stored.rate_limit;
            }
        }
        _ => {}
    });
}
