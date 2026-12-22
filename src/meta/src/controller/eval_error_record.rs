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

//! Fork: the evaluation error record of a materialized view (`EvalErrorRecord` on the
//! `Materialize` node of its table fragment), which tells an in-place alteration whether the
//! state of the view can be converted to wider column types (`docs/fork/alter-view-in-place.md`,
//! section on widening).
//!
//! A record exists from the creation of the job: a view created before the record existed has
//! none, and its history is unknown. Compute nodes report the fragments whose actors turned a
//! failed evaluation (out of range, division by zero, precision loss...) into `NULL` with the
//! barrier that closes the epoch; the barrier worker calls [`CatalogController::record_eval_errors`]
//! before the commit of that epoch, so a committed effect of an error is never ahead of its
//! record, even across a crash.

use std::collections::HashSet;

use risingwave_common::id::JobId;
use risingwave_meta_model::prelude::*;
use risingwave_meta_model::{FragmentId, StreamNode, fragment, table};
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use risingwave_pb::stream_plan::{PbEvalErrorRecord, PbStreamNode};
use sea_orm::ActiveValue::Set;
use sea_orm::{ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter, QuerySelect};

use crate::MetaResult;
use crate::controller::catalog::CatalogController;

/// What the record of a materialized view says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvalErrorState {
    /// Recorded since its creation, no evaluation error.
    Clean,
    /// An evaluation error turned a value into `NULL` at least once.
    Observed,
    /// No record: created before records existed, or not a materialized view.
    Unknown,
}

impl EvalErrorState {
    pub fn of_record(record: Option<&PbEvalErrorRecord>) -> Self {
        match record {
            None => EvalErrorState::Unknown,
            Some(r) if r.error_observed => EvalErrorState::Observed,
            Some(_) => EvalErrorState::Clean,
        }
    }

    /// The state read from the root node of the table fragment of a materialized view.
    pub fn of_node(node: &PbStreamNode) -> Self {
        match &node.node_body {
            Some(PbNodeBody::Materialize(m)) => Self::of_record(m.eval_error_record.as_ref()),
            _ => EvalErrorState::Unknown,
        }
    }
}

/// The table fragment of the materialized view `job_id` and its root node.
async fn table_fragment_node<C: ConnectionTrait>(
    db: &C,
    job_id: JobId,
) -> MetaResult<Option<(FragmentId, PbStreamNode)>> {
    let fragment_id: Option<Option<FragmentId>> = Table::find_by_id(job_id.as_mv_table_id())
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

/// The record of the materialized view `job_id` (`None`: no record, or no table fragment).
pub(crate) async fn read_eval_error_record<C: ConnectionTrait>(
    db: &C,
    job_id: JobId,
) -> MetaResult<Option<PbEvalErrorRecord>> {
    Ok(table_fragment_node(db, job_id)
        .await?
        .and_then(|(_, node)| match node.node_body {
            Some(PbNodeBody::Materialize(m)) => m.eval_error_record,
            _ => None,
        }))
}

/// After a switch-over in place of the materialized view `job_id`, whose record was `before`:
/// its state mixes kept and recomputed parts, so its record says an error was observed if one
/// was observed by either, and is unknown if either is unknown.
pub(crate) async fn merge_eval_error_record<C: ConnectionTrait>(
    db: &C,
    job_id: JobId,
    before: Option<PbEvalErrorRecord>,
) -> MetaResult<()> {
    let Some((fragment_id, mut node)) = table_fragment_node(db, job_id).await? else {
        return Ok(());
    };
    let Some(PbNodeBody::Materialize(m)) = node.node_body.as_mut() else {
        return Ok(());
    };
    let merged = match (&before, &m.eval_error_record) {
        (Some(a), Some(b)) => Some(PbEvalErrorRecord {
            error_observed: a.error_observed || b.error_observed,
        }),
        _ => None,
    };
    if merged == m.eval_error_record {
        return Ok(());
    }
    m.eval_error_record = merged;
    Fragment::update(fragment::ActiveModel {
        fragment_id: Set(fragment_id),
        stream_node: Set(StreamNode::from(&node)),
        ..Default::default()
    })
    .exec(db)
    .await?;
    Ok(())
}

impl CatalogController {
    /// Marks the record of each materialized view that owns one of `fragment_ids` as having
    /// observed an evaluation error. Views without record (unknown history) are left as they
    /// are; jobs that are not materialized views have no record. Returns the jobs marked now.
    pub async fn record_eval_errors(&self, fragment_ids: &[u32]) -> MetaResult<Vec<JobId>> {
        if fragment_ids.is_empty() {
            return Ok(vec![]);
        }
        let inner = self.inner.write().await;
        let jobs: Vec<JobId> = Fragment::find()
            .select_only()
            .column(fragment::Column::JobId)
            .filter(
                fragment::Column::FragmentId
                    .is_in(fragment_ids.iter().map(|&id| FragmentId::from(id))),
            )
            .into_tuple()
            .all(&inner.db)
            .await?;
        let jobs: HashSet<JobId> = jobs.into_iter().collect();
        let mut marked = vec![];
        for job_id in jobs {
            let Some((fragment_id, mut node)) = table_fragment_node(&inner.db, job_id).await?
            else {
                continue;
            };
            let Some(PbNodeBody::Materialize(m)) = node.node_body.as_mut() else {
                continue;
            };
            match m.eval_error_record.as_mut() {
                Some(record) if !record.error_observed => record.error_observed = true,
                _ => continue,
            }
            Fragment::update(fragment::ActiveModel {
                fragment_id: Set(fragment_id),
                stream_node: Set(StreamNode::from(&node)),
                ..Default::default()
            })
            .exec(&inner.db)
            .await?;
            marked.push(job_id);
        }
        if !marked.is_empty() {
            tracing::info!(
                jobs = ?marked,
                "evaluation error recorded: these materialized views will be rebuilt, not \
                 converted, by an in-place alteration that needs their values to never have \
                 gone out of range"
            );
        }
        Ok(marked)
    }

    /// The evaluation error state of the materialized view `job_id`.
    pub async fn eval_error_state(&self, job_id: JobId) -> MetaResult<EvalErrorState> {
        let inner = self.inner.read().await;
        Ok(table_fragment_node(&inner.db, job_id)
            .await?
            .map_or(EvalErrorState::Unknown, |(_, node)| {
                EvalErrorState::of_node(&node)
            }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_eval_error_state_of_record() {
        assert_eq!(EvalErrorState::of_record(None), EvalErrorState::Unknown);
        assert_eq!(
            EvalErrorState::of_record(Some(&PbEvalErrorRecord {
                error_observed: false
            })),
            EvalErrorState::Clean
        );
        assert_eq!(
            EvalErrorState::of_record(Some(&PbEvalErrorRecord {
                error_observed: true
            })),
            EvalErrorState::Observed
        );
    }
}
