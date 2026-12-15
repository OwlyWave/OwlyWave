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

//! Fork: estimates, when a streaming job is created, of the rows of a table or materialized view
//! and of the share of them that a predicate keeps, for the rules whose plan is only better when
//! a predicate is selective (`streaming_restrict_optional_side`).
//!
//! Planning is synchronous and cannot run a query, so an estimate is obtained in two passes:
//!
//! 1. the job is planned; a rule that needs an estimate asks [`estimate`], which answers from
//!    what the session already holds and otherwise registers a [`SelectivityRequest`] and
//!    answers `None` (the rule then does not fire);
//! 2. when requests were registered, the handler resolves them with [`resolve_requests`] and
//!    plans the job again: the rule now finds the estimates.
//!
//! Without a request nothing happens: no second planning, no query.
//!
//! Sources of an estimate, in this order:
//!
//! - the value that the session declares (a variable of the rule), when it does;
//! - an exact probe: one batch `count(*)` and `count(*) FILTER (WHERE predicate)` over the
//!   relation at the current snapshot, when the storage statistics say that the relation has at
//!   most `selectivity_probe_max_rows` rows, cancelled after `selectivity_probe_timeout_ms`;
//! - the selectivity that the batch cardinality feedback learned for the same relation and the
//!   same predicate up to its constants (`batch_cardinality_feedback_learning`), which may come
//!   from other constants or from older data;
//! - none: the rule does not fire.
//!
//! An error or a timeout of a probe gives no estimate and never fails the statement. Each
//! resolution is logged with its source and the time it took.

use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use fixedbitset::FixedBitSet;
use futures::StreamExt;
use parking_lot::Mutex;
use pgwire::pg_server::SessionId;
use risingwave_common::catalog::TableId;
use risingwave_common::row::Row;
use risingwave_common::session_config::QueryMode;
use risingwave_common::types::ScalarImpl;
use thiserror_ext::AsReport;

use crate::error::Result;
use crate::handler::HandlerArgs;
use crate::handler::query::{
    RwBatchQueryPlanResult, distribute_execute, gen_batch_plan_fragmenter, local_execute,
};
use crate::optimizer::cardinality_learning::{CARDINALITY_LEARNING_STORE, RatioKind, leaf_key};
use crate::optimizer::plan_node::generic::{Agg, PlanAggCall};
use crate::optimizer::plan_node::{LogicalPlanRef, LogicalScan};
use crate::optimizer::property::{Order, RequiredDist};
use crate::optimizer::{OptimizerContext, OptimizerContextRef, PlanRoot};
use crate::session::SessionImpl;
use crate::utils::Condition;

/// Where an estimate comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EstimateSource {
    /// Declared by the session.
    Declared,
    /// Counted over the whole relation when the job was planned.
    ExactProbe,
    /// Learned by the batch cardinality feedback.
    Learned,
}

impl EstimateSource {
    pub fn as_str(self) -> &'static str {
        match self {
            EstimateSource::Declared => "declared",
            EstimateSource::ExactProbe => "exact probe",
            EstimateSource::Learned => "learned",
        }
    }
}

/// The share of the rows of a relation that a predicate keeps.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SelectivityEstimate {
    /// Between 0 and 1.
    pub selectivity: f64,
    /// The rows of the relation, when known.
    pub rows: Option<u64>,
    pub source: EstimateSource,
}

/// A predicate over the columns of a table (by their position in the table) whose selectivity a
/// rule asked for.
#[derive(Clone, Debug)]
pub struct SelectivityRequest {
    pub table_id: TableId,
    pub predicate: Condition,
    /// See [`leaf_key`]: the table and the predicate up to its constants.
    fingerprint: u64,
    /// The predicate with its constants: what the estimates of a statement are keyed by.
    text: String,
}

#[derive(Default)]
struct SessionEstimates {
    requests: Vec<SelectivityRequest>,
    /// By table and text of the predicate. `None`: resolved without an estimate.
    estimates: HashMap<(TableId, String), Option<SelectivityEstimate>>,
}

/// The requests and the estimates of the statement that each session is planning.
static ESTIMATES: LazyLock<Mutex<HashMap<SessionId, SessionEstimates>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// The estimate of the selectivity of `predicate` (over the columns of `scan`'s table, by
/// position in the table) for the statement that the session is planning: `declared` when the
/// session declares one, the resolved estimate otherwise. Without either, registers a request
/// for [`resolve_requests`] and returns `None`.
pub fn estimate(
    ctx: &OptimizerContextRef,
    scan: &LogicalScan,
    predicate: &Condition,
    declared: Option<f64>,
) -> Option<SelectivityEstimate> {
    if let Some(selectivity) = declared {
        return Some(SelectivityEstimate {
            selectivity: selectivity.clamp(0.0, 1.0),
            rows: None,
            source: EstimateSource::Declared,
        });
    }
    let table = scan.table();
    let text = format!("{:?}", predicate);
    let session_id = ctx.session_ctx().session_id();
    let mut all = ESTIMATES.lock();
    let session = all.entry(session_id).or_default();
    if let Some(resolved) = session.estimates.get(&(table.id, text.clone())) {
        return *resolved;
    }
    if !session
        .requests
        .iter()
        .any(|r| r.table_id == table.id && r.text == text)
    {
        session.requests.push(SelectivityRequest {
            table_id: table.id,
            predicate: predicate.clone(),
            fingerprint: leaf_key(table, predicate),
            text,
        });
    }
    None
}

/// Forgets the requests and the estimates of the session: at the start and at the end of a
/// statement that may plan in two passes.
pub fn clear(session: &SessionImpl) {
    ESTIMATES.lock().remove(&session.session_id());
}

/// Whether the planning of the statement registered requests.
pub fn has_requests(session: &SessionImpl) -> bool {
    ESTIMATES
        .lock()
        .get(&session.session_id())
        .is_some_and(|s| !s.requests.is_empty())
}

/// Resolves the requests that the planning of the statement registered: after it, [`estimate`]
/// answers for each of them (with `None` when there is no estimate) without registering it
/// again. Never fails.
pub async fn resolve_requests(handler_args: &HandlerArgs) {
    let session = handler_args.session.clone();
    let requests = match ESTIMATES.lock().get_mut(&session.session_id()) {
        Some(estimates) => std::mem::take(&mut estimates.requests),
        None => return,
    };
    let timeout =
        Duration::from_millis(session.config().selectivity_probe_timeout_ms().max(0) as u64);
    let max_rows = session.config().selectivity_probe_max_rows() as u64;
    for request in requests {
        let start = Instant::now();
        // The rows of the relation by the storage statistics: without them the cost of a probe
        // is not bounded, and none is run.
        let stat_rows = {
            let reader = session.env().catalog_reader().read_guard();
            reader
                .table_stats()
                .table_stats
                .get(&request.table_id)
                .map(|stats| stats.total_key_count.max(0) as u64)
        };
        let mut estimate = None;
        let mut outcome = "no estimate";
        match stat_rows {
            Some(rows) if rows <= max_rows && !timeout.is_zero() => {
                match tokio::time::timeout(timeout, probe(handler_args, &request)).await {
                    Ok(Ok(Some((kept, total)))) => {
                        estimate = Some(SelectivityEstimate {
                            // An empty relation: nothing is known about the predicate.
                            selectivity: if total == 0 {
                                1.0
                            } else {
                                kept as f64 / total as f64
                            },
                            rows: Some(total),
                            source: EstimateSource::ExactProbe,
                        });
                    }
                    Ok(Ok(None)) => outcome = "probe without result",
                    Ok(Err(error)) => {
                        tracing::warn!(error = %error.as_report(), "selectivity probe failed");
                        outcome = "probe failed";
                    }
                    Err(_) => outcome = "probe timed out",
                }
            }
            Some(_) => outcome = "relation over the row budget of the probe",
            None => outcome = "no storage statistics for the relation",
        }
        if estimate.is_none()
            && let Some(learned) =
                CARDINALITY_LEARNING_STORE.get(RatioKind::Selectivity, request.fingerprint)
        {
            estimate = Some(SelectivityEstimate {
                selectivity: learned.mean().clamp(0.0, 1.0),
                rows: stat_rows,
                source: EstimateSource::Learned,
            });
        }
        tracing::info!(
            table_id = %request.table_id,
            source = estimate.map_or(outcome, |e| e.source.as_str()),
            selectivity = estimate.map(|e| e.selectivity),
            rows = estimate.and_then(|e| e.rows).or(stat_rows),
            elapsed_ms = start.elapsed().as_millis() as u64,
            "selectivity estimate for a streaming plan"
        );
        ESTIMATES
            .lock()
            .entry(session.session_id())
            .or_default()
            .estimates
            .insert((request.table_id, request.text.clone()), estimate);
    }
}

/// Counts the rows of the relation that the predicate keeps, and all its rows, in one batch
/// query over the current snapshot.
async fn probe(
    handler_args: &HandlerArgs,
    request: &SelectivityRequest,
) -> Result<Option<(u64, u64)>> {
    let session = handler_args.session.clone();
    // The plan is built and dropped before the first await: a plan is not `Send`.
    let (fragmenter, query_mode) = {
        let Ok(table) = session
            .env()
            .catalog_reader()
            .read_guard()
            .get_any_table_by_id(request.table_id)
            .cloned()
        else {
            return Ok(None);
        };
        let context: OptimizerContextRef =
            OptimizerContext::from_handler_args(handler_args.clone()).into();
        let scan: LogicalPlanRef = LogicalScan::create(table, context, None).into();
        let calls = vec![
            PlanAggCall::count_star().with_condition(request.predicate.clone()),
            PlanAggCall::count_star(),
        ];
        let agg: LogicalPlanRef =
            Agg::new(calls, std::iter::empty::<usize>().collect(), scan).into();
        let mut out_fields = FixedBitSet::with_capacity(2);
        out_fields.insert_range(..);
        let root = PlanRoot::new_with_logical_plan(
            agg,
            RequiredDist::Any,
            Order::any(),
            out_fields,
            vec!["kept".to_owned(), "total".to_owned()],
        );
        let schema = root.plan.schema().clone();
        let batch = root
            .gen_optimized_logical_plan_for_batch()?
            .gen_batch_plan()?;
        let query_mode = match session.config().query_mode() {
            QueryMode::Local => QueryMode::Local,
            _ => QueryMode::Distributed,
        };
        let plan = match query_mode {
            QueryMode::Local => batch.gen_batch_local_plan()?,
            _ => batch.gen_batch_distributed_plan()?,
        };
        let result = RwBatchQueryPlanResult {
            plan,
            query_mode,
            schema,
            stmt_type: pgwire::pg_response::StatementType::SELECT,
            dependent_relations: vec![],
            dependent_secrets: vec![],
        };
        (
            gen_batch_plan_fragmenter(&session, result)?.plan_fragmenter,
            query_mode,
        )
    };
    let query = fragmenter.generate_complete_query().await?;
    let row = match query_mode {
        QueryMode::Local => first_row(local_execute(session, query, true).await?).await,
        _ => first_row(distribute_execute(session, query, true).await?).await,
    }?;
    Ok(row)
}

/// The two counts of the only row of the result of a probe.
async fn first_row<S, E>(mut stream: S) -> Result<Option<(u64, u64)>>
where
    S: futures::Stream<Item = std::result::Result<risingwave_common::array::DataChunk, E>> + Unpin,
    E: Into<crate::error::RwError>,
{
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(Into::into)?;
        if let Some(row) = chunk.rows().next() {
            let count = |index: usize| match row.datum_at(index).map(|d| d.into_scalar_impl()) {
                Some(ScalarImpl::Int64(value)) => Some(value.max(0) as u64),
                _ => None,
            };
            return Ok(count(0).zip(count(1)));
        }
    }
    Ok(None)
}
