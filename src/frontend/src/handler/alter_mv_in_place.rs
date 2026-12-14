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

//! Altering a materialized view in place, recomputing only the fragments that the new
//! definition modifies (`docs/fork/alter-view-in-place.md`).
//!
//! This first step computes and reports the impact plan ([`AlterPlanDiff`]): matched and kept
//! fragments, recomputed zone, cuts and reused state tables. It is reached only through
//! `EXPLAIN ALTER MATERIALIZED VIEW ... AS` or the session variable `alter_in_place`; nothing
//! is executed differently yet.
//!
//! The matching runs in the frontend, against the fragments in place returned by the meta
//! service (`ListTableFragments`). The algorithm itself lives in
//! [`risingwave_common::util::alter_plan_diff`] and works on protobuf types only, so that the
//! meta service can run it again on its own view of the fragments when it executes the
//! alteration.

use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_common::util::alter_plan_diff::{AlterPlanDiff, PlanGraph};
use risingwave_sqlparser::ast::{ExplainOptions, ObjectName, Query};

use super::alter_mv::{fetch_mv_catalog_for_alter, gen_alter_mv_plan};
use super::explain::ExplainRow;
use super::{HandlerArgs, RwPgResponse, RwPgResponseBuilderExt};
use crate::error::{ErrorCode, Result};
use crate::utils::explain_stream_graph;

/// Computes the impact plan of altering the materialized view `name` to `new_query`.
/// With `verbose`, also returns the new fragment graph after the `NoShuffle` insertions.
async fn gen_alter_plan_diff(
    handler_args: HandlerArgs,
    name: ObjectName,
    new_query: Box<Query>,
    verbose: bool,
) -> Result<(AlterPlanDiff, Option<String>)> {
    let session = handler_args.session.clone();
    let original_catalog = fetch_mv_catalog_for_alter(session.as_ref(), &name)?;
    let (table, mut graph) = gen_alter_mv_plan(handler_args, name, new_query, &original_catalog)?;
    let table = table.to_prost();

    let job_id = original_catalog.id.as_job_id();
    let mut in_place = session
        .env()
        .meta_client()
        .list_table_fragments(&[job_id])
        .await?;
    let Some(in_place) = in_place.remove(&job_id) else {
        return Ok((
            AlterPlanDiff::refused("the fragments in place are not available"),
            None,
        ));
    };

    let old = match PlanGraph::from_table_fragment_info(&in_place) {
        Ok(old) => old,
        Err(e) => {
            return Ok((
                AlterPlanDiff::refused(format!("fragments in place: {}", e.0)),
                None,
            ));
        }
    };
    let new = match PlanGraph::from_fragment_graph(&graph, Some(&table)) {
        Ok(new) => new,
        Err(e) => {
            return Ok((AlterPlanDiff::refused(format!("new plan: {}", e.0)), None));
        }
    };
    let diff = AlterPlanDiff::compute(&old, &new);

    let graph_text = if verbose {
        diff.apply_no_shuffle_insertions(&mut graph)
            .map_err(|e| ErrorCode::InternalError(e.0))?;
        Some(explain_stream_graph(&graph, Some(table), false))
    } else {
        None
    };
    Ok((diff, graph_text))
}

/// `EXPLAIN ALTER MATERIALIZED VIEW name AS query`: prints the impact plan of altering the
/// view in place.
pub async fn handle_explain_alter_mv(
    handler_args: HandlerArgs,
    name: ObjectName,
    new_query: Box<Query>,
    options: ExplainOptions,
) -> Result<RwPgResponse> {
    let (diff, graph) = gen_alter_plan_diff(handler_args, name, new_query, options.verbose).await?;
    let mut lines = diff.explain_lines();
    if let Some(graph) = graph {
        lines.push("New fragment graph after NoShuffle insertions:".to_owned());
        lines.extend(graph.lines().map(str::to_owned));
    }
    let rows = lines.into_iter().map(|l| ExplainRow { query_plan: l });
    Ok(PgResponse::builder(StatementType::EXPLAIN)
        .rows(rows)
        .into())
}

/// `ALTER MATERIALIZED VIEW name AS query` with `alter_in_place` enabled. The execution of an
/// in-place alteration is not implemented yet: report the impact plan and refuse.
pub async fn handle_alter_mv_in_place(
    handler_args: HandlerArgs,
    name: ObjectName,
    new_query: Box<Query>,
) -> Result<RwPgResponse> {
    let (diff, _) = gen_alter_plan_diff(handler_args, name, new_query, false).await?;
    Err(ErrorCode::NotSupported(
        "executing ALTER MATERIALIZED VIEW in place".to_owned(),
        format!(
            "only the impact plan is available for now (EXPLAIN ALTER MATERIALIZED VIEW ... AS ...); \
             unset alter_in_place to use the default behavior.\n{}",
            diff.explain_lines().join("\n")
        ),
    )
    .into())
}
