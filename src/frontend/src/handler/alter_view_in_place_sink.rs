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

//! Sinks that read an altered simple view directly (`CREATE SINK s FROM v`, or a query on `v`),
//! with `alter_in_place` (section 6.4 of `docs/fork/alter-view-in-place.md`).
//!
//! The sink keeps its identifier, its settings, its log store and its definition, which names the
//! view. Its job is replanned with the new query of the view and altered in place like a
//! materialized view: its target receives the difference between both definitions, once the
//! switch-over is committed. That is exact only for a sink that delivers updates and deletes and
//! that delivered the whole result of the old definition: the others are refused.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use risingwave_common::catalog::{FragmentId, TableId};
use risingwave_common::hash::VnodeCount;
use risingwave_common::id::ObjectId;
use risingwave_common::util::alter_plan_diff::{
    AlterPlanDiff, PlanGraph, direct_sink_refusal, job_vnode_count,
};
use risingwave_connector::sink::SINK_SNAPSHOT_OPTION;
use risingwave_connector::sink::catalog::SinkCatalog;
use risingwave_pb::catalog::table::{PbEngine, PbTableType};
use risingwave_pb::catalog::{PbCreateType, PbStreamJobStatus, PbTable};
use risingwave_sqlparser::ast::{
    CreateSink, CreateSinkStatement, ObjectName, Query, SqlOption, SqlOptionValue, Statement,
};
use risingwave_sqlparser::parser::Parser;

use super::HandlerArgs;
use super::alter_mv_in_place::AlterInPlacePlan;
use super::alter_view_columns::check_same_relations;
use super::create_sink::{SINK_SINCE_TIMESTAMP_OPTION, SinkPlanContext, gen_sink_plan};
use super::util::gen_query_from_table_name;
use crate::TableCatalog;
use crate::catalog::OwnedByUserCatalog;
use crate::catalog::view_catalog::ViewCatalog;
use crate::error::{ErrorCode, Result};
use crate::optimizer::backfill_order_strategy::plan_backfill_order;
use crate::session::SessionImpl;
use crate::stream_fragmenter::{GraphJobType, build_graph_with_strategy};

/// Why the definition of a sink says that it was created without the snapshot of its upstream
/// tables. The deployed scans tell it too (`direct_sink_refusal`), except for the sinks replaced or
/// created in ways that only one of the two records: both are checked, and a value that is not
/// understood is refused.
fn snapshot_refusal(options: &[SqlOption]) -> Option<String> {
    for option in options {
        let name = option.name.real_value().to_lowercase();
        if name == SINK_SINCE_TIMESTAMP_OPTION {
            return Some(format!(
                "it was created with {SINK_SINCE_TIMESTAMP_OPTION}: its target does not hold the \
                 whole result of the view"
            ));
        }
        let with_snapshot = match &option.value {
            SqlOptionValue::Value(value) => value
                .to_string()
                .trim_matches('\'')
                .eq_ignore_ascii_case("true"),
            _ => false,
        };
        if name == SINK_SNAPSHOT_OPTION && !with_snapshot {
            return Some(
                "it was created with snapshot = false: its target does not hold the whole result \
                 of the view, so the difference between the two definitions would be wrong for it"
                    .to_owned(),
            );
        }
    }
    None
}

/// The common part of the catalog of every job, for a sink (see `AlterInPlaceJob.is_sink`). The
/// other fields are those of a materialized view just planned: the staging table of the shadow
/// takes them.
fn as_job_table(sink: &SinkCatalog) -> PbTable {
    PbTable {
        id: TableId::new(sink.id.as_raw_id()),
        name: sink.name.clone(),
        schema_id: sink.schema_id,
        database_id: sink.database_id,
        owner: sink.owner(),
        definition: sink.definition.clone(),
        table_type: PbTableType::MaterializedView as i32,
        engine: Some(PbEngine::Hummock as i32),
        fragment_id: FragmentId::placeholder(),
        maybe_vnode_count: VnodeCount::Placeholder.to_protobuf(),
        stream_job_status: PbStreamJobStatus::Creating as i32,
        create_type: PbCreateType::Foreground as i32,
        ..Default::default()
    }
}

/// The statement that created `sink`.
fn sink_statement(sink: &SinkCatalog) -> Result<CreateSinkStatement> {
    let statements = Parser::parse_sql(&sink.definition)
        .map_err(|e| ErrorCode::InternalError(format!("definition of the sink: {e}")))?;
    match <[Statement; 1]>::try_from(statements) {
        Ok([Statement::CreateSink { stmt }]) => Ok(stmt),
        _ => Err(ErrorCode::InternalError(format!(
            "unexpected definition of the sink \"{}\"",
            sink.name
        ))
        .into()),
    }
}

/// [`check_same_relations`] for the query of `sink`.
pub(super) fn check_same_relations_of_sink(
    session: &SessionImpl,
    sink: &SinkCatalog,
    altered: &[&ViewCatalog],
    reads: &HashMap<ObjectId, HashSet<ObjectId>>,
) -> Result<std::result::Result<(), String>> {
    let query = match sink_statement(sink)?.sink_from {
        CreateSink::From(name) => Box::new(gen_query_from_table_name(name)),
        CreateSink::AsQuery(query) => query,
    };
    Ok(check_same_relations(
        session,
        "sink",
        &sink.name,
        sink.id.as_object_id(),
        &query,
        altered,
        reads,
    ))
}

/// Plans the sink `sink`, named `name`, with the view definitions of the session, and computes
/// its impact plan against its fragments in place. Also returns its query.
pub(super) async fn gen_alter_in_place_sink_plan(
    handler_args: HandlerArgs,
    sink: &SinkCatalog,
    name: ObjectName,
) -> Result<(AlterInPlacePlan, Box<Query>)> {
    let session = handler_args.session;
    let mut stmt = sink_statement(sink)?;
    let refusal = snapshot_refusal(&stmt.with_properties.0);
    // The sink may have been renamed or moved since.
    stmt.sink_name = name;
    let statement = Statement::CreateSink { stmt: stmt.clone() };
    let handler_args = HandlerArgs::new(session.clone(), &statement, Arc::from(""))?;

    // The order of the backfill follows the settings of the sink, as at its creation. The
    // fragments kept in place do not depend on it.
    let backfill_order_strategy = handler_args.with_options.backfill_order_strategy();
    // The plan is not `Send`: it must not live across the call to the meta service below.
    let (query, graph, dependencies, bound_catalog) = {
        let SinkPlanContext {
            query,
            sink_plan,
            dependencies,
            bound_catalog,
            ..
        } = gen_sink_plan(handler_args, stmt, None, false).await?;
        let backfill_order =
            plan_backfill_order(session.as_ref(), backfill_order_strategy, sink_plan.clone())?;
        let graph =
            build_graph_with_strategy(sink_plan, Some(GraphJobType::Sink), Some(backfill_order))?;
        (query, graph, dependencies, bound_catalog)
    };

    let table = as_job_table(sink);
    let job_id = sink.id.as_job_id();
    let in_place = session
        .env()
        .meta_client()
        .list_table_fragments(&[job_id])
        .await?
        .remove(&job_id);
    let vnode_count = in_place
        .as_ref()
        .map(|job| job_vnode_count(job, graph.max_parallelism))
        .unwrap_or(graph.max_parallelism);
    let diff = match &in_place {
        None => AlterPlanDiff::refused("the fragments in place are not available"),
        Some(job) => match (
            PlanGraph::from_table_fragment_info(job),
            PlanGraph::from_fragment_graph(&graph, None),
        ) {
            (Err(e), _) => AlterPlanDiff::refused(format!("fragments in place: {}", e.0)),
            (_, Err(e)) => AlterPlanDiff::refused(format!("new plan: {}", e.0)),
            (Ok(old), Ok(new)) => {
                let diff = AlterPlanDiff::compute(&old, &new);
                // An unchanged plan sends nothing to the target: any sink accepts it.
                match refusal.or_else(|| direct_sink_refusal(job)) {
                    Some(reason) if !diff.is_unchanged() => AlterPlanDiff::refused(reason),
                    _ => diff,
                }
            }
        },
    };
    Ok((
        AlterInPlacePlan {
            diff,
            original: Arc::new(TableCatalog::from(table.clone())),
            table,
            graph,
            dependencies,
            bound_catalog,
            vnode_count,
            switch_refusal: None,
            is_sink: true,
        },
        query,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refusal(options: &str) -> Option<String> {
        let sql = format!("CREATE SINK s FROM v WITH (connector = 'blackhole'{options})");
        let [Statement::CreateSink { stmt }] =
            <[Statement; 1]>::try_from(Parser::parse_sql(&sql).unwrap()).unwrap()
        else {
            panic!("not a sink")
        };
        snapshot_refusal(&stmt.with_properties.0)
    }

    #[test]
    fn test_snapshot_refusal() {
        assert_eq!(refusal(""), None);
        assert_eq!(refusal(", snapshot = 'true'"), None);
        assert_eq!(refusal(", snapshot = true"), None);
        assert!(refusal(", snapshot = 'false'").is_some());
        assert!(refusal(", snapshot = false").is_some());
        assert!(refusal(", SNAPSHOT = 'FALSE'").is_some());
        assert!(
            refusal(", snapshot = 'false', since_timestamp = '2026-01-01 00:00:00Z'").is_some()
        );
    }
}
