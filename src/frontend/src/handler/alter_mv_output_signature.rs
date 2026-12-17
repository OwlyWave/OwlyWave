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

//! In-place `ALTER MATERIALIZED VIEW ... AS` whose output signature changes (section 8 of
//! `docs/fork/alter-view-in-place.md`): the columns, their types, the primary key or the
//! distribution of the table of the view change, so its stored rows cannot receive a diff.
//!
//! The view keeps its name and gets a new identifier:
//!
//! 1. every refusal is checked before anything is built: the objects that read the view must be
//!    simple views, whose query must still bind to the same columns, or indexes, whose
//!    definition must still plan on the new view;
//! 2. the new view is built as a complete materialized view named
//!    `<view>__alter_in_place_shadow` in the schema of the view, with the column ids of the view
//!    where a column keeps its name and type; then a shadow of each index on it;
//! 3. one meta call replaces the view and its indexes by their shadows in one catalog
//!    transaction: names, privileges, owner and comments move to the shadows, the simple views
//!    read the new view, and the replaced jobs are dropped.
//!
//! The result is what dropping and creating the view and its indexes again gives, without the
//! window where they do not exist. A refusal of the meta service, or any failure before it,
//! drops the shadows and leaves everything unchanged.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use itertools::Itertools;
use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_common::catalog::{ColumnId, CreateType, ObjectId, TableId, USER_COLUMN_ID_OFFSET};
use risingwave_common::hash::VnodeCount;
use risingwave_common::util::stream_graph_visitor::visit_stream_node_mut;
use risingwave_pb::catalog::PbCreateType;
use risingwave_pb::ddl_service::streaming_job_resource_type;
use risingwave_pb::stream_plan::PbStreamFragmentGraph;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use risingwave_sqlparser::ast::{Ident, ObjectName, Query, Statement};
use risingwave_sqlparser::parser::Parser;

use super::alter_mv_in_place::{find_shadow, not_supported, shadow_name};
use super::create_index::gen_create_index_plan;
use super::util::{LongRunningNotificationAction, execute_with_long_running_notification};
use super::{HandlerArgs, RwPgResponse, create_mv};
use crate::TableCatalog;
use crate::binder::Binder;
use crate::catalog::index_catalog::IndexCatalog;
use crate::catalog::view_catalog::ViewCatalog;
use crate::error::{ErrorCode, Result};
use crate::optimizer::OptimizerContext;
use crate::scheduler::streaming_manager::CreatingStreamingJobInfo;
use crate::session::SessionImpl;
use crate::stream_fragmenter::{GraphJobType, build_graph};

/// Removes the table overrides of the session when dropped.
struct TableOverrideGuard<'a>(&'a SessionImpl);

impl<'a> TableOverrideGuard<'a> {
    fn new(session: &'a SessionImpl, overrides: HashMap<TableId, Arc<TableCatalog>>) -> Self {
        session.set_table_overrides(overrides);
        Self(session)
    }
}

impl Drop for TableOverrideGuard<'_> {
    fn drop(&mut self) {
        self.0.set_table_overrides(HashMap::new());
    }
}

/// Replaces the last identifier of `name` by `last`, keeping its qualification.
fn with_last_ident(name: &ObjectName, last: &str) -> ObjectName {
    let mut name = name.clone();
    match name.0.last_mut() {
        Some(ident) => *ident = Ident::from_real_value(last),
        None => name.0.push(Ident::from_real_value(last)),
    }
    name
}

/// Gives the user columns of `table` the ids of the columns of `original` with the same name and
/// type, and new ids above every id of `original` to the others, in the table and in the
/// `Materialize` node of `graph` (open point 1 of the design document). Returns the new ids,
/// for tests.
pub(super) fn align_column_ids(
    original: &TableCatalog,
    table: &mut TableCatalog,
    graph: &mut PbStreamFragmentGraph,
) -> Vec<ColumnId> {
    let existing: HashMap<&str, (ColumnId, &risingwave_common::types::DataType)> = original
        .columns
        .iter()
        .filter(|c| c.column_id().get_id() >= USER_COLUMN_ID_OFFSET)
        .map(|c| (c.name(), (c.column_id(), c.data_type())))
        .collect();
    let mut next = original
        .columns
        .iter()
        .map(|c| c.column_id().get_id())
        .max()
        .unwrap_or(0)
        .max(USER_COLUMN_ID_OFFSET - 1)
        + 1;
    let mut by_name: HashMap<String, ColumnId> = HashMap::new();
    for column in &mut table.columns {
        if column.column_id().get_id() < USER_COLUMN_ID_OFFSET {
            continue;
        }
        let id = match existing.get(column.name()) {
            Some((id, data_type)) if *data_type == column.data_type() => *id,
            _ => {
                let id = ColumnId::new(next);
                next += 1;
                id
            }
        };
        column.column_desc.column_id = id;
        by_name.insert(column.name().to_owned(), id);
    }
    for fragment in graph.fragments.values_mut() {
        if let Some(node) = fragment.node.as_mut() {
            visit_stream_node_mut(node, |body| {
                if let PbNodeBody::Materialize(materialize) = body
                    && let Some(table) = materialize.table.as_mut()
                {
                    for column in &mut table.columns {
                        if let Some(desc) = column.column_desc.as_mut()
                            && let Some(id) = by_name.get(&desc.name)
                        {
                            desc.column_id = id.get_id();
                        }
                    }
                }
            });
        }
    }
    table.columns.iter().map(|c| c.column_id()).collect()
}

/// The objects that read the view, by kind.
struct Readers {
    views: Vec<Arc<ViewCatalog>>,
    indexes: Vec<Arc<IndexCatalog>>,
}

/// Lists the objects that read `original`. Refused if one is neither a simple view nor an index,
/// or if an index is being created.
fn list_readers(session: &SessionImpl, original: &TableCatalog) -> Result<Readers> {
    let reader = session.env().catalog_reader().read_guard();
    let database = reader.get_database_by_id(original.database_id)?;
    let original_oid = original.id.as_object_id();
    let dependents: HashSet<ObjectId> = reader
        .iter_object_dependencies()
        .filter(|d| d.referenced_object_id == original_oid)
        .map(|d| d.object_id)
        .collect();
    let schema = reader.get_schema_by_id(original.database_id, original.schema_id)?;
    let indexes = schema.get_any_indexes_by_table_id(original.id);
    if let Some(index) = indexes.iter().find(|i| !i.is_created()) {
        return Err(not_supported(
            "replacing a materialized view with an index being created",
            format!("wait for the index \"{}\" to be created", index.name),
        ));
    }
    let index_ids: HashSet<ObjectId> = indexes.iter().map(|i| i.id.as_object_id()).collect();

    let mut views = vec![];
    let mut others = vec![];
    for schema in database.iter_schemas() {
        for view in schema.iter_view() {
            if dependents.contains(&view.id.as_object_id()) {
                views.push(view.clone());
            }
        }
        for subscription in schema.iter_subscription() {
            if subscription.dependent_table_id == original.id {
                others.push(format!("subscription \"{}\"", subscription.name));
            }
        }
    }
    // Jobs read the view from any database: a materialized view of another database reads its
    // table through the change log, and would be left on a dropped table. They are named with
    // their database. A simple view of another database is not replaced with the view either.
    for other_database in reader.iter_databases() {
        let place = if other_database.id() == original.database_id {
            String::new()
        } else {
            format!(" in database \"{}\"", other_database.name())
        };
        for schema in other_database.iter_schemas() {
            if !place.is_empty() {
                for view in schema.iter_view() {
                    if dependents.contains(&view.id.as_object_id()) {
                        others.push(format!("view \"{}\"{place}", view.name));
                    }
                }
            }
            for table in schema.iter_all() {
                if dependents.contains(&table.id.as_object_id())
                    && !index_ids.contains(&table.id.as_object_id())
                {
                    let kind = if table.is_mview() {
                        "materialized view"
                    } else {
                        "table"
                    };
                    others.push(format!("{kind} \"{}\"{place}", table.name));
                }
            }
            for sink in schema.iter_sink() {
                if dependents.contains(&sink.id.as_object_id()) {
                    others.push(format!("sink \"{}\"{place}", sink.name));
                }
            }
        }
    }
    let known: HashSet<ObjectId> = views
        .iter()
        .map(|v| v.id.as_object_id())
        .chain(index_ids.iter().copied())
        .collect();
    let unknown = dependents.iter().filter(|d| !known.contains(*d)).count();
    if !others.is_empty() || unknown > others.len() {
        if others.is_empty() {
            others.push(format!("{unknown} other object(s)"));
        }
        return Err(not_supported(
            "changing the output signature of a materialized view that streaming jobs read",
            format!(
                "\"{}\" is read by {}: they would have to be recomputed on the new view, which \
                 is not supported yet. Drop them first, or keep the output signature (same \
                 columns, types and primary key).",
                original.name,
                others.iter().sorted().join(", ")
            ),
        ));
    }
    Ok(Readers {
        views,
        indexes: indexes.into_iter().collect(),
    })
}

/// Checks that each simple view that reads `original` binds to the same columns when the view
/// has the catalog `new_table`.
fn check_views(
    session: &SessionImpl,
    original: &TableCatalog,
    new_table: &TableCatalog,
    views: &[Arc<ViewCatalog>],
) -> Result<()> {
    if views.is_empty() {
        return Ok(());
    }
    let _guard = TableOverrideGuard::new(
        session,
        HashMap::from([(
            original.id,
            Arc::new(TableCatalog {
                vnode_count: VnodeCount::set(original.vnode_count()),
                ..new_table.clone()
            }),
        )]),
    );
    for view in views {
        let schema_name = {
            let reader = session.env().catalog_reader().read_guard();
            reader
                .get_schema_by_id(original.database_id, view.schema_id)?
                .name()
        };
        let sql = format!(
            "SELECT * FROM {}.{}",
            Ident::from_real_value(&schema_name),
            Ident::from_real_value(&view.name)
        );
        let stmt = Parser::parse_sql(&sql)
            .map_err(|e| ErrorCode::InternalError(e.to_string()))?
            .into_iter()
            .exactly_one()
            .map_err(|_| ErrorCode::InternalError("one statement expected".to_owned()))?;
        let Statement::Query(query) = stmt else {
            return Err(ErrorCode::InternalError("query expected".to_owned()).into());
        };
        let mut binder = Binder::new_for_batch(session);
        if let Err(e) = binder.bind_query(&query) {
            return Err(not_supported(
                "changing the output signature of a materialized view that a simple view reads",
                format!(
                    "the view \"{}\" reads \"{}\" and would no longer have the same columns with \
                     the new definition: {e}. Alter or drop the view first.",
                    view.name, original.name
                ),
            ));
        }
    }
    Ok(())
}

/// The definition of an index, with its table and its own name replaced.
struct IndexDefinition {
    statement: Statement,
    columns: Vec<risingwave_sqlparser::ast::OrderByExpr>,
    method: Option<Ident>,
    include: Vec<Ident>,
    distributed_by: Vec<risingwave_sqlparser::ast::Expr>,
}

fn index_definition(index: &IndexCatalog, table_name: &str) -> Result<IndexDefinition> {
    let statement = index.index_table().create_sql_ast()?;
    let Statement::CreateIndex {
        name,
        table_name: original_table_name,
        columns,
        method,
        include,
        distributed_by,
        unique,
        if_not_exists,
        with_properties,
    } = statement
    else {
        return Err(not_supported(
            "rebuilding this index",
            format!(
                "the definition of the index \"{}\" is not a CREATE INDEX",
                index.name
            ),
        ));
    };
    let statement = Statement::CreateIndex {
        name: with_last_ident(&name, &shadow_name(&index.name)),
        table_name: with_last_ident(&original_table_name, table_name),
        columns: columns.clone(),
        method: method.clone(),
        include: include.clone(),
        distributed_by: distributed_by.clone(),
        unique,
        if_not_exists,
        with_properties,
    };
    Ok(IndexDefinition {
        statement,
        columns,
        method,
        include,
        distributed_by,
    })
}

/// Plans the shadow of `index` on the view `table`, named after `table_name`.
fn plan_index_shadow(
    session: &Arc<SessionImpl>,
    schema_name: &str,
    index: &IndexCatalog,
    table: Arc<TableCatalog>,
    table_name: &str,
) -> Result<(
    PbStreamFragmentGraph,
    TableCatalog,
    risingwave_pb::catalog::PbIndex,
)> {
    let definition = index_definition(index, table_name)?;
    let handler_args = HandlerArgs::new(session.clone(), &definition.statement, Arc::from(""))?;
    let context = OptimizerContext::from_handler_args(handler_args);
    let (plan, mut index_table, mut pb_index) = gen_create_index_plan(
        session,
        context.into(),
        schema_name.to_owned(),
        table,
        shadow_name(&index.name),
        definition.method,
        definition.columns,
        definition.include,
        definition.distributed_by,
    )?;
    let graph = build_graph(plan, Some(GraphJobType::Index))?;
    index_table.create_type = CreateType::Foreground;
    pb_index.create_type = PbCreateType::Foreground as i32;
    Ok((graph, index_table, pb_index))
}

/// Plans the new definition of `original` as a new materialized view named `shadow`, with the
/// columns, options and emit mode of the original definition and its column ids.
fn plan_view_shadow(
    session: &Arc<SessionImpl>,
    original: &TableCatalog,
    schema_name: &str,
    name: &ObjectName,
    new_query: &Query,
) -> Result<(
    TableCatalog,
    PbStreamFragmentGraph,
    HashSet<ObjectId>,
    streaming_job_resource_type::ResourceType,
)> {
    let shadow = shadow_name(&original.name);
    let Statement::CreateView {
        columns,
        with_options,
        emit_mode,
        ..
    } = original.create_sql_ast()?
    else {
        return Err(ErrorCode::InternalError(format!(
            "the definition of \"{}\" is not a CREATE MATERIALIZED VIEW",
            original.name
        ))
        .into());
    };
    // The definition names the shadow as the statement names the view: once renamed, it is the
    // definition that `ALTER MATERIALIZED VIEW ... AS` gives in place.
    let definition = Statement::CreateView {
        or_replace: false,
        materialized: true,
        if_not_exists: false,
        name: with_last_ident(name, &shadow),
        columns: columns.clone(),
        query: Box::new(new_query.clone()),
        with_options,
        emit_mode: emit_mode.clone(),
    };
    let handler_args = HandlerArgs::new(session.clone(), &definition, Arc::from(""))?;
    let mut binder = Binder::new_for_stream(session.as_ref());
    let bound_query = binder.bind_query(new_query)?;
    let (mut table, mut graph, dependencies, resource_type, refresh_interval_sec) =
        create_mv::gen_create_mv_graph(
            handler_args,
            ObjectName(vec![
                Ident::from_real_value(schema_name),
                Ident::from_real_value(&shadow),
            ]),
            bound_query,
            binder.included_relations().clone(),
            binder.included_udfs().clone(),
            binder.included_secrets().clone(),
            columns,
            emit_mode,
        )?;
    if refresh_interval_sec.is_some() {
        return Err(ErrorCode::InvalidInputSyntax(
            "ALTER MATERIALIZED VIEW is not supported for batch refresh materialized views"
                .to_owned(),
        )
        .into());
    }
    align_column_ids(original, &mut table, &mut graph);
    table.create_type = CreateType::Foreground;
    Ok((table, graph, dependencies, resource_type))
}

/// `ALTER MATERIALIZED VIEW name AS query` with `alter_in_place`, when the output signature of
/// the view changes: replaces the view and its indexes by new ones built with the new
/// definition, under the same names.
pub(super) async fn handle_alter_mv_by_replacement(
    session: Arc<SessionImpl>,
    original: Arc<TableCatalog>,
    name: ObjectName,
    new_query: Box<Query>,
    plan_text: String,
) -> Result<RwPgResponse> {
    if session.config().alter_in_place_keep_shadow() {
        return Err(not_supported(
            "keeping the shadow of this in-place alteration",
            format!(
                "the output signature of \"{}\" changes: the view is replaced by a new \
                 materialized view, there is no shadow to keep.\n{plan_text}",
                original.name
            ),
        ));
    }
    let schema_name = {
        let reader = session.env().catalog_reader().read_guard();
        reader
            .get_schema_by_id(original.database_id, original.schema_id)?
            .name()
    };

    // Every refusal before anything is built.
    let readers = list_readers(&session, &original)?;
    let (table, graph, mut dependencies, resource_type) =
        plan_view_shadow(&session, &original, &schema_name, &name, &new_query)?;
    check_views(&session, &original, &table, &readers.views)?;
    // The indexes are planned on the new catalog under the identity of the view, which the
    // binder resolves by name.
    let as_view = Arc::new(TableCatalog {
        id: original.id,
        name: original.name.clone(),
        vnode_count: VnodeCount::set(original.vnode_count()),
        ..table.clone()
    });
    let guard = TableOverrideGuard::new(&session, HashMap::from([(original.id, as_view.clone())]));
    for index in &readers.indexes {
        if let Err(e) = plan_index_shadow(
            &session,
            &schema_name,
            index,
            as_view.clone(),
            &shadow_name(&original.name),
        ) {
            return Err(not_supported(
                "changing the output signature of a materialized view with this index",
                format!(
                    "the index \"{}\" cannot be built on the new definition: {e}. Drop it first.",
                    index.name
                ),
            ));
        }
    }
    drop(guard);
    tracing::info!(
        mv = %original.name,
        indexes = readers.indexes.len(),
        views = readers.views.len(),
        "replacing a materialized view whose output signature changes:\n{plan_text}"
    );

    // The new view. Its dependency on the view in place is the DDL lock of the alteration.
    dependencies.insert(original.id.as_object_id());
    let shadow = shadow_name(&original.name);
    {
        let _job_guard =
            session
                .env()
                .creating_streaming_job_tracker()
                .guard(CreatingStreamingJobInfo::new(
                    session.session_id(),
                    original.database_id,
                    original.schema_id,
                    shadow.clone(),
                ));
        execute_with_long_running_notification(
            session.catalog_writer()?.create_materialized_view(
                table.to_prost(),
                graph,
                dependencies,
                resource_type,
                false,
                None,
            ),
            &session,
            "ALTER MATERIALIZED VIEW (replacement, new view)",
            LongRunningNotificationAction::MonitorBackfillJob,
        )
        .await?;
    }
    let shadow_table = find_shadow(&session, &original)?.ok_or_else(|| {
        ErrorCode::InternalError(format!("\"{shadow}\" not found after creation"))
    })?;

    let result = build_indexes_and_replace(
        &session,
        &original,
        &shadow_table,
        &schema_name,
        &readers.indexes,
    )
    .await;
    let catalog_writer = session.catalog_writer()?;
    match result {
        Ok(()) => Ok(PgResponse::builder(StatementType::ALTER_MATERIALIZED_VIEW)
            .notice(format!(
                "the output signature of \"{}\" changed: it was replaced by a new materialized \
                 view with the same name and a new identifier{}",
                original.name,
                if readers.indexes.is_empty() {
                    String::new()
                } else {
                    format!(", and its {} index(es) rebuilt", readers.indexes.len())
                }
            ))
            .into()),
        Err(e) => {
            // Never decided from the local catalog, which may lag behind the meta service after
            // a lost connection: once the replacement is committed, the shadow is the view, under
            // the same identifier. The meta service drops the shadow, and the shadows of the
            // indexes with it, only if it is still the shadow of the view, serialized with the
            // replacement. It drops it itself after a refusal; this covers the other failures.
            let detail = match catalog_writer
                .drop_replacement_shadow(original.to_prost(), shadow_table.id.as_object_id())
                .await
            {
                Ok(()) => format!(
                    "The shadows were dropped; \"{}\" is unchanged.",
                    original.name
                ),
                Err(cleanup) => {
                    tracing::info!(
                        error = %cleanup,
                        shadow = %shadow,
                        "the shadow of a failed replacement was not dropped by the frontend"
                    );
                    format!("{cleanup}")
                }
            };
            Err(not_supported(
                "replacing the materialized view by its new definition",
                format!("{e}\n{detail}"),
            ))
        }
    }
}

/// Builds the shadow of each index on the new view `shadow_table`, then asks the meta service
/// to replace the view and its indexes by their shadows.
async fn build_indexes_and_replace(
    session: &Arc<SessionImpl>,
    original: &TableCatalog,
    shadow_table: &Arc<TableCatalog>,
    schema_name: &str,
    indexes: &[Arc<IndexCatalog>],
) -> Result<()> {
    let catalog_writer = session.catalog_writer()?;
    let mut replacements = vec![(original.id.as_object_id(), shadow_table.id.as_object_id())];
    for index in indexes {
        let (graph, index_table, pb_index) = plan_index_shadow(
            session,
            schema_name,
            index,
            shadow_table.clone(),
            &shadow_table.name,
        )?;
        let index_shadow = pb_index.name.clone();
        {
            let _job_guard = session.env().creating_streaming_job_tracker().guard(
                CreatingStreamingJobInfo::new(
                    session.session_id(),
                    pb_index.database_id,
                    pb_index.schema_id,
                    index_shadow.clone(),
                ),
            );
            execute_with_long_running_notification(
                catalog_writer.create_index(
                    pb_index,
                    index_table.to_prost(),
                    graph,
                    streaming_job_resource_type::ResourceType::Regular(true),
                    false,
                ),
                session,
                "ALTER MATERIALIZED VIEW (replacement, index)",
                LongRunningNotificationAction::MonitorBackfillJob,
            )
            .await?;
        }
        let new_index = {
            let reader = session.env().catalog_reader().read_guard();
            reader
                .get_schema_by_id(original.database_id, original.schema_id)?
                .get_any_indexes_by_table_id(shadow_table.id)
                .into_iter()
                .find(|i| i.name == index_shadow)
                .ok_or_else(|| {
                    ErrorCode::InternalError(format!(
                        "index \"{index_shadow}\" not found after creation"
                    ))
                })?
        };
        replacements.push((index.id.as_object_id(), new_index.id.as_object_id()));
    }

    let test_failure = session.config().alter_in_place_test_failure();
    execute_with_long_running_notification(
        catalog_writer.replace_materialized_view_in_place(
            original.to_prost(),
            replacements,
            test_failure,
        ),
        session,
        "ALTER MATERIALIZED VIEW (replacement)",
        LongRunningNotificationAction::DiagnoseBarrierLatency,
    )
    .await
}

#[cfg(test)]
mod tests {
    use risingwave_common::catalog::{ColumnCatalog, ColumnDesc};
    use risingwave_common::types::DataType;
    use risingwave_pb::stream_plan::stream_fragment_graph::PbStreamFragment;
    use risingwave_pb::stream_plan::{PbMaterializeNode, PbStreamNode};

    use super::*;

    fn table(columns: &[(&str, i32, DataType)]) -> TableCatalog {
        TableCatalog {
            columns: columns
                .iter()
                .map(|(name, id, data_type)| {
                    ColumnCatalog::visible(ColumnDesc::named(
                        *name,
                        ColumnId::new(*id),
                        data_type.clone(),
                    ))
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn test_align_column_ids() {
        // Original: k(1), sa(2), dropped(5), and the system column `_rw_timestamp`.
        let mut original = table(&[
            ("k", 1, DataType::Int32),
            ("sa", 2, DataType::Int64),
            ("dropped", 5, DataType::Int64),
        ]);
        original.columns.push(ColumnCatalog::rw_timestamp_column());
        // New: sa changes type, n is new, k is kept; planned with ids 1, 2, 3.
        let mut new = table(&[
            ("k", 1, DataType::Int32),
            ("n", 2, DataType::Int64),
            ("sa", 3, DataType::Decimal),
        ]);
        new.columns.push(ColumnCatalog::rw_timestamp_column());
        let mut graph = PbStreamFragmentGraph::default();
        graph.fragments.insert(
            0.into(),
            PbStreamFragment {
                node: Some(PbStreamNode {
                    node_body: Some(PbNodeBody::Materialize(Box::new(PbMaterializeNode {
                        table: Some(new.to_prost()),
                        ..Default::default()
                    }))),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        let ids = align_column_ids(&original, &mut new, &mut graph);
        let ids: Vec<i32> = ids.iter().map(|id| id.get_id()).collect();
        // k keeps 1; n and sa (new type) get ids above every id of the original.
        assert_eq!(ids, vec![1, 6, 7, -1]);
        let PbNodeBody::Materialize(materialize) = graph
            .fragments
            .values()
            .next()
            .unwrap()
            .node
            .as_ref()
            .unwrap()
            .node_body
            .as_ref()
            .unwrap()
        else {
            unreachable!()
        };
        let in_graph: Vec<i32> = materialize
            .table
            .as_ref()
            .unwrap()
            .columns
            .iter()
            .map(|c| c.column_desc.as_ref().unwrap().column_id)
            .filter(|id| *id >= USER_COLUMN_ID_OFFSET)
            .collect();
        assert_eq!(in_graph, vec![1, 6, 7]);
    }

    #[test]
    fn test_with_last_ident() {
        let name = ObjectName(vec![Ident::new_unchecked("s"), Ident::new_unchecked("mv")]);
        assert_eq!(with_last_ident(&name, "mv__x").to_string(), "s.mv__x");
    }
}
