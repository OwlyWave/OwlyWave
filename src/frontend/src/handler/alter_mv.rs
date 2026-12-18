// Copyright 2025 RisingWave Labs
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

use std::collections::HashSet;
use std::sync::Arc;

use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_common::catalog::{ConflictBehavior, FunctionId, SecretId};
use risingwave_common::hash::VnodeCount;
use risingwave_common::id::ObjectId;
use risingwave_pb::ddl_service::PbBoundCatalogSnapshot;
use risingwave_pb::stream_plan::PbStreamFragmentGraph as StreamFragmentGraph;
use risingwave_sqlparser::ast::{EmitMode, Ident, ObjectName, Query, Statement};

use super::{HandlerArgs, RwPgResponse};
use crate::TableCatalog;
use crate::binder::{Binder, BoundQuery};
use crate::catalog::root_catalog::SchemaPath;
use crate::catalog::table_catalog::TableType;
use crate::error::{ErrorCode, Result};
use crate::handler::create_mv;
use crate::session::SessionImpl;

/// Fetch materialized view catalog for alter operations, similar to `fetch_table_catalog_for_alter`
/// but checks for `TableType::MaterializedView`
pub fn fetch_mv_catalog_for_alter(
    session: &SessionImpl,
    mv_name: &ObjectName,
) -> Result<Arc<TableCatalog>> {
    let db_name = &session.database();
    let (schema_name, real_mv_name) = Binder::resolve_schema_qualified_name(db_name, mv_name)?;
    let search_path = session.config().search_path();
    let user_name = &session.user_name();

    let schema_path = SchemaPath::new(schema_name.as_deref(), &search_path, user_name);

    let original_catalog = {
        let reader = session.env().catalog_reader().read_guard();
        let (table, schema_name) =
            reader.get_created_table_by_name(db_name, schema_path, &real_mv_name)?;

        match table.table_type() {
            TableType::MaterializedView => {}

            _ => Err(ErrorCode::InvalidInputSyntax(format!(
                "\"{mv_name}\" is not a materialized view or cannot be altered"
            )))?,
        }

        session.check_privilege_for_drop_alter(schema_name, &**table)?;

        table.clone()
    };

    Ok(original_catalog)
}

// TODO(alter-mv): The current implementation is a WIP and may not work at all yet.
pub async fn handle_alter_mv(
    handler_args: HandlerArgs,
    name: ObjectName,
    new_query: Box<Query>,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    let original_catalog = fetch_mv_catalog_for_alter(session.as_ref(), &name)?;
    super::alter_mv_in_place::check_no_alter_in_place_in_progress(
        session.as_ref(),
        &original_catalog,
    )?;
    let (table, graph, _dependencies, _bound_catalog) =
        gen_alter_mv_plan(handler_args, name, new_query, &original_catalog)?;
    replace_mv_after_check(session, table, graph, original_catalog).await
}

/// Plans the new definition of a materialized view for `ALTER MATERIALIZED VIEW ... AS`:
/// returns the new table catalog, with the id and vnode count of the original one, the new
/// fragment graph and the objects the new definition depends on, and (fork) what its binding
/// read of the catalog (see `PbBoundCatalogSnapshot`). The columns, options and emit mode of the
/// original definition are kept.
pub(super) fn gen_alter_mv_plan(
    handler_args: HandlerArgs,
    name: ObjectName,
    new_query: Box<Query>,
    original_catalog: &TableCatalog,
) -> Result<(
    TableCatalog,
    StreamFragmentGraph,
    HashSet<ObjectId>,
    PbBoundCatalogSnapshot,
)> {
    let session = handler_args.session;

    // Retrieve the original MV definition and parse it to AST
    let original_definition = original_catalog.create_sql_ast()?;

    // Extract unchanged parts from the original definition
    let (columns, with_options, emit_mode) = match &original_definition {
        Statement::CreateView {
            columns,
            with_options,
            emit_mode,
            ..
        } => (columns.clone(), with_options.clone(), emit_mode.clone()),
        _ => {
            return Err(ErrorCode::InternalError(format!(
                "Expected CREATE MATERIALIZED VIEW statement, got: {:?}",
                original_definition
            ))
            .into());
        }
    };

    // Create a new CREATE MATERIALIZED VIEW statement with the new query
    let new_definition = Statement::CreateView {
        or_replace: false,
        materialized: true,
        if_not_exists: false,
        name: name.clone(),
        columns: columns.clone(),
        query: new_query.clone(),
        with_options,
        emit_mode: emit_mode.clone(),
    };
    let handler_args = HandlerArgs::new(session, &new_definition, Arc::from(""))?;

    let (dependent_relations, dependent_udfs, dependent_secrets, bound_catalog, bound_query) = {
        let mut binder = Binder::new_for_stream(handler_args.session.as_ref());
        let bound_query = binder.bind_query(&new_query)?;
        (
            binder.included_relations().clone(),
            binder.included_udfs().clone(),
            binder.included_secrets().clone(),
            binder.bound_catalog_snapshot(),
            bound_query,
        )
    };

    let (table, graph, dependencies) = gen_alter_mv_bound(
        handler_args,
        name,
        bound_query,
        dependent_relations,
        dependent_udfs,
        dependent_secrets,
        columns,
        emit_mode,
        original_catalog,
    )?;
    Ok((table, graph, dependencies, bound_catalog))
}

fn gen_alter_mv_bound(
    handler_args: HandlerArgs,
    name: ObjectName,
    query: BoundQuery,
    dependent_relations: HashSet<ObjectId>,
    dependent_udfs: HashSet<FunctionId>, // TODO(rc): merge with `dependent_relations`
    dependent_secrets: HashSet<SecretId>,
    columns: Vec<Ident>,
    emit_mode: Option<EmitMode>,
    original_catalog: &TableCatalog,
) -> Result<(TableCatalog, StreamFragmentGraph, HashSet<ObjectId>)> {
    // Kept as in upstream's `handle_alter_mv_bound`, whose checks move here: other changes of
    // the fork to these checks read the session under this name.
    #[allow(unused_variables)]
    let session = handler_args.session.clone();

    // TODO(alter-mv): use `ColumnIdGenerator` to generate IDs for MV columns, in order to
    // support schema changes.
    let (mut table, graph, dependencies, _resource_group, refresh_interval_sec) = {
        create_mv::gen_create_mv_graph(
            handler_args,
            name,
            query,
            dependent_relations,
            dependent_udfs,
            dependent_secrets,
            columns,
            emit_mode,
        )?
    };

    if refresh_interval_sec.is_some() {
        return Err(ErrorCode::InvalidInputSyntax(
            "ALTER MATERIALIZED VIEW is not supported for batch refresh materialized views"
                .to_owned(),
        )
        .into());
    }

    // After alter, the data of the MV is not guaranteed to be consistent.
    // Always set the conflict handler to avoid producing inconsistent changes to downstream.
    table.conflict_behavior = ConflictBehavior::Overwrite;

    // Fork (`streaming_reduce_covered_outer_joins`): the rows of an altered view are those of its
    // former query, changed by the new one. An inclusion proven for either query does not hold
    // for them, so an altered view records none, and a view with recorded inclusions (created
    // with the variable on) that other objects read is not altered: the plan of a job that reads
    // it may rely on them. Which jobs do is not recorded (a sink has no catalog of planning
    // metadata to hold it), hence every object that reads the view counts.
    if !original_catalog.proven_inclusions.is_empty() {
        let object_id = original_catalog.id.as_object_id();
        let reader = session.env().catalog_reader().read_guard();
        if reader
            .iter_object_dependencies()
            .any(|dependency| dependency.referenced_object_id == object_id)
        {
            return Err(ErrorCode::NotSupported(
                "altering the query of a materialized view with recorded inclusions that other \
                 objects read"
                    .to_owned(),
                "The view was created with `streaming_reduce_covered_outer_joins` on, which \
                 recorded inclusions that the plans of the jobs that read it may rely on. \
                 Recreate the view instead: drop the objects that read it, then alter it or \
                 drop and create it again, and create these objects again."
                    .to_owned(),
            )
            .into());
        }
    }
    table.proven_inclusions.clear();

    // Set some fields ourselves so that the meta service does not need to maintain them.
    table.id = original_catalog.id;
    table.vnode_count = VnodeCount::set(original_catalog.vnode_count());

    Ok((table, graph, dependencies))
}

async fn replace_mv_after_check(
    session: Arc<SessionImpl>,
    table: TableCatalog,
    graph: StreamFragmentGraph,
    original_catalog: Arc<TableCatalog>,
) -> Result<RwPgResponse> {
    // TODO(alter-mv): check changes on dependencies

    // Validate if the new table is compatible with the original one.
    // Internal tables will be checked in the meta service.
    // TODO(alter-mv): improve this to make it more robust and friendly.
    {
        // Convert back and forth to normalize the `rw_timestamp` column.
        // TODO: make `rw_timestamp` fully virtual to avoid this workaround.
        let mut new_table = TableCatalog::from(table.to_prost());
        let mut original_table = original_catalog.as_ref().clone();

        macro_rules! ignore_field {
            ($($field:ident) ,* $(,)?) => {
                $(
                    new_table.$field = Default::default();
                    original_table.$field = Default::default();
                )*
            };
        }

        // Reset some fields that allow to be different before comparing.
        ignore_field!(
            fragment_id,
            dml_fragment_id,
            definition,
            created_at_epoch,
            created_at_cluster_version,
            initialized_at_epoch,
            initialized_at_cluster_version,
            create_type,
            stream_job_status,
            conflict_behavior,
            // Fork: an altered view records no inclusion (see above).
            proven_inclusions,
        );

        if new_table != original_table {
            return Err(ErrorCode::NotSupported(
                "incompatible altering on the target materialized view".to_owned(),
                format!(
                    "diff between the original and the new materialized view:\n{}",
                    pretty_assertions::Comparison::new(&original_table, &new_table)
                ),
            )
            .into());
        }
    }

    let catalog_writer = session.catalog_writer()?;
    catalog_writer
        .replace_materialized_view(table.to_prost(), graph)
        .await?;

    Ok(PgResponse::empty_result(
        StatementType::ALTER_MATERIALIZED_VIEW,
    ))
}
