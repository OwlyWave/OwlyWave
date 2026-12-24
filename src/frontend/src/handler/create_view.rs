// Copyright 2022 RisingWave Labs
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

//! Handle creation of logical (non-materialized) views.

use std::collections::HashSet;

use either::Either;
use pgwire::pg_response::{PgResponse, StatementType};
use risingwave_common::catalog::Field;
use risingwave_common::id::ObjectId;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_pb::catalog::PbView;
use risingwave_pb::ddl_service::PbBoundCatalogSnapshot;
use risingwave_sqlparser::ast::{Ident, ObjectName, Query, Statement};

use super::RwPgResponse;
use crate::binder::Binder;
use crate::catalog::view_catalog::view_columns_to_prost;
use crate::error::Result;
use crate::handler::HandlerArgs;
use crate::handler::alter_view_columns::select_list_has_star;
use crate::handler::util::{
    delay_creation_after_planning_for_test, reject_internal_table_dependencies,
};
use crate::optimizer::OptimizerContext;

pub async fn handle_create_view(
    handler_args: HandlerArgs,
    if_not_exists: bool,
    name: ObjectName,
    columns: Vec<Ident>,
    query: Query,
) -> Result<RwPgResponse> {
    let session = handler_args.session.clone();
    let db_name = &session.database();
    let (schema_name, view_name) = Binder::resolve_schema_qualified_name(db_name, &name)?;

    let (database_id, schema_id) = session.get_database_and_schema_id_for_create(schema_name)?;

    let properties = handler_args.with_options.clone();

    if let Either::Right(resp) = session.check_relation_name_duplicated(
        name.clone(),
        StatementType::CREATE_VIEW,
        if_not_exists,
    )? {
        return Ok(resp);
    }

    let (dependencies, columns, query_column_names, bound_catalog) =
        plan_view_query(handler_args, columns, &query)?;

    let (properties, secret_refs, connection_refs) = properties.into_parts();
    if !secret_refs.is_empty() || !connection_refs.is_empty() {
        return Err(crate::error::ErrorCode::InvalidParameterValue(
            "Secret reference and Connection reference are not allowed in create view options"
                .to_owned(),
        )
        .into());
    }

    let view = PbView {
        id: 0.into(),
        schema_id,
        database_id,
        name: view_name,
        properties,
        owner: session.user_id(),
        sql: format!("{}", query),
        columns: view_columns_to_prost(&columns, &query_column_names),
        created_at_epoch: None,
        created_at_cluster_version: None,
    };

    delay_creation_after_planning_for_test(&session).await?;
    let catalog_writer = session.catalog_writer()?;
    catalog_writer
        .create_view(view, dependencies, Some(bound_catalog))
        .await?;

    Ok(PgResponse::empty_result(StatementType::CREATE_VIEW))
}

/// Plans the query of a view to validate it: returns the objects it depends on (relations and
/// secrets), the columns of the view, named after `columns` if given, the names that the query
/// gives them if they are to be recorded (fork, see `ViewCatalog::query_column_names`), and what
/// the binding read of the catalog (fork, see `PbBoundCatalogSnapshot`).
#[expect(clippy::type_complexity)]
pub(super) fn plan_view_query(
    handler_args: HandlerArgs,
    columns: Vec<Ident>,
    query: &Query,
) -> Result<(
    HashSet<ObjectId>,
    Vec<Field>,
    Vec<String>,
    PbBoundCatalogSnapshot,
)> {
    let session = handler_args.session.clone();
    // plan the query to validate it and resolve dependencies
    let (dependent_relations, dependent_secrets, schema, bound_catalog) = {
        let context = OptimizerContext::from_handler_args(handler_args);
        let bound = super::query::gen_bound(
            Binder::new_for_batch(&session).recording_relation_columns(),
            Statement::Query(Box::new(query.clone())),
        )?;
        let mut bound_catalog = bound.bound_catalog.clone();
        // A column added to what the view reads can only be one of its columns through a `*`,
        // which is looked for in the text: one that is something else only makes the check
        // stricter.
        bound_catalog.accept_added_columns = !query.to_string().contains('*')
            && bound_catalog
                .view_definitions
                .values()
                .all(|definition| !definition.contains('*'));
        let super::query::RwBatchQueryPlanResult {
            schema,
            dependent_relations,
            dependent_secrets,
            ..
        } = super::query::gen_batch_query_plan(&session, context.into(), bound)?.unwrap_rw()?;

        reject_internal_table_dependencies(&session, &dependent_relations, "CREATE VIEW")?;

        (
            dependent_relations,
            dependent_secrets,
            schema,
            bound_catalog,
        )
    };

    let query_column_names = if columns.is_empty() || !select_list_has_star(&query.body) {
        vec![]
    } else {
        schema.fields().iter().map(|f| f.name.clone()).collect()
    };
    let columns = if columns.is_empty() {
        schema.fields().to_vec()
    } else {
        if columns.len() != schema.fields().len() {
            return Err(crate::error::ErrorCode::InternalError(
                "view has different number of columns than the query's columns".to_owned(),
            )
            .into());
        }
        schema
            .fields()
            .iter()
            .zip_eq_fast(columns)
            .map(|(f, c)| {
                let mut field = f.clone();
                field.name = c.real_value();
                field
            })
            .collect()
    };
    let dependencies = dependent_relations
        .into_iter()
        .chain(
            dependent_secrets
                .iter()
                .copied()
                .map(|id| id.as_object_id()),
        )
        .collect();
    Ok((dependencies, columns, query_column_names, bound_catalog))
}
