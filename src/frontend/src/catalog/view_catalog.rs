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

use risingwave_common::catalog::{Field, SYS_CATALOG_START_ID};
use risingwave_common::util::epoch::Epoch;
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_pb::catalog::PbView;
use risingwave_pb::plan_common::PbField;
use risingwave_sqlparser::ast::Statement;
use risingwave_sqlparser::parser::Parser;

use super::{DatabaseId, OwnedByUserCatalog, SchemaId, ViewId};
use crate::WithOptions;
use crate::user::UserId;

#[derive(Clone, Debug)]
pub struct ViewCatalog {
    pub id: ViewId,
    pub name: String,
    pub schema_id: SchemaId,
    pub database_id: DatabaseId,

    pub owner: UserId,
    pub properties: WithOptions,
    pub sql: String,
    pub columns: Vec<Field>,
    /// Fork: for a view with a `SELECT *` created with a list of column names, the name that its
    /// query gives to each of `columns`, which have the names of the list. Empty for the other
    /// views, and for those created before this was recorded.
    pub query_column_names: Vec<String>,
    pub created_at_epoch: Option<Epoch>,
    pub created_at_cluster_version: Option<String>,
}

impl From<&PbView> for ViewCatalog {
    fn from(view: &PbView) -> Self {
        ViewCatalog {
            id: view.id,
            name: view.name.clone(),
            schema_id: view.schema_id,
            database_id: view.database_id,
            owner: view.owner,
            properties: WithOptions::new_with_options(view.properties.clone()),
            sql: view.sql.clone(),
            columns: view.columns.iter().map(|f| f.into()).collect(),
            // All the columns have it, or none.
            query_column_names: view
                .columns
                .iter()
                .map(|f| f.view_query_name.clone())
                .collect::<Option<_>>()
                .unwrap_or_default(),
            created_at_epoch: view.created_at_epoch.map(Epoch::from),
            created_at_cluster_version: view.created_at_cluster_version.clone(),
        }
    }
}

/// The columns of a simple view as they are stored, see [`ViewCatalog::query_column_names`].
pub fn view_columns_to_prost(columns: &[Field], query_column_names: &[String]) -> Vec<PbField> {
    let mut stored: Vec<PbField> = columns.iter().map(|f| f.to_prost()).collect();
    if !query_column_names.is_empty() {
        for (column, name) in stored.iter_mut().zip_eq_fast(query_column_names) {
            column.view_query_name = Some(name.clone());
        }
    }
    stored
}

impl ViewCatalog {
    /// Whether `query_columns`, that the query of the view gives now, are the columns that the
    /// names given at its creation stand for. The types do not tell: one column may have taken
    /// the place of another.
    pub fn given_names_fit(&self, query_columns: &[Field]) -> bool {
        self.query_column_names.is_empty()
            || itertools::equal(
                self.query_column_names.iter(),
                query_columns.iter().map(|f| &f.name),
            )
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn with_id(mut self, id: ViewId) -> Self {
        self.id = id;
        self
    }

    /// Returns the SQL statement that can be used to create this view.
    pub fn create_sql(&self, schema: String) -> String {
        if schema == "public" {
            format!("CREATE VIEW {} AS {}", self.name, self.sql)
        } else {
            format!("CREATE VIEW {}.{} AS {}", schema, self.name, self.sql)
        }
    }

    /// Returns the parsed SQL definition when the view was created (`CREATE VIEW` not included).
    ///
    /// Returns error if it's invalid.
    pub fn sql_ast(&self) -> crate::error::Result<Statement> {
        Ok(Parser::parse_exactly_one(&self.sql)?)
    }

    /// Returns true if this view is a system view.
    pub fn is_system_view(&self) -> bool {
        self.id.as_raw_id() >= SYS_CATALOG_START_ID as u32
    }
}

impl OwnedByUserCatalog for ViewCatalog {
    fn owner(&self) -> UserId {
        self.owner
    }
}
