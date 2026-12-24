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

//! DDL transactions (section 11 of `docs/fork/alter-view-in-place.md`): with the session variable
//! `ddl_transaction`, `BEGIN` opens a transaction that gathers alterations of simple views and
//! materialized views, and `COMMIT` applies all of them in one in-place alteration
//! ([`alter_set_in_place`]), or none.
//!
//! - Nothing is executed before `COMMIT`. Each statement is bound and planned at once on the
//!   pending catalog of the session ([`DdlTransaction::overrides`]), where the new definitions
//!   of the previous statements replace those in place. A statement that fails puts the
//!   transaction in the failed state, which only accepts `ROLLBACK`.
//! - The objects that read an altered one are not checked by the statements, but by `COMMIT`:
//!   the order of the statements does not matter. While a simple view no longer binds on the
//!   pending catalog, it stands there for its last known columns.
//! - The transaction takes no lock. It remembers each object it altered or read as it was;
//!   `COMMIT` fails with the SQLSTATE `40001` if one of them changed since.
//! - An object altered twice takes its last definition; one that gets its definition in place
//!   back is left out.
//!
//! Without the variable, `BEGIN` keeps its behavior.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use itertools::Itertools;
use pgwire::pg_response::StatementType;
use risingwave_common::catalog::{ColumnCatalog, Field, TableId};
use risingwave_common::error::code::PostgresErrorCode;
use risingwave_common::id::ObjectId;
use risingwave_common::session_config::SessionConfig;
use risingwave_sqlparser::ast::{AlterViewOperation, Ident, ObjectName, Query, Statement};

use super::alter_mv::{fetch_mv_catalog_for_alter, gen_alter_mv_plan};
use super::alter_mv_in_place::{SHADOW_NAME_SUFFIX, check_no_alter_in_place_in_progress};
use super::alter_view_columns::{
    CatalogOverrideGuard, CatalogOverrides, opaque_view, refreshed_view, same_columns,
};
use super::alter_view_in_place::{
    AlterationSet, MaterializedViewAlteration, ViewAlteration, alter_set_in_place, explain_set,
    fetch_view_for_alter,
};
use super::create_view::plan_view_query;
use super::explain::ExplainRow;
use super::{HandlerArgs, RwPgResponse, RwPgResponseBuilderExt, transaction, variable};
use crate::TableCatalog;
use crate::catalog::root_catalog::Catalog;
use crate::catalog::source_catalog::SourceCatalog;
use crate::catalog::view_catalog::ViewCatalog;
use crate::error::{ErrorCode, Result, RwError};
use crate::session::SessionImpl;

/// The alterations of the open DDL transaction of a session.
#[derive(Clone)]
pub struct DdlTransaction {
    /// A statement failed: only `ROLLBACK` is accepted (`COMMIT` rolls back).
    failed: bool,
    /// Opened for the statements of one simple query, without `BEGIN`.
    implicit_block: bool,
    /// The session variables when the transaction began, restored if it does not commit.
    config_at_begin: SessionConfig,
    /// The last alteration of each object, in the order of the statements.
    alterations: Vec<PendingAlteration>,
    /// The pending catalog: the new catalog of each altered object, and of the simple views whose
    /// columns follow (`SELECT *`).
    overrides: CatalogOverrides,
    /// Each object that the transaction altered or read, as it was then.
    seen: HashMap<ObjectId, SeenObject>,
}

#[derive(Clone)]
struct PendingAlteration {
    target: PendingTarget,
    query: Box<Query>,
    /// What the new definition reads on the pending catalog: for a simple view, also what the
    /// simple views it goes through read.
    dependencies: HashSet<ObjectId>,
}

#[derive(Clone)]
enum PendingTarget {
    View {
        in_place: Arc<ViewCatalog>,
        columns: Vec<Ident>,
    },
    MaterializedView {
        in_place: Arc<TableCatalog>,
        /// As in the statement.
        name: ObjectName,
    },
}

impl PendingAlteration {
    fn id(&self) -> ObjectId {
        match &self.target {
            PendingTarget::View { in_place, .. } => in_place.id.as_object_id(),
            PendingTarget::MaterializedView { in_place, .. } => in_place.id.as_object_id(),
        }
    }

    fn describe(&self) -> String {
        match &self.target {
            PendingTarget::View { in_place, .. } => format!("view \"{}\"", in_place.name),
            PendingTarget::MaterializedView { in_place, .. } => {
                format!("materialized view \"{}\"", in_place.name)
            }
        }
    }
}

/// An object as the transaction, or the planning of an alteration, saw it.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct SeenObject {
    kind: &'static str,
    name: String,
    columns: String,
    /// Everything else that a new definition may have bound: name, schema, definition.
    state: String,
}

/// An error with the SQLSTATE `code`.
fn error(code: PostgresErrorCode, message: impl Into<String>) -> RwError {
    ErrorCode::Transaction(code, message.into()).into()
}

fn conflict(name: &str) -> RwError {
    error(
        PostgresErrorCode::SerializationFailure,
        format!(
            "could not serialize access due to concurrent DDL: {name} changed since the \
             transaction read it. Nothing was changed; retry the transaction."
        ),
    )
}

impl SeenObject {
    fn view(view: &ViewCatalog) -> Self {
        let columns = view
            .columns
            .iter()
            .map(|f| format!("{} {}", f.name, f.data_type))
            .join(",");
        Self {
            kind: "view",
            name: view.name.clone(),
            columns,
            state: format!(
                "{} {} {} {}",
                view.schema_id, view.name, view.owner, view.sql
            ),
        }
    }

    fn table(table: &TableCatalog) -> Self {
        Self {
            kind: "relation",
            name: table.name.clone(),
            columns: describe_column_catalogs(&table.columns),
            state: format!(
                "{} {} {} {}",
                table.schema_id, table.name, table.owner, table.definition
            ),
        }
    }

    fn source(source: &SourceCatalog) -> Self {
        Self {
            kind: "source",
            name: source.name.clone(),
            columns: describe_column_catalogs(&source.columns),
            state: format!(
                "{} {} {} {}",
                source.schema_id, source.name, source.owner, source.definition
            ),
        }
    }

    /// As the messages name it.
    fn describe(&self) -> String {
        format!("the {} \"{}\"", self.kind, self.name)
    }

    /// The object `oid` in the catalog; `None` if it is not there, or not a relation.
    fn in_catalog(catalog: &Catalog, db_name: &str, oid: ObjectId) -> Option<Self> {
        if let Ok(view) = catalog.get_view_by_id(db_name, oid.as_raw_id()) {
            return Some(Self::view(&view));
        }
        if let Ok(table) = catalog.get_any_table_by_id(TableId::from(oid.as_raw_id())) {
            return Some(Self::table(table));
        }
        catalog
            .iter_schemas(db_name)
            .ok()?
            .find_map(|schema| schema.get_source_by_id(oid.as_raw_id().into()))
            .map(|source| Self::source(source))
    }
}

/// The objects `oids` as they are in the catalog, without those that are not relations nor views
/// (functions, secrets).
pub(super) fn see_objects(
    session: &SessionImpl,
    oids: impl IntoIterator<Item = ObjectId>,
) -> HashMap<ObjectId, SeenObject> {
    let db_name = session.database();
    let reader = session.env().catalog_reader().read_guard();
    oids.into_iter()
        .filter_map(|oid| Some((oid, SeenObject::in_catalog(&reader, &db_name, oid)?)))
        .collect()
}

/// The error for a definition that planned when its objects were as in `planned`, and no longer
/// does now that they are as in `now`: the statement is to be retried (`40001`) if one of them
/// changed or was dropped in between. `None` if nothing changed: the error is then a genuine one.
/// The tables and sources are named first, as the views that read them follow their columns.
pub(super) fn changed_since_planning(
    reader: &str,
    planned: &HashMap<ObjectId, SeenObject>,
    now: &HashMap<ObjectId, SeenObject>,
) -> Option<RwError> {
    let (oid, before) = planned
        .iter()
        .filter(|(oid, before)| now.get(*oid) != Some(*before))
        .min_by_key(|(_, before)| (before.kind == "view", &before.name))?;
    let what = match now.get(oid) {
        Some(now) if now.columns != before.columns => {
            format!("the columns of \"{}\"", before.name)
        }
        _ => before.describe(),
    };
    Some(error(
        PostgresErrorCode::SerializationFailure,
        format!(
            "{what} that the new plan of \"{reader}\" reads changed since the statement was \
             planned: nothing was changed; retry the statement, which binds the current catalog"
        ),
    ))
}

fn describe_column_catalogs(columns: &[ColumnCatalog]) -> String {
    columns
        .iter()
        .map(|c| format!("{} {} {}", c.column_id(), c.name(), c.data_type()))
        .join(",")
}

/// What each object reads, with the definitions in place.
fn catalog_references(session: &SessionImpl) -> HashMap<ObjectId, HashSet<ObjectId>> {
    let mut references: HashMap<ObjectId, HashSet<ObjectId>> = HashMap::new();
    let reader = session.env().catalog_reader().read_guard();
    for dependency in reader.iter_object_dependencies() {
        references
            .entry(dependency.object_id)
            .or_default()
            .insert(dependency.referenced_object_id);
    }
    references
}

fn reaches(
    references: &HashMap<ObjectId, HashSet<ObjectId>>,
    from: impl IntoIterator<Item = ObjectId>,
    to: ObjectId,
) -> bool {
    let mut queue: Vec<ObjectId> = from.into_iter().collect();
    let mut seen: HashSet<ObjectId> = queue.iter().copied().collect();
    while let Some(oid) = queue.pop() {
        if oid == to {
            return true;
        }
        for &read in references.get(&oid).into_iter().flatten() {
            if seen.insert(read) {
                queue.push(read);
            }
        }
    }
    false
}

/// Sorts `items` so that each comes after those that `reads` says it reads, keeping their order
/// otherwise. There is no cycle: [`DdlTransaction::alter`] refuses them.
fn sort_by_dependency<T>(mut items: Vec<T>, reads: impl Fn(&T, &T) -> bool) -> Vec<T> {
    let mut sorted = Vec::with_capacity(items.len());
    while !items.is_empty() {
        let next = (0..items.len())
            .find(|&i| (0..items.len()).all(|j| i == j || !reads(&items[i], &items[j])))
            .unwrap_or(0);
        sorted.push(items.remove(next));
    }
    sorted
}

/// The part of a statement that a DDL transaction records.
struct AlterationStatement {
    name: ObjectName,
    columns: Vec<Ident>,
    query: Box<Query>,
    materialized: bool,
    statement_type: StatementType,
}

/// Extracts the alteration of an accepted statement, or gives the statement back.
fn as_alteration(stmt: Statement) -> std::result::Result<AlterationStatement, Box<Statement>> {
    match stmt {
        Statement::AlterView {
            name,
            materialized,
            operation: AlterViewOperation::AsQuery { query },
        } => Ok(AlterationStatement {
            name,
            columns: vec![],
            query,
            materialized,
            statement_type: if materialized {
                StatementType::ALTER_MATERIALIZED_VIEW
            } else {
                StatementType::ALTER_VIEW
            },
        }),
        Statement::CreateView {
            or_replace: true,
            materialized: false,
            name,
            columns,
            query,
            ..
        } => Ok(AlterationStatement {
            name,
            columns,
            query,
            materialized: false,
            statement_type: StatementType::CREATE_VIEW,
        }),
        stmt => Err(Box::new(stmt)),
    }
}

/// Whether `stmt` only reads or sets session variables.
fn is_session_statement(stmt: &Statement) -> bool {
    match stmt {
        // `SET database` changes the database.
        Statement::SetVariable { variable, .. } => {
            !variable.real_value().eq_ignore_ascii_case("database")
        }
        Statement::SetTimeZone { .. }
        | Statement::ShowVariable { .. }
        | Statement::ShowTransactionIsolationLevel
        | Statement::SetTransaction { .. } => true,
        _ => false,
    }
}

fn is_alteration(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::AlterView {
            operation: AlterViewOperation::AsQuery { .. },
            ..
        } | Statement::CreateView {
            or_replace: true,
            materialized: false,
            ..
        }
    )
}

/// Whether a DDL transaction accepts `stmt`, transaction control left aside.
fn is_accepted(stmt: &Statement) -> bool {
    match stmt {
        Statement::Explain {
            statement,
            analyze: false,
            ..
        } => is_alteration(statement),
        stmt => is_alteration(stmt) || is_session_statement(stmt),
    }
}

/// The kind of a refused statement, for the message: its first words, never its content.
fn statement_kind(stmt: &Statement) -> String {
    match stmt {
        Statement::Query(_) => "SELECT".to_owned(),
        Statement::Explain { .. } => "this EXPLAIN".to_owned(),
        Statement::CreateView {
            materialized: true, ..
        } => "CREATE MATERIALIZED VIEW".to_owned(),
        Statement::CreateView { .. } => "CREATE VIEW".to_owned(),
        Statement::AlterView { .. } => "this ALTER".to_owned(),
        stmt => StatementType::infer_from_statement(stmt).map_or_else(
            |_| "this statement".to_owned(),
            |t| t.to_string().replace('_', " "),
        ),
    }
}

fn refused_statement(stmt: &Statement) -> RwError {
    let kind = statement_kind(stmt);
    let reason = match stmt {
        Statement::Query(_) => {
            "the new definitions are only applied by COMMIT, and cannot be read before"
        }
        _ => "nothing is executed before COMMIT",
    };
    error(
        PostgresErrorCode::ActiveSqlTransaction,
        format!(
            "{kind} is not supported in a DDL transaction: {reason}. Only ALTER VIEW ... AS, \
             CREATE OR REPLACE VIEW, ALTER MATERIALIZED VIEW ... AS, their EXPLAIN, SET and SHOW \
             of a session variable are."
        ),
    )
}

fn check_session_settings(session: &SessionImpl) -> Result<()> {
    let config = session.config();
    let not_ready = |message: &str| {
        Err(error(
            PostgresErrorCode::ObjectNotInPrerequisiteState,
            message,
        ))
    };
    if !config.alter_in_place() {
        return not_ready(
            "a DDL transaction is applied by the in-place alteration: SET alter_in_place = true \
             first",
        );
    }
    if config.background_ddl() {
        return not_ready(
            "a DDL transaction is not supported with background_ddl: its COMMIT waits for the end \
             of the alteration. SET background_ddl = false first",
        );
    }
    if config.alter_in_place_keep_shadow() {
        return not_ready(
            "a DDL transaction is not supported with alter_in_place_keep_shadow, which applies \
             nothing",
        );
    }
    Ok(())
}

impl DdlTransaction {
    fn new(config_at_begin: SessionConfig, implicit_block: bool) -> Self {
        Self {
            failed: false,
            implicit_block,
            config_at_begin,
            alterations: vec![],
            overrides: CatalogOverrides::default(),
            seen: HashMap::new(),
        }
    }

    pub fn is_failed(&self) -> bool {
        self.failed
    }

    /// What each object reads on the pending catalog.
    fn references(&self, session: &SessionImpl) -> HashMap<ObjectId, HashSet<ObjectId>> {
        let mut references = catalog_references(session);
        for alteration in &self.alterations {
            references.insert(alteration.id(), alteration.dependencies.clone());
        }
        references
    }

    /// Remembers the relations `oids` as they are, or fails if one that the transaction already
    /// saw changed.
    fn see(
        &mut self,
        session: &SessionImpl,
        oids: impl IntoIterator<Item = ObjectId>,
    ) -> Result<()> {
        let db_name = session.database();
        let reader = session.env().catalog_reader().read_guard();
        for oid in oids {
            let now = SeenObject::in_catalog(&reader, &db_name, oid);
            match (self.seen.get(&oid), now) {
                (None, Some(now)) => {
                    self.seen.insert(oid, now);
                }
                (Some(before), now) if now.as_ref() != Some(before) => {
                    return Err(conflict(&before.describe()));
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Fails if an object that the transaction altered or read changed since.
    fn check_unchanged(&self, session: &SessionImpl) -> Result<()> {
        let db_name = session.database();
        let reader = session.env().catalog_reader().read_guard();
        match self
            .seen
            .iter()
            .filter(|(oid, seen)| {
                SeenObject::in_catalog(&reader, &db_name, **oid).as_ref() != Some(seen)
            })
            .map(|(_, seen)| seen.describe())
            .min()
        {
            Some(name) => Err(conflict(&name)),
            None => Ok(()),
        }
    }

    /// Plans the query of a pending alteration on the pending catalog: what it reads, and the new
    /// catalog of the altered object, stored in the pending catalog.
    fn plan(
        &mut self,
        session: &Arc<SessionImpl>,
        target: &PendingTarget,
        query: &Query,
    ) -> Result<HashSet<ObjectId>> {
        let guard = CatalogOverrideGuard::new(session.as_ref(), &self.overrides);
        let dependencies = match target {
            PendingTarget::View { in_place, columns } => {
                let args = HandlerArgs::new(
                    session.clone(),
                    &Statement::Query(Box::new(query.clone())),
                    Arc::from(""),
                )?;
                let (dependencies, fields, query_column_names, _) =
                    plan_view_query(args, columns.clone(), query)?;
                drop(guard);
                self.overrides.views.insert(
                    in_place.id,
                    ViewCatalog {
                        sql: query.to_string(),
                        columns: fields,
                        query_column_names,
                        ..in_place.as_ref().clone()
                    },
                );
                dependencies
            }
            PendingTarget::MaterializedView { in_place, name } => {
                let args = HandlerArgs::new(
                    session.clone(),
                    &Statement::Query(Box::new(query.clone())),
                    Arc::from(""),
                )?;
                let (table, _, dependencies, _) =
                    gen_alter_mv_plan(args, name.clone(), Box::new(query.clone()), in_place)?;
                drop(guard);
                // Back and forth, to get the `_rw_timestamp` column that every table of the
                // catalog has and that a planned one does not.
                let table = TableCatalog::from(table.to_prost());
                self.overrides.tables.insert(
                    in_place.id,
                    Arc::new(TableCatalog {
                        name: in_place.name.clone(),
                        owner: in_place.owner,
                        ..table
                    }),
                );
                dependencies
            }
        };
        Ok(dependencies)
    }

    /// Records an alteration, after planning it on the pending catalog.
    fn alter(&mut self, session: &Arc<SessionImpl>, stmt: AlterationStatement) -> Result<()> {
        let AlterationStatement {
            name,
            columns,
            query,
            materialized,
            ..
        } = stmt;
        let target = if materialized {
            let in_place = fetch_mv_catalog_for_alter(session, &name)?;
            if in_place.name.ends_with(SHADOW_NAME_SUFFIX) {
                return Err(ErrorCode::NotSupported(
                    "altering the shadow of an in-place alteration".to_owned(),
                    "alter the original materialized view instead".to_owned(),
                )
                .into());
            }
            check_no_alter_in_place_in_progress(session, &in_place)?;
            PendingTarget::MaterializedView { in_place, name }
        } else {
            let in_place = fetch_view_for_alter(session, &name).map_err(|e| {
                if stmt.statement_type == StatementType::CREATE_VIEW
                    && view_does_not_exist(session, &name)
                {
                    error(
                        PostgresErrorCode::FeatureNotSupported,
                        format!(
                            "CREATE OR REPLACE VIEW in a DDL transaction only replaces a view that \
                             exists: create \"{name}\" before the transaction"
                        ),
                    )
                } else {
                    e
                }
            })?;
            PendingTarget::View { in_place, columns }
        };
        let mut new = self.clone();
        let dependencies = new.plan(session, &target, &query)?;
        let alteration = PendingAlteration {
            target,
            query,
            dependencies,
        };
        let oid = alteration.id();
        // The definitions in place count too: the new one may not read an object that reads the
        // altered one in place, even if a statement of the transaction changed that.
        let mut references = catalog_references(session);
        for pending in &self.alterations {
            references
                .entry(pending.id())
                .or_default()
                .extend(&pending.dependencies);
        }
        if reaches(&references, alteration.dependencies.iter().copied(), oid) {
            return Err(ErrorCode::NotSupported(
                format!("a new definition of the {} that reads itself", alteration.describe()),
                "the new query reads it directly, or an object that reads it, with its definition in \
                 place or its new one"
                    .to_owned(),
            )
            .into());
        }
        let in_place = match &alteration.target {
            PendingTarget::View { in_place, .. } => SeenObject::view(in_place),
            PendingTarget::MaterializedView { in_place, .. } => SeenObject::table(in_place),
        };
        if let Some(before) = new.seen.get(&oid)
            && *before != in_place
        {
            return Err(conflict(&before.describe()));
        }
        new.seen.insert(oid, in_place);
        new.see(session, alteration.dependencies.iter().copied())?;
        new.alterations.retain(|a| a.id() != oid);
        new.alterations.push(alteration);
        new.refresh_readers(session, oid);
        *self = new;
        Ok(())
    }

    /// Binds again, on the pending catalog, what reads the object `changed` that a statement just
    /// altered: the pending alterations and the simple views in place. One that no longer binds is
    /// not an error, since a later statement may fix it or what it reads: until then a simple view
    /// stands for its last columns. `COMMIT` checks all of them.
    fn refresh_readers(&mut self, session: &Arc<SessionImpl>, changed: ObjectId) {
        let references = self.references(session);
        let in_place_references = catalog_references(session);
        let db_name = session.database();
        let mut readers: Vec<ObjectId> = references
            .iter()
            .filter(|(oid, read)| {
                **oid != changed && reaches(&references, read.iter().copied(), changed)
            })
            .map(|(oid, _)| *oid)
            .collect();
        readers.sort_unstable();
        let readers = sort_by_dependency(readers, |a, b| {
            reaches(&references, references[a].iter().copied(), *b)
        });
        let altered: Vec<Arc<ViewCatalog>> = self
            .alterations
            .iter()
            .filter_map(|a| match &a.target {
                PendingTarget::View { in_place, .. } => Some(in_place.clone()),
                PendingTarget::MaterializedView { .. } => None,
            })
            .collect();
        let altered: Vec<&ViewCatalog> = altered.iter().map(|v| v.as_ref()).collect();
        for oid in readers {
            if let Some(position) = self.alterations.iter().position(|a| a.id() == oid) {
                let PendingAlteration { target, query, .. } = self.alterations[position].clone();
                match self.plan(session, &target, &query) {
                    Ok(dependencies) => self.alterations[position].dependencies = dependencies,
                    Err(_) => {
                        if let PendingTarget::View { in_place, .. } = &target
                            && let Some(view) = self.overrides.views.get_mut(&in_place.id)
                        {
                            *view = opaque_view(view);
                        }
                    }
                }
                continue;
            }
            let view = {
                let reader = session.env().catalog_reader().read_guard();
                reader.get_view_by_id(&db_name, oid.as_raw_id()).ok()
            };
            let Some(view) = view else { continue };
            self.overrides.views.remove(&view.id);
            match refreshed_view(
                session,
                &view,
                &in_place_references,
                &self.overrides,
                &altered,
            ) {
                Ok(None) => {}
                Ok(Some(new)) => {
                    self.overrides.views.insert(view.id, new);
                }
                Err(_) => {
                    self.overrides.views.insert(view.id, opaque_view(&view));
                }
            }
        }
    }

    /// The alterations that change something, as a set for the in-place alteration: a definition
    /// identical to the one in place, that reads the same objects, is left out.
    fn into_set(self, session: &SessionImpl) -> Result<AlterationSet> {
        let in_place_references = catalog_references(session);
        let mut views = vec![];
        let mut materialized_views = vec![];
        for alteration in self.alterations {
            let oid = alteration.id();
            // The recorded dependencies of a materialized view also have what the transaction
            // does not record: functions, secrets.
            let recorded = in_place_references.get(&oid);
            let same_relations = self.seen.keys().filter(|o| **o != oid).all(|o| {
                alteration.dependencies.contains(o)
                    == recorded.is_some_and(|recorded| recorded.contains(o))
            });
            let query = alteration.query.to_string();
            match &alteration.target {
                PendingTarget::View { in_place, .. } => {
                    let unchanged = same_relations
                        && in_place.sql == query
                        && self
                            .overrides
                            .views
                            .get(&in_place.id)
                            .is_some_and(|new| same_columns(&new.columns, &in_place.columns));
                    if !unchanged {
                        views.push(alteration);
                    }
                }
                PendingTarget::MaterializedView { in_place, .. } => {
                    let fields = |table: &TableCatalog| {
                        table
                            .columns
                            .iter()
                            .map(|c| Field::from(&c.column_desc))
                            .collect_vec()
                    };
                    let unchanged = same_relations
                        && matches!(
                            in_place.create_sql_ast()?,
                            Statement::CreateView { query: q, .. } if q.to_string() == query
                        )
                        && self
                            .overrides
                            .tables
                            .get(&in_place.id)
                            .is_some_and(|new| same_columns(&fields(new), &fields(in_place)));
                    if !unchanged {
                        materialized_views.push(alteration);
                    }
                }
            }
        }
        let views = sort_by_dependency(views, |a, b| a.dependencies.contains(&b.id()));
        let mut set = AlterationSet {
            allow_replacement: true,
            ..Default::default()
        };
        for alteration in views.into_iter().chain(materialized_views) {
            let oid = alteration.id();
            let PendingAlteration {
                target,
                query,
                dependencies,
            } = alteration;
            set.new_reads.insert(oid, dependencies);
            match target {
                PendingTarget::View { in_place, columns } => set.views.push(ViewAlteration {
                    view: in_place,
                    columns,
                    query,
                }),
                PendingTarget::MaterializedView { in_place, name } => {
                    set.materialized_views.push(MaterializedViewAlteration {
                        mv: in_place,
                        name,
                        query,
                    });
                }
            }
        }
        Ok(set)
    }

    /// Applies every alteration, or none.
    async fn commit(self, handler_args: HandlerArgs) -> Result<RwPgResponse> {
        let session = handler_args.session.clone();
        if self.alterations.is_empty() {
            return Ok(RwPgResponse::empty_result(StatementType::COMMIT));
        }
        check_session_settings(&session)?;
        self.check_unchanged(&session)?;
        self.check_ownership(&session)?;
        let set = self.into_set(&session)?;
        if set.is_empty() {
            return Ok(RwPgResponse::builder(StatementType::COMMIT)
                .notice("the new definitions are those in place: nothing was changed or recomputed")
                .into());
        }
        Box::pin(alter_set_in_place(handler_args, set, StatementType::COMMIT)).await
    }

    /// The current user may still alter the simple views; the in-place alteration checks the
    /// materialized views itself.
    fn check_ownership(&self, session: &SessionImpl) -> Result<()> {
        for alteration in &self.alterations {
            if let PendingTarget::View { in_place, .. } = &alteration.target {
                let reader = session.env().catalog_reader().read_guard();
                let schema_name = reader
                    .get_schema_by_id(in_place.database_id, in_place.schema_id)?
                    .name();
                drop(reader);
                session.check_privilege_for_drop_alter(&schema_name, in_place.as_ref())?;
            }
        }
        Ok(())
    }
}

/// Whether no view, nor any other relation, has this name.
fn view_does_not_exist(session: &SessionImpl, name: &ObjectName) -> bool {
    matches!(
        session.check_relation_name_duplicated(name.clone(), StatementType::CREATE_VIEW, false),
        Ok(either::Either::Left(()))
    )
}

impl SessionImpl {
    /// Whether a DDL transaction is open, failed or not.
    pub fn in_ddl_transaction(&self) -> bool {
        self.ddl_transaction().lock().is_some()
    }

    /// Opens a DDL transaction.
    pub(super) fn begin_ddl_transaction(&self, implicit_block: bool) {
        let config = self.config().clone();
        *self.ddl_transaction().lock() = Some(DdlTransaction::new(config, implicit_block));
        self.txn_begin_ddl();
    }

    /// Ends the DDL transaction, if one is open, and returns it.
    fn take_ddl_transaction(&self, commit: bool) -> Option<DdlTransaction> {
        let txn = self.ddl_transaction().lock().take()?;
        self.txn_end_ddl(commit);
        Some(txn)
    }

    /// Abandons the DDL transaction, if one is open: nothing was executed.
    fn rollback_ddl_transaction(&self) {
        if let Some(txn) = self.take_ddl_transaction(false) {
            *self.shared_config().write() = txn.config_at_begin;
        }
    }

    /// Puts the DDL transaction, if one is open, in the failed state.
    pub fn fail_ddl_transaction(&self) {
        if let Some(txn) = self.ddl_transaction().lock().as_mut() {
            txn.failed = true;
        }
    }

    /// Opens a DDL transaction for the statements of a simple query without transaction control,
    /// if at least two of them are alterations and all of them are accepted in a transaction.
    pub fn begin_implicit_ddl_block(&self, stmts: &[Statement]) -> bool {
        if !self.config().ddl_transaction()
            || self.txn_is_explicit()
            || stmts.iter().filter(|s| is_alteration(s)).count() < 2
        {
            return false;
        }
        if let Some(stmt) = stmts.iter().find(|s| !is_accepted(s)) {
            self.notice_to_user(format!(
                "the alterations of this query are not one DDL transaction, because it also has \
                 {}: each statement runs on its own, unless BEGIN and COMMIT group them",
                statement_kind(stmt)
            ));
            return false;
        }
        self.begin_ddl_transaction(true);
        true
    }

    /// Abandons the transaction of [`Self::begin_implicit_ddl_block`].
    pub fn rollback_implicit_ddl_block(&self) {
        let open = self
            .ddl_transaction()
            .lock()
            .as_ref()
            .is_some_and(|txn| txn.implicit_block);
        if open {
            self.rollback_ddl_transaction();
        }
    }

    /// Checks a statement parsed, or executed after it was prepared outside of the transaction
    /// (extended protocol), in a DDL transaction: a refused one fails the transaction.
    pub(super) fn check_in_ddl_transaction(&self, stmt: &Statement) -> Result<()> {
        let failed = match self.ddl_transaction().lock().as_ref() {
            None => return Ok(()),
            Some(txn) => txn.failed,
        };
        let ends = matches!(
            stmt,
            Statement::Commit { .. } | Statement::Rollback { .. } | Statement::Abort
        );
        if ends {
            return Ok(());
        }
        if failed {
            return Err(aborted());
        }
        let begins = matches!(
            stmt,
            Statement::Begin { .. } | Statement::StartTransaction { .. }
        );
        if begins || is_accepted(stmt) {
            return Ok(());
        }
        self.fail_ddl_transaction();
        Err(refused_statement(stmt))
    }
}

fn aborted() -> RwError {
    error(
        PostgresErrorCode::InFailedSqlTransaction,
        "current transaction is aborted, commands ignored until end of transaction block: use \
         ROLLBACK",
    )
}

/// Runs a statement in the open DDL transaction of the session.
pub async fn handle_in_ddl_transaction(
    session: Arc<SessionImpl>,
    stmt: Statement,
    sql: Arc<str>,
) -> Result<RwPgResponse> {
    let result = Box::pin(handle_statement(session.clone(), stmt, sql)).await;
    if result.is_err() {
        // No effect after a failed `COMMIT`, which ended the transaction.
        session.fail_ddl_transaction();
    }
    result
}

async fn handle_statement(
    session: Arc<SessionImpl>,
    stmt: Statement,
    sql: Arc<str>,
) -> Result<RwPgResponse> {
    let Some(mut txn) = session.ddl_transaction().lock().clone() else {
        return Err(ErrorCode::InternalError("no DDL transaction is open".to_owned()).into());
    };
    let chain_not_supported = || {
        error(
            PostgresErrorCode::FeatureNotSupported,
            "AND CHAIN is not supported in a DDL transaction",
        )
    };
    match &stmt {
        Statement::Rollback { chain: true } => return Err(chain_not_supported()),
        Statement::Rollback { chain: false } | Statement::Abort => {
            session.rollback_ddl_transaction();
            session.get_cursor_manager().remove_all_query_cursor().await;
            return Ok(RwPgResponse::empty_result(StatementType::ROLLBACK));
        }
        // As in PostgreSQL, committing a failed transaction rolls it back.
        Statement::Commit { .. } if txn.failed => {
            session.rollback_ddl_transaction();
            session.get_cursor_manager().remove_all_query_cursor().await;
            return Ok(RwPgResponse::builder(StatementType::ROLLBACK)
                .notice("the transaction had failed: it was rolled back, nothing was changed")
                .into());
        }
        _ if txn.failed => return Err(aborted()),
        Statement::Commit { chain: true } => return Err(chain_not_supported()),
        _ => {}
    }
    let handler_args = HandlerArgs::new(session.clone(), &stmt, sql)?;
    match stmt {
        Statement::Commit { .. } => {
            // Whatever the outcome, the transaction is over.
            session.take_ddl_transaction(true);
            session.get_cursor_manager().remove_all_query_cursor().await;
            let config_at_begin = txn.config_at_begin.clone();
            let result = Box::pin(txn.commit(handler_args)).await;
            if result.is_err() {
                *session.shared_config().write() = config_at_begin;
            }
            result
        }
        Statement::Begin { .. } | Statement::StartTransaction { .. } => {
            let statement_type = if matches!(stmt, Statement::Begin { .. }) {
                StatementType::BEGIN
            } else {
                StatementType::START_TRANSACTION
            };
            Ok(RwPgResponse::builder(statement_type)
                .notice("there is already a transaction in progress")
                .into())
        }
        Statement::Explain {
            statement,
            analyze: false,
            ..
        } if is_alteration(&statement) => {
            check_session_settings(&session)?;
            if let Ok(alteration) = as_alteration(*statement) {
                txn.alter(&session, alteration)?;
            }
            let set = txn.into_set(&session)?;
            let lines = if set.is_empty() {
                vec!["The new definitions are those in place: nothing to do".to_owned()]
            } else {
                explain_set(handler_args, set).await?
            };
            let rows = lines.into_iter().map(|l| ExplainRow { query_plan: l });
            Ok(RwPgResponse::builder(StatementType::EXPLAIN)
                .rows(rows)
                .into())
        }
        stmt if is_session_statement(&stmt) => match stmt {
            Statement::SetVariable {
                variable, value, ..
            } => {
                if variable.real_value().eq_ignore_ascii_case("search_path")
                    && !txn.alterations.is_empty()
                {
                    return Err(error(
                        PostgresErrorCode::ActiveSqlTransaction,
                        "search_path cannot change after the first alteration of a DDL \
                         transaction: all its definitions are planned again by COMMIT, with one \
                         search path",
                    ));
                }
                variable::handle_set(handler_args, variable, value)
            }
            Statement::SetTimeZone { value, .. } => {
                variable::handle_set_time_zone(handler_args, value)
            }
            Statement::ShowVariable { variable } => variable::handle_show(handler_args, variable),
            Statement::ShowTransactionIsolationLevel => {
                transaction::handle_show_isolation_level(handler_args)
            }
            Statement::SetTransaction {
                modes,
                snapshot,
                session,
            } => transaction::handle_set(handler_args, modes, snapshot, session),
            stmt => Err(refused_statement(&stmt)),
        },
        stmt => match as_alteration(stmt) {
            Ok(alteration) => {
                check_session_settings(&session)?;
                let statement_type = alteration.statement_type;
                txn.alter(&session, alteration)?;
                *session.ddl_transaction().lock() = Some(txn);
                Ok(RwPgResponse::empty_result(statement_type))
            }
            Err(stmt) => Err(refused_statement(&stmt)),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sort_by_dependency() {
        // 1 reads 3, 2 reads 1.
        let reads = [(1, 3), (2, 1)];
        let sorted = sort_by_dependency(vec![2, 1, 0, 3], |a, b| reads.contains(&(*a, *b)));
        assert_eq!(sorted, vec![0, 3, 1, 2]);
    }

    #[test]
    fn test_changed_since_planning() {
        let object = |kind, name: &str, columns: &str| SeenObject {
            kind,
            name: name.to_owned(),
            columns: columns.to_owned(),
            state: String::new(),
        };
        let table = ObjectId::new(1);
        let view = ObjectId::new(2);
        let planned = HashMap::from([
            (table, object("relation", "t", "k")),
            (view, object("view", "a", "k")),
        ]);
        let changed = |now: &HashMap<ObjectId, SeenObject>| {
            changed_since_planning("mv", &planned, now).map(|e| {
                assert!(e.is_serialization_failure());
                e.to_string()
            })
        };

        // Nothing changed: the error of the binder is kept.
        assert_eq!(changed(&planned), None);

        // The table comes before the view that follows its columns.
        let message = changed(&HashMap::from([
            (table, object("relation", "t", "k,v")),
            (view, object("view", "a", "k,v")),
        ]))
        .unwrap();
        assert!(
            message.contains(
                "the columns of \"t\" that the new plan of \"mv\" reads changed since the \
                 statement was planned"
            ),
            "{message}"
        );
        assert!(message.contains("retry the statement"), "{message}");

        // Dropped.
        let message = changed(&HashMap::from([(table, planned[&table].clone())])).unwrap();
        assert!(message.contains("the view \"a\" that"), "{message}");
    }
}
