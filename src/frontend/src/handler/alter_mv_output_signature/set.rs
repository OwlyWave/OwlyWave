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

//! The replacement of several materialized views at once, for a DDL transaction (section 11 of
//! `docs/fork/alter-view-in-place.md`): used when the output signature of one of the materialized
//! views that the transaction alters, or that read a simple view it alters, changes.
//!
//! One catalog transaction gives a new identifier to every materialized view of the set and to
//! every one downstream of an altered object, and the simple views their new definitions. A
//! materialized view that reads a replaced one always moves to the new identifier with it: none
//! is rewired nor kept here, whatever the columns it reads. The objects that cannot move (sinks,
//! subscriptions, readers in other databases) refuse the whole transaction, as do the ones whose
//! definition no longer fits; all of them are listed.

use super::super::alter_mv_in_place::{
    check_no_alter_in_place_in_progress, gen_alter_in_place_plan,
};
use super::super::alter_view_columns::{ReboundView, check_same_relations, rebound_reader_of_view};
use super::super::alter_view_in_place::AlterationSet;
use super::super::create_view::plan_view_query;
use super::*;

/// The planned replacement of a set.
pub(in crate::handler) struct SetReplacement {
    to_replace: Vec<ToReplace>,
    views: Vec<ViewChange>,
    /// What each object reads in place.
    reads: HashMap<ObjectId, HashSet<ObjectId>>,
    /// The materialized views that the set alters.
    altered: HashSet<ObjectId>,
}

/// Plans the replacement of `set`, or returns `None` if no materialized view changes its output
/// signature: the set is then altered in place. The inner error lists everything that makes the
/// replacement impossible.
pub(in crate::handler) async fn plan_set_replacement(
    handler_args: &HandlerArgs,
    set: &AlterationSet,
) -> Result<Option<std::result::Result<SetReplacement, Vec<String>>>> {
    let session = &handler_args.session;
    let Some(database_id) = set
        .views
        .iter()
        .map(|v| v.view.database_id)
        .chain(set.materialized_views.iter().map(|m| m.mv.database_id))
        .next()
    else {
        return Ok(None);
    };
    let altered_views: Vec<&ViewCatalog> = set.views.iter().map(|v| v.view.as_ref()).collect();
    let altered: HashSet<ObjectId> = set
        .materialized_views
        .iter()
        .map(|m| m.mv.id.as_object_id())
        .collect();
    let roots = altered_views
        .iter()
        .map(|v| (v.id.as_object_id(), ReaderKind::SimpleView))
        .chain(
            altered
                .iter()
                .map(|oid| (*oid, ReaderKind::MaterializedView)),
        )
        .collect();
    let descendance = find_descendance_of(session, database_id, roots, &set.new_reads)?;

    let mut replaces_output = false;
    let mut problems: Vec<String> = vec![];
    // The objects whose definition does not bind: their readers are not tried.
    let mut failed: HashSet<ObjectId> = HashSet::new();
    let mut overrides = CatalogOverrides::default();
    let mut to_replace = vec![];
    let mut views = vec![];
    for oid in &descendance.order {
        let reads = set
            .new_reads
            .get(oid)
            .or_else(|| descendance.reads.get(oid));
        if reads.is_some_and(|reads| !reads.is_disjoint(&failed)) {
            failed.insert(*oid);
            continue;
        }
        if let Some(alteration) = set.views.iter().find(|v| v.view.id.as_object_id() == *oid) {
            let guard = CatalogOverrideGuard::new(session, &overrides);
            let planned = plan_view_query(
                handler_args.clone(),
                alteration.columns.clone(),
                &alteration.query,
            );
            drop(guard);
            let (new_reads, columns, query_column_names, bound_catalog) = match planned {
                Ok(planned) => planned,
                Err(e) => {
                    failed.insert(*oid);
                    problems.push(format!(
                        "the new definition of the view \"{}\" cannot be planned: {e}",
                        alteration.view.name
                    ));
                    continue;
                }
            };
            let new = ViewCatalog {
                sql: alteration.query.to_string(),
                columns,
                query_column_names,
                ..alteration.view.as_ref().clone()
            };
            overrides.views.insert(alteration.view.id, new.clone());
            views.push(ViewChange {
                in_place: alteration.view.clone(),
                new,
                new_query: Some(bound_catalog),
                new_reads,
            });
        } else if let Some(view) = descendance
            .simple_views
            .iter()
            .find(|v| v.id.as_object_id() == *oid)
        {
            match rebound_reader_of_view(
                session,
                view,
                &descendance.reads,
                &overrides,
                &altered_views,
            ) {
                Ok(ReboundView {
                    refreshed: new,
                    dependencies,
                }) => {
                    if let Some(new) = &new {
                        overrides.views.insert(view.id, new.clone());
                    }
                    // Sent even if its columns do not change: the meta service checks that no
                    // reader of an altered view is missing.
                    views.push(ViewChange {
                        in_place: view.clone(),
                        new: new.unwrap_or_else(|| view.as_ref().clone()),
                        new_query: None,
                        new_reads: dependencies,
                    });
                }
                Err(e) => {
                    failed.insert(*oid);
                    problems.push(format!(
                        "the view \"{}\" no longer fits what it reads: {e}",
                        view.name
                    ));
                }
            }
        } else if let Some(mv) = descendance
            .views
            .iter()
            .find(|v| v.id.as_object_id() == *oid)
        {
            let alteration = set.materialized_views.iter().find(|m| m.mv.id == mv.id);
            let (name, query) = match alteration {
                Some(m) => (m.name.clone(), m.query.as_ref().clone()),
                None => definition_of(mv)?,
            };
            let schema_name = schema_name_of(session, mv)?;
            check_no_alter_in_place_in_progress(session, mv)?;
            if alteration.is_none()
                && let Err(e) = check_same_relations(
                    session,
                    "materialized view",
                    &mv.name,
                    mv.id.as_object_id(),
                    &query,
                    &altered_views,
                    &descendance.reads,
                )
            {
                failed.insert(*oid);
                problems.push(e);
                continue;
            }
            if !replaces_output {
                let guard = CatalogOverrideGuard::new(session, &overrides);
                let qualified = ObjectName(vec![
                    Ident::from_real_value(&schema_name),
                    Ident::from_real_value(&mv.name),
                ]);
                let plan = gen_alter_in_place_plan(
                    handler_args.clone(),
                    qualified,
                    Box::new(query.clone()),
                )
                .await;
                drop(guard);
                replaces_output = plan.is_ok_and(|plan| plan.diff.changes_output());
            }
            let guard = CatalogOverrideGuard::new(session, &overrides);
            let planned = plan_view_shadow(session, mv, &schema_name, &name, &query);
            drop(guard);
            let planned_reads = match planned {
                Ok((table, _, dependencies, ..)) => {
                    overrides.tables.insert(mv.id, as_view(mv, &table));
                    see_objects(session, dependencies)
                }
                Err(e) => {
                    failed.insert(*oid);
                    problems.push(if alteration.is_some() {
                        format!(
                            "the new definition of the materialized view \"{}\" cannot be \
                             planned: {e}",
                            mv.name
                        )
                    } else {
                        format!(
                            "the materialized view \"{}\", which reads an altered object and is \
                             not altered itself, cannot be planned again: {e}",
                            mv.name
                        )
                    });
                    continue;
                }
            };
            to_replace.push(ToReplace {
                original: mv.clone(),
                schema_name,
                name,
                query,
                indexes: descendance.indexes.get(&mv.id).cloned().unwrap_or_default(),
                planned_reads,
            });
        }
    }
    if !replaces_output {
        return Ok(None);
    }

    problems.extend(descendance.refused.iter().map(|reader| {
        format!(
            "the {reader} reads an altered object, or a materialized view that gets a new \
             identifier, and cannot move to it: drop it first, or keep the output signatures \
             (same columns, types and primary key)"
        )
    }));
    problems.extend(not_owned_message(
        session,
        &set.names(),
        to_replace
            .iter()
            .map(|view| (view.original.as_ref(), view.schema_name.as_str())),
    ));
    for view in &to_replace {
        let guard = CatalogOverrideGuard::new(session, &overrides);
        for index in &view.indexes {
            if let Err(e) = plan_index_shadow(
                session,
                &view.schema_name,
                index,
                overrides.tables[&view.original.id].clone(),
                &shadow_name(&view.original.name),
            ) {
                problems.push(format!(
                    "the index \"{}\" cannot be built on the new definition of \"{}\": {e}",
                    index.name, view.original.name
                ));
            }
        }
        drop(guard);
    }
    if !problems.is_empty() {
        return Ok(Some(Err(problems)));
    }
    Ok(Some(Ok(SetReplacement {
        to_replace,
        views,
        reads: descendance.reads,
        altered,
    })))
}

impl SetReplacement {
    /// What the replacement does to each object, for `EXPLAIN`.
    pub fn explain_lines(&self) -> Vec<String> {
        let mut lines = vec![
            "Replacement: the output signature of a materialized view changes, every \
             materialized view below is rebuilt and gets a new identifier"
                .to_owned(),
        ];
        for view in &self.to_replace {
            let reason = if self.altered.contains(&view.original.id.as_object_id()) {
                "new definition"
            } else {
                "it reads an altered object"
            };
            lines.push(format!(
                "  materialized view \"{}\": rebuilt, {reason}",
                view.original.name
            ));
            lines.extend(view.indexes.iter().map(|index| {
                format!(
                    "  index \"{}\" on \"{}\": rebuilt",
                    index.name, view.original.name
                )
            }));
        }
        for view in &self.views {
            let change = match &view.new_query {
                Some(_) => "new definition",
                None => "bound again",
            };
            lines.push(format!(
                "  view \"{}\": {change}, columns ({})",
                view.in_place.name,
                describe_columns(&view.new.columns)
            ));
        }
        lines
    }

    /// Builds every new materialized view and index, then replaces those in place in one catalog
    /// transaction. `subject` names the altered objects. On failure nothing changes.
    pub async fn run(
        self,
        session: &Arc<SessionImpl>,
        subject: &str,
        statement_type: StatementType,
    ) -> Result<RwPgResponse> {
        tracing::info!(
            altered = subject,
            "replacing the materialized views of a DDL transaction:\n{}",
            self.explain_lines().join("\n")
        );
        delay_alteration_after_planning_for_test(session).await?;
        let mut built: Vec<(Arc<TableCatalog>, ObjectId)> = vec![];
        let result = build_and_replace(
            session,
            &self.to_replace,
            &[],
            vec![],
            &self.views,
            &self.reads,
            &mut built,
        )
        .await;
        let Err(e) = result else {
            return Ok(PgResponse::builder(statement_type)
                .notice(format!(
                    "the output signature of a materialized view changed: {} materialized \
                     view(s) and {} index(es) were rebuilt and have new identifiers, altered \
                     with {subject}",
                    self.to_replace.len(),
                    self.to_replace
                        .iter()
                        .map(|v| v.indexes.len())
                        .sum::<usize>()
                ))
                .into());
        };
        if built.is_empty() {
            return Err(e);
        }
        let detail =
            drop_built_shadows(session, &built, "the altered objects and their readers are")
                .await?;
        Err(refused_by_meta(
            &e,
            "replacing the materialized views by their new definitions",
            format!("{e}\n{detail}"),
        ))
    }
}
