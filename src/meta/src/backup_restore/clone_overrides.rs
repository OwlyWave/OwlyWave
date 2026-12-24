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

//! Connector overrides applied to a restored meta store before the first start of a clone.
//!
//! The catalog of a restored backup still points to the upstream systems of the cluster it was
//! taken from. At its first start, before any `ALTER` is possible, a clone would connect to them:
//! the meta node builds a split enumerator for every source (for a Postgres CDC source of the
//! native engine, it validates the source and may create or alter its publication), and the
//! compute nodes start the sources and the sinks. `pause_on_next_bootstrap` does not prevent
//! this: it only pauses the data flow, the enumerators and the readers are still built. So the
//! clone tool rewrites the connector properties offline, in the restored meta store, exactly as
//! `ALTER SOURCE/SINK ... CONNECTOR WITH` would (catalog, definition, secret dependencies,
//! fragments), without the restriction to the properties alterable on the fly. It can also pause
//! sinks (`SINK_RATE_LIMIT = 0`) before they write anything.

use std::collections::{BTreeMap, HashMap};

use itertools::Itertools;
use risingwave_backup::error::{BackupError, BackupResult};
use risingwave_backup::meta_snapshot_v2::MetadataV2;
use risingwave_common::system_param::restore_status::RestoreOverride;
use risingwave_common::util::stream_graph_visitor::visit_stream_node_mut;
use risingwave_connector::WithPropertiesExt;
use risingwave_meta_model::prelude::{
    Database, Fragment, Object, ObjectDependency, Schema, Sink, Source,
};
use risingwave_meta_model::{
    FragmentId, JobId, ObjectId, SecretRef, SinkId, SourceId, StreamNode, database, fragment,
    object, object_dependency, schema, sink, source,
};
use sea_orm::ActiveValue::Set;
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect};
use serde::Deserialize;

use super::clone_registry::{RegistryPlan, sync_dependencies};
use crate::MetaError;
use crate::controller::connector_props::{ConnectorOwner, connector_props_mut};
use crate::controller::streaming_job::{
    apply_sink_props_in_txn, apply_sink_rate_limit_in_txn, apply_source_props_in_txn,
};

/// The overrides file of `restore-meta --clone-overrides` (JSON).
///
/// Names are `name` (schema `public`), `schema.name` or `database.schema.name`; a name without
/// database must match in exactly one database.
///
/// ```json
/// {
///   "sources": {
///     "public.pg_src": {"hostname": "branch-host", "slot.name": "rw_clone"},
///     "public.kafka_src": {
///       "properties.bootstrap.server": "clone-kafka:9092",
///       "format_encode": {"schema.registry": "http://clone-registry:8081"}
///     }
///   },
///   "sinks": {
///     "public.read_sink": {"properties": {"host": "branch-host"}, "rate_limit": 0},
///     "public.fact_sink": {"rate_limit": 0}
///   },
///   "require_all_postgres_cdc_sources": true,
///   "pause_unlisted_sinks": true
/// }
/// ```
///
/// `format_encode` gives the schema registry of a source or of a sink (see `clone_registry.rs`).
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloneOverrides {
    /// New connector properties per source (plaintext; a property held by a secret becomes
    /// plaintext). Also applied to the CDC tables created from the source.
    #[serde(default)]
    pub sources: BTreeMap<String, SourceOverride>,
    #[serde(default)]
    pub sinks: BTreeMap<String, SinkOverride>,
    /// Refuse the restore when a `postgres-cdc` source is not listed in `sources`.
    #[serde(default)]
    pub require_all_postgres_cdc_sources: bool,
    /// Pause (`SINK_RATE_LIMIT = 0`) every sink not listed in `sinks`, except sinks into
    /// tables. Refuses the restore if such a sink is not decoupled (it cannot be paused).
    #[serde(default)]
    pub pause_unlisted_sinks: bool,
}

#[derive(Debug, Default, Clone, Deserialize)]
pub struct SourceOverride {
    /// New options of the schema registry in FORMAT ... ENCODE (plaintext).
    #[serde(default)]
    pub format_encode: BTreeMap<String, String>,
    /// All the other keys. Their values must be strings.
    #[serde(flatten)]
    pub properties: BTreeMap<String, String>,
}

#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SinkOverride {
    /// New connector properties (plaintext).
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    /// New options of the schema registry in FORMAT ... ENCODE (plaintext).
    #[serde(default)]
    pub format_encode: BTreeMap<String, String>,
    /// New rate limit of the sink; absent keeps the current one. Only decoupled sinks.
    #[serde(default)]
    pub rate_limit: Option<u32>,
}

impl CloneOverrides {
    pub fn from_json(text: &str) -> BackupResult<Self> {
        serde_json::from_str(text)
            .map_err(|e| BackupError::Other(anyhow::anyhow!("invalid clone overrides file: {e}")))
    }

    pub fn load(path: &str) -> BackupResult<Self> {
        let text = std::fs::read_to_string(path).map_err(|e| {
            BackupError::Other(anyhow::anyhow!("cannot read clone overrides {path}: {e}"))
        })?;
        Self::from_json(&text)
    }
}

pub(super) fn other(e: impl std::fmt::Display) -> BackupError {
    BackupError::Other(anyhow::anyhow!("{e}"))
}

pub(super) fn meta_err(context: String) -> impl FnOnce(MetaError) -> BackupError {
    move |e| {
        BackupError::Other(anyhow::anyhow!(
            "{context}: {}",
            thiserror_ext::AsReport::to_report_string(&e)
        ))
    }
}

/// The database and the schema of each object.
type ObjectNames = HashMap<ObjectId, (String, String)>;

fn qualified_names(
    databases: &[database::Model],
    schemas: &[schema::Model],
    objects: &[object::Model],
) -> ObjectNames {
    let databases: HashMap<_, _> = databases.iter().map(|d| (d.database_id, &d.name)).collect();
    let schemas: HashMap<_, _> = schemas.iter().map(|s| (s.schema_id, &s.name)).collect();
    objects
        .iter()
        .filter_map(|o| {
            let database = (*databases.get(&o.database_id?)?).clone();
            let schema = (*schemas.get(&o.schema_id?)?).clone();
            Some((o.oid, (database, schema)))
        })
        .collect()
}

/// Resolves the names of `overrides` and decides what happens to the schema registries, or refuses
/// the restore.
fn plan_registries(
    overrides: &CloneOverrides,
    sources: &[source::Model],
    sinks: &[sink::Model],
    names: &ObjectNames,
) -> BackupResult<RegistryPlan> {
    let mut resolved = HashMap::new();
    let candidates = sources
        .iter()
        .map(|s| (s.source_id, s.name.clone()))
        .collect_vec();
    for name in overrides.sources.keys() {
        let source_id = resolve("source", name, &candidates, names)?;
        resolved.insert(ConnectorOwner::Source(source_id), name);
    }
    let candidates = sinks
        .iter()
        .map(|s| (s.sink_id, s.name.clone()))
        .collect_vec();
    for name in overrides.sinks.keys() {
        let sink_id = resolve("sink", name, &candidates, names)?;
        resolved.insert(ConnectorOwner::Sink(sink_id), name);
    }
    RegistryPlan::new(overrides, &resolved, sources, sinks, |id, name| {
        qualified_name(names, id, name)
    })
}

/// `schema.name`, or `name` alone if the schema is unknown.
fn qualified_name(names: &ObjectNames, id: ObjectId, name: &str) -> String {
    match names.get(&id) {
        Some((_, schema)) => format!("{schema}.{name}"),
        None => name.to_owned(),
    }
}

/// Refuses a restore whose overrides redirect an object without giving its schema registry. On the
/// snapshot, before anything is written; [`apply_clone_overrides`] makes the same decisions.
pub fn check_schema_registries(
    overrides: &CloneOverrides,
    metadata: &MetadataV2,
) -> BackupResult<()> {
    let names = qualified_names(&metadata.databases, &metadata.schemas, &metadata.objects);
    plan_registries(overrides, &metadata.sources, &metadata.sinks, &names).map(|_| ())
}

/// One line of the restore output per changed object, e.g.
/// `sink public.fact_sink (id 12): SINK_RATE_LIMIT = 0`.
pub fn override_report_line(o: &RestoreOverride) -> String {
    format!(
        "{} {} (id {}): {}",
        o.object_type,
        o.name,
        o.id,
        o.changes.join("; ")
    )
}

/// Finds the only object named `name` among `candidates` (object id, name).
fn resolve<T: Copy + Into<ObjectId>>(
    kind: &str,
    name: &str,
    candidates: &[(T, String)],
    names: &ObjectNames,
) -> BackupResult<T> {
    let parts = name.split('.').collect_vec();
    let (database, schema, rel) = match parts.as_slice() {
        [rel] => (None, "public", *rel),
        [schema, rel] => (None, *schema, *rel),
        [database, schema, rel] => (Some(*database), *schema, *rel),
        _ => return Err(other(format!("invalid {kind} name `{name}`"))),
    };
    let found = candidates
        .iter()
        .filter(|(id, n)| {
            n == rel
                && names.get(&(*id).into()).is_some_and(|(d, s)| {
                    s == schema && database.is_none_or(|database| d == database)
                })
        })
        .map(|(id, _)| *id)
        .collect_vec();
    match found.as_slice() {
        [id] => Ok(*id),
        [] => Err(other(format!(
            "{kind} `{name}` not found in the restored catalog"
        ))),
        _ => Err(other(format!(
            "{kind} `{name}` exists in several databases: qualify it with the database"
        ))),
    }
}

/// Replaces the keys of `props` in the connection properties of the CDC tables created from the
/// source (used during their backfill).
async fn apply_to_cdc_tables(
    txn: &DatabaseTransaction,
    source_id: SourceId,
    props: &BTreeMap<String, String>,
) -> BackupResult<usize> {
    let job_ids: Vec<JobId> = ObjectDependency::find()
        .select_only()
        .column(object_dependency::Column::UsedBy)
        .filter(object_dependency::Column::Oid.eq(source_id))
        .into_tuple()
        .all(txn)
        .await
        .map_err(other)?;
    if job_ids.is_empty() {
        return Ok(0);
    }
    let fragments: Vec<(FragmentId, StreamNode)> = Fragment::find()
        .select_only()
        .columns([fragment::Column::FragmentId, fragment::Column::StreamNode])
        .filter(fragment::Column::JobId.is_in(job_ids))
        .into_tuple()
        .all(txn)
        .await
        .map_err(other)?;
    let mut updated = 0;
    for (fragment_id, stream_node) in fragments {
        let mut stream_node = stream_node.to_protobuf();
        let mut found = false;
        visit_stream_node_mut(&mut stream_node, |node| {
            // The other sources that the job reads are not concerned.
            if let Some(node) = connector_props_mut(node)
                && node.is_cdc_table
                && node.owner == ConnectorOwner::Source(source_id)
            {
                for (k, v) in props {
                    if node.properties.contains_key(k) || node.secret_refs.contains_key(k) {
                        node.secret_refs.remove(k);
                        node.properties.insert(k.clone(), v.clone());
                        found = true;
                    }
                }
            }
        });
        if found {
            Fragment::update(fragment::ActiveModel {
                fragment_id: Set(fragment_id),
                stream_node: Set(StreamNode::from(&stream_node)),
                ..Default::default()
            })
            .exec(txn)
            .await
            .map_err(other)?;
            updated += 1;
        }
    }
    Ok(updated)
}

/// A plaintext property replaces a property held by a secret: drop the secret reference from the
/// sink and from its fragments.
async fn drop_sink_secret_refs(
    txn: &DatabaseTransaction,
    sink: &sink::Model,
    keys: &[String],
) -> BackupResult<()> {
    let Some(secret_ref) = &sink.secret_ref else {
        return Ok(());
    };
    let mut refs = secret_ref.to_protobuf();
    if !keys.iter().any(|k| refs.contains_key(k)) {
        return Ok(());
    }
    refs.retain(|k, _| !keys.contains(k));
    Sink::update(sink::ActiveModel {
        sink_id: Set(sink.sink_id),
        secret_ref: Set((!refs.is_empty()).then(|| SecretRef::from(refs.clone()))),
        ..Default::default()
    })
    .exec(txn)
    .await
    .map_err(other)?;
    let fragments: Vec<(FragmentId, StreamNode)> = Fragment::find()
        .select_only()
        .columns([fragment::Column::FragmentId, fragment::Column::StreamNode])
        .filter(fragment::Column::JobId.eq(sink.sink_id.as_job_id()))
        .into_tuple()
        .all(txn)
        .await
        .map_err(other)?;
    for (fragment_id, stream_node) in fragments {
        let mut stream_node = stream_node.to_protobuf();
        let mut found = false;
        visit_stream_node_mut(&mut stream_node, |node| {
            if let Some(props) = connector_props_mut(node)
                && props.owner == ConnectorOwner::Sink(sink.sink_id)
            {
                let before = props.secret_refs.len();
                props.secret_refs.retain(|k, _| !keys.contains(k));
                found |= props.secret_refs.len() != before;
            }
        });
        if found {
            Fragment::update(fragment::ActiveModel {
                fragment_id: Set(fragment_id),
                stream_node: Set(StreamNode::from(&stream_node)),
                ..Default::default()
            })
            .exec(txn)
            .await
            .map_err(other)?;
        }
    }
    Ok(())
}

/// Checks that no node of any fragment keeps the value that an overridden property had in the
/// environment of the backup: an actor built from it would connect to that environment. The
/// restore is refused otherwise.
async fn check_no_fragment_missed(
    txn: &DatabaseTransaction,
    overridden: &HashMap<ConnectorOwner, &BTreeMap<String, String>>,
) -> BackupResult<()> {
    let fragment_ids: Vec<FragmentId> = Fragment::find()
        .select_only()
        .column(fragment::Column::FragmentId)
        .into_tuple()
        .all(txn)
        .await
        .map_err(other)?;
    for ids in fragment_ids.chunks(256) {
        let fragments: Vec<(FragmentId, StreamNode)> = Fragment::find()
            .select_only()
            .columns([fragment::Column::FragmentId, fragment::Column::StreamNode])
            .filter(fragment::Column::FragmentId.is_in(ids.iter().copied()))
            .into_tuple()
            .all(txn)
            .await
            .map_err(other)?;
        for (fragment_id, stream_node) in fragments {
            let mut missed = None;
            visit_stream_node_mut(&mut stream_node.to_protobuf(), |node| {
                if let Some(props) = connector_props_mut(node)
                    && let Some(new) = overridden.get(&props.owner)
                {
                    missed = missed.take().or_else(|| {
                        new.iter()
                            .find(|&(k, v)| {
                                props.secret_refs.contains_key(k)
                                    || match props.properties.get(k) {
                                        Some(value) => value != v,
                                        // A CDC table has only a subset of the properties.
                                        None => !props.is_cdc_table,
                                    }
                            })
                            .map(|(k, _)| (props.owner, k.clone()))
                    });
                }
            });
            if let Some((owner, key)) = missed {
                return Err(other(format!(
                    "fragment {fragment_id} still has the property `{key}` of the backup for \
                     {owner:?}: the clone would connect to the environment of the backup"
                )));
            }
        }
    }
    Ok(())
}

/// Applies `overrides` to a restored meta store, in one transaction. Returns one line per change
/// (property names only, never their values).
pub async fn apply_clone_overrides(
    txn: &DatabaseTransaction,
    overrides: &CloneOverrides,
) -> BackupResult<Vec<RestoreOverride>> {
    let names = qualified_names(
        &Database::find().all(txn).await.map_err(other)?,
        &Schema::find().all(txn).await.map_err(other)?,
        &Object::find().all(txn).await.map_err(other)?,
    );
    let source_models: Vec<source::Model> = Source::find().all(txn).await.map_err(other)?;
    let sinks: Vec<sink::Model> = Sink::find().all(txn).await.map_err(other)?;
    let mut registries = plan_registries(overrides, &source_models, &sinks, &names)?;
    let mut report = vec![];
    let mut overridden = HashMap::new();

    // Sources.
    let sources: Vec<(SourceId, String, Option<String>)> = source_models
        .iter()
        .map(|s| {
            let connector = s.with_properties.0.get_connector();
            (s.source_id, s.name.clone(), connector)
        })
        .collect();
    let source_candidates = sources
        .iter()
        .map(|(id, name, _)| (*id, name.clone()))
        .collect_vec();
    let mut listed_sources = vec![];
    for (name, o) in &overrides.sources {
        let props = &o.properties;
        let source_id = resolve("source", name, &source_candidates, &names)?;
        listed_sources.push(source_id);
        overridden.insert(ConnectorOwner::Source(source_id), props);
        let mut changes = vec![];
        if !props.is_empty() {
            apply_source_props_in_txn(txn, source_id, props.clone(), BTreeMap::new(), true)
                .await
                .map_err(meta_err(format!(
                    "cannot override the properties of source `{name}`"
                )))?;
            let cdc_fragments = apply_to_cdc_tables(txn, source_id, props).await?;
            changes.push(props.keys().join(", "));
            changes.push(format!("{cdc_fragments} CDC table fragment(s)"));
        }
        changes.extend(registries.report.remove(&ConnectorOwner::Source(source_id)));
        if changes.is_empty() {
            changes.push("unchanged".to_owned());
        }
        report.push(RestoreOverride {
            object_type: "source".to_owned(),
            name: name.clone(),
            id: source_id.as_raw_id(),
            changes,
        });
    }
    if overrides.require_all_postgres_cdc_sources {
        let missing = sources
            .iter()
            .filter(|(id, _, connector)| {
                connector.as_deref() == Some("postgres-cdc") && !listed_sources.contains(id)
            })
            .map(|(id, name, _)| format!("{name} (id {id})"))
            .collect_vec();
        if !missing.is_empty() {
            return Err(other(format!(
                "postgres-cdc sources without overrides (they would connect to the upstream \
                 database of the backup): {}",
                missing.join(", ")
            )));
        }
    }

    // Sinks.
    let sink_candidates = sinks
        .iter()
        .map(|s| (s.sink_id, s.name.clone()))
        .collect_vec();
    let mut listed_sinks = vec![];
    for (name, o) in &overrides.sinks {
        let sink_id: SinkId = resolve("sink", name, &sink_candidates, &names)?;
        listed_sinks.push(sink_id);
        overridden.insert(ConnectorOwner::Sink(sink_id), &o.properties);
        let sink = sinks.iter().find(|s| s.sink_id == sink_id).unwrap();
        let mut changes = vec![];
        if !o.properties.is_empty() {
            apply_sink_props_in_txn(txn, sink_id, &o.properties, false)
                .await
                .map_err(meta_err(format!(
                    "cannot override the properties of sink `{name}`"
                )))?;
            drop_sink_secret_refs(txn, sink, &o.properties.keys().cloned().collect_vec()).await?;
            changes.push(o.properties.keys().join(", "));
        }
        if let Some(rate_limit) = o.rate_limit {
            apply_sink_rate_limit_in_txn(txn, sink_id, Some(rate_limit))
                .await
                .map_err(meta_err(format!(
                    "cannot set the rate limit of sink `{name}`"
                )))?;
            changes.push(format!("SINK_RATE_LIMIT = {rate_limit}"));
        }
        changes.extend(registries.report.remove(&ConnectorOwner::Sink(sink_id)));
        if changes.is_empty() {
            changes.push("unchanged".to_owned());
        }
        report.push(RestoreOverride {
            object_type: "sink".to_owned(),
            name: name.clone(),
            id: sink_id.as_raw_id(),
            changes,
        });
    }
    if overrides.pause_unlisted_sinks {
        for sink in &sinks {
            if listed_sinks.contains(&sink.sink_id) || sink.target_table.is_some() {
                continue;
            }
            apply_sink_rate_limit_in_txn(txn, sink.sink_id, Some(0))
                .await
                .map_err(meta_err(format!(
                    "cannot pause sink `{}` (not listed in the overrides)",
                    sink.name
                )))?;
            let mut changes = vec!["not listed".to_owned(), "SINK_RATE_LIMIT = 0".to_owned()];
            changes.extend(
                registries
                    .report
                    .remove(&ConnectorOwner::Sink(sink.sink_id)),
            );
            report.push(RestoreOverride {
                object_type: "sink".to_owned(),
                name: sink.name.clone(),
                id: sink.sink_id.as_raw_id(),
                changes,
            });
        }
    }

    // Schema registries. The objects still in the report are not listed in the file.
    registries.apply(txn).await?;
    sync_dependencies(txn, overridden.keys(), &source_models, &sinks).await?;
    let unlisted = source_models
        .iter()
        .map(|s| {
            let owner = ConnectorOwner::Source(s.source_id);
            (owner, "source", ObjectId::from(s.source_id), &s.name)
        })
        .chain(sinks.iter().map(|s| {
            let owner = ConnectorOwner::Sink(s.sink_id);
            (owner, "sink", ObjectId::from(s.sink_id), &s.name)
        }));
    for (owner, object_type, id, name) in unlisted {
        if let Some(line) = registries.report.remove(&owner) {
            report.push(RestoreOverride {
                object_type: object_type.to_owned(),
                name: qualified_name(&names, id, name),
                id: id.as_raw_id(),
                changes: vec!["not redirected".to_owned(), line],
            });
        }
    }

    check_no_fragment_missed(txn, &overridden).await?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_clone_overrides() {
        let o = CloneOverrides::from_json(
            r#"{
                "sources": {"public.pg_src": {"hostname": "h", "slot.name": "rw_clone"},
                            "k": {"topic": "t", "format_encode": {"schema.registry": "http://r"}}},
                "sinks": {"read": {"properties": {"host": "h"}, "rate_limit": 0}, "fact": {}},
                "require_all_postgres_cdc_sources": true
            }"#,
        )
        .unwrap();
        assert_eq!(
            o.sources["public.pg_src"].properties["slot.name"],
            "rw_clone"
        );
        assert!(o.sources["public.pg_src"].format_encode.is_empty());
        assert_eq!(o.sources["k"].properties.len(), 1);
        assert_eq!(o.sources["k"].format_encode["schema.registry"], "http://r");
        assert_eq!(o.sinks["read"].rate_limit, Some(0));
        assert_eq!(o.sinks["fact"].rate_limit, None);
        assert!(o.sinks["fact"].properties.is_empty());
        assert!(o.require_all_postgres_cdc_sources);
        assert!(!o.pause_unlisted_sinks);
        // A typo must not silently keep the upstream of the backup.
        assert!(CloneOverrides::from_json(r#"{"source": {}}"#).is_err());
        assert!(CloneOverrides::from_json(r#"{"sources": {"s": {"format": {}}}}"#).is_err());
        assert!(CloneOverrides::from_json(r#"{"sinks": {"s": {"rate-limit": 0}}}"#).is_err());
    }

    #[test]
    fn test_resolve_names() {
        let names: HashMap<ObjectId, (String, String)> = [
            (ObjectId::new(1), ("dev".to_owned(), "public".to_owned())),
            (ObjectId::new(2), ("dev".to_owned(), "app".to_owned())),
            (ObjectId::new(3), ("other".to_owned(), "public".to_owned())),
        ]
        .into_iter()
        .collect();
        let candidates = vec![
            (SourceId::new(1), "s".to_owned()),
            (SourceId::new(2), "s".to_owned()),
            (SourceId::new(3), "s".to_owned()),
        ];
        assert_eq!(
            resolve("source", "app.s", &candidates, &names).unwrap(),
            SourceId::new(2)
        );
        assert_eq!(
            resolve("source", "dev.public.s", &candidates, &names).unwrap(),
            SourceId::new(1)
        );
        // `public.s` is in two databases.
        assert!(resolve("source", "s", &candidates, &names).is_err());
        assert!(resolve("source", "public.s", &candidates, &names).is_err());
        assert!(resolve("source", "x", &candidates, &names).is_err());
        assert!(resolve("source", "a.b.c.d", &candidates, &names).is_err());
    }
}
