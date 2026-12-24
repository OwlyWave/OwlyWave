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

use std::collections::{BTreeMap, HashMap, HashSet};

use itertools::Itertools;
use risingwave_backup::error::{BackupError, BackupResult};
use risingwave_backup::meta_snapshot_v2::MetadataV2;
use risingwave_common::system_param::restore_status::RestoreOverride;
use risingwave_common::util::stream_graph_visitor::visit_stream_node_mut;
use risingwave_meta_model::prelude::{
    Connection, Database, Fragment, Object, ObjectDependency, Schema, Sink, Source,
};
use risingwave_meta_model::{
    FragmentId, JobId, ObjectId, SecretRef, SinkId, SourceId, StreamNode, database, fragment,
    object, object_dependency, schema, sink, source,
};
use sea_orm::ActiveValue::Set;
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer};

use super::clone_decisions::{Catalog, ClonePlan, check_paused_sinks, is_internal_sink, template};
use super::clone_registry::sync_dependencies;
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
///     },
///     "public.shared_topic": "keep"
///   },
///   "sinks": {
///     "public.read_sink": {"properties": {"host": "branch-host"}, "rate_limit": 0},
///     "public.fact_sink": "pause",
///     "public.audit_sink": "keep"
///   },
///   "connections": {
///     "public.pg": {"host": "branch-host"},
///     "public.lake": "keep"
///   },
///   "keep_unlisted_sources": true,
///   "pause_unlisted_sinks": true
/// }
/// ```
///
/// A restore as a clone needs a decision for every external object (see `clone_decisions.rs`).
/// `format_encode` gives the schema registry of a source or of a sink (see `clone_registry.rs`).
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloneOverrides {
    /// New connector properties per source (plaintext; a property held by a secret becomes
    /// plaintext). Also applied to the CDC tables created from the source.
    #[serde(default)]
    pub sources: BTreeMap<String, Decision<SourceOverride>>,
    #[serde(default)]
    pub sinks: BTreeMap<String, Decision<SinkOverride>>,
    /// New options per CONNECTION (plaintext), copied to the sources and to the sinks created on
    /// it.
    #[serde(default)]
    pub connections: BTreeMap<String, Decision<BTreeMap<String, String>>>,
    /// Keep every source not listed in `sources` on the system of the parent, except those that
    /// would take something away from the parent.
    #[serde(default)]
    pub keep_unlisted_sources: bool,
    /// Refuse the restore when a `postgres-cdc` source is not listed in `sources`. Always the case
    /// for a clone.
    #[serde(default)]
    pub require_all_postgres_cdc_sources: bool,
    /// Pause (`SINK_RATE_LIMIT = 0`) every sink not listed in `sinks`, except those that write
    /// nothing outside of RisingWave. Refuses the restore if such a sink is not decoupled (it
    /// cannot be paused).
    #[serde(default)]
    pub pause_unlisted_sinks: bool,
    /// What the template says about each object, for the reader of the file. Not used.
    #[serde(default, rename = "objects_of_the_parent")]
    pub _objects_of_the_parent: BTreeMap<String, String>,
}

/// What the clone does with an object of its parent.
#[derive(Debug, Clone)]
pub enum Decision<T> {
    /// `""`, as in the template: still to be decided.
    Undecided,
    /// `"keep"`: it stays on the system of the parent.
    Keep,
    /// `"pause"`: a sink that stays on the system of the parent, and writes nothing until it is
    /// resumed.
    Pause,
    /// An object: the new options.
    Change(T),
}

impl<T> Decision<T> {
    pub fn change(&self) -> Option<&T> {
        match self {
            Decision::Change(change) => Some(change),
            _ => None,
        }
    }
}

impl<'de, T: DeserializeOwned> Deserialize<'de> for Decision<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;

        match serde_json::Value::deserialize(deserializer)? {
            serde_json::Value::String(word) => match word.as_str() {
                "" => Ok(Decision::Undecided),
                "keep" => Ok(Decision::Keep),
                "pause" => Ok(Decision::Pause),
                _ => Err(D::Error::custom(
                    "a decision is \"keep\", \"pause\" or an object with the new options",
                )),
            },
            value => T::deserialize(value)
                .map(Decision::Change)
                .map_err(D::Error::custom),
        }
    }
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
    /// The sink will be resumed on a target of the clone: refuse the restore if it still leads to
    /// the target of the parent, even paused.
    #[serde(default)]
    pub redirected: bool,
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
pub(super) type ObjectNames = HashMap<ObjectId, (String, String)>;

pub(super) fn qualified_names(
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

/// `schema.name`, or `name` alone if the schema is unknown.
pub(super) fn qualified_name(names: &ObjectNames, id: ObjectId, name: &str) -> String {
    match names.get(&id) {
        Some((_, schema)) => format!("{schema}.{name}"),
        None => name.to_owned(),
    }
}

fn catalog_of(metadata: &MetadataV2) -> Catalog<'_> {
    Catalog {
        databases: &metadata.databases,
        schemas: &metadata.schemas,
        objects: &metadata.objects,
        sources: &metadata.sources,
        sinks: &metadata.sinks,
        connections: &metadata.connections,
    }
}

/// Refuses a restore whose overrides cannot be accepted: with `as_clone`, a decision is missing;
/// a redirected object has no schema registry of its own; a sink cannot be paused. On the snapshot,
/// before anything is written; [`apply_clone_overrides`] makes the same decisions.
pub fn check_clone_overrides(
    overrides: &CloneOverrides,
    metadata: &MetadataV2,
    as_clone: bool,
) -> BackupResult<()> {
    let catalog = catalog_of(metadata);
    ClonePlan::new(overrides, &catalog, as_clone)?;
    check_paused_sinks(overrides, &catalog, &metadata.fragments)
}

/// An overrides file to fill in, for the snapshot.
pub fn clone_overrides_template(metadata: &MetadataV2) -> String {
    template(&catalog_of(metadata))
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
pub(super) fn resolve<T: Copy + Into<ObjectId>>(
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
    sink_id: SinkId,
    keys: &[String],
) -> BackupResult<()> {
    let sink = Sink::find_by_id(sink_id)
        .one(txn)
        .await
        .map_err(other)?
        .ok_or_else(|| other(format!("sink {sink_id} not found")))?;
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
    overridden: &HashMap<ConnectorOwner, BTreeMap<String, String>>,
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

/// Applies `overrides` to a restored meta store, in one transaction. Returns one line per object
/// that they change, or that a clone (`as_clone`) keeps on a system of its parent (property names
/// only, never their values).
pub async fn apply_clone_overrides(
    txn: &DatabaseTransaction,
    overrides: &CloneOverrides,
    as_clone: bool,
) -> BackupResult<Vec<RestoreOverride>> {
    let source_models: Vec<source::Model> = Source::find().all(txn).await.map_err(other)?;
    let sinks: Vec<sink::Model> = Sink::find().all(txn).await.map_err(other)?;
    let ClonePlan {
        names,
        sources: source_decisions,
        sinks: sink_decisions,
        connections,
        mut registries,
        own,
        properties: overridden,
        mut kept,
    } = ClonePlan::new(
        overrides,
        &Catalog {
            databases: &Database::find().all(txn).await.map_err(other)?,
            schemas: &Schema::find().all(txn).await.map_err(other)?,
            objects: &Object::find().all(txn).await.map_err(other)?,
            sources: &source_models,
            sinks: &sinks,
            connections: &Connection::find().all(txn).await.map_err(other)?,
        },
        as_clone,
    )?;

    // Connections first: the overrides of the objects add to the options that they inherit.
    let mut report = connections.apply(txn, &source_models, &sinks).await?;

    // Sources.
    if overrides.require_all_postgres_cdc_sources {
        let missing = source_models
            .iter()
            .filter(|s| {
                s.with_properties.0.get("connector").map(String::as_str) == Some("postgres-cdc")
                    && !source_decisions.contains_key(&s.source_id)
            })
            .map(|s| format!("{} (id {})", s.name, s.source_id))
            .collect_vec();
        if !missing.is_empty() {
            return Err(other(format!(
                "postgres-cdc sources without overrides (they would connect to the upstream \
                 database of the backup): {}",
                missing.join(", ")
            )));
        }
    }
    for source in &source_models {
        let source_id = source.source_id;
        let owner = ConnectorOwner::Source(source_id);
        let name = qualified_name(&names, source_id.into(), &source.name);
        let mut changes = vec![];
        if let Some(props) = own.get(&owner) {
            apply_source_props_in_txn(txn, source_id, props.clone(), BTreeMap::new(), true, true)
                .await
                .map_err(meta_err(format!(
                    "cannot override the properties of source `{name}`"
                )))?;
            let cdc_fragments = apply_to_cdc_tables(txn, source_id, props).await?;
            changes.push(props.keys().join(", "));
            changes.push(format!("{cdc_fragments} CDC table fragment(s)"));
        }
        if connections.inherited.contains_key(&owner) {
            changes.push("redirected by its connection".to_owned());
        }
        changes.extend(kept.remove(&ObjectId::from(source_id)));
        changes.extend(registries.report.remove(&owner));
        if changes.is_empty() {
            if !source_decisions.contains_key(&source_id) {
                continue;
            }
            changes.push("unchanged".to_owned());
        }
        report.push(RestoreOverride {
            object_type: "source".to_owned(),
            name,
            id: source_id.as_raw_id(),
            changes,
        });
    }

    // Sinks.
    for sink in &sinks {
        let sink_id = sink.sink_id;
        let owner = ConnectorOwner::Sink(sink_id);
        let name = qualified_name(&names, sink_id.into(), &sink.name);
        let decision = sink_decisions.get(&sink_id);
        let mut changes = vec![];
        if let Some(props) = own.get(&owner) {
            apply_sink_props_in_txn(txn, sink_id, props, false)
                .await
                .map_err(meta_err(format!(
                    "cannot override the properties of sink `{name}`"
                )))?;
            drop_sink_secret_refs(txn, sink_id, &props.keys().cloned().collect_vec()).await?;
            changes.push(props.keys().join(", "));
        }
        if connections.inherited.contains_key(&owner) {
            changes.push("redirected by its connection".to_owned());
        }
        let rate_limit = match decision {
            Some(Decision::Pause) => Some(0),
            Some(Decision::Change(o)) => o.rate_limit,
            Some(_) => None,
            None if overrides.pause_unlisted_sinks && !is_internal_sink(sink) => {
                changes.push("not listed".to_owned());
                Some(0)
            }
            None => None,
        };
        if let Some(rate_limit) = rate_limit {
            apply_sink_rate_limit_in_txn(txn, sink_id, Some(rate_limit))
                .await
                .map_err(meta_err(format!(
                    "cannot set the rate limit of sink `{name}`"
                )))?;
            changes.push(format!("SINK_RATE_LIMIT = {rate_limit}"));
        }
        changes.extend(kept.remove(&ObjectId::from(sink_id)));
        changes.extend(registries.report.remove(&owner));
        if changes.is_empty() {
            if decision.is_none() {
                continue;
            }
            changes.push("unchanged".to_owned());
        }
        report.push(RestoreOverride {
            object_type: "sink".to_owned(),
            name,
            id: sink_id.as_raw_id(),
            changes,
        });
    }

    // The connections that stay on the systems of the parent.
    for connection in Connection::find().all(txn).await.map_err(other)? {
        let id: ObjectId = connection.connection_id.into();
        if let Some(line) = kept.remove(&id) {
            report.push(RestoreOverride {
                object_type: "connection".to_owned(),
                name: qualified_name(&names, id, &connection.name),
                id: id.as_raw_id(),
                changes: vec!["kept".to_owned(), line],
            });
        }
    }

    registries.apply(txn).await?;
    let changed: HashSet<ConnectorOwner> = overridden
        .keys()
        .copied()
        .chain(registries.changed())
        .collect();
    sync_dependencies(txn, changed.iter(), &source_models, &sinks).await?;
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
                "sinks": {"read": {"properties": {"host": "h"}, "rate_limit": 0, "redirected": true},
                          "fact": {},
                          "a": "keep", "b": "pause", "c": ""},
                "connections": {"conn": {"host": "h"}, "d": "keep"},
                "objects_of_the_parent": {"sink a": "postgres, host = h"},
                "require_all_postgres_cdc_sources": true
            }"#,
        )
        .unwrap();
        let source = |name: &str| o.sources[name].change().unwrap();
        assert_eq!(source("public.pg_src").properties["slot.name"], "rw_clone");
        assert!(source("public.pg_src").format_encode.is_empty());
        assert_eq!(source("k").properties.len(), 1);
        assert_eq!(source("k").format_encode["schema.registry"], "http://r");
        let sink = |name: &str| o.sinks[name].change().unwrap();
        assert_eq!(sink("read").rate_limit, Some(0));
        assert!(sink("read").redirected && !sink("fact").redirected);
        assert_eq!(sink("fact").rate_limit, None);
        assert!(sink("fact").properties.is_empty());
        assert!(matches!(o.sinks["a"], Decision::Keep));
        assert!(matches!(o.sinks["b"], Decision::Pause));
        assert!(matches!(o.sinks["c"], Decision::Undecided));
        assert_eq!(o.connections["conn"].change().unwrap()["host"], "h");
        assert!(o.require_all_postgres_cdc_sources);
        assert!(!o.pause_unlisted_sinks && !o.keep_unlisted_sources);
        // A typo must not silently keep the upstream of the backup.
        assert!(CloneOverrides::from_json(r#"{"source": {}}"#).is_err());
        assert!(CloneOverrides::from_json(r#"{"sources": {"s": {"format": {}}}}"#).is_err());
        assert!(CloneOverrides::from_json(r#"{"sinks": {"s": {"rate-limit": 0}}}"#).is_err());
        assert!(CloneOverrides::from_json(r#"{"sinks": {"s": "paused"}}"#).is_err());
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
