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

//! What a clone does with each external system of its parent.
//!
//! A clone may stay on the sources and the sinks of its parent, but this is decided before it
//! starts: a source cannot be moved afterwards without reading it all again, and a sink that
//! writes into the systems of the parent by mistake is a real damage. So a restore as a clone
//! needs a decision for every external source, sink and connection, and is refused before
//! anything is written if one is missing.
//!
//! This module knows, for each connector, what keeping it does to the parent and which properties
//! say where it reads or writes. A connector that it does not know must be decided by name.

use std::collections::{BTreeMap, HashMap};

use itertools::Itertools;
use risingwave_backup::error::BackupResult;
use risingwave_common::util::stream_graph_visitor::visit_stream_node_mut;
use risingwave_connector::WithPropertiesExt;
use risingwave_connector::source::kafka::REQUIRE_SAVED_OFFSET_KEY;
use risingwave_meta_model::{
    ConnectionId, ObjectId, SinkId, SourceId, connection, database, fragment, object, schema, sink,
    source,
};
use risingwave_pb::catalog::connection_params::PbConnectionType;
use risingwave_pb::stream_plan::PbSinkLogStoreType;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use serde_json::{Value, json};

use super::clone_connections::ConnectionPlan;
use super::clone_overrides::{
    CloneOverrides, Decision, ObjectNames, SinkOverride, SourceOverride, other, qualified_name,
    qualified_names, resolve,
};
use super::clone_registry::{Options, RegistryPlan, SecretRefs, display_address, secret_refs_of};
use crate::controller::connector_props::ConnectorOwner;

/// The rows of the catalog that the decisions are about, from a snapshot or from a meta store.
pub(super) struct Catalog<'a> {
    pub databases: &'a [database::Model],
    pub schemas: &'a [schema::Model],
    pub objects: &'a [object::Model],
    pub sources: &'a [source::Model],
    pub sinks: &'a [sink::Model],
    pub connections: &'a [connection::Model],
}

/// What a source that the clone keeps does to its parent.
enum KeptSource {
    /// It does not leave RisingWave: no decision.
    Internal,
    /// It only reads. The text says what the parent may still notice.
    ReadsOnly(&'static str),
    /// It takes something away from the parent: only accepted by name.
    ByName {
        effect: &'static str,
        /// The properties of which one must change for the clone not to disturb the parent.
        safe: &'static [&'static str],
    },
}

fn kept_source(connector: &str) -> KeptSource {
    use KeptSource::*;
    match connector {
        "datagen" | "nexmark" | "webhook" | "test" => Internal,
        "kafka" => ReadsOnly(
            "it only reads, but reports its offsets under the same consumer group as the parent \
             (monitoring only, `group.id.prefix` gives it another one)",
        ),
        "kinesis" => ReadsOnly("it only reads, but shares the read quota of the shards"),
        "mongodb-cdc"
        | "sqlserver-cdc"
        | "s3"
        | "s3_v2"
        | "gcs"
        | "azblob"
        | "posix_fs"
        | "__for_testing_only_batch_posix_fs"
        | "iceberg"
        | "adbc_snowflake" => ReadsOnly("it only reads"),
        "postgres-cdc" | "citus-cdc" => ByName {
            effect: "it would consume the replication slot of the parent, which loses changes",
            safe: &["slot.name", "hostname", "port"],
        },
        "mysql-cdc" => ByName {
            effect: "it would connect with the `server.id` of the parent: MySQL disconnects one of \
                     the two",
            safe: &["server.id", "hostname", "port"],
        },
        "google_pubsub" => ByName {
            effect: "it would take and acknowledge the messages of the subscription of the parent",
            safe: &[
                "pubsub.subscription",
                "pubsub.project_id",
                "pubsub.emulator_host",
            ],
        },
        "nats" => ByName {
            effect: "it would take and acknowledge the messages of the durable consumer of the \
                     parent",
            safe: &["consumer.durable_name", "server_url", "stream"],
        },
        "mqtt" => ByName {
            effect: "it may connect with the client id of the parent: the broker then disconnects \
                     the parent",
            safe: &["client_prefix", "url"],
        },
        "pulsar" => ByName {
            effect: "it may use the name of an exclusive subscription of the parent: one of the \
                     two is then refused",
            safe: &[
                "subscription.name.prefix",
                "service.url",
                "pulsar.service.url",
                "topic",
                "pulsar.topic",
            ],
        },
        _ => ByName {
            effect: "what it does to the systems of the parent is not known",
            safe: &[],
        },
    }
}

/// Why pausing a sink does not protect the systems of the parent, and the properties of which one
/// must change.
fn pause_is_not_enough(connector: &str) -> Option<(&'static str, &'static [&'static str])> {
    match connector {
        "snowflake_v2" => Some((
            "even paused, it creates the pipe and the MERGE task of the target, and drops the task \
             when it stops",
            &["jdbc.url", "database", "schema", "table.name"],
        )),
        "redshift" => Some((
            "even paused, it runs the periodic COPY and MERGE of the target",
            &["jdbc.url", "schema", "table.name"],
        )),
        "mqtt" => Some((
            "even paused, it may connect with the client id of the parent: the broker then \
             disconnects the parent",
            &["client_prefix", "url"],
        )),
        _ => None,
    }
}

/// The properties that say which external object a source or a sink reads or writes. `None` for an
/// unknown connector.
fn target_keys(connector: &str) -> Option<&'static [&'static str]> {
    Some(match connector {
        "kafka" => &[
            "properties.bootstrap.server",
            "kafka.brokers",
            "topic",
            "kafka.topic",
        ],
        "pulsar" => &["service.url", "pulsar.service.url", "topic", "pulsar.topic"],
        "kinesis" => &[
            "stream",
            "kinesis.stream.name",
            "aws.region",
            "region",
            "kinesis.stream.region",
            "endpoint",
            "kinesis.endpoint",
        ],
        "mqtt" => &["url", "topic"],
        "nats" => &["server_url", "stream", "subject"],
        "google_pubsub" => &[
            "pubsub.project_id",
            "pubsub.subscription",
            "pubsub.topic",
            "pubsub.endpoint",
            "pubsub.emulator_host",
        ],
        "postgres-cdc" | "citus-cdc" | "mysql-cdc" | "sqlserver-cdc" => {
            &["hostname", "port", "database.name"]
        }
        "mongodb-cdc" => &["mongodb.url", "collection.name"],
        "mongodb" => &["mongodb.url", "collection.name"],
        "postgres" => &["host", "port", "database", "schema", "table"],
        "jdbc" => &["jdbc.url", "schema.name", "table.name"],
        "cassandra" => &["cassandra.url", "cassandra.keyspace", "cassandra.table"],
        "sqlserver" => &[
            "sqlserver.host",
            "sqlserver.port",
            "sqlserver.database",
            "sqlserver.schema",
            "sqlserver.table",
        ],
        "redis" => &["redis.url"],
        "clickhouse" => &["clickhouse.url", "clickhouse.database", "clickhouse.table"],
        "doris" => &["doris.url", "doris.database", "doris.table"],
        "starrocks" => &[
            "starrocks.host",
            "starrocks.mysqlport",
            "starrocks.query_port",
            "starrocks.httpport",
            "starrocks.http_port",
            "starrocks.database",
            "starrocks.table",
        ],
        "elasticsearch" | "opensearch" => &["url", "index"],
        "bigquery" => &["bigquery.project", "bigquery.dataset", "bigquery.table"],
        "dynamodb" => &[
            "table",
            "dynamodb.table",
            "aws.region",
            "region",
            "aws.endpoint_url",
            "endpoint_url",
            "endpoint",
        ],
        "deltalake" => &["location"],
        "iceberg" => &[
            "catalog.uri",
            "catalog.name",
            "warehouse.path",
            "database.name",
            "table.name",
            "s3.endpoint",
        ],
        "s3" | "s3_v2" | "snowflake" => &[
            "s3.bucket_name",
            "snowflake.s3_bucket",
            "s3.path",
            "snowflake.s3_path",
            "s3.endpoint_url",
        ],
        "gcs" => &["gcs.bucket_name", "gcs.path"],
        "azblob" => &[
            "azblob.container_name",
            "azblob.path",
            "azblob.endpoint_url",
        ],
        "webhdfs" => &["webhdfs.endpoint", "webhdfs.path"],
        "fs" => &["fs.path"],
        "posix_fs" => &["posix_fs.root"],
        "snowflake_v2" => &["jdbc.url", "database", "schema", "table.name"],
        "redshift" => &["jdbc.url", "schema", "table.name"],
        "http" => &["url"],
        "turbopuffer" => &["base_url", "namespace"],
        "adbc_snowflake" => &[
            "adbc_snowflake.account",
            "adbc_snowflake.host",
            "adbc_snowflake.database",
            "adbc_snowflake.schema",
            "adbc_snowflake.table",
        ],
        _ => return None,
    })
}

/// The name of the connectors that use a type of connection, `None` for a schema registry, which
/// is only read.
fn connection_connector(connection_type: PbConnectionType) -> Option<&'static str> {
    match connection_type {
        PbConnectionType::Kafka => Some("kafka"),
        PbConnectionType::Iceberg => Some("iceberg"),
        PbConnectionType::Elasticsearch => Some("elasticsearch"),
        PbConnectionType::Postgres => Some("postgres"),
        PbConnectionType::SchemaRegistry => None,
        PbConnectionType::Unspecified => Some("unspecified"),
    }
}

pub(super) fn is_internal_sink(sink: &sink::Model) -> bool {
    sink.target_table.is_some()
        || sink
            .properties
            .0
            .get_connector()
            .is_none_or(|connector| connector == "blackhole" || connector == "table")
}

/// Whether `new` changes one of `keys`.
fn changes_any(present: &Options, secret_refs: &SecretRefs, new: &Options, keys: &[&str]) -> bool {
    // Another user or password in a URL does not lead elsewhere.
    let address = |value: &str| match value.starts_with("jdbc:") {
        true => value.to_owned(),
        false => display_address(value),
    };
    keys.iter().any(|key| {
        new.get(*key).is_some_and(|value| {
            secret_refs.contains_key(*key)
                || present.get(*key).map(|v| address(v)) != Some(address(value))
        })
    })
}

/// Whether `new` leads to another external object. For an unknown connector, any change may.
fn redirects(connector: &str, present: &Options, secret_refs: &SecretRefs, new: &Options) -> bool {
    match target_keys(connector) {
        Some(keys) => changes_any(present, secret_refs, new, keys),
        None => !new.is_empty(),
    }
}

/// Where the parent reads or writes, without credentials.
fn present_address(
    connector: &str,
    present: &Options,
    secret_refs: &SecretRefs,
    other_keys: &[&str],
) -> String {
    let address = target_keys(connector)
        .unwrap_or_default()
        .iter()
        .chain(other_keys)
        .unique()
        .filter_map(|key| {
            if secret_refs.contains_key(*key) {
                return Some(format!("{key} = (held by a secret)"));
            }
            let mut value = present.get(*key)?.as_str();
            if value.starts_with("jdbc:") {
                // The options, credentials included, follow the address.
                value = value.split([';', '?']).next().unwrap();
            }
            Some(format!("{key} = {}", display_address(value)))
        })
        .join(", ");
    format!("{connector}, {address}")
}

/// An object without an acceptable decision.
struct Undecided {
    kind: &'static str,
    name: String,
    address: String,
    problem: String,
    /// The value to give in the overrides file.
    example: String,
}

/// Everything that the overrides file and the defaults decide for a clone.
pub(super) struct ClonePlan {
    pub names: ObjectNames,
    pub sources: HashMap<SourceId, Decision<SourceOverride>>,
    pub sinks: HashMap<SinkId, Decision<SinkOverride>>,
    pub connections: ConnectionPlan,
    pub registries: RegistryPlan,
    /// The new properties of each source and sink itself, those of its connection excepted.
    pub own: HashMap<ConnectorOwner, Options>,
    /// With those inherited from the connection.
    pub properties: HashMap<ConnectorOwner, Options>,
    /// What to say about the objects that stay on the systems of the parent.
    pub kept: HashMap<ObjectId, String>,
}

impl ClonePlan {
    /// Resolves the names of `overrides` and makes every decision, or refuses the restore. With
    /// `as_clone`, every external object needs a decision.
    pub(super) fn new(
        overrides: &CloneOverrides,
        catalog: &Catalog<'_>,
        as_clone: bool,
    ) -> BackupResult<Self> {
        let names = qualified_names(catalog.databases, catalog.schemas, catalog.objects);
        let sources = resolve_all(
            "source",
            &overrides.sources,
            &(catalog.sources.iter())
                .map(|s| (s.source_id, s.name.clone()))
                .collect_vec(),
            &names,
        )?;
        let sinks = resolve_all(
            "sink",
            &overrides.sinks,
            &(catalog.sinks.iter())
                .map(|s| (s.sink_id, s.name.clone()))
                .collect_vec(),
            &names,
        )?;
        let connections = resolve_all(
            "connection",
            &overrides.connections,
            &(catalog.connections.iter())
                .map(|c| (c.connection_id, c.name.clone()))
                .collect_vec(),
            &names,
        )?;

        let mut own = HashMap::new();
        for source in catalog.sources {
            let mut properties = sources
                .get(&source.source_id)
                .and_then(Decision::change)
                .map(|o| o.properties.clone())
                .unwrap_or_default();
            // The backup may be older than what the topic of the parent still holds, and the topic
            // of the clone may be shorter: never jump silently.
            if as_clone && source.with_properties.0.is_kafka_connector() {
                properties
                    .entry(REQUIRE_SAVED_OFFSET_KEY.to_owned())
                    .or_insert_with(|| "true".to_owned());
            }
            if !properties.is_empty() {
                own.insert(ConnectorOwner::Source(source.source_id), properties);
            }
        }
        for (sink_id, decision) in &sinks {
            if let Some(o) = decision.change()
                && !o.properties.is_empty()
            {
                own.insert(ConnectorOwner::Sink(*sink_id), o.properties.clone());
            }
        }

        let connections = ConnectionPlan::new(connections, catalog, &own, &names)?;
        let kept = if as_clone {
            check_decisions(
                overrides,
                catalog,
                &names,
                &sources,
                &sinks,
                &connections,
                &own,
            )?
        } else {
            HashMap::new()
        };

        let mut properties = connections.inherited.clone();
        for (owner, new) in &own {
            let all: &mut Options = properties.entry(*owner).or_default();
            all.extend(new.clone());
        }
        let format_encode = sources
            .iter()
            .filter_map(|(id, d)| Some((ConnectorOwner::Source(*id), &d.change()?.format_encode)))
            .chain(sinks.iter().filter_map(|(id, d)| {
                Some((ConnectorOwner::Sink(*id), &d.change()?.format_encode))
            }))
            .collect();
        let registries = RegistryPlan::new(
            &properties,
            &format_encode,
            catalog.sources,
            catalog.sinks,
            |id, name| qualified_name(&names, id, name),
        )?;
        Ok(Self {
            names,
            sources,
            sinks,
            connections,
            registries,
            own,
            properties,
            kept,
        })
    }
}

/// The decision of each listed object, by id.
fn resolve_all<Id, T>(
    kind: &str,
    listed: &BTreeMap<String, Decision<T>>,
    candidates: &[(Id, String)],
    names: &ObjectNames,
) -> BackupResult<HashMap<Id, Decision<T>>>
where
    Id: Copy + Into<ObjectId> + Eq + std::hash::Hash,
    T: Clone,
{
    let mut resolved = HashMap::new();
    for (name, decision) in listed {
        let id = resolve(kind, name, candidates, names)?;
        if resolved.insert(id, decision.clone()).is_some() {
            return Err(other(format!("{kind} `{name}` is listed twice")));
        }
    }
    Ok(resolved)
}

/// Checks that every external object has a decision. Returns what to say about those that stay on
/// the systems of the parent.
fn check_decisions(
    overrides: &CloneOverrides,
    catalog: &Catalog<'_>,
    names: &ObjectNames,
    sources: &HashMap<SourceId, Decision<SourceOverride>>,
    sinks: &HashMap<SinkId, Decision<SinkOverride>>,
    connections: &ConnectionPlan,
    own: &HashMap<ConnectorOwner, Options>,
) -> BackupResult<HashMap<ObjectId, String>> {
    let empty = Options::new();
    let mut kept: HashMap<ObjectId, String> = HashMap::new();
    let mut undecided = vec![];

    for connection in catalog.connections {
        let params = connection.params.to_protobuf();
        let id: ObjectId = connection.connection_id.into();
        let connection_type = params.connection_type();
        let present: Options = params.properties.into_iter().collect();
        let secret_refs: SecretRefs = params.secret_refs.into_iter().collect();
        let Some(connector) = connection_connector(connection_type) else {
            let decided = matches!(
                connections.decisions.get(&connection.connection_id),
                Some(Decision::Keep)
            );
            if decided || overrides.keep_unlisted_sources {
                kept.insert(
                    id,
                    "schema registry of the parent, which is only read".to_owned(),
                );
            } else {
                undecided.push(Undecided {
                    kind: "connection",
                    name: qualified_name(names, id, &connection.name),
                    address: "schema registry".to_owned(),
                    problem: "it is only read".to_owned(),
                    example: "\"keep\"".to_owned(),
                });
            }
            continue;
        };
        let problem = match connections.decisions.get(&connection.connection_id) {
            Some(Decision::Keep) => {
                kept.insert(
                    id,
                    "a sink created on it in the clone writes into the system of the parent"
                        .to_owned(),
                );
                continue;
            }
            Some(Decision::Change(new)) if redirects(connector, &present, &secret_refs, new) => {
                continue;
            }
            Some(Decision::Change(_)) => "its new options still lead to the system of the parent",
            Some(Decision::Pause) => "a connection cannot be paused",
            None | Some(Decision::Undecided) => {
                "a new sink of the clone on it would write into the system of the parent"
            }
        };
        undecided.push(Undecided {
            kind: "connection",
            name: qualified_name(names, id, &connection.name),
            address: present_address(connector, &present, &secret_refs, &[]),
            problem: problem.to_owned(),
            example: change_example(connector, &present, &secret_refs, &[]),
        });
    }

    for source in catalog.sources {
        let Some(connector) = source.with_properties.0.get_connector() else {
            continue;
        };
        let kept_source = kept_source(&connector);
        if matches!(kept_source, KeptSource::Internal) {
            continue;
        }
        let id: ObjectId = source.source_id.into();
        let owner = ConnectorOwner::Source(source.source_id);
        let present = &source.with_properties.0;
        let secret_refs = secret_refs_of(&source.secret_ref);
        let decision = sources.get(&source.source_id);
        let inherits = connections.inherited.contains_key(&owner);
        let new = own.get(&owner).unwrap_or(&empty);
        let is_redirected = redirects(&connector, present, &secret_refs, new);
        let (effect, safe) = match &kept_source {
            KeptSource::ReadsOnly(effect) => (*effect, None),
            KeptSource::ByName { effect, safe } => (*effect, Some(*safe)),
            KeptSource::Internal => unreachable!(),
        };
        let problem = match decision {
            Some(Decision::Pause) => "only a sink can be paused".to_owned(),
            Some(Decision::Keep) if inherits => {
                "its connection is redirected: it cannot stay where it is".to_owned()
            }
            Some(Decision::Keep) => {
                kept.insert(id, format!("kept on the system of the parent: {effect}"));
                continue;
            }
            _ if inherits => continue,
            Some(Decision::Change(_)) if is_redirected && safe.is_none() => continue,
            Some(Decision::Change(_)) => match safe {
                None => {
                    kept.insert(id, format!("kept on the system of the parent: {effect}"));
                    continue;
                }
                // The connector is not known: the user takes the responsibility.
                Some([]) => continue,
                Some(safe) if changes_any(present, &secret_refs, new, safe) => {
                    if !is_redirected {
                        let line = "kept on the system of the parent, with its own identity";
                        kept.insert(id, line.to_owned());
                    }
                    continue;
                }
                Some(_) => format!("with these options, {effect}"),
            },
            None if safe.is_none() && overrides.keep_unlisted_sources => {
                kept.insert(
                    id,
                    format!("not listed, kept on the system of the parent: {effect}"),
                );
                continue;
            }
            None | Some(Decision::Undecided) => format!("if it is kept, {effect}"),
        };
        let safe = safe.unwrap_or_default();
        undecided.push(Undecided {
            kind: "source",
            name: qualified_name(names, id, &source.name),
            address: present_address(&connector, present, &secret_refs, safe),
            problem: match safe.first() {
                Some(option) => {
                    format!("{problem}; `{option}` with a value of its own avoids it")
                }
                None => problem,
            },
            example: change_example(
                &connector,
                present,
                &secret_refs,
                &safe[..safe.len().min(1)],
            ),
        });
    }

    for sink in catalog.sinks {
        if is_internal_sink(sink) {
            continue;
        }
        let connector = sink.properties.0.get_connector().unwrap();
        let id: ObjectId = sink.sink_id.into();
        let owner = ConnectorOwner::Sink(sink.sink_id);
        let present = &sink.properties.0;
        let secret_refs = secret_refs_of(&sink.secret_ref);
        let inherits = connections.inherited.contains_key(&owner);
        let new = own.get(&owner).unwrap_or(&empty);
        let is_redirected = inherits || redirects(&connector, present, &secret_refs, new);
        let not_enough = pause_is_not_enough(&connector)
            .filter(|(_, keys)| !changes_any(present, &secret_refs, new, keys));
        let decision = match sinks.get(&sink.sink_id) {
            None if overrides.pause_unlisted_sinks => &Decision::Pause,
            None => &Decision::Undecided,
            Some(decision) => decision,
        };
        let is_paused = match decision {
            Decision::Pause => true,
            Decision::Change(o) => o.rate_limit == Some(0),
            _ => false,
        };
        let problem = match decision {
            Decision::Keep if inherits => {
                "its connection is redirected: it cannot stay where it is".to_owned()
            }
            Decision::Keep => {
                kept.insert(
                    id,
                    "kept: the clone writes into the target of the parent".to_owned(),
                );
                continue;
            }
            Decision::Change(o) if o.redirected && !is_redirected => {
                "said to be redirected, it still leads to the target of the parent".to_owned()
            }
            _ if (is_paused || is_redirected) && not_enough.is_some() => {
                let (effect, keys) = not_enough.unwrap();
                format!("{effect}: change {}", keys.iter().join(" or "))
            }
            _ if is_paused => {
                if !is_redirected {
                    kept.insert(id, "paused on the target of the parent".to_owned());
                }
                continue;
            }
            _ if is_redirected => continue,
            Decision::Change(_) => {
                "with these options, it would still write into the target of the parent".to_owned()
            }
            _ => "it would write into the target of the parent".to_owned(),
        };
        let example = change_example(&connector, present, &secret_refs, &[]);
        undecided.push(Undecided {
            kind: "sink",
            name: qualified_name(names, id, &sink.name),
            address: present_address(&connector, present, &secret_refs, &[]),
            problem,
            example: match pause_is_not_enough(&connector) {
                Some(_) => format!("{{\"properties\": {example}}}"),
                None => format!("{{\"properties\": {example}}}, or \"pause\""),
            },
        });
    }

    if undecided.is_empty() {
        return Ok(kept);
    }
    let lines = undecided
        .iter()
        .map(|u| {
            format!(
                "{} {} ({}): {}.\n    \"{}s\": {{\"{}\": {}}}",
                u.kind, u.name, u.address, u.problem, u.kind, u.name, u.example
            )
        })
        .join("\n  ");
    Err(other(format!(
        "the clone needs a decision for each external system of its parent before its first start. \
         Without an acceptable one:\n  {lines}\nPut the lines above in the file given to \
         --clone-overrides, with the addresses of the clone. The value \"keep\" leaves an object \
         where it is: a source then does what is said above, a sink writes into the target of the \
         parent. \"keep_unlisted_sources\": true keeps every source that only reads, \
         \"pause_unlisted_sinks\": true pauses every sink that is not listed. \
         --clone-overrides-template prints a file to fill in."
    )))
}

/// The options to give to lead `connector` elsewhere, with the first address that it has now.
fn change_example(
    connector: &str,
    present: &Options,
    secret_refs: &SecretRefs,
    more: &[&str],
) -> String {
    let key = target_keys(connector)
        .unwrap_or_default()
        .iter()
        .find(|key| present.contains_key(**key) || secret_refs.contains_key(**key));
    let options = key
        .into_iter()
        .chain(more)
        .map(|key| format!("\"{key}\": \"...\""))
        .join(", ");
    if options.is_empty() {
        return "{...}".to_owned();
    }
    format!("{{{options}}}")
}

/// Refuses to pause a sink that cannot be: only a sink with a log store keeps its output. On the
/// fragments of the snapshot, all the sinks at once.
pub(super) fn check_paused_sinks(
    overrides: &CloneOverrides,
    catalog: &Catalog<'_>,
    fragments: &[fragment::Model],
) -> BackupResult<()> {
    let names = qualified_names(catalog.databases, catalog.schemas, catalog.objects);
    let listed = resolve_all(
        "sink",
        &overrides.sinks,
        &(catalog.sinks.iter())
            .map(|s| (s.sink_id, s.name.clone()))
            .collect_vec(),
        &names,
    )?;
    let paused: HashMap<SinkId, &sink::Model> = catalog
        .sinks
        .iter()
        .filter(|sink| match listed.get(&sink.sink_id) {
            Some(Decision::Pause) => true,
            Some(Decision::Change(o)) => o.rate_limit.is_some(),
            Some(_) => false,
            None => overrides.pause_unlisted_sinks && !is_internal_sink(sink),
        })
        .map(|sink| (sink.sink_id, sink))
        .collect();
    let mut can_pause: HashMap<SinkId, bool> = HashMap::new();
    for fragment in fragments {
        let sink_id = fragment.job_id.as_sink_id();
        if !paused.contains_key(&sink_id) {
            continue;
        }
        visit_stream_node_mut(&mut fragment.stream_node.to_protobuf(), |node| {
            if let PbNodeBody::Sink(node) = node {
                *can_pause.entry(sink_id).or_insert(true) &=
                    node.log_store_type == PbSinkLogStoreType::KvLogStore as i32;
            }
        });
    }
    let refused = paused
        .iter()
        .filter(|(sink_id, _)| !can_pause.get(*sink_id).copied().unwrap_or(false))
        .map(|(sink_id, sink)| qualified_name(&names, (*sink_id).into(), &sink.name))
        .sorted()
        .collect_vec();
    if refused.is_empty() {
        return Ok(());
    }
    Err(other(format!(
        "these sinks cannot be paused, they are not decoupled (sink_decouple = true) and have no \
         log store to keep their output: {}. Redirect them, or keep them where they are.",
        refused.join(", ")
    )))
}

/// An overrides file to fill in: every external object with an empty decision, and what it does
/// now, without credentials, in `objects_of_the_parent`.
pub(super) fn template(catalog: &Catalog<'_>) -> String {
    let names = qualified_names(catalog.databases, catalog.schemas, catalog.objects);
    let mut decisions: BTreeMap<&str, BTreeMap<String, Value>> =
        ["sources", "sinks", "connections"]
            .into_iter()
            .map(|kind| (kind, BTreeMap::new()))
            .collect();
    let mut present: BTreeMap<String, String> = BTreeMap::new();
    let mut add = |section: &'static str, kind: &str, name: String, line: String| {
        present.insert(format!("{kind} {name}"), line);
        decisions
            .get_mut(section)
            .unwrap()
            .insert(name, Value::String(String::new()));
    };
    for source in catalog.sources {
        let Some(connector) = source.with_properties.0.get_connector() else {
            continue;
        };
        let (effect, safe) = match kept_source(&connector) {
            KeptSource::Internal => continue,
            KeptSource::ReadsOnly(effect) => (effect, &[][..]),
            KeptSource::ByName { effect, safe } => (effect, safe),
        };
        let address = present_address(
            &connector,
            &source.with_properties.0,
            &secret_refs_of(&source.secret_ref),
            safe,
        );
        let name = qualified_name(&names, source.source_id.into(), &source.name);
        add(
            "sources",
            "source",
            name,
            format!("{address}; if it is kept, {effect}"),
        );
    }
    for sink in catalog.sinks.iter().filter(|sink| !is_internal_sink(sink)) {
        let connector = sink.properties.0.get_connector().unwrap();
        let mut line = present_address(
            &connector,
            &sink.properties.0,
            &secret_refs_of(&sink.secret_ref),
            &[],
        );
        if let Some((effect, _)) = pause_is_not_enough(&connector) {
            line += &format!("; {effect}");
        }
        let name = qualified_name(&names, sink.sink_id.into(), &sink.name);
        add("sinks", "sink", name, line);
    }
    for connection in catalog.connections {
        let params = connection.params.to_protobuf();
        let line = match connection_connector(params.connection_type()) {
            Some(connector) => present_address(
                connector,
                &params.properties.into_iter().collect(),
                &params.secret_refs.into_iter().collect(),
                &[],
            ),
            None => "schema registry, only read".to_owned(),
        };
        let name = qualified_name(&names, connection.connection_id.into(), &connection.name);
        add("connections", "connection", name, line);
    }
    serde_json::to_string_pretty(&json!({
        "objects_of_the_parent": present,
        "sources": decisions["sources"],
        "sinks": decisions["sinks"],
        "connections": decisions["connections"],
        "keep_unlisted_sources": false,
        "pause_unlisted_sinks": false,
    }))
    .unwrap()
}

/// The decisions of the connections listed in the overrides file.
pub(super) type ConnectionDecisions = HashMap<ConnectionId, Decision<Options>>;

#[cfg(test)]
mod tests {
    use super::*;

    fn options(pairs: &[(&str, &str)]) -> Options {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn test_redirections() {
        let present = options(&[("host", "parent"), ("table", "t"), ("password", "p")]);
        let none = SecretRefs::new();
        let redirects =
            |new: &[(&str, &str)]| redirects("postgres", &present, &none, &options(new));
        assert!(redirects(&[("host", "clone")]));
        assert!(redirects(&[("table", "t2")]));
        assert!(!redirects(&[("host", "parent")]));
        assert!(!redirects(&[("password", "p2")]));
        assert!(!redirects(&[]));
    }

    #[test]
    fn test_present_address_hides_credentials() {
        for (connector, key, value) in [
            (
                "jdbc",
                "jdbc.url",
                "jdbc:postgresql://h/db?user=u&password=hidden",
            ),
            (
                "jdbc",
                "jdbc.url",
                "jdbc:sqlserver://h;user=u;password=hid@hidden",
            ),
            ("mongodb-cdc", "mongodb.url", "mongodb://u:hidden@h:27017"),
            ("nats", "server_url", "nats://u:hidden@h:4222"),
        ] {
            let present = options(&[(key, value), ("password", "hidden")]);
            let address = present_address(connector, &present, &SecretRefs::new(), &[]);
            assert!(address.contains("//h"), "{address}");
            assert!(!address.contains("hidden"), "{address}");
        }
    }
}
