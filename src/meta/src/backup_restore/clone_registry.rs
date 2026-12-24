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

//! The schema registries of a restored clone.
//!
//! A source or a sink that the clone keeps as it is still reads the registry of its parent, which
//! is harmless: nothing in RisingWave writes to a registry. One that the clone redirects to
//! another system must have its own registry, given in the `format_encode` object of the overrides
//! file: the restore is refused otherwise.
//!
//! The options of the registry are stored in the FORMAT ... ENCODE clause of the definition, in
//! the catalog and in the nodes of the running fragments. All of them are rewritten, so that a
//! recovery, a rescale or an `ALTER` keeps the registry of the clone. If they came from a
//! CONNECTION, the object is detached from it: the connection itself is left as it is.

use std::collections::{BTreeMap, HashMap, HashSet};

use itertools::Itertools;
use risingwave_backup::error::BackupResult;
use risingwave_common::util::stream_graph_visitor::visit_stream_node_mut;
use risingwave_connector::WithOptionsSecResolved;
use risingwave_connector::source::kafka::REQUIRE_SAVED_OFFSET_KEY;
use risingwave_meta_model::prelude::{Fragment, ObjectDependency, Sink, Source, Table};
use risingwave_meta_model::{
    ConnectionId, FragmentId, ObjectId, SecretId, SinkFormatDesc, SinkId, SourceId, StreamNode,
    StreamSourceInfo, fragment, object_dependency, sink, source, table,
};
use risingwave_pb::secret::PbSecretRef;
use risingwave_sqlparser::ast::{
    CompatibleFormatEncode, FormatEncodeOptions, SqlOption, SqlOptionValue, Statement,
};
use risingwave_sqlparser::parser::Parser;
use sea_orm::ActiveValue::Set;
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect};

use super::clone_overrides::{meta_err, other};
use crate::controller::connector_props::{ConnectorOwner, FormatEncodeMut, connector_props_mut};
use crate::controller::streaming_job::merge_with_options;
use crate::controller::utils::format_with_option_secret_resolved;

pub(super) type Options = BTreeMap<String, String>;
pub(super) type SecretRefs = BTreeMap<String, PbSecretRef>;

/// The options that hold the address of the schemas: a Confluent registry, a file (http, s3), an
/// AWS Glue schema.
const ADDRESS_KEYS: [&str; 3] = ["schema.registry", "schema.location", "aws.glue.schema_arn"];

/// Registry options that do not depend on the address: kept when the clone gives another one. The
/// others (credentials, endpoint) are dropped unless given: they belong to the parent.
const KEPT_KEYS: [&str; 7] = [
    "schema.registry.ca",
    "schema.registry.max.delay.sec",
    "schema.registry.backoff.duration.ms",
    "schema.registry.backoff.factor",
    "schema.registry.retries.max",
    "aws.region",
    "region",
];

/// The other names of the AWS options accepted in FORMAT ... ENCODE (see `AwsAuthProps`).
const AWS_ALIASES: [&str; 14] = [
    "region",
    "s3.region",
    "endpoint_url",
    "endpoint",
    "s3.endpoint",
    "access_key",
    "s3.access.key",
    "secret_key",
    "s3.secret.key",
    "session_token",
    "arn",
    "external_id",
    "profile",
    "aws.profile",
];

/// Properties that do not say which external system is read or written: changing them does not
/// redirect the object.
const NOT_A_REDIRECTION: [&str; 5] = [
    "group.id.prefix",
    REQUIRE_SAVED_OFFSET_KEY,
    // The identity of a source that stays on the same system.
    "client_prefix",
    "consumer.durable_name",
    "subscription.name.prefix",
];

fn is_registry_key(key: &str) -> bool {
    ADDRESS_KEYS.contains(&key)
        // The name strategy changes the subject and the decoding, not the registry.
        || (key.starts_with("schema.registry.") && key != "schema.registry.name.strategy")
        || key.starts_with("aws.")
        || AWS_ALIASES.contains(&key)
}

/// The address without anything that may be a credential (user, password, query of the URL).
pub(super) fn display_address(address: &str) -> String {
    address
        .split(',')
        .map(|url| {
            let url = url.trim();
            let (scheme, rest) = match url.split_once("://") {
                Some((scheme, rest)) => (format!("{scheme}://"), rest),
                None => (String::new(), url),
            };
            let rest = rest.rsplit('@').next().unwrap();
            let rest = rest.split(['?', '#']).next().unwrap();
            format!("{scheme}{rest}")
        })
        .join(",")
}

/// The FORMAT ... ENCODE options of a source or of a sink.
#[derive(Clone, Default)]
struct FormatEncode {
    options: Options,
    secret_refs: SecretRefs,
    connection_id: Option<ConnectionId>,
    schema_location: String,
}

impl FormatEncode {
    fn of_source(info: &StreamSourceInfo) -> Self {
        let info = info.to_protobuf();
        Self {
            options: info.format_encode_options.into_iter().collect(),
            secret_refs: info.format_encode_secret_refs.into_iter().collect(),
            connection_id: info.connection_id,
            schema_location: info.row_schema_location,
        }
    }

    fn of_sink(desc: &SinkFormatDesc) -> Self {
        let desc = desc.to_protobuf();
        Self {
            options: desc.options.into_iter().collect(),
            secret_refs: desc.secret_refs.into_iter().collect(),
            connection_id: desc.connection_id,
            schema_location: String::new(),
        }
    }

    fn has(&self, key: &str) -> bool {
        self.options.contains_key(key) || self.secret_refs.contains_key(key)
    }

    fn registry(&self) -> Option<Registry> {
        if let Some(key) = ADDRESS_KEYS.into_iter().find(|key| self.has(key)) {
            return Some(Registry {
                key: Some(key),
                address: self.options.get(key).cloned(),
            });
        }
        // A source of a version that stored the options with those of the connector.
        (!self.schema_location.is_empty()).then(|| Registry {
            key: None,
            address: Some(self.schema_location.clone()),
        })
    }
}

/// Where a source or a sink reads its schemas.
struct Registry {
    /// `None` for a source created before the options of FORMAT ... ENCODE were stored apart.
    key: Option<&'static str>,
    /// `None` if a secret holds it.
    address: Option<String>,
}

impl Registry {
    fn display(&self) -> String {
        format!(
            "{} = {}",
            self.key.unwrap_or("schema location"),
            match &self.address {
                Some(address) => display_address(address),
                None => "(held by a secret)".to_owned(),
            }
        )
    }
}

/// The properties of `new` that differ from the present ones and may lead to another system.
fn redirecting_properties(
    properties: &Options,
    secret_refs: &SecretRefs,
    new: &Options,
) -> Vec<String> {
    new.iter()
        .filter(|(key, value)| {
            !NOT_A_REDIRECTION.contains(&key.as_str())
                && match properties.get(*key) {
                    Some(present) => present != *value,
                    None => secret_refs.contains_key(*key) || !value.is_empty(),
                }
        })
        .map(|(key, _)| key.clone())
        .collect()
}

/// What the restore does with the registry of an object.
enum Decision {
    /// The options after the restore.
    Change(FormatEncode),
    /// The file gives nothing or repeats the present options.
    Keep,
    /// The object is redirected without a registry of its own.
    Missing,
}

/// Decides what happens to `present`, which reads `registry`. The second value is the line of the
/// report.
fn decide(
    present: &FormatEncode,
    registry: &Registry,
    given: &Options,
    redirected: bool,
) -> Result<(Decision, String), String> {
    if let Some(key) = given.keys().find(|key| !is_registry_key(key)) {
        return Err(format!(
            "`{key}` is not an option of the schema registry (address and credentials)"
        ));
    }
    let given_address = ADDRESS_KEYS
        .into_iter()
        .filter_map(|key| Some((key, given.get(key)?)))
        .at_most_one()
        .map_err(|_| "several schema registries".to_owned())?;
    let Some((given_key, given_address)) = given_address else {
        if redirected {
            return Ok((Decision::Missing, String::new()));
        }
        if given.is_empty() {
            return Ok((
                Decision::Keep,
                format!(
                    "reads the schema registry of the parent ({})",
                    registry.display()
                ),
            ));
        }
        if registry.key.is_none() {
            return Err(old_format_error());
        }
        let mut new = present.clone();
        set_options(&mut new, given);
        return Ok((
            Decision::Change(new),
            format!(
                "reads the schema registry of the parent ({}) with other options: {}",
                registry.display(),
                given.keys().join(", ")
            ),
        ));
    };

    let same_address = registry.address.as_ref() == Some(given_address);
    let unchanged = same_address
        && given.iter().all(|(key, value)| {
            ADDRESS_KEYS.contains(&key.as_str()) || present.options.get(key) == Some(value)
        });
    if unchanged {
        return Ok((
            Decision::Keep,
            format!(
                "reads the schema registry of the parent, as asked ({})",
                registry.display()
            ),
        ));
    }
    let Some(key) = registry.key else {
        return Err(old_format_error());
    };
    if key != given_key {
        return Err(format!(
            "it reads its schemas from `{key}`, the overrides must give `{key}` and not \
             `{given_key}`: the messages are not encoded in the same way"
        ));
    }

    let mut new = present.clone();
    let mut dropped = vec![];
    if !same_address {
        let is_kept = |key: &str| {
            !is_registry_key(key) || KEPT_KEYS.contains(&key) || given.contains_key(key)
        };
        dropped = new
            .options
            .keys()
            .chain(new.secret_refs.keys())
            .filter(|key| !is_kept(key))
            .cloned()
            .collect_vec();
        new.options.retain(|key, _| is_kept(key));
        new.secret_refs.retain(|key, _| is_kept(key));
    }
    set_options(&mut new, given);
    if !new.schema_location.is_empty() {
        new.schema_location.clone_from(given_address);
    }
    let mut line = format!(
        "schema registry {} instead of {}: {}",
        display_address(given_address),
        registry.display(),
        given.keys().join(", ")
    );
    if !dropped.is_empty() {
        line += &format!("; dropped {}", dropped.join(", "));
    }
    if present.connection_id.is_some() {
        line += "; no longer uses its CONNECTION";
    }
    Ok((Decision::Change(new), line))
}

/// Sets the given options in plaintext. The object no longer follows a connection.
fn set_options(new: &mut FormatEncode, given: &Options) {
    for (key, value) in given {
        new.secret_refs.remove(key);
        new.options.insert(key.clone(), value.clone());
    }
    new.connection_id = None;
}

fn old_format_error() -> String {
    "it was created by a version that did not store the FORMAT ... ENCODE options apart, its schema \
     registry cannot be changed by a restore: recreate it before the backup"
        .to_owned()
}

/// The changes of the schema registries that a restore makes.
#[derive(Default)]
pub(super) struct RegistryPlan {
    changes: HashMap<ConnectorOwner, FormatEncode>,
    /// The line of the report of each object that reads a registry.
    pub report: HashMap<ConnectorOwner, String>,
}

impl RegistryPlan {
    /// Refuses the restore if the clone redirects an object without giving its registry.
    /// `new_properties` and `format_encode` hold the options given to each object.
    pub(super) fn new(
        new_properties: &HashMap<ConnectorOwner, Options>,
        format_encode: &HashMap<ConnectorOwner, &Options>,
        sources: &[source::Model],
        sinks: &[sink::Model],
        qualified_name: impl Fn(ObjectId, &str) -> String,
    ) -> BackupResult<Self> {
        let empty = Options::new();
        let mut plan = Self::default();
        let mut missing = vec![];
        let mut handle = |owner: ConnectorOwner,
                          kind: &str,
                          name: String,
                          present: Option<FormatEncode>,
                          properties: &Options,
                          secret_refs: SecretRefs,
                          new_properties: &Options,
                          given: &Options| {
            let present = present.unwrap_or_default();
            let Some(registry) = present.registry() else {
                if given.is_empty() {
                    return Ok(());
                }
                return Err(other(format!(
                    "{kind} `{name}` reads no schema registry: remove its `format_encode`"
                )));
            };
            let redirecting = redirecting_properties(properties, &secret_refs, new_properties);
            let (decision, line) = decide(&present, &registry, given, !redirecting.is_empty())
                .map_err(|e| other(format!("schema registry of {kind} `{name}`: {e}")))?;
            match decision {
                Decision::Change(new) => {
                    plan.changes.insert(owner, new);
                }
                Decision::Keep => {}
                Decision::Missing => {
                    missing.push(format!(
                        "{kind} {name}: {} (redirected by {})",
                        registry.display(),
                        redirecting.join(", ")
                    ));
                    return Ok(());
                }
            }
            plan.report.insert(owner, line);
            Ok(())
        };
        for source in sources {
            let owner = ConnectorOwner::Source(source.source_id);
            handle(
                owner,
                "source",
                qualified_name(source.source_id.into(), &source.name),
                source.source_info.as_ref().map(FormatEncode::of_source),
                &source.with_properties.0,
                secret_refs_of(&source.secret_ref),
                new_properties.get(&owner).unwrap_or(&empty),
                format_encode.get(&owner).copied().unwrap_or(&empty),
            )?;
        }
        for sink in sinks {
            let owner = ConnectorOwner::Sink(sink.sink_id);
            handle(
                owner,
                "sink",
                qualified_name(sink.sink_id.into(), &sink.name),
                sink.sink_format_desc.as_ref().map(FormatEncode::of_sink),
                &sink.properties.0,
                secret_refs_of(&sink.secret_ref),
                new_properties.get(&owner).unwrap_or(&empty),
                format_encode.get(&owner).copied().unwrap_or(&empty),
            )?;
        }
        if !missing.is_empty() {
            missing.sort();
            return Err(other(format!(
                "the clone redirects objects that would still read the schema registry of the \
                 parent:\n  {}\nGive each of them its own registry in the overrides file, for \
                 example \"format_encode\": {{\"schema.registry\": \"http://...\"}} (same option as \
                 above, with its credentials if any). Giving the present address keeps the \
                 registry of the parent on purpose.",
                missing.join("\n  ")
            )));
        }
        Ok(plan)
    }

    /// The objects whose registry changes.
    pub(super) fn changed(&self) -> impl Iterator<Item = ConnectorOwner> + '_ {
        self.changes.keys().copied()
    }

    /// Rewrites the registries in the restored meta store.
    pub(super) async fn apply(&self, txn: &DatabaseTransaction) -> BackupResult<()> {
        if self.changes.is_empty() {
            return Ok(());
        }
        for (owner, new) in &self.changes {
            match owner {
                ConnectorOwner::Source(source_id) => apply_to_source(txn, *source_id, new).await?,
                ConnectorOwner::Sink(sink_id) => apply_to_sink(txn, *sink_id, new).await?,
            }
        }
        self.apply_to_fragments(txn).await
    }

    /// Every node of every fragment, so that no copy is missed: the readers of a shared source
    /// have their own.
    async fn apply_to_fragments(&self, txn: &DatabaseTransaction) -> BackupResult<()> {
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
                let mut stream_node = stream_node.to_protobuf();
                let mut found = false;
                visit_stream_node_mut(&mut stream_node, |node| {
                    if let Some(props) = connector_props_mut(node)
                        && let Some(new) = self.changes.get(&props.owner)
                        && let Some(format_encode) = props.format_encode
                    {
                        new.write_to(format_encode);
                        found = true;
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
        }
        Ok(())
    }
}

impl FormatEncode {
    fn write_to(&self, target: FormatEncodeMut<'_>) {
        *target.options = self.options.clone();
        *target.secret_refs = self.secret_refs.clone();
        *target.connection_id = self.connection_id;
        if let Some(schema_location) = target.schema_location {
            schema_location.clone_from(&self.schema_location);
        }
    }

    /// Rewrites the options of the FORMAT ... ENCODE clause of a definition.
    async fn write_to_clause(
        &self,
        txn: &DatabaseTransaction,
        clause: &mut FormatEncodeOptions,
    ) -> BackupResult<()> {
        clause.row_options.retain(|option| {
            let key = option.name.real_value();
            !matches!(option.value, SqlOptionValue::ConnectionRef(_))
                && (!is_registry_key(&key) || self.has(&key))
        });
        let registry_options = WithOptionsSecResolved::new(
            self.options
                .iter()
                .filter(|(key, _)| is_registry_key(key))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            self.secret_refs
                .iter()
                .filter(|(key, _)| is_registry_key(key))
                .map(|(key, value)| (key.clone(), *value))
                .collect(),
        );
        let options: Vec<SqlOption> = format_with_option_secret_resolved(txn, &registry_options)
            .await
            .map_err(meta_err("cannot write the schema registry".to_owned()))?;
        merge_with_options(&mut clause.row_options, options);
        Ok(())
    }
}

fn parse_definition(definition: &str) -> BackupResult<Statement> {
    Parser::parse_exactly_one(definition)
        .map_err(|e| other(format!("cannot parse a definition of the backup: {e}")))
}

async fn apply_to_source(
    txn: &DatabaseTransaction,
    source_id: SourceId,
    new: &FormatEncode,
) -> BackupResult<()> {
    let source = Source::find_by_id(source_id)
        .one(txn)
        .await
        .map_err(other)?
        .ok_or_else(|| other(format!("source {source_id} not found")))?;
    let mut stmt = parse_definition(&source.definition)?;
    let clause = match &mut stmt {
        Statement::CreateSource { stmt } => &mut stmt.format_encode,
        Statement::CreateTable {
            format_encode: Some(format_encode),
            ..
        } => format_encode,
        _ => {
            return Err(other(format!(
                "source {source_id} has no FORMAT ... ENCODE"
            )));
        }
    };
    let CompatibleFormatEncode::V2(clause) = clause else {
        return Err(other(format!(
            "schema registry of source `{}`: {}",
            source.name,
            old_format_error()
        )));
    };
    new.write_to_clause(txn, clause).await?;
    let definition = stmt.to_string();

    let mut info = source
        .source_info
        .as_ref()
        .map(|info| info.to_protobuf())
        .unwrap_or_default();
    new.write_to(FormatEncodeMut::of_source(&mut info));
    Source::update(source::ActiveModel {
        source_id: Set(source_id),
        source_info: Set(Some(StreamSourceInfo::from(&info))),
        definition: Set(definition.clone()),
        ..Default::default()
    })
    .exec(txn)
    .await
    .map_err(other)?;
    if let Some(table_id) = source.optional_associated_table_id {
        Table::update(table::ActiveModel {
            table_id: Set(table_id),
            definition: Set(definition),
            ..Default::default()
        })
        .exec(txn)
        .await
        .map_err(other)?;
    }
    Ok(())
}

async fn apply_to_sink(
    txn: &DatabaseTransaction,
    sink_id: SinkId,
    new: &FormatEncode,
) -> BackupResult<()> {
    let sink = Sink::find_by_id(sink_id)
        .one(txn)
        .await
        .map_err(other)?
        .ok_or_else(|| other(format!("sink {sink_id} not found")))?;
    let mut stmt = parse_definition(&sink.definition)?;
    let Statement::CreateSink { stmt: create_sink } = &mut stmt else {
        return Err(other(format!(
            "sink {sink_id} has no CREATE SINK definition"
        )));
    };
    let Some(clause) = &mut create_sink.sink_schema else {
        return Err(other(format!(
            "schema registry of sink `{}`: {}",
            sink.name,
            old_format_error()
        )));
    };
    new.write_to_clause(txn, clause).await?;

    let mut desc = sink
        .sink_format_desc
        .as_ref()
        .map(|desc| desc.to_protobuf())
        .unwrap_or_default();
    new.write_to(FormatEncodeMut::of_sink(&mut desc));
    Sink::update(sink::ActiveModel {
        sink_id: Set(sink_id),
        sink_format_desc: Set(Some(SinkFormatDesc::from(&desc))),
        definition: Set(stmt.to_string()),
        ..Default::default()
    })
    .exec(txn)
    .await
    .map_err(other)?;
    Ok(())
}

pub(super) fn secret_refs_of(secret_ref: &Option<risingwave_meta_model::SecretRef>) -> SecretRefs {
    secret_ref
        .as_ref()
        .map(|secret_ref| secret_ref.to_protobuf())
        .unwrap_or_default()
}

/// The secrets and the connections that an object uses.
fn used_objects(
    secret_ref: &Option<risingwave_meta_model::SecretRef>,
    connection_id: Option<ConnectionId>,
    format_encode: Option<FormatEncode>,
) -> HashSet<ObjectId> {
    let format_encode = format_encode.unwrap_or_default();
    let secret_id = |secret_ref: &PbSecretRef| -> SecretId { secret_ref.secret_id };
    secret_refs_of(secret_ref)
        .values()
        .chain(format_encode.secret_refs.values())
        .map(|secret_ref| secret_id(secret_ref).into())
        .chain(connection_id.map(Into::into))
        .chain(format_encode.connection_id.map(Into::into))
        .collect()
}

/// Makes the dependencies of the overridden objects match the secrets and the connections that
/// they use after the overrides, in WITH and in FORMAT ... ENCODE together.
pub(super) async fn sync_dependencies(
    txn: &DatabaseTransaction,
    owners: impl Iterator<Item = &ConnectorOwner>,
    sources: &[source::Model],
    sinks: &[sink::Model],
) -> BackupResult<()> {
    let of_source = |source: &source::Model| {
        used_objects(
            &source.secret_ref,
            source.connection_id,
            source.source_info.as_ref().map(FormatEncode::of_source),
        )
    };
    let of_sink = |sink: &sink::Model| {
        used_objects(
            &sink.secret_ref,
            sink.connection_id,
            sink.sink_format_desc.as_ref().map(FormatEncode::of_sink),
        )
    };
    for owner in owners {
        let (used_by, before, after): (ObjectId, _, _) = match *owner {
            ConnectorOwner::Source(source_id) => {
                let before = sources.iter().find(|s| s.source_id == source_id).unwrap();
                let after = Source::find_by_id(source_id)
                    .one(txn)
                    .await
                    .map_err(other)?
                    .unwrap();
                let used_by = match before.optional_associated_table_id {
                    Some(table_id) => table_id.into(),
                    None => source_id.into(),
                };
                (used_by, of_source(before), of_source(&after))
            }
            ConnectorOwner::Sink(sink_id) => {
                let before = sinks.iter().find(|s| s.sink_id == sink_id).unwrap();
                let after = Sink::find_by_id(sink_id)
                    .one(txn)
                    .await
                    .map_err(other)?
                    .unwrap();
                (sink_id.into(), of_sink(before), of_sink(&after))
            }
        };
        let unused = before.difference(&after).copied().collect_vec();
        if !unused.is_empty() {
            ObjectDependency::delete_many()
                .filter(
                    object_dependency::Column::Oid
                        .is_in(unused)
                        .and(object_dependency::Column::UsedBy.eq(used_by)),
                )
                .exec(txn)
                .await
                .map_err(other)?;
        }
        // The rewrite of the WITH options only knows the secrets of these options: it may have
        // removed one that FORMAT ... ENCODE still uses.
        let recorded: HashSet<ObjectId> = ObjectDependency::find()
            .select_only()
            .column(object_dependency::Column::Oid)
            .filter(object_dependency::Column::UsedBy.eq(used_by))
            .into_tuple::<ObjectId>()
            .all(txn)
            .await
            .map_err(other)?
            .into_iter()
            .collect();
        let lost = before
            .intersection(&after)
            .filter(|oid| !recorded.contains(*oid))
            .map(|oid| object_dependency::ActiveModel {
                oid: Set(*oid),
                used_by: Set(used_by),
                ..Default::default()
            })
            .collect_vec();
        if !lost.is_empty() {
            ObjectDependency::insert_many(lost)
                .exec(txn)
                .await
                .map_err(other)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(pairs: &[(&str, &str)]) -> Options {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn format_encode(pairs: &[(&str, &str)], secrets: &[&str]) -> FormatEncode {
        FormatEncode {
            options: options(pairs),
            secret_refs: secrets
                .iter()
                .map(|key| ((*key).to_owned(), PbSecretRef::default()))
                .collect(),
            ..Default::default()
        }
    }

    fn change(present: &FormatEncode, given: &[(&str, &str)]) -> (FormatEncode, String) {
        let registry = present.registry().unwrap();
        match decide(present, &registry, &options(given), true).unwrap() {
            (Decision::Change(new), line) => (new, line),
            _ => panic!("the registry does not change"),
        }
    }

    #[test]
    fn test_display_address_hides_credentials() {
        for (address, expected) in [
            ("http://sr:8081", "http://sr:8081"),
            (
                "http://u:p@sr:8081,https://u:p%40x@b/c",
                "http://sr:8081,https://b/c",
            ),
            ("http://u:a/b@sr:8081", "http://sr:8081"),
            ("u:p@sr:8081", "sr:8081"),
            ("https://b/f.avsc?X-Amz-Signature=x", "https://b/f.avsc"),
            (
                "arn:aws:glue:us-east-1:1:schema/r/s",
                "arn:aws:glue:us-east-1:1:schema/r/s",
            ),
        ] {
            assert_eq!(display_address(address), expected);
        }
    }

    /// Another address drops the credentials of the parent, in plaintext or in a secret, and keeps
    /// the options that do not depend on the registry.
    #[test]
    fn test_new_address_for_each_kind_of_registry() {
        for (key, credential, kept) in [
            (
                "schema.registry",
                "schema.registry.password",
                "schema.registry.retries.max",
            ),
            (
                "schema.location",
                "aws.credentials.secret_access_key",
                "region",
            ),
            ("aws.glue.schema_arn", "secret_key", "aws.region"),
        ] {
            for in_secret in [false, true] {
                let mut present =
                    format_encode(&[(key, "old"), (kept, "3"), ("message", "m")], &[]);
                if in_secret {
                    present
                        .secret_refs
                        .insert(credential.to_owned(), PbSecretRef::default());
                } else {
                    present
                        .options
                        .insert(credential.to_owned(), "hidden".to_owned());
                }
                let (new, line) = change(&present, &[(key, "new")]);
                assert_eq!(
                    new.options,
                    options(&[(key, "new"), (kept, "3"), ("message", "m")])
                );
                assert!(new.secret_refs.is_empty());
                assert!(line.contains(&format!("dropped {credential}")), "{line}");
                assert!(!line.contains("hidden"), "{line}");

                let (new, line) = change(&present, &[(key, "new"), (credential, "secret-value")]);
                assert_eq!(new.options[credential], "secret-value");
                assert!(new.secret_refs.is_empty());
                assert!(!line.contains("secret-value"), "{line}");
            }
        }
    }

    #[test]
    fn test_address_copy_and_connection() {
        let mut present = format_encode(&[("schema.registry", "http://old")], &[]);
        present.schema_location = "http://old".to_owned();
        present.connection_id = Some(ConnectionId::new(7));
        let (new, line) = change(&present, &[("schema.registry", "http://new")]);
        assert_eq!(new.schema_location, "http://new");
        assert_eq!(new.connection_id, None);
        assert!(line.contains("no longer uses its CONNECTION"), "{line}");

        // An address held by a secret is replaced, and never shown.
        let present = format_encode(&[], &["schema.registry"]);
        assert_eq!(
            present.registry().unwrap().display(),
            "schema.registry = (held by a secret)"
        );
        let (new, _) = change(&present, &[("schema.registry", "http://new")]);
        assert_eq!(new.options["schema.registry"], "http://new");
        assert!(new.secret_refs.is_empty());
    }

    #[test]
    fn test_decisions() {
        let present = format_encode(
            &[
                ("schema.registry", "http://sr"),
                ("schema.registry.username", "u"),
            ],
            &["schema.registry.password"],
        );
        let registry = present.registry().unwrap();
        let decide = |given: &[(&str, &str)], redirected| {
            decide(&present, &registry, &options(given), redirected)
        };
        // Not redirected: kept, with a line in the report.
        let (decision, line) = decide(&[], false).unwrap();
        assert!(matches!(decision, Decision::Keep));
        assert_eq!(
            line,
            "reads the schema registry of the parent (schema.registry = http://sr)"
        );
        // Redirected: the address is required, the credentials alone do not say which registry.
        for given in [&[][..], &[("schema.registry.username", "v")]] {
            assert!(matches!(decide(given, true).unwrap().0, Decision::Missing));
        }
        // The address of the parent is a deliberate choice, its credentials stay.
        let given = [("schema.registry", "http://sr")];
        let (decision, line) = decide(&given, true).unwrap();
        assert!(matches!(decision, Decision::Keep));
        assert!(line.contains("as asked"), "{line}");
        // The same registry with other credentials.
        let given = [
            ("schema.registry", "http://sr"),
            ("schema.registry.password", "p"),
        ];
        let (Decision::Change(new), _) = decide(&given, true).unwrap() else {
            panic!()
        };
        assert_eq!(new.options["schema.registry.username"], "u");
        assert_eq!(new.options["schema.registry.password"], "p");
        assert!(new.secret_refs.is_empty());
        // Mistakes.
        for given in [
            &[("message", "m")][..],
            &[("schema.registry.name.strategy", "record_name_strategy")],
            &[("schema.location", "http://sr/f")],
            &[
                ("schema.registry", "http://a"),
                ("schema.location", "http://b"),
            ],
        ] {
            assert!(decide(given, true).is_err(), "{given:?}");
        }
    }

    #[test]
    fn test_redirecting_properties() {
        let present = options(&[("server", "a"), ("topic", "t")]);
        let secrets = BTreeMap::from([("password".to_owned(), PbSecretRef::default())]);
        let redirecting =
            |new: &[(&str, &str)]| redirecting_properties(&present, &secrets, &options(new));
        assert!(
            redirecting(&[("server", "a"), ("group.id.prefix", "clone"), ("x", "")]).is_empty()
        );
        assert_eq!(redirecting(&[("server", "b"), ("topic", "t")]), ["server"]);
        assert_eq!(redirecting(&[("password", "p")]), ["password"]);
        assert_eq!(redirecting(&[("new", "v")]), ["new"]);
    }
}
