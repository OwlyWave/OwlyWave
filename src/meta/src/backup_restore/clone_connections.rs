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

//! The CONNECTION objects that a clone redirects.
//!
//! The options of a connection are copied into the catalog and the fragments of each source and
//! sink created on it, whose definitions only say `connection = <name>`. A restore that redirects
//! a connection rewrites the connection and all these copies, and leaves the definitions as they
//! are: an `ALTER` that plans the object again reads the new options.

use std::collections::{BTreeMap, HashMap, HashSet};

use itertools::Itertools;
use risingwave_backup::error::BackupResult;
use risingwave_common::system_param::restore_status::RestoreOverride;
use risingwave_common::util::stream_graph_visitor::visit_stream_node_mut;
use risingwave_connector::connector_common::PostgresConnection;
use risingwave_connector::source::build_connection;
use risingwave_meta_model::prelude::{Connection, Fragment, ObjectDependency, Sink, Source};
use risingwave_meta_model::{
    ConnectionId, ConnectionParams, FragmentId, ObjectId, Property, SecretRef, StreamNode,
    connection, fragment, object_dependency, sink, source,
};
use risingwave_pb::catalog::PbConnectionParams;
use risingwave_pb::catalog::connection_params::PbConnectionType;
use sea_orm::ActiveValue::Set;
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QuerySelect};

use super::clone_decisions::{Catalog, ConnectionDecisions};
use super::clone_overrides::{Decision, ObjectNames, other, qualified_name};
use super::clone_registry::{Options, SecretRefs, secret_refs_of};
use crate::controller::connector_props::{ConnectorOwner, connector_props_mut};

struct NewConnection {
    name: String,
    params: PbConnectionParams,
    changed: Vec<String>,
    unused_secrets: HashSet<ObjectId>,
}

/// The changes of the connections that a restore makes.
pub(super) struct ConnectionPlan {
    pub decisions: ConnectionDecisions,
    changes: BTreeMap<ConnectionId, NewConnection>,
    /// The new options that the sources and the sinks created on a redirected connection copy.
    pub inherited: HashMap<ConnectorOwner, Options>,
}

/// Replaces the options, held by a secret or not.
fn set_options(options: &mut Options, secret_refs: &mut SecretRefs, new: &Options) {
    for (key, value) in new {
        secret_refs.remove(key);
        options.insert(key.clone(), value.clone());
    }
}

/// Checks the names of the options, without connecting.
fn check_options(params: &PbConnectionParams) -> Result<(), String> {
    let options: Options = params
        .properties
        .clone()
        .into_iter()
        // The values held by the secrets do not matter here.
        .chain((params.secret_refs.keys()).map(|key| (key.clone(), "0".to_owned())))
        .collect();
    let report = |e: risingwave_connector::error::ConnectorError| {
        thiserror_ext::AsReport::to_report_string(&e)
    };
    if params.connection_type() == PbConnectionType::Postgres {
        return PostgresConnection(options).check_options().map_err(report);
    }
    build_connection(params.connection_type(), options)
        .map(|_| ())
        .map_err(report)
}

impl ConnectionPlan {
    /// `own` holds the new options given to the sources and to the sinks themselves.
    pub(super) fn new(
        decisions: ConnectionDecisions,
        catalog: &Catalog<'_>,
        own: &HashMap<ConnectorOwner, Options>,
        names: &ObjectNames,
    ) -> BackupResult<Self> {
        let mut plan = Self {
            decisions,
            changes: BTreeMap::new(),
            inherited: HashMap::new(),
        };
        let connections: HashMap<ConnectionId, (String, PbConnectionParams)> = catalog
            .connections
            .iter()
            .map(|c| {
                let name = qualified_name(names, c.connection_id.into(), &c.name);
                (c.connection_id, (name, c.params.to_protobuf()))
            })
            .collect();
        for (id, decision) in &plan.decisions {
            let Some(new) = decision.change() else {
                continue;
            };
            let (name, present) = &connections[id];
            if present.connection_type() == PbConnectionType::SchemaRegistry {
                return Err(other(format!(
                    "connection `{name}` gives a schema registry, which is only read: say \"keep\", \
                     and give a registry in the `format_encode` of the sources and of the sinks that \
                     need another one"
                )));
            }
            let mut params = present.clone();
            let mut options: Options = params.properties.into_iter().collect();
            let mut secret_refs: SecretRefs = params.secret_refs.into_iter().collect();
            let used = |refs: &SecretRefs| -> HashSet<ObjectId> {
                refs.values().map(|r| r.secret_id.into()).collect()
            };
            let before = used(&secret_refs);
            set_options(&mut options, &mut secret_refs, new);
            let unused_secrets = &before - &used(&secret_refs);
            params.properties = options.into_iter().collect();
            params.secret_refs = secret_refs.into_iter().collect();
            check_options(&params)
                .map_err(|e| other(format!("options of connection `{name}`: {e}")))?;
            plan.changes.insert(
                *id,
                NewConnection {
                    name: name.clone(),
                    params,
                    changed: new.keys().cloned().collect(),
                    unused_secrets,
                },
            );
        }

        let mut conflicts = vec![];
        let users = catalog
            .sources
            .iter()
            .map(|s| {
                (
                    ConnectorOwner::Source(s.source_id),
                    "source",
                    ObjectId::from(s.source_id),
                    &s.name,
                    s.connection_id,
                    &s.with_properties,
                )
            })
            .chain(catalog.sinks.iter().map(|s| {
                (
                    ConnectorOwner::Sink(s.sink_id),
                    "sink",
                    ObjectId::from(s.sink_id),
                    &s.name,
                    s.connection_id,
                    &s.properties,
                )
            }));
        for (owner, kind, id, name, connection_id, properties) in users {
            let Some((connection_id, (connection_name, present))) =
                connection_id.and_then(|id| Some((id, connections.get(&id)?)))
            else {
                continue;
            };
            // A few options may be given both by a Postgres connection and by a sink, which wins.
            let is_shared_option = |key: &str| {
                kind == "sink"
                    && present.connection_type() == PbConnectionType::Postgres
                    && PostgresConnection::SINK_OVERRIDABLE_PROPERTIES.contains(key)
            };
            for key in own.get(&owner).into_iter().flat_map(Options::keys) {
                if (present.properties.contains_key(key) || present.secret_refs.contains_key(key))
                    && !is_shared_option(key)
                {
                    conflicts.push(format!(
                        "{kind} {}: `{key}` comes from connection {connection_name}",
                        qualified_name(names, id, name)
                    ));
                }
            }
            if let Some(Decision::Change(new)) = plan.decisions.get(&connection_id) {
                let new = new
                    .iter()
                    .filter(|(key, _)| {
                        !is_shared_option(key)
                            || properties.0.get(*key) == present.properties.get(*key)
                    })
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect();
                plan.inherited.insert(owner, new);
            }
        }
        if !conflicts.is_empty() {
            return Err(other(format!(
                "options that a CONNECTION sets are changed in the connection, for every object \
                 created on it:\n  {}\nGive them in \"connections\": {{\"<name>\": {{...}}}} \
                 instead.",
                conflicts.iter().sorted().join("\n  ")
            )));
        }
        Ok(plan)
    }

    /// Rewrites the connections and the copies of their options. Returns the lines of the report.
    pub(super) async fn apply(
        &self,
        txn: &DatabaseTransaction,
        sources: &[source::Model],
        sinks: &[sink::Model],
    ) -> BackupResult<Vec<RestoreOverride>> {
        let mut report = vec![];
        for (id, new) in &self.changes {
            Connection::update(connection::ActiveModel {
                connection_id: Set(*id),
                params: Set(ConnectionParams::from(&new.params)),
                ..Default::default()
            })
            .exec(txn)
            .await
            .map_err(other)?;
            if !new.unused_secrets.is_empty() {
                ObjectDependency::delete_many()
                    .filter(
                        object_dependency::Column::Oid
                            .is_in(new.unused_secrets.iter().copied())
                            .and(object_dependency::Column::UsedBy.eq(ObjectId::from(*id))),
                    )
                    .exec(txn)
                    .await
                    .map_err(other)?;
            }
            let users = (sources.iter().filter(|s| s.connection_id == Some(*id))).count()
                + (sinks.iter().filter(|s| s.connection_id == Some(*id))).count();
            report.push(RestoreOverride {
                object_type: "connection".to_owned(),
                name: new.name.clone(),
                id: id.as_raw_id(),
                changes: vec![
                    new.changed.join(", "),
                    format!("{users} source(s) and sink(s) created on it"),
                ],
            });
        }
        if self.inherited.is_empty() {
            return Ok(report);
        }
        for source in sources {
            let Some(new) = self
                .inherited
                .get(&ConnectorOwner::Source(source.source_id))
            else {
                continue;
            };
            let mut options = source.with_properties.0.clone();
            let mut secret_refs = secret_refs_of(&source.secret_ref);
            set_options(&mut options, &mut secret_refs, new);
            Source::update(source::ActiveModel {
                source_id: Set(source.source_id),
                with_properties: Set(Property(options)),
                secret_ref: Set((!secret_refs.is_empty()).then(|| SecretRef::from(secret_refs))),
                ..Default::default()
            })
            .exec(txn)
            .await
            .map_err(other)?;
        }
        for sink in sinks {
            let Some(new) = self.inherited.get(&ConnectorOwner::Sink(sink.sink_id)) else {
                continue;
            };
            let mut options = sink.properties.0.clone();
            let mut secret_refs = secret_refs_of(&sink.secret_ref);
            set_options(&mut options, &mut secret_refs, new);
            Sink::update(sink::ActiveModel {
                sink_id: Set(sink.sink_id),
                properties: Set(Property(options)),
                secret_ref: Set((!secret_refs.is_empty()).then(|| SecretRef::from(secret_refs))),
                ..Default::default()
            })
            .exec(txn)
            .await
            .map_err(other)?;
        }
        self.apply_to_fragments(txn).await?;
        Ok(report)
    }

    /// Every node of every fragment, so that no copy is missed.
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
                    let Some(props) = connector_props_mut(node) else {
                        return;
                    };
                    let Some(new) = self.inherited.get(&props.owner) else {
                        return;
                    };
                    for (key, value) in new {
                        // The backfill of a CDC table has a subset of the options.
                        if props.is_cdc_table
                            && !props.properties.contains_key(key)
                            && !props.secret_refs.contains_key(key)
                        {
                            continue;
                        }
                        props.secret_refs.remove(key);
                        props.properties.insert(key.clone(), value.clone());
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
