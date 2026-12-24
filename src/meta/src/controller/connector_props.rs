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

//! Fork: the copies of the connector properties of the sources and of the sinks that the nodes of
//! the streaming fragments embed. A change of these properties (`ALTER ... CONNECTOR WITH`, the
//! overrides of an environment clone) must reach all of them: an actor built from a forgotten copy
//! connects to the previous external system.

use std::collections::BTreeMap;

use risingwave_common::util::stream_graph_visitor::visit_stream_node_mut;
use risingwave_meta_model::{ConnectionId, SinkId, SourceId};
use risingwave_pb::catalog::{PbSinkFormatDesc, PbStreamSourceInfo};
use risingwave_pb::secret::PbSecretRef;
use risingwave_pb::stream_plan::stream_node::PbNodeBody;
use risingwave_pb::stream_plan::{PbSinkDesc, PbStreamNode};

use crate::stream::ConnectorPropsChange;

/// The source or the sink whose properties a node embeds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ConnectorOwner {
    Source(SourceId),
    Sink(SinkId),
}

/// The part of the FORMAT ... ENCODE options of a source or of a sink that says where its schemas
/// are.
pub(crate) struct FormatEncodeMut<'a> {
    pub options: &'a mut BTreeMap<String, String>,
    pub secret_refs: &'a mut BTreeMap<String, PbSecretRef>,
    pub connection_id: &'a mut Option<ConnectionId>,
    /// The second copy of the address, which the readers of a source use (empty for AWS Glue).
    pub schema_location: Option<&'a mut String>,
}

impl<'a> FormatEncodeMut<'a> {
    pub fn of_source(info: &'a mut PbStreamSourceInfo) -> Self {
        Self {
            options: &mut info.format_encode_options,
            secret_refs: &mut info.format_encode_secret_refs,
            connection_id: &mut info.connection_id,
            schema_location: Some(&mut info.row_schema_location),
        }
    }

    pub fn of_sink(desc: &'a mut PbSinkFormatDesc) -> Self {
        Self {
            options: &mut desc.options,
            secret_refs: &mut desc.secret_refs,
            connection_id: &mut desc.connection_id,
            schema_location: None,
        }
    }
}

/// The connector properties embedded in a node.
pub(crate) struct ConnectorPropsMut<'a> {
    pub owner: ConnectorOwner,
    pub properties: &'a mut BTreeMap<String, String>,
    pub secret_refs: &'a mut BTreeMap<String, PbSecretRef>,
    pub rate_limit: Option<&'a mut Option<u32>>,
    /// The FORMAT ... ENCODE options, if the node embeds them.
    pub format_encode: Option<FormatEncodeMut<'a>>,
    /// The backfill of a CDC table: a subset of the properties of its source, completed with those
    /// of the table, which only the overrides of a clone change.
    pub is_cdc_table: bool,
}

fn of_sink<'a>(
    desc: &'a mut Option<PbSinkDesc>,
    rate_limit: Option<&'a mut Option<u32>>,
) -> Option<ConnectorPropsMut<'a>> {
    let desc = desc.as_mut()?;
    Some(ConnectorPropsMut {
        owner: ConnectorOwner::Sink(desc.id),
        properties: &mut desc.properties,
        secret_refs: &mut desc.secret_refs,
        rate_limit,
        format_encode: desc.format_desc.as_mut().map(FormatEncodeMut::of_sink),
        is_cdc_table: false,
    })
}

/// The connector properties embedded in `body`, if any. The unit test of this module fails when a
/// node that carries properties is added to the protocol.
pub(crate) fn connector_props_mut(body: &mut PbNodeBody) -> Option<ConnectorPropsMut<'_>> {
    match body {
        PbNodeBody::Source(node) => {
            let source = node.source_inner.as_mut()?;
            Some(ConnectorPropsMut {
                owner: ConnectorOwner::Source(source.source_id),
                properties: &mut source.with_properties,
                secret_refs: &mut source.secret_refs,
                rate_limit: Some(&mut source.rate_limit),
                format_encode: source.info.as_mut().map(FormatEncodeMut::of_source),
                is_cdc_table: false,
            })
        }
        PbNodeBody::StreamFsFetch(node) => {
            let source = node.node_inner.as_mut()?;
            Some(ConnectorPropsMut {
                owner: ConnectorOwner::Source(source.source_id),
                properties: &mut source.with_properties,
                secret_refs: &mut source.secret_refs,
                rate_limit: Some(&mut source.rate_limit),
                format_encode: source.info.as_mut().map(FormatEncodeMut::of_source),
                is_cdc_table: false,
            })
        }
        PbNodeBody::SourceBackfill(node) => Some(ConnectorPropsMut {
            owner: ConnectorOwner::Source(node.upstream_source_id),
            properties: &mut node.with_properties,
            secret_refs: &mut node.secret_refs,
            rate_limit: Some(&mut node.rate_limit),
            format_encode: node.info.as_mut().map(FormatEncodeMut::of_source),
            is_cdc_table: false,
        }),
        PbNodeBody::StreamCdcScan(node) => {
            let desc = node.cdc_table_desc.as_mut()?;
            Some(ConnectorPropsMut {
                owner: ConnectorOwner::Source(desc.source_id),
                properties: &mut desc.connect_properties,
                secret_refs: &mut desc.secret_refs,
                rate_limit: Some(&mut node.rate_limit),
                format_encode: None,
                is_cdc_table: true,
            })
        }
        PbNodeBody::Sink(node) => of_sink(&mut node.sink_desc, Some(&mut node.rate_limit)),
        PbNodeBody::IcebergWithPkIndexWriter(node) => of_sink(&mut node.sink_desc, None),
        PbNodeBody::IcebergWithPkIndexPositionDeleteMerger(node) => {
            of_sink(&mut node.sink_desc, None)
        }
        PbNodeBody::CompactionResolver(node) => of_sink(&mut node.sink_desc, None),
        _ => None,
    }
}

impl ConnectorPropsChange {
    /// Applies the change to the copies of the properties in `nodes`, as the catalog does to its
    /// own nodes.
    pub(crate) fn apply_to_nodes(&self, nodes: &mut PbStreamNode) {
        visit_stream_node_mut(nodes, |body| {
            let Some(node) = connector_props_mut(body) else {
                return;
            };
            if node.is_cdc_table {
                return;
            }
            match node.owner {
                ConnectorOwner::Source(source_id) => {
                    if let Some(options) = self.sources.get(&source_id) {
                        *node.properties = options.as_plaintext().clone();
                        *node.secret_refs = options.as_secret().clone();
                    }
                }
                ConnectorOwner::Sink(sink_id) => {
                    if let Some(props) = self.props.get(&sink_id.as_object_id()) {
                        node.properties.extend(props.clone());
                    }
                }
            }
        });
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::{BTreeSet, HashMap, HashSet};
    use std::path::Path;

    use risingwave_pb::plan_common::PbExternalTableDesc;
    use risingwave_pb::stream_plan::{
        PbCompactionResolverNode, PbIcebergWithPkIndexPositionDeleteMergerNode,
        PbIcebergWithPkIndexWriterNode, PbSinkNode, PbSourceBackfillNode, PbSourceNode,
        PbStreamCdcScanNode, PbStreamFsFetch, PbStreamFsFetchNode, PbStreamSource,
    };

    use super::*;

    #[derive(Default)]
    struct Message {
        /// The full names of the types of its fields.
        field_types: Vec<String>,
        has_string_map: bool,
    }

    /// The messages of a proto file, by `package.Message` (nested messages without their parent).
    fn parse_proto(text: &str, messages: &mut HashMap<String, Message>) {
        let text: String = text
            .lines()
            .map(|line| line.split("//").next().unwrap())
            .collect::<Vec<_>>()
            .join(" ");
        let mut package = String::new();
        // The enclosing blocks: the name of a message, `None` for the others.
        let mut blocks: Vec<Option<String>> = vec![];
        let mut statement = String::new();
        for c in text.chars() {
            match c {
                '{' => {
                    let mut words = statement.split_whitespace();
                    blocks.push(match words.next() {
                        Some("message") => Some(format!("{package}.{}", words.next().unwrap())),
                        // The fields of a `oneof` are those of the message.
                        Some("oneof") => blocks.last().cloned().flatten(),
                        _ => None,
                    });
                    if let Some(Some(name)) = blocks.last() {
                        messages.entry(name.clone()).or_default();
                    }
                    statement.clear();
                }
                '}' => {
                    blocks.pop();
                    statement.clear();
                }
                ';' => {
                    let field = std::mem::take(&mut statement);
                    let field = field.trim();
                    if let Some(name) = field.strip_prefix("package ") {
                        package = name.trim().to_owned();
                    } else if let Some(Some(message)) = blocks.last()
                        && !field.starts_with("reserved")
                        && field.contains('=')
                    {
                        let message = messages.get_mut(message).unwrap();
                        let ty = if let Some(map) = field.strip_prefix("map<") {
                            let ty = map.split(['>', ',']).nth(1).unwrap().trim();
                            message.has_string_map |= map.starts_with("string")
                                && ["string", "secret.SecretRef"].contains(&ty);
                            ty
                        } else {
                            field
                                .split_whitespace()
                                .find(|w| !["optional", "repeated"].contains(w))
                                .unwrap()
                        };
                        message.field_types.push(if ty.contains('.') {
                            ty.to_owned()
                        } else {
                            format!("{package}.{ty}")
                        });
                    }
                }
                _ => statement.push(c),
            }
        }
    }

    /// Every message with a map of properties that a stream node embeds is known here. When this
    /// test fails, decide whether the new one holds the properties of a source or of a sink: if so,
    /// add it to [`connector_props_mut`], then to the list.
    #[test]
    fn test_all_nodes_with_properties_are_known() {
        let mut messages = HashMap::new();
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../proto");
        for file in std::fs::read_dir(dir).unwrap() {
            let path = file.unwrap().path();
            if path.extension().is_some_and(|e| e == "proto") {
                parse_proto(&std::fs::read_to_string(path).unwrap(), &mut messages);
            }
        }
        let stream_node = &messages["stream_plan.StreamNode"];
        let bodies: BTreeSet<_> = stream_node
            .field_types
            .iter()
            .filter(|ty| ty.ends_with("Node") && *ty != "stream_plan.StreamNode")
            .collect();
        assert!(bodies.len() > 50, "{bodies:?}");
        let mut found = BTreeSet::new();
        for body in bodies {
            let mut seen = HashSet::from(["stream_plan.StreamNode".to_owned()]);
            let mut to_visit = vec![body.clone()];
            while let Some(name) = to_visit.pop() {
                if let Some(message) = messages.get(&name)
                    && seen.insert(name.clone())
                {
                    if message.has_string_map {
                        found.insert((body.as_str(), name));
                    }
                    to_visit.extend(message.field_types.iter().cloned());
                }
            }
        }
        let found: Vec<_> = found.iter().map(|(b, m)| (*b, m.as_str())).collect();
        // Not connector properties changed with those of the source or of the sink:
        // - `catalog.StreamSourceInfo` and `catalog.SinkFormatDesc`: the options of the
        //   `FORMAT ... ENCODE ...` clause;
        // - `plan_common.ExternalTableDesc` in `catalog.StreamSourceInfo`: its properties are
        //   cleared when the source is created;
        // - `catalog.View` in the intents of an in-place alteration, in `MaterializeNode`: the
        //   properties of a view.
        let expected = [
            (
                "stream_plan.CompactionResolverNode",
                "catalog.SinkFormatDesc",
            ),
            ("stream_plan.CompactionResolverNode", "stream_plan.SinkDesc"),
            (
                "stream_plan.IcebergWithPkIndexPositionDeleteMergerNode",
                "catalog.SinkFormatDesc",
            ),
            (
                "stream_plan.IcebergWithPkIndexPositionDeleteMergerNode",
                "stream_plan.SinkDesc",
            ),
            (
                "stream_plan.IcebergWithPkIndexWriterNode",
                "catalog.SinkFormatDesc",
            ),
            (
                "stream_plan.IcebergWithPkIndexWriterNode",
                "stream_plan.SinkDesc",
            ),
            ("stream_plan.MaterializeNode", "catalog.View"),
            ("stream_plan.SinkNode", "catalog.SinkFormatDesc"),
            ("stream_plan.SinkNode", "stream_plan.SinkDesc"),
            ("stream_plan.SourceBackfillNode", "catalog.StreamSourceInfo"),
            (
                "stream_plan.SourceBackfillNode",
                "plan_common.ExternalTableDesc",
            ),
            (
                "stream_plan.SourceBackfillNode",
                "stream_plan.SourceBackfillNode",
            ),
            ("stream_plan.SourceNode", "catalog.StreamSourceInfo"),
            ("stream_plan.SourceNode", "plan_common.ExternalTableDesc"),
            ("stream_plan.SourceNode", "stream_plan.StreamSource"),
            (
                "stream_plan.StreamCdcScanNode",
                "plan_common.ExternalTableDesc",
            ),
            ("stream_plan.StreamFsFetchNode", "catalog.StreamSourceInfo"),
            (
                "stream_plan.StreamFsFetchNode",
                "plan_common.ExternalTableDesc",
            ),
            ("stream_plan.StreamFsFetchNode", "stream_plan.StreamFsFetch"),
        ];
        assert_eq!(found, expected);
    }

    /// One node of each kind that embeds the properties of the source or of the sink `id`.
    pub(crate) fn nodes_with_properties(
        id: u32,
        properties: &BTreeMap<String, String>,
    ) -> Vec<PbNodeBody> {
        let sink_desc = || {
            Some(PbSinkDesc {
                id: id.into(),
                properties: properties.clone(),
                ..Default::default()
            })
        };
        vec![
            PbNodeBody::Source(Box::new(PbSourceNode {
                source_inner: Some(PbStreamSource {
                    source_id: id.into(),
                    with_properties: properties.clone(),
                    ..Default::default()
                }),
            })),
            PbNodeBody::StreamFsFetch(Box::new(PbStreamFsFetchNode {
                node_inner: Some(PbStreamFsFetch {
                    source_id: id.into(),
                    with_properties: properties.clone(),
                    ..Default::default()
                }),
            })),
            PbNodeBody::SourceBackfill(Box::new(PbSourceBackfillNode {
                upstream_source_id: id.into(),
                with_properties: properties.clone(),
                ..Default::default()
            })),
            PbNodeBody::StreamCdcScan(Box::new(PbStreamCdcScanNode {
                cdc_table_desc: Some(PbExternalTableDesc {
                    source_id: id.into(),
                    connect_properties: properties.clone(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            PbNodeBody::Sink(Box::new(PbSinkNode {
                sink_desc: sink_desc(),
                ..Default::default()
            })),
            PbNodeBody::IcebergWithPkIndexWriter(Box::new(PbIcebergWithPkIndexWriterNode {
                sink_desc: sink_desc(),
                ..Default::default()
            })),
            PbNodeBody::IcebergWithPkIndexPositionDeleteMerger(Box::new(
                PbIcebergWithPkIndexPositionDeleteMergerNode {
                    sink_desc: sink_desc(),
                },
            )),
            PbNodeBody::CompactionResolver(Box::new(PbCompactionResolverNode {
                sink_desc: sink_desc(),
                ..Default::default()
            })),
        ]
    }

    #[test]
    fn test_connector_props_of_each_node() {
        let properties = BTreeMap::from([("host".to_owned(), "h".to_owned())]);
        for (i, mut body) in nodes_with_properties(7, &properties)
            .into_iter()
            .enumerate()
        {
            let props = connector_props_mut(&mut body).unwrap();
            assert_eq!(
                props.owner,
                if i < 4 {
                    ConnectorOwner::Source(7.into())
                } else {
                    ConnectorOwner::Sink(7.into())
                }
            );
            assert_eq!(props.properties, &properties);
        }
    }
}
