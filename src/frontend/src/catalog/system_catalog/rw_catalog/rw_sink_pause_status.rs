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

use std::collections::{HashMap, HashSet};

use anyhow::Context;
use risingwave_common::catalog::FragmentTypeFlag;
use risingwave_common::id::{ActorId, FragmentId, SinkId};
use risingwave_common::types::{Fields, Timestamptz};
use risingwave_frontend_macro::system_catalog;

use crate::catalog::system_catalog::SysCatalogReaderImpl;
use crate::error::Result;

/// The pause of every sink (`ALTER SINK ... SET SINK_RATE_LIMIT = 0`), read from the compute
/// nodes. `quiesced` tells that the sink writes nothing until it is resumed: every actor of the
/// sink has paused its log reader and its writer waits for the next item, so everything it
/// received has been written, and its pending output stays in its log store.
#[derive(Fields)]
struct RwSinkPauseStatus {
    #[primary_key]
    sink_id: SinkId,
    sink_name: String,
    /// The sink reads its output from a log store (sink decoupling). A paused sink without a
    /// log store back-pressures its upstream. `NULL` when no actor reported it.
    decoupled: Option<bool>,
    /// The number of actors of the sink fragment.
    actor_count: i32,
    /// The actors that reported their state, among them those whose log reader is paused and
    /// those whose writer waits while paused.
    reported_actor_count: i32,
    paused_actor_count: i32,
    idle_actor_count: i32,
    quiesced: bool,
    /// The deadline of a temporary rate limit (`SINK_RATE_LIMIT ... UNTIL`), compared with the
    /// clock of the meta node, `NULL` without one. Any other change of the rate limit removes it.
    rate_limit_deadline: Option<Timestamptz>,
    /// The deadline passed: the meta node restored the rate limit of before. A pause of a clone
    /// cut that expired invalidates the cut.
    rate_limit_expired: bool,
}

#[system_catalog(table, "rw_catalog.rw_sink_pause_status")]
async fn read_rw_sink_pause_status(
    reader: &SysCatalogReaderImpl,
) -> Result<Vec<RwSinkPauseStatus>> {
    // The sinks of the current database, except the sinks into tables, which are not rate
    // limited.
    let sinks: Vec<(SinkId, String)> = {
        let catalog_reader = reader.catalog_reader.read_guard();
        catalog_reader
            .iter_schemas(&reader.auth_context.database)?
            .flat_map(|schema| {
                schema
                    .iter_sink()
                    .filter(|sink| sink.target_table.is_none())
                    .map(|sink| (sink.id, sink.name.clone()))
                    .collect::<Vec<_>>()
            })
            .collect()
    };
    if sinks.is_empty() {
        return Ok(vec![]);
    }
    let sink_ids: HashSet<SinkId> = sinks.iter().map(|(id, _)| *id).collect();

    // The actors of the sink fragments.
    let sink_fragments: HashMap<FragmentId, SinkId> = reader
        .meta_client
        .list_fragment_distribution(false)
        .await?
        .into_iter()
        .filter(|fragment| fragment.fragment_type_mask & FragmentTypeFlag::Sink as u32 != 0)
        .filter_map(|fragment| {
            let sink_id = SinkId::new(fragment.table_id.as_raw_id());
            sink_ids
                .contains(&sink_id)
                .then_some((fragment.fragment_id, sink_id))
        })
        .collect();
    let mut actor_count: HashMap<SinkId, i32> = HashMap::new();
    for actor in reader.meta_client.list_actor_states().await? {
        if let Some(sink_id) = sink_fragments.get(&actor.fragment_id) {
            *actor_count.entry(*sink_id).or_default() += 1;
        }
    }

    // The temporary rate limits, from the catalog of the meta node.
    let mut deadlines: HashMap<SinkId, (Option<Timestamptz>, bool)> = HashMap::new();
    for info in reader.meta_client.list_rate_limits().await? {
        let sink_id = SinkId::new(info.job_id.as_raw_id());
        if let Some(deadline) = info.sink_deadline
            && sink_ids.contains(&sink_id)
        {
            let entry = deadlines.entry(sink_id).or_default();
            entry.0 = Timestamptz::from_millis(deadline.deadline_ms as i64);
            entry.1 |= deadline.expired;
        }
    }

    // The state of the sink actors, from every streaming node. A node that does not answer
    // fails the query rather than reporting a partial state.
    let mut reported: HashMap<ActorId, (SinkId, bool, bool, bool)> = HashMap::new();
    for node in reader.meta_client.list_all_nodes().await? {
        if !node.property.as_ref().is_some_and(|p| p.is_streaming) {
            continue;
        }
        let client = reader.monitor_client_pool.get(&node).await?;
        let response = client.get_sink_pause_status().await.with_context(|| {
            format!("failed to get the sink pause status of worker {}", node.id)
        })?;
        for actor in response.actors {
            let sink_id = SinkId::new(actor.sink_id);
            if sink_ids.contains(&sink_id) {
                reported.insert(
                    ActorId::new(actor.actor_id),
                    (sink_id, actor.decoupled, actor.paused, actor.idle),
                );
            }
        }
    }

    Ok(sinks
        .into_iter()
        .map(|(sink_id, sink_name)| {
            let actors: Vec<_> = reported
                .values()
                .filter(|(id, ..)| *id == sink_id)
                .collect();
            let actor_count = actor_count.get(&sink_id).copied().unwrap_or_default();
            let reported_actor_count = actors.len() as i32;
            let decoupled = (!actors.is_empty()).then(|| actors.iter().all(|(_, d, ..)| *d));
            let paused_actor_count = actors.iter().filter(|(_, _, p, _)| *p).count() as i32;
            let idle_actor_count = actors.iter().filter(|(_, _, p, i)| *p && *i).count() as i32;
            let (rate_limit_deadline, rate_limit_expired) =
                deadlines.get(&sink_id).copied().unwrap_or_default();
            RwSinkPauseStatus {
                sink_id,
                sink_name,
                decoupled,
                actor_count,
                reported_actor_count,
                paused_actor_count,
                idle_actor_count,
                quiesced: actor_count > 0
                    && reported_actor_count == actor_count
                    && decoupled == Some(true)
                    && idle_actor_count == actor_count,
                rate_limit_deadline,
                rate_limit_expired,
            }
        })
        .collect())
}
