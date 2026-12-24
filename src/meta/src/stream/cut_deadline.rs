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

//! The deadlines of the cut of an environment clone: a CDC fence (`cdc.fence.deadline`) and a
//! temporary sink rate limit (`ALTER SINK ... SET SINK_RATE_LIMIT = n UNTIL '<timestamptz>'`).
//!
//! The fence and the pause are catalog state: a cut abandoned by its orchestrator would hold the
//! sources and the sinks forever, even across a restart. At the deadline, this worker of the
//! meta node lifts the fence and restores the rate limit of before, through the same catalog
//! update and the same barrier command as `ALTER SOURCE ... CONNECTOR WITH (cdc.fence.lsn = '')`
//! and `ALTER SINK ... SET SINK_RATE_LIMIT`, and records the expiry in the catalog
//! (`cdc.fence.expired`, `SinkRateLimitDeadline.expired`), where `rw_cdc_fence_status` and
//! `rw_sink_pause_status` show it.
//!
//! The clock is the wall clock of the meta node (leader), the clock the epochs are derived
//! from. The compute nodes do not compare the deadlines with their own clocks, so all the
//! sources and sinks of a cut expire against a single clock, and a restart, a recovery or a
//! change of leader only delays the expiry until this worker runs again (it scans the catalog at
//! start).
//!
//! See `docs/fork/evolutions/environment-clone-cut-deadline.md`.

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use risingwave_common::secret::LocalSecretManager;
use risingwave_pb::common::ThrottleType;
use risingwave_pb::stream_plan::throttle_mutation::ThrottleConfig;
use thiserror_ext::AsReport;
use tokio::sync::Notify;
use tokio::sync::oneshot::{self, Sender};
use tokio::task::JoinHandle;

use crate::MetaResult;
use crate::barrier::{BarrierScheduler, Command};
use crate::manager::MetadataManager;
use crate::stream::ConnectorPropsChange;

/// Wakes the worker up when a deadline is set, so that it learns the new earliest deadline.
static DEADLINE_CHANGED: Notify = Notify::const_new();

/// The catalog is scanned at least this often, e.g. after an error of a previous scan.
const RESCAN_INTERVAL: Duration = Duration::from_secs(60);
const RETRY_INTERVAL: Duration = Duration::from_secs(1);

/// Serializes the changes of a sink rate limit or of the properties of a source with the expiries
/// of this worker, each from its catalog update to the end of its barrier command. Without it,
/// the commands of an expiry and of a concurrent `ALTER` could reach the actors in the other order
/// than their catalog updates, leaving the actors with a rate limit (or a fence) that the catalog
/// no longer has.
static CATALOG_AND_COMMAND: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Held from the catalog update to the end of the barrier command of a change of a sink rate
/// limit or of the properties of a source.
pub async fn lock_cut_deadline_changes() -> tokio::sync::MutexGuard<'static, ()> {
    CATALOG_AND_COMMAND.lock().await
}

/// To call after setting a deadline, once its barrier command is done.
pub fn notify_cut_deadline_changed() {
    DEADLINE_CHANGED.notify_one();
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn start_cut_deadline_worker(
    metadata_manager: MetadataManager,
    barrier_scheduler: BarrierScheduler,
) -> (JoinHandle<()>, Sender<()>) {
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
    let join_handle = tokio::spawn(async move {
        loop {
            let wait = match expire_deadlines(&metadata_manager, &barrier_scheduler).await {
                Ok(next_deadline_ms) => next_deadline_ms
                    .map(|next| Duration::from_millis(next.saturating_sub(now_ms())))
                    .unwrap_or(RESCAN_INTERVAL)
                    .min(RESCAN_INTERVAL),
                Err(e) => {
                    tracing::warn!(error = %e.as_report(), "failed to apply the deadlines of the clone cut, retrying");
                    RETRY_INTERVAL
                }
            };
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = DEADLINE_CHANGED.notified() => {}
                _ = &mut shutdown_rx => {
                    tracing::info!("cut deadline worker is stopped");
                    return;
                }
            }
        }
    });
    (join_handle, shutdown_tx)
}

/// Lifts the expired fences and restores the rate limits of the expired sink pauses. Returns
/// the earliest pending deadline.
async fn expire_deadlines(
    metadata_manager: &MetadataManager,
    barrier_scheduler: &BarrierScheduler,
) -> MetaResult<Option<u64>> {
    let catalog = &metadata_manager.catalog_controller;
    let _guard = lock_cut_deadline_changes().await;
    let now = now_ms();

    let (sources, next_fence_ms) = catalog.expire_cdc_fence_deadlines(now as i64).await?;
    for (source_id, options_with_secret) in sources {
        let (props, secret_refs) = options_with_secret.clone().into_parts();
        let props = LocalSecretManager::global()
            .fill_secrets(props, secret_refs)?
            .into_iter()
            .collect();
        let database_id = catalog.get_object_database_id(source_id).await?;
        barrier_scheduler
            .run_command(
                database_id,
                Command::ConnectorPropsChange(ConnectorPropsChange {
                    props: HashMap::from([(source_id.as_object_id(), props)]),
                    sources: HashMap::from([(source_id, options_with_secret)]),
                }),
            )
            .await?;
    }

    let (sinks, next_sink_ms) = catalog.expire_sink_rate_limit_deadlines(now).await?;
    for (sink_id, rate_limit, fragments) in sinks {
        let throttle_config = ThrottleConfig {
            rate_limit,
            throttle_type: ThrottleType::Sink.into(),
        };
        let config = fragments
            .into_iter()
            .map(|(fragment_id, stream_node)| (fragment_id, (throttle_config, stream_node)))
            .collect();
        let database_id = catalog.get_object_database_id(sink_id).await?;
        barrier_scheduler
            .run_command(database_id, Command::Throttle { config })
            .await?;
    }

    Ok([next_fence_ms.map(|ms| ms.max(0) as u64), next_sink_ms]
        .into_iter()
        .flatten()
        .min())
}
