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

//! The replication slots of the Postgres CDC sources, sent to the compute nodes.
//!
//! The Postgres sinks of a compute node hold their writes while a slot of a Postgres CDC source
//! of RisingWave on their target database retains too much WAL (see
//! `risingwave_connector::sink::postgres_wal_retention`), wherever the actors of the source run,
//! and whether they run or not. The compute nodes get the whole list of these slots from the
//! catalog: in the snapshot of their subscription, then from this notifier, which sends the list
//! again whenever it changes. It reads the list after each notification of a change of sources
//! to the frontends (create, alter, drop, cascades included), and every
//! [`REFRESH_INTERVAL`] in case a change went by another path.

use std::time::Duration;

use risingwave_pb::meta::PbCdcSlots;
use risingwave_pb::meta::subscribe_response::{Info, Operation};
use thiserror_ext::AsReport;
use tokio::sync::oneshot::Sender;
use tokio::task::JoinHandle;

use crate::manager::{MetadataManager, NotificationManagerRef};

/// The longest time between two reads of the list.
const REFRESH_INTERVAL: Duration = Duration::from_secs(30);

/// Starts the task that sends the list of the CDC slots to the compute nodes when it changes.
pub fn start_cdc_slots_notifier(
    metadata_manager: MetadataManager,
    notification_manager: NotificationManagerRef,
) -> (JoinHandle<()>, Sender<()>) {
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel();
    let sources_changed = notification_manager.sources_changed();
    let join_handle = tokio::spawn(async move {
        // The last list sent. A compute node that subscribes gets the list of the catalog at that
        // time in its snapshot, then the lists sent after.
        let mut last: Option<PbCdcSlots> = None;
        loop {
            match metadata_manager.catalog_controller.list_cdc_slots().await {
                Ok(slots) => {
                    // The first list is sent too: a compute node may have subscribed before a
                    // change that this read is the first to see.
                    if last.as_ref() != Some(&slots) {
                        tracing::info!(
                            slots = slots.slots.len(),
                            "postgres CDC slots sent to the compute nodes"
                        );
                        notification_manager.notify_compute_without_version(
                            Operation::Update,
                            Info::CdcSlots(slots.clone()),
                        );
                        last = Some(slots);
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e.as_report(), "failed to list the postgres CDC slots");
                }
            }
            tokio::select! {
                _ = sources_changed.notified() => {}
                _ = tokio::time::sleep(REFRESH_INTERVAL) => {}
                _ = &mut shutdown_rx => {
                    tracing::info!("CDC slots notifier is stopped");
                    return;
                }
            }
        }
    });
    (join_handle, shutdown_tx)
}
