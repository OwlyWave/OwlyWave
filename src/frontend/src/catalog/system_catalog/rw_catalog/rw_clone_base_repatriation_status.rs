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

use risingwave_common::types::{Fields, Timestamptz};
use risingwave_frontend_macro::system_catalog;
use risingwave_pb::hummock::clone_base_repatriation_status::State;

use crate::catalog::system_catalog::SysCatalogReaderImpl;
use crate::error::Result;

/// Progress of the repatriation job of the clone base layer (`risectl hummock
/// repatriate-clone-base --background`), kept in memory by the meta leader. Always one row:
/// `idle` when no job ran since the meta leader started.
#[derive(Fields)]
struct RwCloneBaseRepatriationStatus {
    /// `idle`, `running`, `done` or `failed`.
    #[primary_key]
    state: String,
    /// `inventory`, `sizing`, `copying`, `delta` or `finished` (empty when `idle`).
    phase: String,
    /// The cluster still reads from a clone base layer (not detached).
    has_base_layer: bool,
    started_at: Option<Timestamptz>,
    finished_at: Option<Timestamptz>,
    concurrency: i32,
    verify_checksum: bool,
    /// 0: no throttle.
    max_bytes_per_second: i64,
    max_object_id: i64,
    inventory_objects: i64,
    /// Known at the end of the `sizing` phase.
    total_objects: i64,
    total_bytes: i64,
    /// Already present plus copied.
    processed_objects: i64,
    processed_bytes: i64,
    already_present_objects: i64,
    copied_objects: i64,
    copied_bytes: i64,
    delta_objects: i64,
    /// `processed_bytes / total_bytes` in percent, null before the total is known.
    progress_percent: Option<f64>,
    last_error: Option<String>,
}

fn timestamp(ms: u64) -> Option<Timestamptz> {
    (ms > 0)
        .then(|| Timestamptz::from_millis(ms as i64))
        .flatten()
}

#[system_catalog(table, "rw_catalog.rw_clone_base_repatriation_status")]
async fn read_rw_clone_base_repatriation_status(
    reader: &SysCatalogReaderImpl,
) -> Result<Vec<RwCloneBaseRepatriationStatus>> {
    let s = reader
        .meta_client
        .get_clone_base_repatriation_status()
        .await?;
    let state = match s.state() {
        State::Unspecified | State::Idle => "idle",
        State::Running => "running",
        State::Done => "done",
        State::Failed => "failed",
    };
    let sized = s.total_objects > 0 || matches!(s.state(), State::Done);
    let progress_percent = sized.then(|| {
        if s.total_bytes == 0 {
            100.0
        } else {
            s.processed_bytes as f64 * 100.0 / s.total_bytes as f64
        }
    });
    Ok(vec![RwCloneBaseRepatriationStatus {
        state: state.to_owned(),
        phase: s.phase.clone(),
        has_base_layer: s.has_base_layer,
        started_at: timestamp(s.started_at_ms),
        finished_at: timestamp(s.finished_at_ms),
        concurrency: s.concurrency as i32,
        verify_checksum: s.verify_checksum,
        max_bytes_per_second: s.max_bytes_per_second as i64,
        max_object_id: s.max_object_id as i64,
        inventory_objects: s.inventory_objects as i64,
        total_objects: s.total_objects as i64,
        total_bytes: s.total_bytes as i64,
        processed_objects: s.processed_objects as i64,
        processed_bytes: s.processed_bytes as i64,
        already_present_objects: s.already_present_objects as i64,
        copied_objects: (s.copied_server_side_objects + s.copied_streaming_objects) as i64,
        copied_bytes: s.copied_bytes as i64,
        delta_objects: s.delta_objects as i64,
        progress_percent,
        last_error: (!s.last_error.is_empty()).then(|| s.last_error.clone()),
    }])
}
