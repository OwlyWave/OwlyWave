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

use anyhow::Context;
use risingwave_common::system_param::reader::SystemParamsRead;
use risingwave_common::system_param::restore_status::{RestoreState, RestoreStatus};
use risingwave_common::types::{Fields, JsonbVal, Timestamptz};
use risingwave_frontend_macro::system_catalog;

use crate::catalog::system_catalog::SysCatalogReaderImpl;
use crate::error::Result;

/// The meta backup restore that created the cluster (the bootstrap of a clone, or `risectl meta
/// restore-meta`), read from the `restore_status` system parameter. No row when the cluster was
/// not created by a restore. Holds no secret: the overrides give the names of the rewritten
/// connector properties, never their values.
#[derive(Fields)]
struct RwCloneBootstrapStatus {
    #[primary_key]
    backup_id: i64,
    /// `complete` (a meta node never starts on a restore in progress).
    state: String,
    restored_at: Timestamptz,
    /// Restored as a clone with a read-only base layer.
    as_clone: bool,
    /// One object per source or sink changed by the clone overrides: `object_type`, `name`, `id`,
    /// `changes`.
    overrides: JsonbVal,
}

#[system_catalog(table, "rw_catalog.rw_clone_bootstrap_status")]
fn read_rw_clone_bootstrap_status(
    reader: &SysCatalogReaderImpl,
) -> Result<Vec<RwCloneBootstrapStatus>> {
    let value = reader.system_params.load().restore_status().to_owned();
    let Some(status) = RestoreStatus::parse(&value).map_err(anyhow::Error::msg)? else {
        return Ok(vec![]);
    };
    let restored_at = chrono::DateTime::parse_from_rfc3339(&status.restored_at)
        .ok()
        .and_then(|t| Timestamptz::from_micros(t.timestamp_micros()))
        .context("invalid restore time")?;
    Ok(vec![RwCloneBootstrapStatus {
        backup_id: status.backup_id as i64,
        state: match status.state {
            RestoreState::InProgress => "in_progress",
            RestoreState::Complete => "complete",
        }
        .to_owned(),
        restored_at,
        as_clone: status.as_clone,
        overrides: serde_json::to_value(&status.overrides)
            .context("cannot encode the overrides")?
            .into(),
    }])
}
