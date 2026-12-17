// Copyright 2023 RisingWave Labs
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

use risingwave_backup::MetaSnapshotId;
use risingwave_backup::error::BackupResult;
use risingwave_backup::meta_snapshot::{MetaSnapshot, Metadata};
use risingwave_common::system_param::restore_status::RestoreStatus;

use crate::backup_restore::clone_overrides::CloneOverrides;
use crate::backup_restore::restore::CloneBasePlan;

pub mod v2;

/// `Loader` gets, validates and amends `MetaSnapshot`.
#[async_trait::async_trait]
pub trait Loader<S: Metadata> {
    async fn load(&self, id: MetaSnapshotId) -> BackupResult<MetaSnapshot<S>>;
}

/// What a restore writes into the meta store besides the snapshot.
pub struct WritePlan<'a> {
    /// Delete every row of the meta store before writing: the meta node that bootstraps itself
    /// from a backup creates the schema first, and the schema migrations insert a few rows.
    pub wipe: bool,
    /// New values of `state_store`, `data_directory`, `backup_storage_url` and
    /// `backup_storage_directory`.
    pub storage: Option<StorageOverwrite>,
    /// The base layer of a cloned cluster: recorded in its system parameters, its object id
    /// sequence moves strictly above the base threshold and the parent's workers are forgotten.
    pub clone_base: Option<&'a CloneBasePlan>,
    /// Connector overrides applied to the restored catalog (see [`CloneOverrides`]).
    pub overrides: Option<&'a CloneOverrides>,
    pub backup_id: u64,
}

pub struct StorageOverwrite {
    pub state_store: String,
    pub data_directory: String,
    pub backup_storage_url: String,
    pub backup_storage_directory: String,
}

/// `Writer` writes `MetaSnapshot` to meta store.
#[async_trait::async_trait]
pub trait Writer<S: Metadata> {
    /// Writes the snapshot and everything in `plan` in one transaction, and records the restore
    /// status (`restore_status` system parameter) as its last step. Nothing is written when it
    /// fails, except on MySQL (see [`RestoreStatus`]).
    async fn write(&self, s: MetaSnapshot<S>, plan: &WritePlan<'_>) -> BackupResult<RestoreStatus>;
}
