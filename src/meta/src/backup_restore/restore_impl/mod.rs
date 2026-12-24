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
use risingwave_backup::error::{BackupError, BackupResult};
use risingwave_backup::meta_snapshot::{MetaSnapshot, Metadata};
use risingwave_backup::storage::{MetaSnapshotStorage, MetaSnapshotStorageRef};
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
    /// Checked again right before the restore commits (see [`CloneBaseGuard`]).
    pub base_guard: Option<&'a CloneBaseGuard>,
    /// The storage url and the data directory in which the version checkpoint is written, right
    /// before the restore commits: a restore refused for any reason leaves the storage as it is.
    pub checkpoint_location: (&'a str, &'a str),
}

/// A clone reads the objects pinned by its snapshot from the parent's data directory: the parent
/// must keep the snapshot as long as the clone has its base layer. The parent refuses to delete a
/// protected snapshot; this guard checks, without writing on the parent, that the snapshot exists
/// and is protected.
///
/// It is checked before anything is written, and again as the last step before the restore
/// commits, against the manifest read anew: a protection released (or a snapshot deleted) while
/// the restore runs makes it fail and roll back. Snapshot ids are never reused, so a snapshot
/// still there at the second check was there all along and never stopped pinning its objects.
pub struct CloneBaseGuard {
    pub backup_store: MetaSnapshotStorageRef,
    pub snapshot_id: MetaSnapshotId,
    /// Accept an unprotected snapshot, with a warning.
    pub allow_unprotected: bool,
}

impl CloneBaseGuard {
    pub async fn check(&self) -> BackupResult<()> {
        self.backup_store.refresh_manifest().await?;
        let id = self.snapshot_id;
        let manifest = self.backup_store.manifest().await;
        let Some(snapshot) = manifest.snapshot_metadata.iter().find(|m| m.id == id) else {
            return Err(BackupError::Other(anyhow::anyhow!(
                "snapshot id {id} not found"
            )));
        };
        if !snapshot.protections.is_empty() {
            let holders = snapshot.protections.iter().map(|p| p.holder.as_str());
            tracing::info!(
                snapshot_id = id,
                holders = %holders.collect::<Vec<_>>().join(", "),
                "the snapshot of the clone is protected on the parent"
            );
            return Ok(());
        }
        let message = format!(
            "meta snapshot {id} is not protected against deletion on the parent cluster: deleting \
             it there would let the parent's GC delete the objects this clone reads. Protect it on \
             the parent, then retry: `risectl meta protect-meta-snapshot --snapshot-id {id} \
             --holder <clone name>`"
        );
        if !self.allow_unprotected {
            return Err(BackupError::Other(anyhow::anyhow!(message)));
        }
        tracing::warn!("{message}");
        Ok(())
    }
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
