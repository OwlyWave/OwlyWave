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

//! Repatriation of the base layer of a cloned cluster, and switch to no-base mode.
//!
//! A cluster restored with `restore-meta --as-clone` reads every Hummock object whose id is at
//! most the base threshold from the read-only directory of the cluster it was cloned from (see
//! `risingwave_object_store::object::overlay`). Compactions rewrite most of them into the
//! clone's own directory over time; repatriation copies the rest, so that the clone can drop its
//! base layer and the old directory can be deleted.
//!
//! 1. Inventory: the base objects (id <= threshold) the cluster still references. That is the
//!    set its GC protects: current version and pinned versions (with their stale objects), table
//!    change logs, time travel versions and deltas, and the objects pinned by its own meta
//!    backups.
//! 2. Copy each of them to the path the clone derives for it in its own directory (same id).
//!    Idempotent and resumable; size, and optionally CRC32, are checked after each copy.
//! 3. Re-inventory and copy the delta. Base objects are immutable and the clone never allocates
//!    an id at or below the threshold, so the inventory can only shrink between two runs: the
//!    delta is expected to be empty.
//! 4. Detach: verify that every inventoried object exists in the own directory with the size of
//!    the base object, then clear the clone base system parameters. All nodes must then be
//!    restarted: they build a plain object store, without base layer.
//!
//! Deleting the old base directory is left to the operator, after the restart.

use std::collections::HashSet;

use futures::{StreamExt, TryStreamExt, stream};
use risingwave_common::system_param::reader::SystemParamsRead;
use risingwave_hummock_sdk::{
    HummockHnswGraphFileId, HummockObjectId, HummockSstableObjectId, HummockVectorFileId,
    get_object_data_path,
};
use risingwave_object_store::object::{ObjectStoreImpl, OverlayObjectStore, RepatriateOutcome};

use crate::backup_restore::BackupManagerRef;
use crate::hummock::HummockManager;
use crate::hummock::error::{Error, Result};

/// Base objects that a cloned cluster still references.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CloneBaseInventory {
    /// Objects whose type is known.
    pub typed: HashSet<HummockObjectId>,
    /// Raw ids pinned by meta backups only: backup manifests do not record the object type.
    pub untyped: HashSet<u64>,
}

impl CloneBaseInventory {
    /// Keeps the ids at or below `max_object_id`.
    pub fn build(
        max_object_id: u64,
        typed: impl IntoIterator<Item = HummockObjectId>,
        backup_pinned: impl IntoIterator<Item = u64>,
    ) -> Self {
        let typed: HashSet<_> = typed
            .into_iter()
            .filter(|id| id.as_raw().as_raw_id() <= max_object_id)
            .collect();
        let typed_raw: HashSet<u64> = typed.iter().map(|id| id.as_raw().as_raw_id()).collect();
        let untyped = backup_pinned
            .into_iter()
            .filter(|id| *id <= max_object_id && !typed_raw.contains(id))
            .collect();
        Self { typed, untyped }
    }

    pub fn len(&self) -> usize {
        self.typed.len() + self.untyped.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Result of [`HummockManager::repatriate_clone_base`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RepatriateCloneBaseReport {
    pub max_object_id: u64,
    /// Size of the first inventory.
    pub inventory_objects: u64,
    /// Objects of the second inventory that were not in the first one (expected 0).
    pub delta_objects: u64,
    pub already_present_objects: u64,
    pub copied_server_side_objects: u64,
    pub copied_streaming_objects: u64,
    /// Total size of the inventoried objects.
    pub total_bytes: u64,
    /// Bytes actually copied.
    pub copied_bytes: u64,
}

impl RepatriateCloneBaseReport {
    fn add(&mut self, outcome: RepatriateOutcome) {
        let size = outcome.size() as u64;
        self.total_bytes += size;
        match outcome {
            RepatriateOutcome::AlreadyPresent { .. } => self.already_present_objects += 1,
            RepatriateOutcome::CopiedServerSide { .. } => {
                self.copied_server_side_objects += 1;
                self.copied_bytes += size;
            }
            RepatriateOutcome::CopiedStreaming { .. } => {
                self.copied_streaming_objects += 1;
                self.copied_bytes += size;
            }
        }
    }
}

/// Result of [`HummockManager::detach_clone_base`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DetachCloneBaseReport {
    /// `false` if the cluster had no base layer.
    pub detached: bool,
    pub max_object_id: u64,
    pub verified_objects: u64,
}

const PROGRESS_LOG_INTERVAL: u64 = 1000;

impl HummockManager {
    /// Returns the overlay object store of this meta node, if the cluster still has a base
    /// layer according to its system parameters.
    async fn clone_base_overlay(&self) -> Result<Option<&OverlayObjectStore>> {
        let params = self.env.system_params_reader().await;
        let has_base = !params.clone_base_state_store().expose().trim().is_empty();
        match (self.object_store.as_ref(), has_base) {
            (ObjectStoreImpl::Overlay(overlay), true) => Ok(Some(overlay)),
            (ObjectStoreImpl::Overlay(_), false) => Err(Error::Internal(anyhow::anyhow!(
                "the clone base layer was detached: restart every node of the cluster"
            ))),
            (_, false) => Ok(None),
            (_, true) => Err(Error::Internal(anyhow::anyhow!(
                "the clone base system parameters are set but this meta node does not read from \
                 a base layer: restart it"
            ))),
        }
    }

    /// Collects the base objects (id <= `max_object_id`) that this cluster still references:
    /// everything its GC protects.
    pub async fn clone_base_inventory(
        &self,
        max_object_id: u64,
        backup_manager: Option<&BackupManagerRef>,
    ) -> Result<CloneBaseInventory> {
        // Current version, versions pinned by nodes (with their stale objects), table change
        // logs, and change log objects retained for in-flight readers.
        let mut typed = self.get_gc_tracked_object_ids().await;
        self.for_each_time_travel_object_id(|id| {
            if id.as_raw().as_raw_id() <= max_object_id {
                typed.insert(id);
            }
        })
        .await?;
        let backup_pinned = match backup_manager {
            Some(backup_manager) => backup_manager
                .list_pinned_object_ids()
                .await
                .into_iter()
                .map(|id| id.as_raw_id())
                .collect(),
            None => vec![],
        };
        Ok(CloneBaseInventory::build(
            max_object_id,
            typed,
            backup_pinned,
        ))
    }

    fn clone_base_own_path(
        &self,
        data_directory: &str,
        use_new: bool,
        id: HummockObjectId,
    ) -> String {
        let prefix = self
            .object_store
            .get_object_prefix(id.as_raw().as_raw_id(), use_new);
        get_object_data_path(&prefix, data_directory, id)
    }

    /// Resolves the type of the untyped ids of `inventory` by looking for them in the base
    /// layer, and returns every object with its path in the own directory.
    async fn resolve_clone_base_inventory(
        &self,
        overlay: &OverlayObjectStore,
        inventory: CloneBaseInventory,
        concurrency: usize,
    ) -> Result<Vec<(HummockObjectId, String)>> {
        let params = self.env.system_params_reader().await;
        let data_directory = params.data_directory().to_owned();
        let use_new = params.use_new_object_prefix_strategy();
        let path = |id| self.clone_base_own_path(&data_directory, use_new, id);
        let mut objects: Vec<_> = inventory
            .typed
            .into_iter()
            .map(|id| (id, path(id)))
            .collect();
        let resolved: Vec<(HummockObjectId, String)> = stream::iter(inventory.untyped)
            .map(|raw| {
                let path = &path;
                async move {
                    for id in [
                        HummockObjectId::Sstable(HummockSstableObjectId::new(raw)),
                        HummockObjectId::VectorFile(HummockVectorFileId::new(raw)),
                        HummockObjectId::HnswGraphFile(HummockHnswGraphFileId::new(raw)),
                    ] {
                        let own_path = path(id);
                        match overlay.base_object_size(&own_path).await {
                            Ok(_) => return Ok((id, own_path)),
                            Err(e) if e.is_object_not_found_error() => continue,
                            Err(e) => return Err(Error::from(e)),
                        }
                    }
                    Err(Error::Internal(anyhow::anyhow!(
                        "object {raw}, pinned by a meta backup, is missing in the clone base layer"
                    )))
                }
            })
            .buffer_unordered(concurrency)
            .try_collect()
            .await?;
        objects.extend(resolved);
        Ok(objects)
    }

    /// Copies the base objects this cluster still references into its own directory. See the
    /// module documentation. With `dry_run`, only reports the inventory (sizes from the base
    /// layer, already present copies counted as such) without copying.
    pub async fn repatriate_clone_base(
        &self,
        backup_manager: Option<&BackupManagerRef>,
        concurrency: usize,
        verify_checksum: bool,
        dry_run: bool,
    ) -> Result<RepatriateCloneBaseReport> {
        let Some(overlay) = self.clone_base_overlay().await? else {
            return Err(Error::Internal(anyhow::anyhow!(
                "this cluster has no clone base layer"
            )));
        };
        let concurrency = concurrency.max(1);
        let max_object_id = overlay.max_object_id();
        let mut report = RepatriateCloneBaseReport {
            max_object_id,
            ..Default::default()
        };
        let first = self
            .clone_base_inventory(max_object_id, backup_manager)
            .await?;
        report.inventory_objects = first.len() as u64;
        tracing::info!(
            max_object_id,
            objects = report.inventory_objects,
            dry_run,
            "start repatriating the clone base layer"
        );
        let mut done: HashSet<u64> = HashSet::new();
        let mut inventory = first;
        for round in 0..2 {
            let objects = self
                .resolve_clone_base_inventory(overlay, std::mem::take(&mut inventory), concurrency)
                .await?;
            let objects: Vec<_> = objects
                .into_iter()
                .filter(|(id, _)| !done.contains(&id.as_raw().as_raw_id()))
                .collect();
            if round > 0 {
                report.delta_objects = objects.len() as u64;
                if !objects.is_empty() {
                    tracing::warn!(
                        objects = objects.len(),
                        "the second inventory found base objects missing in the first one"
                    );
                }
            }
            let mut outcomes = stream::iter(objects)
                .map(|(id, own_path)| async move {
                    let outcome = if dry_run {
                        let size = overlay.base_object_size(&own_path).await?;
                        match overlay.own_object_size(&own_path).await? {
                            Some(own) if own == size => RepatriateOutcome::AlreadyPresent { size },
                            _ => RepatriateOutcome::CopiedStreaming { size },
                        }
                    } else {
                        overlay
                            .repatriate_object(&own_path, verify_checksum)
                            .await
                            .inspect_err(|_| {
                                tracing::error!(path = own_path, "failed to repatriate object");
                            })?
                    };
                    Ok::<_, Error>((id, outcome))
                })
                .buffer_unordered(concurrency);
            while let Some((id, outcome)) = outcomes.try_next().await? {
                done.insert(id.as_raw().as_raw_id());
                report.add(outcome);
                let processed = report.already_present_objects
                    + report.copied_server_side_objects
                    + report.copied_streaming_objects;
                if processed.is_multiple_of(PROGRESS_LOG_INTERVAL) {
                    tracing::info!(processed, ?report, "repatriating the clone base layer");
                }
            }
            if round == 0 {
                // The set can only shrink; check it anyway and copy any delta.
                inventory = self
                    .clone_base_inventory(max_object_id, backup_manager)
                    .await?;
            }
        }
        if dry_run {
            // Objects that would be copied are counted as streamed copies.
            report.copied_bytes = 0;
        }
        tracing::info!(
            ?report,
            dry_run,
            "finished repatriating the clone base layer"
        );
        Ok(report)
    }

    /// Switches the cluster to no-base mode: checks that every base object it still references
    /// exists in its own directory with the size of the base object, then clears the clone base
    /// system parameters. Every node must be restarted afterwards.
    pub async fn detach_clone_base(
        &self,
        backup_manager: Option<&BackupManagerRef>,
        concurrency: usize,
    ) -> Result<DetachCloneBaseReport> {
        let Some(overlay) = self.clone_base_overlay().await? else {
            return Ok(DetachCloneBaseReport::default());
        };
        let concurrency = concurrency.max(1);
        let max_object_id = overlay.max_object_id();
        let inventory = self
            .clone_base_inventory(max_object_id, backup_manager)
            .await?;
        let objects = self
            .resolve_clone_base_inventory(overlay, inventory, concurrency)
            .await?;
        let verified_objects = objects.len() as u64;
        let missing: Vec<String> = stream::iter(objects)
            .map(|(_, own_path)| async move {
                let base = overlay.base_object_size(&own_path).await?;
                let own = overlay.own_object_size(&own_path).await?;
                Ok::<_, Error>((own != Some(base)).then_some(own_path))
            })
            .buffer_unordered(concurrency)
            .try_filter_map(|missing| async move { Ok(missing) })
            .try_collect()
            .await?;
        if !missing.is_empty() {
            return Err(Error::Internal(anyhow::anyhow!(
                "{} referenced base objects are missing or incomplete in the own directory, \
                 run the repatriation again; first ones: {:?}",
                missing.len(),
                &missing[..missing.len().min(10)]
            )));
        }
        // The inventory can only shrink: every base object referenced from now on is in the own
        // directory.
        let detached = self
            .env
            .system_params_manager_impl_ref()
            .clear_clone_base_layer()
            .await
            .map_err(|e| Error::Internal(e.into()))?;
        tracing::info!(
            max_object_id,
            verified_objects,
            detached,
            "detached the clone base layer: restart every node of the cluster"
        );
        Ok(DetachCloneBaseReport {
            detached,
            max_object_id,
            verified_objects,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_inventory_build() {
        let sst = |id: u64| HummockObjectId::Sstable(HummockSstableObjectId::new(id));
        let vector = |id: u64| HummockObjectId::VectorFile(HummockVectorFileId::new(id));
        let inventory = CloneBaseInventory::build(
            100,
            [sst(1), sst(100), sst(101), vector(50), sst(1)],
            [1, 7, 100, 150],
        );
        assert_eq!(
            inventory.typed,
            HashSet::from([sst(1), sst(100), vector(50)])
        );
        // Backup-pinned ids already known with their type are not probed again.
        assert_eq!(inventory.untyped, HashSet::from([7]));
        assert_eq!(inventory.len(), 4);
        assert!(CloneBaseInventory::build(100, [sst(101)], [200]).is_empty());
    }

    /// The inventory covers the objects of the current version at or below the threshold. A
    /// cluster without base layer refuses to repatriate and has nothing to detach.
    #[tokio::test]
    async fn test_inventory_and_no_base() {
        use std::sync::Arc;

        use risingwave_hummock_sdk::compaction_group::StaticCompactionGroupId;
        use risingwave_rpc_client::HummockMetaClient;

        use crate::hummock::MockHummockMetaClient;
        use crate::hummock::test_utils::{add_test_tables, setup_compute_env};

        let (_env, hummock_manager, _cluster_manager, worker_id) = setup_compute_env(80).await;
        let hummock_meta_client: Arc<dyn HummockMetaClient> = Arc::new(MockHummockMetaClient::new(
            hummock_manager.clone(),
            worker_id as _,
        ));
        let sst_infos = add_test_tables(
            hummock_manager.as_ref(),
            hummock_meta_client,
            StaticCompactionGroupId::StateDefault,
        )
        .await;
        let current: HashSet<HummockObjectId> = hummock_manager
            .get_current_version()
            .await
            .get_object_ids()
            .collect();
        assert!(!current.is_empty());
        let inventory = hummock_manager
            .clone_base_inventory(u64::MAX, None)
            .await
            .unwrap();
        assert!(inventory.typed.is_superset(&current));
        assert!(inventory.untyped.is_empty());

        let min_id = sst_infos
            .iter()
            .flatten()
            .map(|s| s.object_id.as_raw_id())
            .min()
            .unwrap();
        let inventory = hummock_manager
            .clone_base_inventory(min_id, None)
            .await
            .unwrap();
        assert!(
            inventory
                .typed
                .iter()
                .all(|id| id.as_raw().as_raw_id() <= min_id)
        );

        assert!(
            hummock_manager
                .repatriate_clone_base(None, 4, true, false)
                .await
                .is_err()
        );
        assert_eq!(
            hummock_manager.detach_clone_base(None, 4).await.unwrap(),
            DetachCloneBaseReport::default()
        );
    }
}
