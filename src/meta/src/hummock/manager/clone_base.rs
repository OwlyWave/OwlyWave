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
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::{StreamExt, TryStreamExt, stream};
use risingwave_common::system_param::reader::SystemParamsRead;
use risingwave_common::system_param::restore_status::RestoreStatus;
use risingwave_common::util::tokio_util::sync::CancellationToken;
use risingwave_hummock_sdk::{
    HummockHnswGraphFileId, HummockObjectId, HummockSstableObjectId, HummockVectorFileId,
    get_object_data_path,
};
use risingwave_object_store::object::{ObjectStoreImpl, OverlayObjectStore, RepatriateOutcome};
use risingwave_pb::hummock::CloneBaseRepatriationStatus as PbCloneBaseRepatriationStatus;
use risingwave_pb::hummock::clone_base_repatriation_status::State as PbRepatriationState;
use thiserror_ext::AsReport;
use tokio::sync::watch;

use crate::backup_restore::BackupManagerRef;
use crate::hummock::error::{Error, Result};
use crate::hummock::{HummockManager, HummockManagerRef};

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
    fn processed_objects(&self) -> u64 {
        self.already_present_objects
            + self.copied_server_side_objects
            + self.copied_streaming_objects
    }

    /// Copies the counters into a job status.
    fn fill_status(&self, s: &mut PbCloneBaseRepatriationStatus) {
        s.max_object_id = self.max_object_id;
        s.inventory_objects = self.inventory_objects;
        s.delta_objects = self.delta_objects;
        s.processed_objects = self.processed_objects();
        s.processed_bytes = self.total_bytes;
        s.already_present_objects = self.already_present_objects;
        s.copied_server_side_objects = self.copied_server_side_objects;
        s.copied_streaming_objects = self.copied_streaming_objects;
        s.copied_bytes = self.copied_bytes;
    }

    /// The report of a finished job, from its status.
    pub fn from_status(s: &PbCloneBaseRepatriationStatus) -> Self {
        Self {
            max_object_id: s.max_object_id,
            inventory_objects: s.inventory_objects,
            delta_objects: s.delta_objects,
            already_present_objects: s.already_present_objects,
            copied_server_side_objects: s.copied_server_side_objects,
            copied_streaming_objects: s.copied_streaming_objects,
            total_bytes: s.processed_bytes,
            copied_bytes: s.copied_bytes,
        }
    }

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
    /// The parent's meta backup this clone was restored from (`restore_status`), if known: its
    /// protection on the parent can be released once every node of the clone has restarted.
    pub parent_backup_id: Option<u64>,
}

const PROGRESS_LOG_INTERVAL: u64 = 1000;

const PHASE_INVENTORY: &str = "inventory";
const PHASE_SIZING: &str = "sizing";
const PHASE_COPYING: &str = "copying";
const PHASE_DELTA: &str = "delta";
const PHASE_FINISHED: &str = "finished";

/// How long to wait after `copied_bytes` were copied since `start` so that the average rate stays
/// at most `max_bytes_per_second` (0: no limit).
fn throttle_pause(
    copied_bytes: u64,
    max_bytes_per_second: u64,
    start: Instant,
) -> Option<Duration> {
    if max_bytes_per_second == 0 {
        return None;
    }
    let due = Duration::from_secs_f64(copied_bytes as f64 / max_bytes_per_second as f64);
    due.checked_sub(start.elapsed()).filter(|d| !d.is_zero())
}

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
        self.repatriate_clone_base_with_progress(
            backup_manager,
            concurrency,
            verify_checksum,
            dry_run,
            0,
            None,
        )
        .await
    }

    /// [`Self::repatriate_clone_base`], with a throttle of the copied bytes
    /// (`max_bytes_per_second`, 0 for none) and, when `progress` is given, a sizing pass of the
    /// inventory followed by a progress update after each object.
    async fn repatriate_clone_base_with_progress(
        &self,
        backup_manager: Option<&BackupManagerRef>,
        concurrency: usize,
        verify_checksum: bool,
        dry_run: bool,
        max_bytes_per_second: u64,
        progress: Option<&watch::Sender<PbCloneBaseRepatriationStatus>>,
    ) -> Result<RepatriateCloneBaseReport> {
        let update = |f: &dyn Fn(&mut PbCloneBaseRepatriationStatus)| {
            if let Some(progress) = progress {
                progress.send_modify(|s| f(s));
            }
        };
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
        update(&|s| {
            s.phase = PHASE_INVENTORY.to_owned();
            s.max_object_id = max_object_id;
        });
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
        let throttle_start = Instant::now();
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
            if round == 0 {
                if progress.is_some() {
                    // One metadata request per object, so that the progress has a total.
                    update(&|s| s.phase = PHASE_SIZING.to_owned());
                    let total_bytes = stream::iter(&objects)
                        .map(|(_, own_path)| overlay.base_object_size(own_path))
                        .buffer_unordered(concurrency)
                        .try_fold(0u64, |acc, size| async move { Ok(acc + size as u64) })
                        .await?;
                    let total_objects = objects.len() as u64;
                    update(&|s| {
                        s.total_objects = total_objects;
                        s.total_bytes = total_bytes;
                        s.phase = PHASE_COPYING.to_owned();
                    });
                }
            } else {
                report.delta_objects = objects.len() as u64;
                if !objects.is_empty() {
                    tracing::warn!(
                        objects = objects.len(),
                        "the second inventory found base objects missing in the first one"
                    );
                }
                let delta_objects = report.delta_objects;
                update(&|s| {
                    s.phase = PHASE_DELTA.to_owned();
                    s.delta_objects = delta_objects;
                    s.total_objects += delta_objects;
                });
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
                let size = outcome.size() as u64;
                let copied = !matches!(outcome, RepatriateOutcome::AlreadyPresent { .. });
                report.add(outcome);
                update(&|s| {
                    if round > 0 {
                        // The delta objects were not sized.
                        s.total_bytes += size;
                    }
                    report.fill_status(s);
                });
                let processed = report.processed_objects();
                if processed.is_multiple_of(PROGRESS_LOG_INTERVAL) {
                    tracing::info!(processed, ?report, "repatriating the clone base layer");
                }
                if copied
                    && !dry_run
                    && let Some(pause) =
                        throttle_pause(report.copied_bytes, max_bytes_per_second, throttle_start)
                {
                    tokio::time::sleep(pause).await;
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
        let parent_backup_id =
            RestoreStatus::parse(self.env.system_params_reader().await.restore_status())
                .ok()
                .flatten()
                .filter(|s| s.as_clone)
                .map(|s| s.backup_id);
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
            parent_backup_id,
            "detached the clone base layer: restart every node of the cluster, then release the \
             protection of the parent's meta backup"
        );
        Ok(DetachCloneBaseReport {
            detached,
            max_object_id,
            verified_objects,
            parent_backup_id,
        })
    }
}

/// Options of a repatriation job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloneBaseRepatriationOptions {
    pub concurrency: usize,
    pub verify_checksum: bool,
    /// 0: no limit.
    pub max_bytes_per_second: u64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

/// The repatriation of the clone base layer as a background job of the meta leader, so that a
/// control plane can start it, disconnect, and poll its progress.
///
/// At most one job runs at a time. The status is kept in memory only: a meta node that starts
/// (restart or new leader) reports `IDLE`, and the job of the previous leader stops with it (it
/// is cancelled on the shutdown of the leader services). Starting again resumes the work, since
/// copies are idempotent: objects already copied are counted as already present.
pub struct CloneBaseRepatriationJob {
    hummock_manager: HummockManagerRef,
    backup_manager: Option<BackupManagerRef>,
    status: watch::Sender<PbCloneBaseRepatriationStatus>,
    shutdown: CancellationToken,
}

pub type CloneBaseRepatriationJobRef = Arc<CloneBaseRepatriationJob>;

impl CloneBaseRepatriationJob {
    pub fn new(
        hummock_manager: HummockManagerRef,
        backup_manager: Option<BackupManagerRef>,
        shutdown: CancellationToken,
    ) -> CloneBaseRepatriationJobRef {
        let (status, _) = watch::channel(PbCloneBaseRepatriationStatus {
            state: PbRepatriationState::Idle as i32,
            ..Default::default()
        });
        Arc::new(Self {
            hummock_manager,
            backup_manager,
            status,
            shutdown,
        })
    }

    pub fn is_running(&self) -> bool {
        self.status.borrow().state() == PbRepatriationState::Running
    }

    /// Status of the last job, with whether the cluster still has a base layer.
    pub async fn status(&self) -> PbCloneBaseRepatriationStatus {
        let mut status = self.status.borrow().clone();
        status.has_base_layer = !self
            .hummock_manager
            .env
            .system_params_reader()
            .await
            .clone_base_state_store()
            .expose()
            .trim()
            .is_empty();
        status
    }

    /// Starts a job unless one is running. Returns whether a job was started, and the status.
    /// Fails if the cluster has no base layer.
    pub async fn start(
        self: &Arc<Self>,
        options: CloneBaseRepatriationOptions,
    ) -> Result<(bool, PbCloneBaseRepatriationStatus)> {
        if self.hummock_manager.clone_base_overlay().await?.is_none() {
            return Err(Error::Internal(anyhow::anyhow!(
                "this cluster has no clone base layer"
            )));
        }
        let mut started = false;
        self.status.send_if_modified(|s| {
            if s.state() == PbRepatriationState::Running {
                return false;
            }
            *s = PbCloneBaseRepatriationStatus {
                state: PbRepatriationState::Running as i32,
                phase: PHASE_INVENTORY.to_owned(),
                started_at_ms: now_ms(),
                concurrency: options.concurrency.max(1) as u32,
                verify_checksum: options.verify_checksum,
                max_bytes_per_second: options.max_bytes_per_second,
                ..Default::default()
            };
            started = true;
            true
        });
        if started {
            tracing::info!(
                ?options,
                "starting the repatriation job of the clone base layer"
            );
            let this = self.clone();
            tokio::spawn(async move { this.run(options).await });
        }
        Ok((started, self.status().await))
    }

    async fn run(&self, options: CloneBaseRepatriationOptions) {
        let result = tokio::select! {
            result = self.hummock_manager.repatriate_clone_base_with_progress(
                self.backup_manager.as_ref(),
                options.concurrency,
                options.verify_checksum,
                false,
                options.max_bytes_per_second,
                Some(&self.status),
            ) => result,
            _ = self.shutdown.cancelled() => Err(Error::Internal(anyhow::anyhow!(
                "the meta leader services are shutting down"
            ))),
        };
        if let Err(e) = &result {
            tracing::error!(error = %e.as_report(), "the repatriation job of the clone base layer failed");
        }
        self.status.send_modify(|s| {
            s.finished_at_ms = now_ms();
            s.phase = PHASE_FINISHED.to_owned();
            match &result {
                Ok(report) => {
                    report.fill_status(s);
                    s.state = PbRepatriationState::Done as i32;
                }
                Err(e) => {
                    s.state = PbRepatriationState::Failed as i32;
                    s.last_error = e.to_report_string();
                }
            }
        });
    }

    /// Starts a job, or joins the running one, and waits for its end: the unary repatriation
    /// call. The job goes on if the caller goes away.
    pub async fn run_to_completion(
        self: &Arc<Self>,
        options: CloneBaseRepatriationOptions,
    ) -> Result<RepatriateCloneBaseReport> {
        let mut receiver = self.status.subscribe();
        self.start(options).await?;
        let status = receiver
            .wait_for(|s| s.state() != PbRepatriationState::Running)
            .await
            .map_err(|e| Error::Internal(e.into()))?
            .clone();
        match status.state() {
            PbRepatriationState::Done => Ok(RepatriateCloneBaseReport::from_status(&status)),
            _ => Err(Error::Internal(anyhow::anyhow!(
                "repatriation failed: {}",
                status.last_error
            ))),
        }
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

        // The background job refuses to start too, and stays idle.
        let job =
            CloneBaseRepatriationJob::new(hummock_manager.clone(), None, CancellationToken::new());
        let options = CloneBaseRepatriationOptions {
            concurrency: 4,
            verify_checksum: true,
            max_bytes_per_second: 0,
        };
        assert!(job.start(options).await.is_err());
        assert!(job.run_to_completion(options).await.is_err());
        let status = job.status().await;
        assert_eq!(status.state(), PbRepatriationState::Idle);
        assert!(!status.has_base_layer);
        assert!(!job.is_running());
    }

    #[test]
    fn test_throttle_pause() {
        let start = Instant::now();
        assert_eq!(throttle_pause(1 << 30, 0, start), None);
        let pause = throttle_pause(1000, 100, start).unwrap();
        assert!(pause > Duration::from_secs(9) && pause <= Duration::from_secs(10));
        assert_eq!(throttle_pause(0, 100, start), None);
    }

    #[test]
    fn test_report_status_round_trip() {
        let report = RepatriateCloneBaseReport {
            max_object_id: 100,
            inventory_objects: 7,
            delta_objects: 1,
            already_present_objects: 2,
            copied_server_side_objects: 3,
            copied_streaming_objects: 3,
            total_bytes: 800,
            copied_bytes: 600,
        };
        let mut status = PbCloneBaseRepatriationStatus::default();
        report.fill_status(&mut status);
        assert_eq!(status.processed_objects, 8);
        assert_eq!(status.processed_bytes, 800);
        assert_eq!(RepatriateCloneBaseReport::from_status(&status), report);
    }

    /// The background job on a cluster with a base layer: progress, idempotent start while it
    /// runs, stop on the shutdown of the leader services, and resume by a new job (what a new
    /// meta leader does).
    #[tokio::test]
    async fn test_repatriation_job() {
        use bytes::Bytes;
        use risingwave_common::config::ObjectStoreConfig;
        use risingwave_common::system_param::{
            CLONE_BASE_DATA_DIRECTORY_KEY, CLONE_BASE_MAX_OBJECT_ID_KEY,
            CLONE_BASE_STATE_STORE_KEY, system_params_for_test,
        };
        use risingwave_hummock_sdk::compaction_group::StaticCompactionGroupId;
        use risingwave_meta_model::prelude::SystemParameter;
        use risingwave_meta_model::system_parameter;
        use risingwave_object_store::object::build_remote_object_store;
        use risingwave_object_store::object::object_metrics::ObjectStoreMetrics;
        use risingwave_rpc_client::HummockMetaClient;
        use sea_orm::ActiveValue::Set;
        use sea_orm::EntityTrait;

        use crate::MetaOpts;
        use crate::hummock::MockHummockMetaClient;
        use crate::hummock::compaction::compaction_config::CompactionConfigBuilder;
        use crate::hummock::test_utils::{add_test_tables, setup_compute_env_in};
        use crate::manager::MetaSrvEnv;

        // The base layer is the process-wide shared in-memory store, under a directory of its
        // own; the clone's own store is an isolated in-memory store.
        const BASE_DIR: &str = "repatriation_job_test_parent";
        // As `restore-meta --as-clone` does: the base layer parameters are written in the meta
        // store before the meta node starts (initial parameters cannot set them).
        let meta_store = MetaSrvEnv::for_test().await.meta_store();
        for (name, value) in [
            (CLONE_BASE_STATE_STORE_KEY, "hummock+memory"),
            (CLONE_BASE_DATA_DIRECTORY_KEY, BASE_DIR),
            (CLONE_BASE_MAX_OBJECT_ID_KEY, "1000000"),
        ] {
            SystemParameter::update(system_parameter::ActiveModel {
                name: Set(name.to_owned()),
                value: Set(value.to_owned()),
                is_mutable: Set(false),
                description: Set(None),
            })
            .exec(&meta_store.conn)
            .await
            .unwrap();
        }
        let env = MetaSrvEnv::new(
            MetaOpts::test(false),
            system_params_for_test(),
            Default::default(),
            meta_store,
        )
        .await
        .unwrap();
        let (_env, hummock_manager, _cluster_manager, worker_id) = setup_compute_env_in(
            env,
            81,
            // Same configuration as `setup_compute_env`, which `add_test_tables` relies on.
            CompactionConfigBuilder::new()
                .level0_tier_compact_file_number(1)
                .level0_max_compact_file_number(130)
                .level0_sub_level_compact_level_count(1)
                .level0_overlapping_sub_level_compact_level_count(1)
                .build(),
            None,
        )
        .await;
        let hummock_meta_client: Arc<dyn HummockMetaClient> = Arc::new(MockHummockMetaClient::new(
            hummock_manager.clone(),
            worker_id as _,
        ));
        add_test_tables(
            hummock_manager.as_ref(),
            hummock_meta_client,
            StaticCompactionGroupId::StateDefault,
        )
        .await;

        // The parent's copy of every referenced object.
        let overlay = hummock_manager.clone_base_overlay().await.unwrap().unwrap();
        let inventory = hummock_manager
            .clone_base_inventory(overlay.max_object_id(), None)
            .await
            .unwrap();
        let objects = hummock_manager
            .resolve_clone_base_inventory(overlay, inventory, 4)
            .await
            .unwrap();
        let count = objects.len() as u64;
        assert!(count >= 2);
        let base = build_remote_object_store(
            "memory",
            Arc::new(ObjectStoreMetrics::unused()),
            "test base layer",
            Arc::new(ObjectStoreConfig::default()),
        )
        .await;
        let mut total_bytes = 0;
        for (i, (_, own_path)) in objects.iter().enumerate() {
            let file = own_path.rsplit('/').next().unwrap();
            let size = 100 + i;
            base.upload(&format!("{BASE_DIR}/{file}"), Bytes::from(vec![7u8; size]))
                .await
                .unwrap();
            total_bytes += size as u64;
        }

        // A job throttled to 1 byte per second copies one object, then waits.
        let shutdown = CancellationToken::new();
        let job = CloneBaseRepatriationJob::new(hummock_manager.clone(), None, shutdown.clone());
        let status = job.status().await;
        assert_eq!(status.state(), PbRepatriationState::Idle);
        assert!(status.has_base_layer);
        let slow = CloneBaseRepatriationOptions {
            concurrency: 1,
            verify_checksum: true,
            max_bytes_per_second: 1,
        };
        let (started, status) = job.start(slow).await.unwrap();
        assert!(started);
        assert_eq!(status.state(), PbRepatriationState::Running);
        let mut receiver = job.status.subscribe();
        let status = receiver
            .wait_for(|s| s.processed_objects >= 1)
            .await
            .unwrap()
            .clone();
        assert_eq!(status.state(), PbRepatriationState::Running);
        assert_eq!(status.phase, PHASE_COPYING);
        assert_eq!(status.total_objects, count);
        assert_eq!(status.total_bytes, total_bytes);
        assert!(status.processed_objects < count);
        assert!(status.started_at_ms > 0);
        assert_eq!(status.max_bytes_per_second, 1);
        // Starting again leaves the running job alone.
        let (started, status) = job
            .start(CloneBaseRepatriationOptions {
                concurrency: 8,
                verify_checksum: false,
                max_bytes_per_second: 0,
            })
            .await
            .unwrap();
        assert!(!started);
        assert_eq!(status.concurrency, 1);
        assert!(job.is_running());

        // The leader services stop: the job fails.
        shutdown.cancel();
        let status = receiver
            .wait_for(|s| s.state() != PbRepatriationState::Running)
            .await
            .unwrap()
            .clone();
        assert_eq!(status.state(), PbRepatriationState::Failed);
        assert!(status.last_error.contains("shutting down"), "{status:?}");
        assert!(status.finished_at_ms >= status.started_at_ms);
        let copied_before = status.processed_objects;

        // A new leader starts idle; its job resumes the work.
        let job =
            CloneBaseRepatriationJob::new(hummock_manager.clone(), None, CancellationToken::new());
        assert_eq!(job.status().await.state(), PbRepatriationState::Idle);
        let fast = CloneBaseRepatriationOptions {
            concurrency: 4,
            verify_checksum: true,
            max_bytes_per_second: 0,
        };
        let report = job.run_to_completion(fast).await.unwrap();
        assert_eq!(report.inventory_objects, count);
        assert_eq!(report.delta_objects, 0);
        assert_eq!(report.already_present_objects, copied_before);
        assert_eq!(
            report.copied_server_side_objects + report.copied_streaming_objects,
            count - copied_before
        );
        assert_eq!(report.total_bytes, total_bytes);
        let status = job.status().await;
        assert_eq!(status.state(), PbRepatriationState::Done);
        assert_eq!(status.phase, PHASE_FINISHED);
        assert_eq!(status.processed_objects, count);
        assert_eq!(status.processed_bytes, status.total_bytes);
        assert!(status.last_error.is_empty());

        // Idempotent: everything is already present.
        let report = job.run_to_completion(fast).await.unwrap();
        assert_eq!(report.already_present_objects, count);
        assert_eq!(report.copied_bytes, 0);
        hummock_manager.detach_clone_base(None, 4).await.unwrap();
        assert!(!job.status().await.has_base_layer);
    }
}
