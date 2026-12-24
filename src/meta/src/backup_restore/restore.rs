// Copyright 2022 RisingWave Labs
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

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use anyhow::anyhow;
use futures::TryStreamExt;
use risingwave_backup::MetaSnapshotId;
use risingwave_backup::error::{BackupError, BackupResult};
use risingwave_backup::meta_snapshot::Metadata;
use risingwave_backup::storage::{MetaSnapshotStorage, MetaSnapshotStorageRef};
use risingwave_common::config::{MetaBackend, ObjectStoreConfig};
use risingwave_common::system_param::CLONE_BASE_STATE_STORE_KEY;
use risingwave_common::system_param::restore_status::RestoreStatus;
use risingwave_hummock_sdk::version::HummockVersion;
use risingwave_hummock_sdk::{
    HummockRawObjectId, try_get_object_id_from_path, version_checkpoint_path,
};
use risingwave_meta_model::hummock_sequence::SSTABLE_OBJECT_ID;
use risingwave_object_store::object::object_metrics::ObjectStoreMetrics;
use risingwave_object_store::object::{CloneBaseLayer, build_remote_object_store};
use risingwave_pb::hummock::{PbHummockVersionCheckpoint, PbHummockVersionCheckpointEnvelope};
use thiserror_ext::AsReport;

use crate::backup_restore::clone_overrides::{
    CloneOverrides, check_clone_overrides, clone_overrides_template, override_report_line,
};
use crate::backup_restore::restore_impl::v2::{LoaderV2, WriterModelV2ToMetaStoreV2};
use crate::backup_restore::restore_impl::{
    CloneBaseGuard, Loader, StorageOverwrite, WritePlan, Writer,
};
use crate::backup_restore::utils::{get_backup_store, get_meta_store};
use crate::controller::SqlMetaStore;
use crate::hummock::compress_payload;

/// Command-line arguments for restore.
#[derive(clap::Args, Debug, Clone)]
pub struct RestoreOpts {
    /// Id of snapshot used to restore. Available snapshots can be found in
    /// <`storage_directory>/manifest.json`.
    #[clap(long)]
    pub meta_snapshot_id: u64,
    /// Type of meta store to restore.
    #[clap(long, value_enum, default_value_t = MetaBackend::Mem)]
    pub meta_store_type: MetaBackend,
    #[clap(long, default_value_t = String::from(""))]
    pub sql_endpoint: String,
    /// Username of sql backend, required when meta backend set to MySQL or PostgreSQL.
    #[clap(long, default_value = "")]
    pub sql_username: String,
    /// Password of sql backend, required when meta backend set to MySQL or PostgreSQL.
    #[clap(long, default_value = "")]
    pub sql_password: String,
    /// Database of sql backend, required when meta backend set to MySQL or PostgreSQL.
    #[clap(long, default_value = "")]
    pub sql_database: String,
    /// Params for the URL connection, such as `sslmode=disable`.
    /// Example: `param1=value1&param2=value2`
    #[clap(long, required = false)]
    pub sql_url_params: Option<String>,
    /// Url of storage to fetch meta snapshot from.
    #[clap(long)]
    pub backup_storage_url: String,
    /// Directory of storage to fetch meta snapshot from.
    #[clap(long, default_value_t = String::from("backup"))]
    pub backup_storage_directory: String,
    /// Url of storage to restore hummock version to.
    #[clap(long)]
    pub hummock_storage_url: String,
    /// Directory of storage to restore hummock version to.
    #[clap(long, default_value_t = String::from("hummock_001"))]
    pub hummock_storage_directory: String,
    /// Print the target snapshot, but won't restore to meta store.
    #[clap(long, default_value_t = false)]
    pub dry_run: bool,
    /// The read timeout for object store
    #[clap(long, default_value_t = 600000)]
    pub read_attempt_timeout_ms: u64,
    /// The maximum number of read retry attempts for the object store.
    #[clap(long, default_value_t = 3)]
    pub read_retry_attempts: u64,
    #[clap(long, default_value_t = false)]
    /// When enabled, some system parameters of in the restored meta store will be overwritten.
    /// Specifically, system parameters `state_store`, `data_directory`, `backup_storage_url` and `backup_storage_directory` will be overwritten
    /// with the specified opts `hummock_storage_url`, `hummock_storage_directory`, `overwrite_backup_storage_url` and `overwrite_backup_storage_directory`.
    pub overwrite_hummock_storage_endpoint: bool,
    #[clap(long, required = false)]
    pub overwrite_backup_storage_url: Option<String>,
    #[clap(long, required = false)]
    pub overwrite_backup_storage_directory: Option<String>,
    /// Verify that all referenced objects exist in object store.
    #[clap(long, default_value_t = false)]
    pub validate_integrity: bool,
    /// Restore the snapshot as a clone of the cluster it was taken from, without copying its
    /// Hummock objects (copy-on-write storage).
    ///
    /// The parent's state store and data directory become a read-only base layer: objects whose
    /// id is at most the base threshold are read from it, everything the clone writes goes to
    /// `hummock_storage_url` / `hummock_storage_directory`, which must be a new location (requires
    /// `overwrite_hummock_storage_endpoint`). The object id sequence of the clone starts strictly
    /// above the threshold.
    ///
    /// The parent cluster MUST keep the meta backup `meta_snapshot_id` as long as the clone reads
    /// from its base layer: the backup pins the objects the clone reads, deleting it lets the
    /// parent's GC delete them.
    #[clap(long, default_value_t = false)]
    pub as_clone: bool,
    /// Object store URL of the base layer, as the clone reaches it. Defaults to the `state_store`
    /// recorded in the snapshot.
    #[clap(long, required = false)]
    pub clone_base_storage_url: Option<String>,
    /// Data directory of the base layer. Defaults to the `data_directory` recorded in the
    /// snapshot.
    #[clap(long, required = false)]
    pub clone_base_storage_directory: Option<String>,
    /// Lower bound of the base threshold. Every object id at or below the threshold is read from
    /// the base layer, and the clone allocates ids strictly above it. Pass the current value of
    /// the parent's `sstable_object` Hummock sequence to also cover objects the parent allocated
    /// after the snapshot.
    #[clap(long, required = false)]
    pub clone_base_object_id_floor: Option<u64>,
    /// List the base data directory and raise the threshold to the highest object id found.
    /// Costs a full listing of the parent's data directory.
    #[clap(long, default_value_t = false)]
    pub clone_base_scan_object_ids: bool,
    /// Restore as a clone even if the parent does not protect the snapshot against deletion, with
    /// a warning. By default such a restore is refused before anything is written: protect the
    /// snapshot on the parent first (`risectl meta protect-meta-snapshot`, or `backup-meta
    /// --protect-for`). Only for a base directory that nothing deletes from anymore.
    #[clap(long, default_value_t = false)]
    pub clone_base_allow_unprotected: bool,
    /// JSON file of connector overrides applied to the restored catalog before the first start:
    /// new properties of sources (and of the CDC tables created from them), sinks and connections,
    /// sink rate limits. With `as_clone`, the file must decide what the clone does with every
    /// external object (redirect, keep, pause): the restore is refused before anything is written
    /// otherwise. See `src/meta/src/backup_restore/clone_overrides.rs` for the format.
    /// The file may hold passwords: they are never printed.
    #[clap(long, required = false)]
    pub clone_overrides: Option<String>,
    /// Print a file for `--clone-overrides` that lists every external object of the backup, with
    /// its present address (no credentials) and an empty decision to fill in. Nothing is restored.
    #[clap(long, default_value_t = false)]
    pub clone_overrides_template: bool,
}

/// The base layer a cloned cluster reads from, decided at restore time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloneBasePlan {
    /// Object store URL of the base layer, without the `hummock+` prefix.
    pub url: String,
    pub data_directory: String,
    /// Objects whose id is at most this value are read from the base layer.
    pub max_object_id: u64,
}

impl CloneBasePlan {
    /// The first object id the clone may allocate.
    pub fn next_object_id(&self) -> u64 {
        self.max_object_id + 1
    }
}

/// Computes the base threshold of a clone.
///
/// Safety argument: when a backup is built, the Hummock version is read before the meta store
/// tables (including `hummock_sequence`), and an object id is always allocated from the
/// `sstable_object` sequence before the object is committed to a version or a table change log.
/// So every object referenced by the snapshot has an id strictly below the snapshot's sequence
/// value. The ids referenced by the snapshot are also included explicitly, as a second guard. The
/// objects the parent allocates later live in the parent's directory and are never referenced by
/// the clone, so they need not be covered for correctness; `floor` (the parent's current
/// sequence, given by the operator) and `scanned_max` (highest id listed in the base directory)
/// raise the threshold anyway when provided, so that the id spaces of both clusters stay
/// disjoint.
pub fn compute_clone_base_threshold(
    snapshot_sequence: Option<i64>,
    referenced_object_ids: impl IntoIterator<Item = u64>,
    floor: Option<u64>,
    scanned_max: Option<u64>,
) -> u64 {
    let from_sequence = snapshot_sequence
        .map(|seq| u64::try_from(seq).unwrap_or(0).saturating_sub(1))
        .unwrap_or(0);
    let referenced_max = referenced_object_ids.into_iter().max().unwrap_or(0);
    from_sequence
        .max(referenced_max)
        .max(floor.unwrap_or(0))
        .max(scanned_max.unwrap_or(0))
        // The threshold is never 0, which means "no base layer".
        .max(1)
}

/// Validates the clone options against the snapshot and decides the base location. Returns
/// `None` when not restoring as a clone.
fn plan_clone_base_location<S: Metadata>(
    opts: &RestoreOpts,
    metadata: &S,
) -> BackupResult<Option<(String, String)>> {
    if !opts.as_clone {
        if opts.clone_base_storage_url.is_some()
            || opts.clone_base_storage_directory.is_some()
            || opts.clone_base_object_id_floor.is_some()
            || opts.clone_base_scan_object_ids
            || opts.clone_base_allow_unprotected
        {
            return Err(BackupError::Other(anyhow!(
                "clone_base_* options require as_clone"
            )));
        }
        return Ok(None);
    }
    if !opts.overwrite_hummock_storage_endpoint {
        return Err(BackupError::Other(anyhow!(
            "as_clone requires overwrite_hummock_storage_endpoint: the clone must write to its own data directory"
        )));
    }
    // At most one base layer: a cluster that still reads from a base cannot be cloned.
    if let Some(parent_base) = metadata.system_parameter(CLONE_BASE_STATE_STORE_KEY)
        && !parent_base.trim().is_empty()
    {
        return Err(BackupError::Other(anyhow!(
            "the snapshot was taken from a cluster that still reads from a clone base layer; \
             repatriate its base objects before cloning it"
        )));
    }
    let url = match &opts.clone_base_storage_url {
        Some(url) => url.strip_prefix("hummock+").unwrap_or(url).to_owned(),
        None => metadata.storage_url()?,
    };
    let data_directory = match &opts.clone_base_storage_directory {
        Some(dir) => dir.clone(),
        None => metadata.storage_directory()?,
    };
    // Reuse the checks the nodes apply at startup.
    let probe = CloneBaseLayer::from_params(&url, &data_directory, u64::MAX)
        .map_err(|e| BackupError::Other(anyhow!(e)))?
        .ok_or_else(|| BackupError::Other(anyhow!("empty clone base storage url")))?;
    probe
        .check_disjoint_from(&opts.hummock_storage_url, &opts.hummock_storage_directory)
        .map_err(|e| BackupError::Other(anyhow!(e)))?;
    Ok(Some((url, data_directory)))
}

/// Returns the highest Hummock object id found in `data_directory`.
async fn scan_max_object_id(url: &str, data_directory: &str) -> BackupResult<Option<u64>> {
    let object_store = build_remote_object_store(
        url,
        Arc::new(ObjectStoreMetrics::unused()),
        "Clone Base Scan",
        Arc::new(ObjectStoreConfig::default()),
    )
    .await;
    let mut iter = object_store
        .list(&format!("{data_directory}/"), None, None)
        .await?;
    let mut max = None;
    while let Some(obj) = iter.try_next().await? {
        if let Some(id) = try_get_object_id_from_path(&obj.key) {
            max = max.max(Some(id.as_raw().as_raw_id()));
        }
    }
    Ok(max)
}

/// Writes the version checkpoint of the restored cluster, in its own data directory.
pub(super) async fn restore_hummock_version(
    hummock_storage_url: &str,
    hummock_storage_directory: &str,
    hummock_version: &HummockVersion,
) -> BackupResult<()> {
    let object_store = Arc::new(
        build_remote_object_store(
            hummock_storage_url,
            Arc::new(ObjectStoreMetrics::unused()),
            "Version Checkpoint",
            Arc::new(ObjectStoreConfig::default()),
        )
        .await,
    );
    let checkpoint_path = version_checkpoint_path(hummock_storage_directory);
    let checkpoint = PbHummockVersionCheckpoint {
        version: Some(hummock_version.into()),
        // Ignore stale objects. Full GC will clear them.
        stale_objects: Default::default(),
    };
    use anyhow::Context;
    use prost::Message;
    use risingwave_common::config::CheckpointCompression;

    // Use zstd compression by default. The next checkpoint written by the cluster
    // will use the configured compression algorithm from the config file.
    let compression = CheckpointCompression::Zstd;
    let raw_bytes = checkpoint.encode_to_vec();
    let compressed = compress_payload(compression, &raw_bytes)
        .context("zstd compression failed")
        .map_err(BackupError::Other)?;
    let checksum = crate::hummock::xxhash64_checksum(&compressed);
    let envelope = PbHummockVersionCheckpointEnvelope {
        compression_algorithm: compression as i32,
        payload: compressed,
        checksum: Some(checksum),
    };
    let buf = envelope.encode_to_vec();
    object_store
        .upload(&checkpoint_path, buf.into())
        .await
        .map_err(|e| BackupError::StateStorage(e.into()))?;
    Ok(())
}

/// Restores a meta store.
/// Uses `meta_store` and `backup_store` if provided.
/// Otherwise creates them based on `opts`.
///
/// `wipe` deletes every row of the meta store in the restore transaction (see
/// [`WritePlan::wipe`]). Returns the restore status, `None` for a dry run.
pub(crate) async fn restore_impl(
    opts: RestoreOpts,
    meta_store: Option<SqlMetaStore>,
    backup_store: Option<MetaSnapshotStorageRef>,
    wipe: bool,
) -> BackupResult<Option<RestoreStatus>> {
    let meta_store = match meta_store {
        None => get_meta_store(opts.clone()).await?,
        Some(m) => m,
    };
    let backup_store = match backup_store {
        None => get_backup_store(opts.clone()).await?,
        Some(b) => b,
    };
    let target_id = opts.meta_snapshot_id;
    let snapshot_list = &backup_store.manifest().await.snapshot_metadata;
    let snapshot = match snapshot_list.iter().find(|m| m.id == target_id) {
        None => {
            return Err(BackupError::Other(anyhow::anyhow!(
                "snapshot id {} not found",
                target_id
            )));
        }
        Some(s) => s,
    };
    let base_guard = opts.as_clone.then(|| CloneBaseGuard {
        backup_store: backup_store.clone(),
        snapshot_id: target_id,
        allow_unprotected: opts.clone_base_allow_unprotected,
    });
    if let Some(guard) = &base_guard {
        guard.check().await?;
    }

    // A clone reads its objects from the base layer, which `dispatch` validates.
    if opts.validate_integrity && !opts.as_clone {
        tracing::info!("Start integrity validation.");
        validate_integrity(
            snapshot.objects.clone(),
            &opts.hummock_storage_url,
            &opts.hummock_storage_directory,
        )
        .await
        .inspect_err(|_| tracing::error!("Fail integrity validation."))?;
        tracing::info!("Succeed integrity validation.");
    }
    let format_version = snapshot.format_version;
    if format_version < 2 {
        unimplemented!("not supported: write model V1 to meta store V2");
    }
    dispatch(
        target_id,
        &opts,
        LoaderV2::new(backup_store),
        WriterModelV2ToMetaStoreV2::new(meta_store),
        wipe,
        base_guard.as_ref(),
    )
    .await
}

/// Checks that the snapshot was taken by a cluster whose meta store schema is the one of this
/// version. The restore inserts the snapshot's list of applied migrations along with its rows: a
/// different version would leave the schema and that list out of step, and the next start would
/// fail to migrate. Restore with the version that took the backup, then start the new version,
/// which migrates the restored meta store as in an ordinary upgrade.
fn check_migrations<S: Metadata>(metadata: &S) -> BackupResult<()> {
    use risingwave_meta_model_migration::{Migrator, MigratorTrait};

    let known: BTreeSet<String> = Migrator::migrations()
        .iter()
        .map(|m| m.name().to_owned())
        .collect();
    let restored: BTreeSet<String> = metadata.migration_names().into_iter().collect();
    if known == restored {
        return Ok(());
    }
    let missing = known.difference(&restored).count();
    let unknown = restored.difference(&known).count();
    Err(BackupError::Other(anyhow!(
        "the backup was taken by another version: {missing} meta store migration(s) of this \
         version are not in the backup and {unknown} migration(s) of the backup are unknown to \
         this version; restore it with the version that took it, then start this version"
    )))
}

async fn dispatch<L: Loader<S>, W: Writer<S>, S: Metadata>(
    target_id: MetaSnapshotId,
    opts: &RestoreOpts,
    loader: L,
    writer: W,
    wipe: bool,
    base_guard: Option<&CloneBaseGuard>,
) -> BackupResult<Option<RestoreStatus>> {
    // Validate parameters.
    if opts.overwrite_hummock_storage_endpoint
        && (opts.overwrite_backup_storage_url.is_none()
            || opts.overwrite_backup_storage_directory.is_none())
    {
        return Err(BackupError::Other(anyhow::anyhow!("overwrite_hummock_storage_endpoint, overwrite_backup_storage_url, overwrite_backup_storage_directory must be set simultaneously".to_owned())));
    }

    // Read the overrides first: a malformed file fails before anything is written.
    let clone_overrides = opts
        .clone_overrides
        .as_deref()
        .map(CloneOverrides::load)
        .transpose()?;

    // Restore meta store.
    let target_snapshot = loader.load(target_id).await?;
    if opts.clone_overrides_template {
        let metadata = target_snapshot
            .metadata
            .as_v2()
            .ok_or_else(|| BackupError::Other(anyhow!("no template for this format of backup")))?;
        println!("{}", clone_overrides_template(metadata));
        return Ok(None);
    }
    // Without a file, a clone has the default decisions: none.
    let clone_overrides = clone_overrides.or_else(|| opts.as_clone.then(CloneOverrides::default));
    if let Some(overrides) = &clone_overrides
        && let Some(metadata) = target_snapshot.metadata.as_v2()
    {
        check_clone_overrides(overrides, metadata, opts.as_clone)?;
    }
    let clone_base = match plan_clone_base_location(opts, &target_snapshot.metadata)? {
        None => None,
        Some((url, data_directory)) => {
            let metadata = &target_snapshot.metadata;
            let scanned_max = if opts.clone_base_scan_object_ids {
                scan_max_object_id(&url, &data_directory).await?
            } else {
                None
            };
            let referenced = metadata
                .hummock_version_ref()
                .get_object_ids()
                .map(|id| id.as_raw().as_raw_id())
                .chain(
                    metadata
                        .table_change_log_object_ids()
                        .into_iter()
                        .map(|id| id.as_raw_id()),
                );
            let max_object_id = compute_clone_base_threshold(
                metadata.hummock_sequence(SSTABLE_OBJECT_ID),
                referenced,
                opts.clone_base_object_id_floor,
                scanned_max,
            );
            let plan = CloneBasePlan {
                url,
                data_directory,
                max_object_id,
            };
            tracing::info!(
                max_object_id = plan.max_object_id,
                base_data_directory = plan.data_directory,
                "restoring as a clone with a read-only base layer"
            );
            Some(plan)
        }
    };
    if !opts.overwrite_hummock_storage_endpoint {
        let storage_url = target_snapshot.metadata.storage_url()?;
        if storage_url != opts.hummock_storage_url {
            return Err(BackupError::Other(anyhow::anyhow!(
                "storage_url mismatch: {} {}",
                storage_url,
                opts.hummock_storage_url
            )));
        }
        let storage_directory = target_snapshot.metadata.storage_directory()?;
        if storage_directory != opts.hummock_storage_directory {
            return Err(BackupError::Other(anyhow::anyhow!(
                "storage_directory mismatch: {} {}",
                storage_directory,
                opts.hummock_storage_directory
            )));
        }
    }

    if opts.validate_integrity
        && let Some(plan) = &clone_base
    {
        tracing::info!("Start integrity validation of the clone base layer.");
        let objects = target_snapshot
            .metadata
            .hummock_version_ref()
            .get_object_ids()
            .map(|id| id.as_raw())
            .chain(target_snapshot.metadata.table_change_log_object_ids())
            .collect();
        validate_integrity(objects, &plan.url, &plan.data_directory)
            .await
            .inspect_err(|_| tracing::error!("Fail integrity validation."))?;
        tracing::info!("Succeed integrity validation.");
    }

    if opts.dry_run {
        tracing::info!("Complete dry run.");
        return Ok(None);
    }
    check_migrations(&target_snapshot.metadata)?;

    // Restore meta store.
    let storage = opts
        .overwrite_hummock_storage_endpoint
        .then(|| StorageOverwrite {
            state_store: format!("hummock+{}", opts.hummock_storage_url),
            data_directory: opts.hummock_storage_directory.clone(),
            backup_storage_url: opts.overwrite_backup_storage_url.clone().unwrap(),
            backup_storage_directory: opts.overwrite_backup_storage_directory.clone().unwrap(),
        });
    let plan = WritePlan {
        wipe,
        storage,
        clone_base: clone_base.as_ref(),
        overrides: clone_overrides.as_ref(),
        backup_id: target_id,
        base_guard,
        checkpoint_location: (&opts.hummock_storage_url, &opts.hummock_storage_directory),
    };
    let status = writer.write(target_snapshot, &plan).await?;
    for o in &status.overrides {
        let line = override_report_line(o);
        // Also on stdout: the clone tool records what was rewritten.
        println!("clone override: {line}");
        tracing::info!("clone override: {line}");
    }
    Ok(Some(status))
}

pub async fn restore(opts: RestoreOpts) -> BackupResult<()> {
    tracing::info!("restore with opts: {:#?}", opts);
    let result = restore_impl(opts, None, None, false).await;
    match &result {
        Ok(_) => {
            tracing::info!("command succeeded");
        }
        Err(e) => {
            tracing::warn!(error = %e.as_report(), "command failed");
        }
    }
    result.map(|_| ())
}

async fn validate_integrity(
    mut object_ids: HashSet<HummockRawObjectId>,
    hummock_storage_url: &str,
    hummock_storage_directory: &str,
) -> BackupResult<()> {
    tracing::info!("expect {} objects", object_ids.len());
    let object_store = Arc::new(
        build_remote_object_store(
            hummock_storage_url,
            Arc::new(ObjectStoreMetrics::unused()),
            "Version Checkpoint",
            Arc::new(ObjectStoreConfig::default()),
        )
        .await,
    );
    let mut iter = object_store
        .list(hummock_storage_directory, None, None)
        .await?;
    while let Some(obj) = iter.try_next().await? {
        let Some(obj_id) = try_get_object_id_from_path(&obj.key) else {
            continue;
        };
        if object_ids.remove(&obj_id.as_raw()) && object_ids.is_empty() {
            break;
        }
    }
    if object_ids.is_empty() {
        return Ok(());
    }
    Err(BackupError::Other(anyhow!(
        "referenced objects not found in object store: {:?}",
        object_ids
    )))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Mutex;

    use clap::Parser;
    use risingwave_backup::meta_snapshot::MetaSnapshot;
    use risingwave_backup::meta_snapshot_v2::MetadataV2;
    use risingwave_common::system_param::reader::SystemParamsRead;
    use risingwave_meta_model::{hummock_sequence, serde_seaql_migration, system_parameter};
    use sea_orm::{ActiveModelTrait, ActiveValue, EntityTrait};

    use super::*;
    use crate::backup_restore::restore_impl::v2::set_clone_base_in_meta_store;
    use crate::controller::system_param::system_params_from_db;

    #[derive(Parser)]
    struct Cli {
        #[clap(flatten)]
        opts: RestoreOpts,
    }

    const CLONE_ARGS: &[&str] = &[
        "--hummock-storage-directory",
        "clone_dir",
        "--overwrite-hummock-storage-endpoint",
        "--overwrite-backup-storage-url",
        "memory",
        "--overwrite-backup-storage-directory",
        "clone_backup",
        "--as-clone",
    ];

    fn parse_opts(extra: &[&str]) -> RestoreOpts {
        let mut args = vec![
            "restore",
            "--meta-snapshot-id",
            "1",
            "--backup-storage-url",
            "memory",
            "--hummock-storage-url",
            "memory",
        ];
        args.extend_from_slice(extra);
        Cli::parse_from(args).opts
    }

    fn param(name: &str, value: &str) -> system_parameter::Model {
        system_parameter::Model {
            name: name.to_owned(),
            value: value.to_owned(),
            is_mutable: false,
            description: None,
        }
    }

    pub(crate) fn parent_metadata(sstable_object_seq: i64, clone_base: &str) -> MetadataV2 {
        MetadataV2 {
            system_parameters: vec![
                param("state_store", "hummock+memory"),
                param("data_directory", "parent_dir"),
                param("backup_storage_url", "memory"),
                param("backup_storage_directory", "parent_backup"),
                param("clone_base_state_store", clone_base),
            ],
            hummock_sequences: vec![hummock_sequence::Model {
                name: SSTABLE_OBJECT_ID.to_owned(),
                seq: sstable_object_seq,
            }],
            seaql_migrations: this_version_migrations(),
            ..Default::default()
        }
    }

    pub(crate) fn this_version_migrations() -> Vec<serde_seaql_migration::Model> {
        use risingwave_meta_model_migration::{Migrator, MigratorTrait};
        Migrator::migrations()
            .iter()
            .map(|m| serde_seaql_migration::Model {
                version: m.name().to_owned(),
                applied_at: 0,
            })
            .collect()
    }

    #[test]
    fn test_compute_threshold() {
        // The next id to allocate was 42: every allocated id is at most 41.
        assert_eq!(compute_clone_base_threshold(Some(42), [], None, None), 41);
        // Referenced ids are covered even if the sequence were inconsistent.
        assert_eq!(
            compute_clone_base_threshold(Some(42), [7, 50], None, None),
            50
        );
        // The operator floor and the scan raise the threshold.
        assert_eq!(
            compute_clone_base_threshold(Some(42), [7], Some(1000), None),
            1000
        );
        assert_eq!(
            compute_clone_base_threshold(Some(42), [7], Some(100), Some(2000)),
            2000
        );
        // Never 0, which would mean "no base layer".
        assert_eq!(compute_clone_base_threshold(None, [], None, None), 1);
        assert_eq!(compute_clone_base_threshold(Some(1), [], None, None), 1);
        assert_eq!(compute_clone_base_threshold(Some(-5), [], None, None), 1);
    }

    #[test]
    fn test_plan_clone_base_location() {
        let metadata = parent_metadata(42, "");

        // Not a clone.
        assert_eq!(
            plan_clone_base_location(&parse_opts(&[]), &metadata).unwrap(),
            None
        );
        // clone_base_* options without as_clone.
        assert!(
            plan_clone_base_location(
                &parse_opts(&["--clone-base-object-id-floor", "5"]),
                &metadata
            )
            .is_err()
        );
        // as_clone without a new data directory.
        assert!(plan_clone_base_location(&parse_opts(&["--as-clone"]), &metadata).is_err());
        // Defaults to the parent's location recorded in the snapshot.
        assert_eq!(
            plan_clone_base_location(&parse_opts(CLONE_ARGS), &metadata).unwrap(),
            Some(("memory".to_owned(), "parent_dir".to_owned()))
        );
        // Explicit base location.
        let mut args = CLONE_ARGS.to_vec();
        args.extend([
            "--clone-base-storage-url",
            "hummock+fs:///parent",
            "--clone-base-storage-directory",
            "hummock_001",
        ]);
        assert_eq!(
            plan_clone_base_location(&parse_opts(&args), &metadata).unwrap(),
            Some(("fs:///parent".to_owned(), "hummock_001".to_owned()))
        );
        // The clone's own directory must not overlap the base.
        let mut args = CLONE_ARGS.to_vec();
        args.extend(["--clone-base-storage-directory", "clone_dir"]);
        assert!(plan_clone_base_location(&parse_opts(&args), &metadata).is_err());
        let mut args = CLONE_ARGS.to_vec();
        args.extend(["--clone-base-storage-directory", "clone_dir/sub"]);
        assert!(plan_clone_base_location(&parse_opts(&args), &metadata).is_err());
        // A cluster that still has a base layer cannot be cloned.
        let chained = parent_metadata(42, "hummock+memory");
        assert!(plan_clone_base_location(&parse_opts(CLONE_ARGS), &chained).is_err());
    }

    struct MockLoader(Mutex<Option<MetaSnapshot<MetadataV2>>>);

    #[async_trait::async_trait]
    impl Loader<MetadataV2> for MockLoader {
        async fn load(&self, _id: MetaSnapshotId) -> BackupResult<MetaSnapshot<MetadataV2>> {
            Ok(self.0.lock().unwrap().take().unwrap())
        }
    }

    #[derive(Default, Clone)]
    struct MockWriter {
        written: Arc<Mutex<bool>>,
        clone_base: Arc<Mutex<Option<CloneBasePlan>>>,
    }

    #[async_trait::async_trait]
    impl Writer<MetadataV2> for MockWriter {
        async fn write(
            &self,
            _s: MetaSnapshot<MetadataV2>,
            plan: &WritePlan<'_>,
        ) -> BackupResult<RestoreStatus> {
            *self.written.lock().unwrap() = true;
            *self.clone_base.lock().unwrap() = plan.clone_base.cloned();
            Ok(RestoreStatus {
                state: risingwave_common::system_param::restore_status::RestoreState::Complete,
                backup_id: plan.backup_id,
                restored_at: String::new(),
                as_clone: plan.clone_base.is_some(),
                overrides: vec![],
            })
        }
    }

    async fn run_dispatch(metadata: MetadataV2, args: &[&str]) -> BackupResult<MockWriter> {
        let loader = MockLoader(Mutex::new(Some(MetaSnapshot {
            format_version: 2,
            id: 1,
            metadata,
        })));
        let writer = MockWriter::default();
        dispatch(1, &parse_opts(args), loader, writer.clone(), false, None).await?;
        Ok(writer)
    }

    #[tokio::test]
    async fn test_dispatch_as_clone() {
        // Plain restore: no clone base.
        let mut args = CLONE_ARGS.to_vec();
        args.retain(|a| *a != "--as-clone");
        let writer = run_dispatch(parent_metadata(42, ""), &args).await.unwrap();
        assert_eq!(*writer.clone_base.lock().unwrap(), None);

        // As clone: the threshold covers the snapshot's sequence.
        let writer = run_dispatch(parent_metadata(42, ""), CLONE_ARGS)
            .await
            .unwrap();
        assert_eq!(
            *writer.clone_base.lock().unwrap(),
            Some(CloneBasePlan {
                url: "memory".to_owned(),
                data_directory: "parent_dir".to_owned(),
                max_object_id: 41,
            })
        );

        // As clone with the parent's current sequence as floor.
        let mut args = CLONE_ARGS.to_vec();
        args.extend(["--clone-base-object-id-floor", "5000"]);
        let writer = run_dispatch(parent_metadata(42, ""), &args).await.unwrap();
        assert_eq!(
            writer
                .clone_base
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .max_object_id,
            5000
        );

        // Refused before anything is written.
        let writer = MockWriter::default();
        let loader = MockLoader(Mutex::new(Some(MetaSnapshot {
            format_version: 2,
            id: 1,
            metadata: parent_metadata(42, "hummock+memory"),
        })));
        assert!(
            dispatch(
                1,
                &parse_opts(CLONE_ARGS),
                loader,
                writer.clone(),
                false,
                None
            )
            .await
            .is_err()
        );
        assert!(!*writer.written.lock().unwrap());
    }

    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_set_clone_base_in_meta_store() {
        let meta_store = SqlMetaStore::for_test().await;
        let db = &meta_store.conn;
        // Restored rows of the parent: its sequence, and an empty clone base parameter.
        hummock_sequence::ActiveModel {
            name: ActiveValue::Set(SSTABLE_OBJECT_ID.to_owned()),
            seq: ActiveValue::Set(42),
        }
        .insert(db)
        .await
        .unwrap();
        for (k, v) in [
            ("state_store", "hummock+memory"),
            ("data_directory", "clone_dir"),
            ("clone_base_state_store", ""),
        ] {
            system_parameter::ActiveModel::from(param(k, v))
                .insert(db)
                .await
                .unwrap();
        }

        let plan = CloneBasePlan {
            url: "fs:///parent".to_owned(),
            data_directory: "parent_dir".to_owned(),
            max_object_id: 1000,
        };
        set_clone_base_in_meta_store(db, &plan).await.unwrap();

        let seq = hummock_sequence::Entity::find_by_id(SSTABLE_OBJECT_ID.to_owned())
            .one(db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(seq.seq, 1001);

        // The nodes of the clone read the base layer from the system parameters.
        let params =
            system_params_from_db(system_parameter::Entity::find().all(db).await.unwrap()).unwrap();
        let reader = risingwave_common::system_param::reader::SystemParamsReader::new(&params);
        assert_eq!(
            reader.clone_base_state_store().expose(),
            "hummock+fs:///parent"
        );
        let base = CloneBaseLayer::from_system_params(&reader).unwrap();
        assert_eq!(base.url, "fs:///parent");
        assert_eq!(base.data_directory, "parent_dir");
        assert_eq!(base.max_object_id, 1000);

        // The sequence never moves backwards.
        hummock_sequence::Entity::update(hummock_sequence::ActiveModel {
            name: ActiveValue::Unchanged(SSTABLE_OBJECT_ID.to_owned()),
            seq: ActiveValue::Set(5000),
        })
        .exec(db)
        .await
        .unwrap();
        set_clone_base_in_meta_store(db, &plan).await.unwrap();
        let seq = hummock_sequence::Entity::find_by_id(SSTABLE_OBJECT_ID.to_owned())
            .one(db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(seq.seq, 5000);
    }

    /// Full restore as a clone into a SQL meta store whose tables were emptied, as the backup
    /// integration tests do.
    #[cfg(not(madsim))]
    #[tokio::test]
    async fn test_restore_as_clone_end_to_end() {
        use risingwave_backup::storage::{MetaSnapshotStorage, unused};
        use sea_orm::{ConnectionTrait, Statement};

        let meta_store = SqlMetaStore::for_test().await;
        let db = &meta_store.conn;
        let migrations = serde_seaql_migration::Entity::find().all(db).await.unwrap();
        let backend = db.get_database_backend();
        db.execute(Statement::from_string(backend, "PRAGMA foreign_keys = OFF"))
            .await
            .unwrap();
        let tables = db
            .query_all(Statement::from_string(
                backend,
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
            ))
            .await
            .unwrap();
        for row in tables {
            let table: String = row.try_get("", "name").unwrap();
            db.execute(Statement::from_string(
                backend,
                format!("DELETE FROM \"{table}\""),
            ))
            .await
            .unwrap();
        }
        db.execute(Statement::from_string(backend, "PRAGMA foreign_keys = ON"))
            .await
            .unwrap();

        let mut metadata = parent_metadata(42, "");
        assert_eq!(metadata.seaql_migrations.len(), migrations.len());
        metadata.seaql_migrations = migrations;
        let backup_store = unused().await;
        backup_store
            .create(
                &MetaSnapshot {
                    format_version: 2,
                    id: 1,
                    metadata,
                },
                None,
            )
            .await
            .unwrap();

        let mut args = CLONE_ARGS.to_vec();
        args.extend(["--clone-base-object-id-floor", "777"]);
        let backup_store = Arc::new(backup_store);
        // The parent does not protect the snapshot: refused before anything is written.
        let err = restore_impl(
            parse_opts(&args),
            Some(meta_store.clone()),
            Some(backup_store.clone()),
            false,
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("risectl meta protect-meta-snapshot --snapshot-id 1 --holder"),
            "{err}"
        );
        assert!(
            system_parameter::Entity::find()
                .all(db)
                .await
                .unwrap()
                .is_empty()
        );
        // Protected by the parent: accepted.
        backup_store.protect(1, "clone-a").await.unwrap();
        let status = restore_impl(
            parse_opts(&args),
            Some(meta_store.clone()),
            Some(backup_store),
            false,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(status.is_complete());
        assert!(status.as_clone);

        let params =
            system_params_from_db(system_parameter::Entity::find().all(db).await.unwrap()).unwrap();
        let reader = risingwave_common::system_param::reader::SystemParamsReader::new(&params);
        assert_eq!(reader.data_directory(), "clone_dir");
        assert_eq!(reader.backup_storage_directory(), "clone_backup");
        // The completion marker.
        assert_eq!(
            RestoreStatus::parse(reader.restore_status()).unwrap(),
            Some(status)
        );
        let base = CloneBaseLayer::from_system_params(&reader).unwrap();
        assert_eq!(base.url, "memory");
        assert_eq!(base.data_directory, "parent_dir");
        assert_eq!(base.max_object_id, 777);
        let seq = hummock_sequence::Entity::find_by_id(SSTABLE_OBJECT_ID.to_owned())
            .one(db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(seq.seq, 778);
    }
}
