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

//! Bootstrap of a meta node from a meta backup, and the completion marker of a restore.
//!
//! A cluster created from the backup of another one (a clone) must find its meta store filled
//! before its first start. When restore parameters are given (`--bootstrap-restore-*`, or the
//! `RW_BOOTSTRAP_RESTORE_*` environment variables) and the meta store is empty, the leader meta
//! node restores the backup as a clone itself (the code path of `risectl meta restore-meta
//! --as-clone`), then starts normally, or exits with code 0 with `--bootstrap-restore-only`.
//!
//! Every start checks the `restore_status` system parameter, written by the restore as its last
//! step (see [`RestoreStatus`]):
//!
//! | meta store                          | without parameters | with parameters        |
//! |-------------------------------------|--------------------|------------------------|
//! | empty                               | normal bootstrap   | restore, then start    |
//! | restore complete                    | start              | start (params ignored) |
//! | restore in progress                 | refuse             | refuse                 |
//! | filled, no status (normal cluster)  | start              | refuse                 |
//!
//! A refusal or a failed restore exits the process with [`EXIT_DEFINITIVE`] or
//! [`EXIT_RETRYABLE`], after one JSON line on stderr that gives the reason.

use risingwave_backup::error::BackupError;
use risingwave_backup::storage::MetaSnapshotStorageRef;
use risingwave_common::system_param::RESTORE_STATUS_KEY;
use risingwave_common::system_param::restore_status::RestoreStatus;
use risingwave_meta_model::system_parameter;
use risingwave_pb::meta::PbSystemParams;
use sea_orm::EntityTrait;
use thiserror_ext::AsReport;

use crate::backup_restore::{RestoreOpts, restore_impl};
use crate::controller::SqlMetaStore;

/// Exit code of a failed bootstrap that may succeed when retried as is: the restore failed on
/// the backup storage, the object store or the meta store, and left the meta store empty.
pub const EXIT_RETRYABLE: i32 = 75;
/// Exit code of a failed bootstrap or a refused start that needs an operator: invalid parameters
/// or overrides, unknown backup, backup taken by another version, or a meta store that must be
/// emptied (`meta_store` is `half_written` or `filled` in the JSON line).
pub const EXIT_DEFINITIVE: i32 = 78;

/// Restore parameters of a meta node that bootstraps itself from a meta backup. The restore is
/// requested by `backup_id`; the other storage locations default to the node's own system
/// parameters.
#[derive(clap::Args, Debug, Clone, Default)]
pub struct BootstrapRestoreOpts {
    /// Id of the meta backup to restore when the meta store is empty. Restores it as a clone of
    /// the cluster it was taken from (copy-on-write storage), like `risectl meta restore-meta
    /// --as-clone`.
    #[clap(
        id = "bootstrap_restore_backup_id",
        long = "bootstrap-restore-backup-id",
        env = "RW_BOOTSTRAP_RESTORE_BACKUP_ID"
    )]
    pub backup_id: Option<u64>,

    /// Storage URL of the backups of the parent cluster.
    #[clap(
        id = "bootstrap_restore_backup_storage_url",
        long = "bootstrap-restore-backup-storage-url",
        env = "RW_BOOTSTRAP_RESTORE_BACKUP_STORAGE_URL"
    )]
    pub backup_storage_url: Option<String>,

    /// Storage directory of the backups of the parent cluster.
    #[clap(
        id = "bootstrap_restore_backup_storage_directory",
        long = "bootstrap-restore-backup-storage-directory",
        env = "RW_BOOTSTRAP_RESTORE_BACKUP_STORAGE_DIRECTORY"
    )]
    pub backup_storage_directory: Option<String>,

    /// Object store URL of the clone's own data, without `hummock+`. Defaults to the node's
    /// `state_store`.
    #[clap(
        id = "bootstrap_restore_hummock_storage_url",
        long = "bootstrap-restore-hummock-storage-url",
        env = "RW_BOOTSTRAP_RESTORE_HUMMOCK_STORAGE_URL"
    )]
    pub hummock_storage_url: Option<String>,

    /// Data directory of the clone. Defaults to the node's `data_directory`.
    #[clap(
        id = "bootstrap_restore_hummock_storage_directory",
        long = "bootstrap-restore-hummock-storage-directory",
        env = "RW_BOOTSTRAP_RESTORE_HUMMOCK_STORAGE_DIRECTORY"
    )]
    pub hummock_storage_directory: Option<String>,

    /// Backup storage URL of the clone. Defaults to the node's `backup_storage_url`.
    #[clap(
        id = "bootstrap_restore_overwrite_backup_storage_url",
        long = "bootstrap-restore-overwrite-backup-storage-url",
        env = "RW_BOOTSTRAP_RESTORE_OVERWRITE_BACKUP_STORAGE_URL"
    )]
    pub overwrite_backup_storage_url: Option<String>,

    /// Backup storage directory of the clone. Defaults to the node's
    /// `backup_storage_directory`.
    #[clap(
        id = "bootstrap_restore_overwrite_backup_storage_directory",
        long = "bootstrap-restore-overwrite-backup-storage-directory",
        env = "RW_BOOTSTRAP_RESTORE_OVERWRITE_BACKUP_STORAGE_DIRECTORY"
    )]
    pub overwrite_backup_storage_directory: Option<String>,

    /// Object store URL of the base layer as the clone reaches it. Defaults to the parent's
    /// `state_store` recorded in the backup.
    #[clap(
        id = "bootstrap_restore_clone_base_storage_url",
        long = "bootstrap-restore-clone-base-storage-url",
        env = "RW_BOOTSTRAP_RESTORE_CLONE_BASE_STORAGE_URL"
    )]
    pub clone_base_storage_url: Option<String>,

    /// Data directory of the base layer. Defaults to the parent's `data_directory` recorded in
    /// the backup.
    #[clap(
        id = "bootstrap_restore_clone_base_storage_directory",
        long = "bootstrap-restore-clone-base-storage-directory",
        env = "RW_BOOTSTRAP_RESTORE_CLONE_BASE_STORAGE_DIRECTORY"
    )]
    pub clone_base_storage_directory: Option<String>,

    /// Lower bound of the base threshold: the parent's object id sequence at the cut (`risectl
    /// hummock next-object-id`).
    #[clap(
        id = "bootstrap_restore_object_id_floor",
        long = "bootstrap-restore-object-id-floor",
        env = "RW_BOOTSTRAP_RESTORE_OBJECT_ID_FLOOR"
    )]
    pub object_id_floor: Option<u64>,

    /// JSON file of connector overrides (see `clone_overrides.rs`). It may hold passwords:
    /// mount it as a secret and delete it after the bootstrap.
    #[clap(
        id = "bootstrap_restore_clone_overrides",
        long = "bootstrap-restore-clone-overrides",
        env = "RW_BOOTSTRAP_RESTORE_CLONE_OVERRIDES"
    )]
    pub clone_overrides: Option<String>,

    /// Check that every object the backup references exists in the base layer.
    #[clap(
        id = "bootstrap_restore_validate_integrity",
        long = "bootstrap-restore-validate-integrity",
        env = "RW_BOOTSTRAP_RESTORE_VALIDATE_INTEGRITY"
    )]
    pub validate_integrity: bool,

    /// Exit with code 0 once the meta store is restored (or found already restored), without
    /// starting. Lets a container of the parent's version restore the backup before the
    /// cluster starts with another version, which migrates the meta store.
    #[clap(
        id = "bootstrap_restore_only",
        long = "bootstrap-restore-only",
        env = "RW_BOOTSTRAP_RESTORE_ONLY"
    )]
    pub restore_only: bool,
}

impl BootstrapRestoreOpts {
    /// Builds the options of `risectl meta restore-meta --as-clone`, the storage locations of
    /// the clone defaulting to the node's own system parameters.
    fn to_restore_opts(&self, node_params: &PbSystemParams) -> Result<RestoreOpts, String> {
        fn required(value: Option<&String>, what: &str) -> Result<String, String> {
            value
                .filter(|v| !v.is_empty())
                .cloned()
                .ok_or_else(|| format!("missing {what}"))
        }
        let state_store = node_params
            .state_store
            .as_ref()
            .map(|s| s.strip_prefix("hummock+").unwrap_or(s).to_owned());
        Ok(RestoreOpts {
            meta_snapshot_id: self
                .backup_id
                .ok_or("missing --bootstrap-restore-backup-id")?,
            meta_store_type: Default::default(),
            sql_endpoint: String::new(),
            sql_username: String::new(),
            sql_password: String::new(),
            sql_database: String::new(),
            sql_url_params: None,
            backup_storage_url: required(
                self.backup_storage_url.as_ref(),
                "--bootstrap-restore-backup-storage-url",
            )?,
            backup_storage_directory: required(
                self.backup_storage_directory.as_ref(),
                "--bootstrap-restore-backup-storage-directory",
            )?,
            hummock_storage_url: required(
                self.hummock_storage_url.as_ref().or(state_store.as_ref()),
                "--bootstrap-restore-hummock-storage-url (or state_store)",
            )?,
            hummock_storage_directory: required(
                self.hummock_storage_directory
                    .as_ref()
                    .or(node_params.data_directory.as_ref()),
                "--bootstrap-restore-hummock-storage-directory (or data_directory)",
            )?,
            dry_run: false,
            read_attempt_timeout_ms: 600000,
            read_retry_attempts: 3,
            overwrite_hummock_storage_endpoint: true,
            overwrite_backup_storage_url: Some(required(
                self.overwrite_backup_storage_url
                    .as_ref()
                    .or(node_params.backup_storage_url.as_ref()),
                "--bootstrap-restore-overwrite-backup-storage-url (or backup_storage_url)",
            )?),
            overwrite_backup_storage_directory: Some(required(
                self.overwrite_backup_storage_directory
                    .as_ref()
                    .or(node_params.backup_storage_directory.as_ref()),
                "--bootstrap-restore-overwrite-backup-storage-directory (or backup_storage_directory)",
            )?),
            validate_integrity: self.validate_integrity,
            as_clone: true,
            clone_base_storage_url: self.clone_base_storage_url.clone(),
            clone_base_storage_directory: self.clone_base_storage_directory.clone(),
            clone_base_object_id_floor: self.object_id_floor,
            clone_base_scan_object_ids: false,
            clone_overrides: self.clone_overrides.clone(),
        })
    }
}

/// The state of the meta store, as reported on a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaStoreState {
    /// No row but those of the schema migrations: nothing to clean before a retry.
    Empty,
    /// A restore committed part of its writes.
    HalfWritten,
    /// A cluster not created by a completed restore.
    Filled,
    Unknown,
}

impl MetaStoreState {
    fn as_str(self) -> &'static str {
        match self {
            MetaStoreState::Empty => "empty",
            MetaStoreState::HalfWritten => "half_written",
            MetaStoreState::Filled => "filled",
            MetaStoreState::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BootstrapOutcome {
    /// No restore requested, and no restore in progress: ordinary start.
    NotRequested,
    /// The meta store was restored by an earlier run; the restore parameters are ignored.
    AlreadyRestored(RestoreStatus),
    /// The meta store has just been restored.
    Restored(RestoreStatus),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapFailure {
    pub retryable: bool,
    pub meta_store: MetaStoreState,
    pub reason: String,
}

impl BootstrapFailure {
    fn definitive(meta_store: MetaStoreState, reason: impl Into<String>) -> Self {
        Self {
            retryable: false,
            meta_store,
            reason: reason.into(),
        }
    }

    pub fn exit_code(&self) -> i32 {
        if self.retryable {
            EXIT_RETRYABLE
        } else {
            EXIT_DEFINITIVE
        }
    }

    /// Logs the failure and exits the process.
    fn exit(self) -> ! {
        let code = self.exit_code();
        tracing::error!(
            retryable = self.retryable,
            exit_code = code,
            meta_store = self.meta_store.as_str(),
            reason = %self.reason,
            "meta node bootstrap failed"
        );
        print_result_line(serde_json::json!({
            "event": "meta_bootstrap",
            "outcome": "failed",
            "retryable": self.retryable,
            "exit_code": code,
            "meta_store": self.meta_store.as_str(),
            "reason": self.reason,
        }));
        std::process::exit(code)
    }
}

/// One JSON line on stderr, written synchronously so that it is never lost by an exit.
fn print_result_line(line: serde_json::Value) {
    eprintln!("{line}");
}

/// Whether the meta store holds no row but those the schema migrations insert: the system
/// parameters are written at the first start of a cluster, and by every restore.
async fn is_empty(meta_store: &SqlMetaStore) -> Result<bool, sea_orm::DbErr> {
    Ok(system_parameter::Entity::find()
        .one(&meta_store.conn)
        .await?
        .is_none())
}

/// The restore status recorded in the meta store, if any.
async fn read_restore_status(
    meta_store: &SqlMetaStore,
) -> Result<Option<RestoreStatus>, BootstrapFailure> {
    let value = system_parameter::Entity::find_by_id(RESTORE_STATUS_KEY)
        .one(&meta_store.conn)
        .await
        .map_err(|e| BootstrapFailure {
            retryable: true,
            meta_store: MetaStoreState::Unknown,
            reason: format!("cannot read the meta store: {}", e.as_report()),
        })?
        .map(|m| m.value)
        .unwrap_or_default();
    RestoreStatus::parse(&value)
        .map_err(|e| BootstrapFailure::definitive(MetaStoreState::HalfWritten, e))
}

/// Decides how the meta node starts, and restores the backup when requested on an empty meta
/// store. Must run after the schema migrations and before anything else reads the meta store.
pub async fn run_bootstrap(
    meta_store: &SqlMetaStore,
    opts: &BootstrapRestoreOpts,
    node_params: &PbSystemParams,
) -> Result<BootstrapOutcome, BootstrapFailure> {
    run_bootstrap_with(meta_store, opts, node_params, None).await
}

/// [`run_bootstrap`], reading the backup from `backup_store` when given (tests).
async fn run_bootstrap_with(
    meta_store: &SqlMetaStore,
    opts: &BootstrapRestoreOpts,
    node_params: &PbSystemParams,
    backup_store: Option<MetaSnapshotStorageRef>,
) -> Result<BootstrapOutcome, BootstrapFailure> {
    let requested = opts.backup_id.is_some();
    if opts.restore_only && !requested {
        return Err(BootstrapFailure::definitive(
            MetaStoreState::Unknown,
            "--bootstrap-restore-only requires --bootstrap-restore-backup-id",
        ));
    }
    match read_restore_status(meta_store).await? {
        Some(status) if !status.is_complete() => {
            return Err(BootstrapFailure::definitive(
                MetaStoreState::HalfWritten,
                format!(
                    "the meta store holds a restore of backup {} that did not complete \
                     (started at {}): empty the meta store and restore again",
                    status.backup_id, status.restored_at
                ),
            ));
        }
        Some(status) => {
            if requested {
                tracing::info!(
                    backup_id = status.backup_id,
                    requested_backup_id = opts.backup_id,
                    restored_at = status.restored_at,
                    "the meta store is already restored, the bootstrap restore parameters are ignored"
                );
            }
            return Ok(BootstrapOutcome::AlreadyRestored(status));
        }
        None => {}
    }
    if !requested {
        return Ok(BootstrapOutcome::NotRequested);
    }

    let read_err = |e: sea_orm::DbErr| BootstrapFailure {
        retryable: true,
        meta_store: MetaStoreState::Unknown,
        reason: format!("cannot read the meta store: {}", e.as_report()),
    };
    if !is_empty(meta_store).await.map_err(read_err)? {
        return Err(BootstrapFailure::definitive(
            MetaStoreState::Filled,
            "bootstrap restore requested, but the meta store is neither empty nor created by a \
             completed restore: refusing to start on it",
        ));
    }
    let restore_opts = opts
        .to_restore_opts(node_params)
        .map_err(|e| BootstrapFailure::definitive(MetaStoreState::Empty, e))?;
    tracing::info!(
        backup_id = restore_opts.meta_snapshot_id,
        "the meta store is empty: restoring the backup as a clone"
    );
    match restore_impl(restore_opts, Some(meta_store.clone()), backup_store, true).await {
        Ok(Some(status)) => Ok(BootstrapOutcome::Restored(status)),
        Ok(None) => unreachable!("not a dry run"),
        Err(e) => {
            let reason = format!("restore failed: {}", e.as_report());
            // The restore transaction rolled back, except on MySQL after its first commit.
            let meta_store = match is_empty(meta_store).await {
                Ok(true) => MetaStoreState::Empty,
                Ok(false) => MetaStoreState::HalfWritten,
                Err(_) => MetaStoreState::Unknown,
            };
            let retryable = meta_store == MetaStoreState::Empty
                && matches!(
                    e,
                    BackupError::BackupStorage(_)
                        | BackupError::StateStorage(_)
                        | BackupError::MetaStorage(_)
                );
            Err(BootstrapFailure {
                retryable,
                meta_store,
                reason,
            })
        }
    }
}

/// [`run_bootstrap`] for the leader meta node: exits the process on a failure, and after the
/// restore with `--bootstrap-restore-only`. Returns whether the meta store has just been
/// restored.
pub async fn bootstrap_meta_store(
    meta_store: &SqlMetaStore,
    opts: &BootstrapRestoreOpts,
    node_params: &PbSystemParams,
) -> bool {
    let outcome = match run_bootstrap(meta_store, opts, node_params).await {
        Ok(outcome) => outcome,
        Err(failure) => failure.exit(),
    };
    let (restored, status) = match &outcome {
        BootstrapOutcome::NotRequested => return false,
        BootstrapOutcome::AlreadyRestored(status) => (false, status),
        BootstrapOutcome::Restored(status) => (true, status),
    };
    if restored || opts.backup_id.is_some() {
        print_result_line(serde_json::json!({
            "event": "meta_bootstrap",
            "outcome": if restored { "restored" } else { "already_restored" },
            "backup_id": status.backup_id,
            "restored_at": status.restored_at,
            "overrides": status.overrides.len(),
            "restore_only": opts.restore_only,
        }));
    }
    if opts.restore_only {
        tracing::info!("bootstrap restore done, exiting (--bootstrap-restore-only)");
        std::process::exit(0);
    }
    restored
}

#[cfg(test)]
#[cfg(not(madsim))]
mod tests {
    use std::sync::Arc;

    use risingwave_backup::meta_snapshot::MetaSnapshot;
    use risingwave_backup::storage::{MetaSnapshotStorage, unused};
    use risingwave_common::system_param::reader::{SystemParamsRead, SystemParamsReader};
    use risingwave_common::system_param::restore_status::RestoreState;
    use risingwave_meta_model::{cluster, serde_seaql_migration};
    use sea_orm::{ActiveModelTrait, ActiveValue, PaginatorTrait};

    use super::*;
    use crate::backup_restore::restore::tests::parent_metadata;
    use crate::backup_restore::restore_impl::v2::set_system_param;
    use crate::controller::system_param::system_params_from_db;

    fn node_params() -> PbSystemParams {
        PbSystemParams {
            state_store: Some("hummock+memory".to_owned()),
            data_directory: Some("clone_dir".to_owned()),
            backup_storage_url: Some("memory".to_owned()),
            backup_storage_directory: Some("clone_backup".to_owned()),
            ..Default::default()
        }
    }

    fn requested() -> BootstrapRestoreOpts {
        BootstrapRestoreOpts {
            backup_id: Some(1),
            backup_storage_url: Some("memory".to_owned()),
            backup_storage_directory: Some("parent_backup".to_owned()),
            object_id_floor: Some(777),
            ..Default::default()
        }
    }

    async fn backup_store(
        metadata: risingwave_backup::meta_snapshot_v2::MetadataV2,
    ) -> MetaSnapshotStorageRef {
        let store = unused().await;
        store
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
        Arc::new(store)
    }

    async fn params(meta_store: &SqlMetaStore) -> PbSystemParams {
        system_params_from_db(
            system_parameter::Entity::find()
                .all(&meta_store.conn)
                .await
                .unwrap(),
        )
        .unwrap()
    }

    /// A meta store whose schema was just created: only the rows of the migrations.
    async fn fresh_meta_store() -> SqlMetaStore {
        let meta_store = SqlMetaStore::for_test().await;
        assert!(is_empty(&meta_store).await.unwrap());
        assert_eq!(
            cluster::Entity::find()
                .count(&meta_store.conn)
                .await
                .unwrap(),
            1
        );
        meta_store
    }

    #[tokio::test]
    async fn test_bootstrap_restore() {
        let meta_store = fresh_meta_store().await;
        let store = backup_store(parent_metadata(42, "")).await;

        // Nothing requested on an empty meta store: normal bootstrap.
        assert_eq!(
            run_bootstrap_with(&meta_store, &Default::default(), &node_params(), None).await,
            Ok(BootstrapOutcome::NotRequested)
        );

        let outcome = run_bootstrap_with(
            &meta_store,
            &requested(),
            &node_params(),
            Some(store.clone()),
        )
        .await
        .unwrap();
        let BootstrapOutcome::Restored(status) = outcome else {
            panic!("not restored: {outcome:?}");
        };
        assert_eq!(status.state, RestoreState::Complete);
        assert_eq!(status.backup_id, 1);
        assert!(status.as_clone);
        // The rows of the migrations were replaced by those of the backup.
        assert_eq!(
            cluster::Entity::find()
                .count(&meta_store.conn)
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            serde_seaql_migration::Entity::find()
                .count(&meta_store.conn)
                .await
                .unwrap() as usize,
            parent_metadata(42, "").seaql_migrations.len()
        );
        // The clone runs on its own storage, from the node's parameters.
        let params = params(&meta_store).await;
        let reader = SystemParamsReader::new(&params);
        assert_eq!(reader.state_store().expose(), "hummock+memory");
        assert_eq!(reader.data_directory(), "clone_dir");
        assert_eq!(reader.backup_storage_directory(), "clone_backup");
        assert_eq!(reader.clone_base_data_directory(), "parent_dir");
        assert_eq!(reader.clone_base_max_object_id(), 777);
        assert_eq!(
            RestoreStatus::parse(reader.restore_status()).unwrap(),
            Some(status.clone())
        );

        // Restarts: the parameters are ignored, with or without them.
        assert_eq!(
            run_bootstrap_with(&meta_store, &requested(), &node_params(), Some(store)).await,
            Ok(BootstrapOutcome::AlreadyRestored(status.clone()))
        );
        assert_eq!(
            run_bootstrap_with(&meta_store, &Default::default(), &node_params(), None).await,
            Ok(BootstrapOutcome::AlreadyRestored(status))
        );
    }

    #[tokio::test]
    async fn test_bootstrap_restore_failure_leaves_the_meta_store_empty() {
        let meta_store = fresh_meta_store().await;
        let store = backup_store(parent_metadata(42, "")).await;
        // The overrides name a source that the backup does not have: the restore fails after it
        // has inserted the rows of the backup.
        let path =
            std::env::temp_dir().join(format!("bootstrap-overrides-{}.json", std::process::id()));
        std::fs::write(
            &path,
            r#"{"sources": {"public.missing": {"hostname": "h"}}}"#,
        )
        .unwrap();
        let opts = BootstrapRestoreOpts {
            clone_overrides: Some(path.to_str().unwrap().to_owned()),
            ..requested()
        };
        let failure = run_bootstrap_with(&meta_store, &opts, &node_params(), Some(store.clone()))
            .await
            .unwrap_err();
        std::fs::remove_file(&path).unwrap();
        assert!(!failure.retryable, "{failure:?}");
        assert_eq!(failure.exit_code(), EXIT_DEFINITIVE);
        assert_eq!(failure.meta_store, MetaStoreState::Empty);
        assert!(
            failure.reason.contains("public.missing"),
            "{}",
            failure.reason
        );
        // Rolled back: the rows of the migrations are still there, nothing else.
        assert!(is_empty(&meta_store).await.unwrap());
        assert_eq!(
            cluster::Entity::find()
                .count(&meta_store.conn)
                .await
                .unwrap(),
            1
        );

        // The same meta store can be restored again.
        assert!(matches!(
            run_bootstrap_with(&meta_store, &requested(), &node_params(), Some(store)).await,
            Ok(BootstrapOutcome::Restored(_))
        ));
    }

    #[tokio::test]
    async fn test_bootstrap_refusals() {
        // A backup of another version.
        let meta_store = fresh_meta_store().await;
        let mut metadata = parent_metadata(42, "");
        metadata.seaql_migrations.pop();
        let failure = run_bootstrap_with(
            &meta_store,
            &requested(),
            &node_params(),
            Some(backup_store(metadata).await),
        )
        .await
        .unwrap_err();
        assert!(!failure.retryable);
        assert_eq!(failure.meta_store, MetaStoreState::Empty);
        assert!(
            failure.reason.contains("another version"),
            "{}",
            failure.reason
        );

        // An unknown backup.
        let opts = BootstrapRestoreOpts {
            backup_id: Some(2),
            ..requested()
        };
        let failure = run_bootstrap_with(
            &meta_store,
            &opts,
            &node_params(),
            Some(backup_store(parent_metadata(42, "")).await),
        )
        .await
        .unwrap_err();
        assert!(!failure.retryable);
        assert!(failure.reason.contains("not found"), "{}", failure.reason);

        // Restore only, without a backup.
        let opts = BootstrapRestoreOpts {
            restore_only: true,
            ..Default::default()
        };
        assert!(
            run_bootstrap_with(&meta_store, &opts, &node_params(), None)
                .await
                .is_err()
        );

        // A cluster created by a normal bootstrap (or an older version) starts, but is never
        // restored into.
        set_system_param(&meta_store.conn, "barrier_interval_ms", "1000".to_owned())
            .await
            .unwrap();
        assert_eq!(
            run_bootstrap_with(&meta_store, &Default::default(), &node_params(), None).await,
            Ok(BootstrapOutcome::NotRequested)
        );
        let failure = run_bootstrap_with(&meta_store, &requested(), &node_params(), None)
            .await
            .unwrap_err();
        assert!(!failure.retryable);
        assert_eq!(failure.meta_store, MetaStoreState::Filled);

        // A restore in progress: never starts.
        let in_progress = RestoreStatus {
            state: RestoreState::InProgress,
            backup_id: 1,
            restored_at: "2026-12-17T10:00:00+00:00".to_owned(),
            as_clone: true,
            overrides: vec![],
        };
        set_system_param(
            &meta_store.conn,
            RESTORE_STATUS_KEY,
            in_progress.to_param_value(),
        )
        .await
        .unwrap();
        for opts in [Default::default(), requested()] {
            let failure = run_bootstrap_with(&meta_store, &opts, &node_params(), None)
                .await
                .unwrap_err();
            assert!(!failure.retryable);
            assert_eq!(failure.exit_code(), EXIT_DEFINITIVE);
            assert_eq!(failure.meta_store, MetaStoreState::HalfWritten);
        }
        // An unreadable status: never starts either.
        system_parameter::ActiveModel {
            name: ActiveValue::Unchanged(RESTORE_STATUS_KEY.to_owned()),
            value: ActiveValue::Set("{".to_owned()),
            ..Default::default()
        }
        .update(&meta_store.conn)
        .await
        .unwrap();
        assert!(
            run_bootstrap_with(&meta_store, &Default::default(), &node_params(), None)
                .await
                .is_err()
        );
    }
}
