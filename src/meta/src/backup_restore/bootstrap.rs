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

    /// Restore even if the parent does not protect the backup against deletion, with a warning.
    /// By default the bootstrap refuses such a backup: protect it on the parent first (`risectl
    /// meta protect-meta-snapshot`).
    #[clap(
        id = "bootstrap_restore_allow_unprotected",
        long = "bootstrap-restore-allow-unprotected",
        env = "RW_BOOTSTRAP_RESTORE_ALLOW_UNPROTECTED"
    )]
    pub allow_unprotected: bool,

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
            clone_base_allow_unprotected: self.allow_unprotected,
            clone_overrides: self.clone_overrides.clone(),
            clone_overrides_template: false,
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
    //! The restore and the bootstrap are tested on every backend of the meta store: `SQLite`
    //! always, Postgres and MySQL when a server is given (see [`PG_SERVER_ENV`] and
    //! [`MYSQL_SERVER_ENV`]). Each backend writes the restore differently: one transaction that
    //! deletes with deferred foreign keys (`SQLite`) or `TRUNCATE ... CASCADE` (Postgres), and two
    //! steps on MySQL, whose `ALTER TABLE` commits implicitly.

    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use risingwave_backup::meta_snapshot::MetaSnapshot;
    use risingwave_backup::meta_snapshot_v2::MetadataV2;
    use risingwave_backup::storage::{MetaSnapshotStorage, unused};
    use risingwave_common::config::MetaStoreConfig;
    use risingwave_common::system_param::reader::{SystemParamsRead, SystemParamsReader};
    use risingwave_common::system_param::restore_status::RestoreState;
    use risingwave_hummock_sdk::version::HummockVersion;
    use risingwave_meta_model::{
        cluster, database, hummock_sequence, object, serde_seaql_migration, user,
    };
    use sea_orm::{
        ActiveModelTrait, ActiveValue, ColumnTrait, ConnectionTrait, PaginatorTrait, QueryFilter,
        Statement,
    };

    use super::*;
    use crate::MetaStoreBackend;
    use crate::backup_restore::meta_snapshot_builder::MetaSnapshotV2Builder;
    use crate::backup_restore::restore::tests::parent_metadata;
    use crate::backup_restore::restore_impl::v2::{
        complete_restore, set_system_param, write_in_one_transaction,
    };
    use crate::backup_restore::restore_impl::{CloneBaseGuard, WritePlan};
    use crate::controller::system_param::system_params_from_db;

    /// A Postgres server for the tests, as a URL without database, e.g.
    /// `postgres://postgres:pw@localhost:5432`. Each test creates its own database.
    const PG_SERVER_ENV: &str = "RW_TEST_META_STORE_POSTGRES_URL";
    /// A MySQL server for the tests, as a URL without database, e.g.
    /// `mysql://root:pw@127.0.0.1:3306`.
    const MYSQL_SERVER_ENV: &str = "RW_TEST_META_STORE_MYSQL_URL";
    /// When set, a test on a backend whose server is not given fails instead of being skipped.
    const SERVERS_REQUIRED_ENV: &str = "RW_TEST_META_STORE_SERVERS_REQUIRED";

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Backend {
        Sqlite,
        Postgres,
        Mysql,
    }

    /// A meta store whose schema was just created: only the rows of the migrations. `None` when
    /// the server of the backend is not given.
    async fn fresh_meta_store(backend: Backend) -> Option<SqlMetaStore> {
        let env = match backend {
            Backend::Sqlite => {
                let meta_store = SqlMetaStore::for_test().await;
                assert!(is_empty(&meta_store).await.unwrap());
                return Some(meta_store);
            }
            Backend::Postgres => PG_SERVER_ENV,
            Backend::Mysql => MYSQL_SERVER_ENV,
        };
        let Some(server) = std::env::var(env).ok().filter(|s| !s.is_empty()) else {
            assert!(
                std::env::var_os(SERVERS_REQUIRED_ENV).is_none(),
                "{env} is not set, and {SERVERS_REQUIRED_ENV} requires it"
            );
            eprintln!("skipped on {backend:?}: {env} is not set");
            return None;
        };
        let server = server.trim_end_matches('/');
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let name = format!(
            "rw_restore_test_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let admin = sea_orm::Database::connect(server).await.unwrap();
        let backend = admin.get_database_backend();
        admin
            .execute(Statement::from_string(
                backend,
                format!("DROP DATABASE IF EXISTS {name}"),
            ))
            .await
            .unwrap();
        admin
            .execute(Statement::from_string(
                backend,
                format!("CREATE DATABASE {name}"),
            ))
            .await
            .unwrap();
        admin.close().await.unwrap();
        let meta_store = SqlMetaStore::connect(MetaStoreBackend::Sql {
            endpoint: format!("{server}/{name}"),
            config: MetaStoreConfig::default(),
        })
        .await
        .unwrap();
        meta_store.up().await.unwrap();
        assert!(is_empty(&meta_store).await.unwrap());
        Some(meta_store)
    }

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

    /// The meta backup of a parent cluster on the same backend: the rows of its schema
    /// migrations (users, database `dev`, schemas, with explicit auto increment ids), its system
    /// parameters and its object id sequence.
    async fn parent_meta_store(backend: Backend) -> SqlMetaStore {
        let parent = fresh_meta_store(backend).await.unwrap();
        let rows = parent_metadata(42, "");
        for p in rows.system_parameters {
            system_parameter::ActiveModel::from(p)
                .insert(&parent.conn)
                .await
                .unwrap();
        }
        for s in rows.hummock_sequences {
            hummock_sequence::ActiveModel::from(s)
                .insert(&parent.conn)
                .await
                .unwrap();
        }
        parent
    }

    /// A meta backup of the parent (`MetadataV2` cannot be cloned: each call builds one).
    async fn snapshot(parent: &SqlMetaStore) -> MetadataV2 {
        let mut builder = MetaSnapshotV2Builder::new(parent.clone());
        builder
            .build(1, async { HummockVersion::default() })
            .await
            .unwrap();
        let metadata = builder.finish().unwrap().metadata;
        assert!(!metadata.users.is_empty());
        assert!(!metadata.objects.is_empty());
        metadata
    }

    /// The backup storage of the parent, its backup protected for the clone.
    async fn backup_store(metadata: MetadataV2) -> MetaSnapshotStorageRef {
        let store = unprotected_backup_store(metadata).await;
        assert!(store.protect(1, "clone-a").await.unwrap());
        store
    }

    async fn unprotected_backup_store(metadata: MetadataV2) -> MetaSnapshotStorageRef {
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

    async fn count<E: EntityTrait>(meta_store: &SqlMetaStore) -> u64
    where
        E::Model: Sync,
    {
        E::find().count(&meta_store.conn).await.unwrap()
    }

    /// Creates a user and an object without giving their ids: the auto increment counters must
    /// be above the restored ids.
    async fn create_user_and_object(meta_store: &SqlMetaStore) {
        let db = &meta_store.conn;
        let user = user::ActiveModel {
            user_id: ActiveValue::NotSet,
            name: ActiveValue::Set("created_after_restore".to_owned()),
            is_super: ActiveValue::Set(false),
            can_create_db: ActiveValue::Set(false),
            can_create_user: ActiveValue::Set(false),
            can_login: ActiveValue::Set(true),
            is_admin: ActiveValue::Set(false),
            auth_info: ActiveValue::Set(None),
        }
        .insert(db)
        .await
        .unwrap();
        let db_object = object::Entity::find()
            .filter(object::Column::ObjType.eq(object::ObjectType::Database))
            .one(db)
            .await
            .unwrap()
            .unwrap();
        let new_object = object::ActiveModel {
            oid: ActiveValue::NotSet,
            obj_type: ActiveValue::Set(object::ObjectType::Database),
            owner_id: ActiveValue::Set(user.user_id),
            schema_id: ActiveValue::Set(None),
            database_id: ActiveValue::Set(None),
            belong_to_oid: ActiveValue::Set(None),
            initialized_at: ActiveValue::Set(db_object.initialized_at),
            created_at: ActiveValue::Set(db_object.created_at),
            initialized_at_cluster_version: ActiveValue::Set(None),
            created_at_cluster_version: ActiveValue::Set(None),
        }
        .insert(db)
        .await
        .unwrap();
        assert!(new_object.oid > db_object.oid);
    }

    /// Restore on an empty meta store, then restarts with and without the restore parameters.
    async fn check_bootstrap_restore(backend: Backend) {
        let Some(meta_store) = fresh_meta_store(backend).await else {
            return;
        };
        let parent = parent_meta_store(backend).await;
        let metadata = snapshot(&parent).await;
        let store = backup_store(snapshot(&parent).await).await;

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
            count::<user::Entity>(&meta_store).await as usize,
            metadata.users.len()
        );
        assert_eq!(
            count::<object::Entity>(&meta_store).await as usize,
            metadata.objects.len()
        );
        assert_eq!(
            count::<database::Entity>(&meta_store).await as usize,
            metadata.databases.len()
        );
        assert_eq!(
            count::<cluster::Entity>(&meta_store).await as usize,
            metadata.clusters.len()
        );
        assert_eq!(
            count::<serde_seaql_migration::Entity>(&meta_store).await as usize,
            metadata.seaql_migrations.len()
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
        create_user_and_object(&meta_store).await;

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

    /// A restore with refused overrides leaves the rows of the migrations, and the same meta store
    /// is restored on the next attempt. `check_backup_protection` checks the rollback of a restore
    /// that fails after its writes.
    async fn check_failed_restore_leaves_the_meta_store_empty(backend: Backend) {
        let Some(meta_store) = fresh_meta_store(backend).await else {
            return;
        };
        let parent = parent_meta_store(backend).await;
        let store = backup_store(snapshot(&parent).await).await;
        let migration_users = count::<user::Entity>(&meta_store).await;
        let migration_objects = count::<object::Entity>(&meta_store).await;
        // The overrides name a source that the backup does not have.
        let path = std::env::temp_dir().join(format!(
            "bootstrap-overrides-{backend:?}-{}.json",
            std::process::id()
        ));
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
        // The rows of the migrations are still there, nothing else.
        assert!(is_empty(&meta_store).await.unwrap());
        assert_eq!(count::<cluster::Entity>(&meta_store).await, 1);
        assert_eq!(count::<user::Entity>(&meta_store).await, migration_users);
        assert_eq!(
            count::<object::Entity>(&meta_store).await,
            migration_objects
        );

        // The same meta store can be restored again.
        assert!(matches!(
            run_bootstrap_with(&meta_store, &requested(), &node_params(), Some(store)).await,
            Ok(BootstrapOutcome::Restored(_))
        ));
        create_user_and_object(&meta_store).await;
    }

    async fn check_bootstrap_refusals(backend: Backend) {
        let Some(meta_store) = fresh_meta_store(backend).await else {
            return;
        };
        let parent = parent_meta_store(backend).await;

        // A backup of another version.
        let mut other_version = snapshot(&parent).await;
        other_version.seaql_migrations.pop();
        let failure = run_bootstrap_with(
            &meta_store,
            &requested(),
            &node_params(),
            Some(backup_store(other_version).await),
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
            Some(backup_store(snapshot(&parent).await).await),
        )
        .await
        .unwrap_err();
        assert!(!failure.retryable);
        assert!(failure.reason.contains("not found"), "{}", failure.reason);

        // A backup that the parent does not protect.
        let migration_users = count::<user::Entity>(&meta_store).await;
        let unprotected = unprotected_backup_store(snapshot(&parent).await).await;
        let failure =
            run_bootstrap_with(&meta_store, &requested(), &node_params(), Some(unprotected))
                .await
                .unwrap_err();
        assert_eq!(failure.exit_code(), EXIT_DEFINITIVE);
        assert_eq!(count::<user::Entity>(&meta_store).await, migration_users);
        assert_eq!(failure.meta_store, MetaStoreState::Empty);
        assert!(
            failure.reason.contains("is not protected"),
            "{}",
            failure.reason
        );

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
        let failure = run_bootstrap_with(
            &meta_store,
            &requested(),
            &node_params(),
            Some(backup_store(snapshot(&parent).await).await),
        )
        .await
        .unwrap_err();
        assert!(!failure.retryable);
        assert_eq!(failure.meta_store, MetaStoreState::Filled);
        assert_eq!(
            count::<system_parameter::Entity>(&meta_store).await,
            1,
            "the refused restore wrote into the meta store"
        );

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

    /// The protection of the backup: refused by default, restored once protected or with the
    /// opt-out, rolled back when the protection is released or the backup deleted during the
    /// restore.
    async fn check_backup_protection(backend: Backend) {
        let Some(meta_store) = fresh_meta_store(backend).await else {
            return;
        };
        let parent = parent_meta_store(backend).await;
        let store = unprotected_backup_store(snapshot(&parent).await).await;
        let bootstrap = async |opts: BootstrapRestoreOpts| {
            run_bootstrap_with(&meta_store, &opts, &node_params(), Some(store.clone())).await
        };
        let failure = bootstrap(requested()).await.unwrap_err();
        assert_eq!(failure.exit_code(), EXIT_DEFINITIVE);
        assert_eq!(failure.meta_store, MetaStoreState::Empty);
        assert!(
            failure
                .reason
                .contains("risectl meta protect-meta-snapshot --snapshot-id 1 --holder"),
            "{}",
            failure.reason
        );

        // The guard runs again in the transaction, after everything is written: a protection
        // released, then a backup deleted since the first check roll the restore back.
        let metadata = snapshot(&parent).await;
        let guard = CloneBaseGuard {
            backup_store: store.clone(),
            snapshot_id: 1,
            allow_unprotected: false,
        };
        let plan = WritePlan {
            wipe: true,
            storage: None,
            clone_base: None,
            overrides: None,
            backup_id: 1,
            base_guard: Some(&guard),
            checkpoint_location: ("memory", "clone_dir"),
        };
        store.protect(1, "clone-a").await.unwrap();
        guard.check().await.unwrap();
        store.release(1, Some("clone-a")).await.unwrap();
        let err = write_in_one_transaction(&metadata, &plan, &meta_store.conn)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("is not protected"), "{err}");
        assert!(is_empty(&meta_store).await.unwrap());
        assert_eq!(count::<cluster::Entity>(&meta_store).await, 1);

        let deleted = unprotected_backup_store(snapshot(&parent).await).await;
        let guard = CloneBaseGuard {
            backup_store: deleted.clone(),
            snapshot_id: 1,
            allow_unprotected: true,
        };
        guard.check().await.unwrap();
        deleted.delete(&[1]).await.unwrap();
        let plan = WritePlan {
            base_guard: Some(&guard),
            ..plan
        };
        let err = write_in_one_transaction(&metadata, &plan, &meta_store.conn)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not found"), "{err}");
        assert!(is_empty(&meta_store).await.unwrap());

        // Protected on the parent: the same meta store is restored.
        store.protect(1, "clone-a").await.unwrap();
        assert!(matches!(
            bootstrap(requested()).await,
            Ok(BootstrapOutcome::Restored(_))
        ));
        // Once restored, a restart does not look at the backup: it may be released (detached
        // clone).
        store.release(1, None).await.unwrap();
        assert!(matches!(
            bootstrap(requested()).await,
            Ok(BootstrapOutcome::AlreadyRestored(_))
        ));

        // The opt-out.
        let Some(other) = fresh_meta_store(backend).await else {
            return;
        };
        let opts = BootstrapRestoreOpts {
            allow_unprotected: true,
            ..requested()
        };
        assert!(matches!(
            run_bootstrap_with(&other, &opts, &node_params(), Some(store.clone())).await,
            Ok(BootstrapOutcome::Restored(_))
        ));
    }

    /// The two steps of the restore: one transaction, then on MySQL only the auto increment
    /// counters and the final state. A crash between the two leaves a meta store on which no
    /// meta node starts (`half_written`); the second step makes it complete.
    async fn check_restore_steps(backend: Backend) {
        let Some(meta_store) = fresh_meta_store(backend).await else {
            return;
        };
        let parent = parent_meta_store(backend).await;
        let metadata = snapshot(&parent).await;
        let plan = WritePlan {
            wipe: true,
            storage: None,
            clone_base: None,
            overrides: None,
            backup_id: 1,
            base_guard: None,
            checkpoint_location: ("memory", "clone_dir"),
        };
        let status = write_in_one_transaction(&metadata, &plan, &meta_store.conn)
            .await
            .unwrap();
        let expected_state = if backend == Backend::Mysql {
            RestoreState::InProgress
        } else {
            RestoreState::Complete
        };
        assert_eq!(status.state, expected_state);
        assert_eq!(
            RestoreStatus::parse(
                SystemParamsReader::new(&params(&meta_store).await).restore_status()
            )
            .unwrap(),
            Some(status.clone())
        );
        if backend != Backend::Mysql {
            create_user_and_object(&meta_store).await;
            return;
        }

        // The process dies here, before the second step.
        assert!(!is_empty(&meta_store).await.unwrap());
        for opts in [Default::default(), requested()] {
            let failure = run_bootstrap_with(
                &meta_store,
                &opts,
                &node_params(),
                Some(backup_store(snapshot(&parent).await).await),
            )
            .await
            .unwrap_err();
            assert!(!failure.retryable, "{failure:?}");
            assert_eq!(failure.exit_code(), EXIT_DEFINITIVE);
            assert_eq!(failure.meta_store, MetaStoreState::HalfWritten);
            assert!(
                failure.reason.contains("did not complete"),
                "{}",
                failure.reason
            );
        }

        // The second step, as the restore runs it when the process survives.
        let status = complete_restore(&metadata, &meta_store.conn, status)
            .await
            .unwrap();
        assert!(status.is_complete());
        assert_eq!(
            run_bootstrap_with(&meta_store, &Default::default(), &node_params(), None).await,
            Ok(BootstrapOutcome::AlreadyRestored(status))
        );
        create_user_and_object(&meta_store).await;
    }

    /// One test per check and backend, e.g. `tests::postgres::bootstrap_restore`.
    macro_rules! backend_tests {
        ($($check:ident => $name:ident),* $(,)?) => {
            mod sqlite {
                $(
                    #[tokio::test]
                    async fn $name() {
                        super::$check(super::Backend::Sqlite).await;
                    }
                )*
            }
            mod postgres {
                $(
                    #[tokio::test]
                    async fn $name() {
                        super::$check(super::Backend::Postgres).await;
                    }
                )*
            }
            mod mysql {
                $(
                    #[tokio::test]
                    async fn $name() {
                        super::$check(super::Backend::Mysql).await;
                    }
                )*
            }
        };
    }

    backend_tests! {
        check_bootstrap_restore => bootstrap_restore,
        check_failed_restore_leaves_the_meta_store_empty => failed_restore_leaves_the_meta_store_empty,
        check_bootstrap_refusals => bootstrap_refusals,
        check_backup_protection => backup_protection,
        check_restore_steps => restore_steps,
    }
}
