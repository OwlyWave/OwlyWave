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

use std::cmp;

use itertools::Itertools;
use risingwave_backup::MetaSnapshotId;
use risingwave_backup::error::{BackupError, BackupResult};
use risingwave_backup::meta_snapshot::MetaSnapshot;
use risingwave_backup::meta_snapshot_v2::{
    MetaSnapshotV2, MetadataV2, decode_hummock_sequences_from_stream,
};
use risingwave_backup::storage::{MetaSnapshotStorage, MetaSnapshotStorageRef};
use risingwave_common::system_param::RESTORE_STATUS_KEY;
use risingwave_common::system_param::restore_status::{RestoreState, RestoreStatus};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction, DbBackend, DbErr, EntityTrait, TransactionTrait,
};
use thiserror_ext::AsReport;

use crate::backup_restore::clone_overrides::apply_clone_overrides;
use crate::backup_restore::clone_prepared_epochs::leave_to_parent;
use crate::backup_restore::restore::{CloneBasePlan, restore_hummock_version};
use crate::backup_restore::restore_impl::{Loader, StorageOverwrite, WritePlan, Writer};
use crate::controller::SqlMetaStore;

pub struct LoaderV2 {
    backup_store: MetaSnapshotStorageRef,
}

impl LoaderV2 {
    pub fn new(backup_store: MetaSnapshotStorageRef) -> Self {
        Self { backup_store }
    }
}

#[async_trait::async_trait]
impl Loader<MetadataV2> for LoaderV2 {
    async fn load(&self, target_id: MetaSnapshotId) -> BackupResult<MetaSnapshot<MetadataV2>> {
        let snapshot_list = &self.backup_store.manifest().await.snapshot_metadata;
        let mut target_snapshot: MetaSnapshotV2 = self.backup_store.get(target_id).await?;
        tracing::debug!(
            "snapshot {} before rewrite:\n{}",
            target_id,
            target_snapshot
        );
        let newest_id = snapshot_list
            .iter()
            .map(|m| m.id)
            .max()
            .expect("should exist");
        assert!(
            newest_id >= target_id,
            "newest_id={}, target_id={}",
            newest_id,
            target_id
        );

        // validate and rewrite seq
        if newest_id > target_id {
            let newest_hummock_sequences = decode_hummock_sequences_from_stream(
                self.backup_store.get_bytes_stream(newest_id).await?,
            )
            .await?;
            for seq in &target_snapshot.metadata.hummock_sequences {
                let newest = newest_hummock_sequences
                    .iter()
                    .find(|s| s.name == seq.name)
                    .unwrap_or_else(|| {
                        panic!(
                            "violate superset requirement. Hummock sequence name {}",
                            seq.name
                        )
                    });
                assert!(newest.seq >= seq.seq, "violate monotonicity requirement");
            }
            target_snapshot.metadata.hummock_sequences = newest_hummock_sequences;
            tracing::info!(
                "snapshot {} is rewritten by snapshot {}:\n",
                target_id,
                newest_id,
            );
            tracing::debug!("{target_snapshot}");
        }
        Ok(target_snapshot)
    }
}

pub struct WriterModelV2ToMetaStoreV2 {
    meta_store: SqlMetaStore,
}

impl WriterModelV2ToMetaStoreV2 {
    pub fn new(meta_store: SqlMetaStore) -> Self {
        Self { meta_store }
    }
}

#[async_trait::async_trait]
impl Writer<MetadataV2> for WriterModelV2ToMetaStoreV2 {
    async fn write(
        &self,
        target_snapshot: MetaSnapshot<MetadataV2>,
        plan: &WritePlan<'_>,
    ) -> BackupResult<RestoreStatus> {
        let metadata = target_snapshot.metadata;
        let db = &self.meta_store.conn;
        let status = write_in_one_transaction(&metadata, plan, db).await?;
        if status.is_complete() {
            return Ok(status);
        }
        complete_restore(&metadata, db, status).await
    }
}

/// The transaction of a restore: writes the snapshot and everything in `plan`, and records the
/// restore status last. On MySQL, whose `ALTER TABLE` commits implicitly, the auto increment
/// counters are left to [`complete_restore`] and the recorded state is `in_progress`; on the
/// other backends the restore is complete when this transaction commits.
pub(crate) async fn write_in_one_transaction(
    metadata: &MetadataV2,
    plan: &WritePlan<'_>,
    db: &sea_orm::DatabaseConnection,
) -> BackupResult<RestoreStatus> {
    let is_mysql = db.get_database_backend() == DbBackend::MySql;
    let mut status = RestoreStatus {
        state: if is_mysql {
            RestoreState::InProgress
        } else {
            RestoreState::Complete
        },
        backup_id: plan.backup_id,
        restored_at: chrono::Utc::now().to_rfc3339(),
        as_clone: plan.clone_base.is_some(),
        overrides: vec![],
    };

    let txn = db.begin().await.map_err(map_db_err)?;
    let result = async {
        if plan.wipe {
            wipe_meta_store(&txn).await?;
        }
        write_metadata(metadata, &txn).await?;
        if !is_mysql {
            update_auto_inc(metadata, &txn).await?;
        }
        if let Some(storage) = &plan.storage {
            overwrite_storage(&txn, storage).await?;
        }
        if let Some(clone_base) = plan.clone_base {
            set_clone_base_in_meta_store(&txn, clone_base).await?;
        }
        if let Some(overrides) = plan.overrides {
            let as_clone = plan.clone_base.is_some();
            status.overrides = apply_clone_overrides(&txn, overrides, as_clone).await?;
        }
        if plan.clone_base.is_some() {
            for (sink_id, line) in leave_to_parent(&txn, metadata).await? {
                match (status.overrides.iter_mut())
                    .find(|o| o.object_type == "sink" && o.id == sink_id.as_raw_id())
                {
                    Some(o) => o.changes.push(line),
                    None => tracing::warn!(%sink_id, "{line}"),
                }
            }
        }
        if let Some(guard) = plan.base_guard {
            guard.check().await?;
        }
        let (storage_url, data_directory) = plan.checkpoint_location;
        restore_hummock_version(storage_url, data_directory, &metadata.hummock_version).await?;
        // The completion marker, last.
        set_system_param(&txn, RESTORE_STATUS_KEY, status.to_param_value()).await
    }
    .await;
    match result {
        Ok(()) => txn.commit().await.map_err(map_db_err)?,
        Err(e) => {
            // Roll back now rather than when the connection is reused: the wipe holds locks on
            // every table of the meta store (Postgres), which the caller reads next. The wipe may
            // also have left the foreign key checks off on the connection (MySQL).
            if is_mysql {
                let _ = txn.execute_unprepared("SET FOREIGN_KEY_CHECKS = 1").await;
            }
            if let Err(rollback_err) = txn.rollback().await {
                tracing::warn!(error = %rollback_err.as_report(), "failed to roll back the restore");
            }
            return Err(e);
        }
    }
    Ok(status)
}

/// The second step of a restore on MySQL: resets the auto increment counters, then records the
/// restore as complete. A failure or a crash before its end leaves the state `in_progress`, on
/// which a meta node refuses to start.
pub(crate) async fn complete_restore(
    metadata: &MetadataV2,
    db: &sea_orm::DatabaseConnection,
    mut status: RestoreStatus,
) -> BackupResult<RestoreStatus> {
    update_auto_inc(metadata, db).await?;
    status.state = RestoreState::Complete;
    set_system_param(db, RESTORE_STATUS_KEY, status.to_param_value()).await?;
    Ok(status)
}

/// Inserts the rows of the snapshot. The meta store must be empty.
async fn write_metadata(metadata: &MetadataV2, db: &impl ConnectionTrait) -> BackupResult<()> {
    ensure_all_meta_store_tables_are_empty(db).await?;
    insert_models(metadata.seaql_migrations.clone(), db).await?;
    insert_models(metadata.clusters.clone(), db).await?;
    insert_models(metadata.version_stats.clone(), db).await?;
    insert_models(metadata.compaction_configs.clone(), db).await?;
    insert_models(metadata.hummock_sequences.clone(), db).await?;
    insert_models(metadata.workers.clone(), db).await?;
    insert_models(metadata.worker_properties.clone(), db).await?;
    insert_models(metadata.users.clone(), db).await?;
    // The sort is required to pass table's foreign key check.
    use risingwave_meta_model::object::ObjectType;
    insert_models(
        metadata
            .objects
            .iter()
            .sorted_by(|a, b| match (a.obj_type, b.obj_type) {
                (ObjectType::Database, ObjectType::Database) => a.oid.cmp(&b.oid),
                (ObjectType::Database, _) => cmp::Ordering::Less,
                (_, ObjectType::Database) => cmp::Ordering::Greater,
                (ObjectType::Schema, ObjectType::Schema) => a.oid.cmp(&b.oid),
                (ObjectType::Schema, _) => cmp::Ordering::Less,
                (_, ObjectType::Schema) => cmp::Ordering::Greater,
                (_, _) => a.oid.cmp(&b.oid),
            })
            .cloned(),
        db,
    )
    .await?;
    insert_models(
        metadata
            .user_privileges
            .iter()
            .sorted_by_key(|u| u.id)
            .cloned(),
        db,
    )
    .await?;
    insert_models(metadata.object_dependencies.clone(), db).await?;
    insert_models(metadata.databases.clone(), db).await?;
    insert_models(metadata.schemas.clone(), db).await?;
    insert_models(metadata.streaming_jobs.clone(), db).await?;
    insert_models(metadata.fragments.clone(), db).await?;
    insert_models(metadata.fragment_relation.clone(), db).await?;
    insert_models(metadata.connections.clone(), db).await?;
    insert_models(metadata.sources.clone(), db).await?;
    insert_models(metadata.tables.clone(), db).await?;
    insert_models(metadata.sinks.clone(), db).await?;
    insert_models(metadata.views.clone(), db).await?;
    insert_models(metadata.indexes.clone(), db).await?;
    insert_models(metadata.functions.clone(), db).await?;
    insert_models(metadata.system_parameters.clone(), db).await?;
    insert_models(metadata.catalog_versions.clone(), db).await?;
    insert_models(metadata.subscriptions.clone(), db).await?;
    insert_models(metadata.session_parameters.clone(), db).await?;
    insert_models(metadata.secrets.clone(), db).await?;
    insert_models(metadata.exactly_once_iceberg_sinks.clone(), db).await?;
    insert_models(metadata.iceberg_tables.clone(), db).await?;
    insert_models(metadata.iceberg_namespace_properties.clone(), db).await?;
    insert_models(metadata.user_default_privilege.clone(), db).await?;
    insert_models(metadata.fragment_splits.clone(), db).await?;
    insert_models(metadata.pending_sink_state.clone(), db).await?;
    insert_models(metadata.refresh_jobs.clone(), db).await?;
    insert_models(metadata.cdc_table_snapshot_splits.clone(), db).await?;
    insert_models(metadata.hummock_table_change_logs.clone(), db).await?;
    Ok(())
}

async fn overwrite_storage(
    db: &impl ConnectionTrait,
    storage: &StorageOverwrite,
) -> BackupResult<()> {
    let kvs = [
        ("state_store", &storage.state_store),
        ("data_directory", &storage.data_directory),
        ("backup_storage_url", &storage.backup_storage_url),
        (
            "backup_storage_directory",
            &storage.backup_storage_directory,
        ),
    ];
    for (k, v) in kvs {
        let Some(model) = risingwave_meta_model::system_parameter::Entity::find_by_id(k)
            .one(db)
            .await
            .map_err(map_db_err)?
        else {
            return Err(BackupError::MetaStorage(
                anyhow::anyhow!("{k} not found in system_parameter table").into(),
            ));
        };
        let mut kv: risingwave_meta_model::system_parameter::ActiveModel = model.into();
        kv.value = sea_orm::ActiveValue::Set(v.clone());
        risingwave_meta_model::system_parameter::Entity::update(kv)
            .exec(db)
            .await
            .map_err(map_db_err)?;
    }
    Ok(())
}

/// Sets the system parameter `name`, inserting it (immutable) when the snapshot does not have
/// it.
pub(crate) async fn set_system_param(
    db: &impl ConnectionTrait,
    name: &str,
    value: String,
) -> BackupResult<()> {
    use risingwave_meta_model::system_parameter;
    use sea_orm::{ActiveModelTrait, ActiveValue};

    match system_parameter::Entity::find_by_id(name)
        .one(db)
        .await
        .map_err(map_db_err)?
    {
        Some(model) => {
            let mut kv: system_parameter::ActiveModel = model.into();
            kv.value = ActiveValue::Set(value);
            kv.update(db).await.map_err(map_db_err)?;
        }
        None => {
            system_parameter::ActiveModel {
                name: ActiveValue::Set(name.to_owned()),
                value: ActiveValue::Set(value),
                is_mutable: ActiveValue::Set(false),
                description: ActiveValue::Set(None),
            }
            .insert(db)
            .await
            .map_err(map_db_err)?;
        }
    }
    Ok(())
}

/// Deletes every row of the meta store, in the given transaction. The foreign keys forbid any
/// deletion order on some backends, so they are deferred (`SQLite`), cascaded (Postgres) or
/// disabled for the session (MySQL).
async fn wipe_meta_store(txn: &DatabaseTransaction) -> BackupResult<()> {
    use sea_orm::{EntityName, Statement};

    let mut tables: Vec<&'static str> = vec![];
    macro_rules! push_table_names {
        ($($entity_mod:ident),* $(,)?) => {
            $(
                tables.push(risingwave_meta_model::$entity_mod::Entity.table_name());
            )*
        };
    }
    risingwave_meta_model::for_all_meta_model_entities!(push_table_names);

    let backend = txn.get_database_backend();
    let quote = |t: &str| match backend {
        DbBackend::MySql => format!("`{t}`"),
        _ => format!("\"{t}\""),
    };
    let mut statements = vec![];
    match backend {
        DbBackend::Postgres => statements.push(format!(
            "TRUNCATE TABLE {} CASCADE",
            tables.iter().map(|t| quote(t)).join(", ")
        )),
        DbBackend::Sqlite => {
            // Reset at the end of the transaction.
            statements.push("PRAGMA defer_foreign_keys = ON".to_owned());
            statements.extend(tables.iter().map(|t| format!("DELETE FROM {}", quote(t))));
        }
        DbBackend::MySql => {
            statements.push("SET FOREIGN_KEY_CHECKS = 0".to_owned());
            statements.extend(tables.iter().map(|t| format!("DELETE FROM {}", quote(t))));
            statements.push("SET FOREIGN_KEY_CHECKS = 1".to_owned());
        }
    }
    for sql in statements {
        txn.execute(Statement::from_string(backend, sql))
            .await
            .map_err(map_db_err)?;
    }
    Ok(())
}

/// Records the base layer of a cloned cluster in its system parameters, moves its object id
/// sequence strictly above the base threshold and forgets the parent's workers.
pub(crate) async fn set_clone_base_in_meta_store(
    txn: &impl ConnectionTrait,
    plan: &CloneBasePlan,
) -> BackupResult<()> {
    use risingwave_common::system_param::{
        CLONE_BASE_DATA_DIRECTORY_KEY, CLONE_BASE_MAX_OBJECT_ID_KEY, CLONE_BASE_STATE_STORE_KEY,
    };
    use risingwave_meta_model::hummock_sequence;
    use risingwave_meta_model::hummock_sequence::SSTABLE_OBJECT_ID;
    use sea_orm::{ActiveModelTrait, ActiveValue};

    let next_object_id: i64 = plan
        .next_object_id()
        .try_into()
        .map_err(|_| BackupError::Other(anyhow::anyhow!("clone base threshold overflows")))?;
    let kvs = [
        (CLONE_BASE_STATE_STORE_KEY, format!("hummock+{}", plan.url)),
        (CLONE_BASE_DATA_DIRECTORY_KEY, plan.data_directory.clone()),
        (CLONE_BASE_MAX_OBJECT_ID_KEY, plan.max_object_id.to_string()),
    ];
    for (k, v) in kvs {
        set_system_param(txn, k, v).await?;
    }
    // The clone allocates object ids strictly above the base threshold, so that an id alone tells
    // whether an object is in the base layer or in the clone's own directory.
    match hummock_sequence::Entity::find_by_id(SSTABLE_OBJECT_ID.to_owned())
        .one(txn)
        .await
        .map_err(map_db_err)?
    {
        Some(model) => {
            if model.seq < next_object_id {
                let mut seq: hummock_sequence::ActiveModel = model.into();
                seq.seq = ActiveValue::Set(next_object_id);
                seq.update(txn).await.map_err(map_db_err)?;
            }
        }
        None => {
            hummock_sequence::ActiveModel {
                name: ActiveValue::Set(SSTABLE_OBJECT_ID.to_owned()),
                seq: ActiveValue::Set(next_object_id),
            }
            .insert(txn)
            .await
            .map_err(map_db_err)?;
        }
    }
    // The workers recorded in the snapshot are the parent's nodes. At its first start the meta
    // node of the clone would reach them at their recorded addresses (and take over the control
    // stream of a running parent's compute node) until they expire. The clone's nodes register
    // anew. No restored table refers to a worker (pinned versions and compaction tasks are not
    // part of a snapshot).
    use risingwave_meta_model::{worker, worker_property};
    worker_property::Entity::delete_many()
        .exec(txn)
        .await
        .map_err(map_db_err)?;
    worker::Entity::delete_many()
        .exec(txn)
        .await
        .map_err(map_db_err)?;
    Ok(())
}

async fn ensure_all_meta_store_tables_are_empty(db: &impl ConnectionTrait) -> BackupResult<()> {
    macro_rules! ensure_entity_empty {
        ($($entity_mod:ident),* $(,)?) => {
            $(
                if risingwave_meta_model::$entity_mod::Entity::find()
                    .one(db)
                    .await
                    .map_err(map_db_err)?
                    .is_some()
                {
                    return Err(BackupError::NonemptyMetaStorage);
                }
            )*
        };
    }

    risingwave_meta_model::for_all_meta_model_entities!(ensure_entity_empty);
    Ok(())
}

fn map_db_err(e: DbErr) -> BackupError {
    BackupError::MetaStorage(e.into())
}

#[macro_export]
macro_rules! for_all_auto_increment {
    ($metadata:ident, $db:ident, $macro:ident) => {
        $macro! ($metadata, $db,
            {"worker", workers, worker_id},
            {"object", objects, oid},
            {"user", users, user_id},
            {"user_privilege", user_privileges, id},
            {"fragment", fragments, fragment_id},
            {"object_dependency", object_dependencies, id}
        )
    };
}

macro_rules! reset_sql_sequence {
    ($metadata:ident, $db:ident, $( {$table:expr, $model:ident, $id_field:ident} ),*) => {
        $(
        match $db.get_database_backend() {
            sea_orm::DbBackend::MySql => {
                if let Some(v) = $metadata.$model.iter().map(|w| w.$id_field + 1).max() {
                    $db.execute(sea_orm::Statement::from_string(
                        sea_orm::DatabaseBackend::MySql,
                        format!("ALTER TABLE {} AUTO_INCREMENT = {};", $table, v),
                    ))
                    .await
                    .map_err(map_db_err)?;
                }
            }
            sea_orm::DbBackend::Postgres => {
                $db.execute(sea_orm::Statement::from_string(
                    sea_orm::DatabaseBackend::Postgres,
                    format!("SELECT setval('{}_{}_seq', (SELECT MAX({}) FROM \"{}\"));", $table, stringify!($id_field), stringify!($id_field), $table),
                ))
                .await
                .map_err(map_db_err)?;
            }
            sea_orm::DbBackend::Sqlite => {}
            }
        )*
    };
}

/// Fixes `auto_increment` fields.
async fn update_auto_inc(
    metadata: &MetadataV2,
    db: &impl sea_orm::ConnectionTrait,
) -> BackupResult<()> {
    for_all_auto_increment!(metadata, db, reset_sql_sequence);
    Ok(())
}

async fn insert_models<S, A>(
    models: impl IntoIterator<Item = S>,
    db: &impl sea_orm::ConnectionTrait,
) -> BackupResult<()>
where
    S: sea_orm::ModelTrait + Sync + Send + Sized + sea_orm::IntoActiveModel<A>,
    A: sea_orm::ActiveModelTrait + sea_orm::ActiveModelBehavior + Send + Sync + From<S>,
    <<A as sea_orm::ActiveModelTrait>::Entity as sea_orm::EntityTrait>::Model:
        sea_orm::IntoActiveModel<A>,
{
    use sea_orm::EntityTrait;
    if <S as sea_orm::ModelTrait>::Entity::find()
        .one(db)
        .await
        .map_err(map_db_err)?
        .is_some()
    {
        return Err(BackupError::NonemptyMetaStorage);
    }
    for m in models {
        m.into_active_model().insert(db).await.map_err(map_db_err)?;
    }
    Ok(())
}
