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

use std::collections::HashSet;
use std::sync::Arc;

use itertools::Itertools;
use risingwave_common::config::ObjectStoreConfig;
use risingwave_object_store::object::object_metrics::ObjectStoreMetrics;
use risingwave_object_store::object::{
    InMemObjectStore, MonitoredObjectStore, MonitoredStreamingReader, ObjectError, ObjectStoreImpl,
    ObjectStoreRef,
};
use tokio::sync::RwLock;

use crate::meta_snapshot::{MetaSnapshot, Metadata};
use crate::{
    BackupError, BackupResult, MetaSnapshotId, MetaSnapshotManifest, MetaSnapshotMetadata,
    MetaSnapshotProtection,
};

pub type MetaSnapshotStorageRef = Arc<ObjectStoreMetaSnapshotStorage>;

#[async_trait::async_trait]
pub trait MetaSnapshotStorage: 'static + Sync + Send {
    /// Creates a snapshot.
    async fn create<S: Metadata>(
        &self,
        snapshot: &MetaSnapshot<S>,
        remarks: Option<String>,
    ) -> BackupResult<()>;

    /// Gets a snapshot by id.
    async fn get<S: Metadata>(&self, id: MetaSnapshotId) -> BackupResult<MetaSnapshot<S>>;

    /// Gets encoded snapshot bytes stream by id.
    async fn get_bytes_stream(&self, id: MetaSnapshotId) -> BackupResult<MonitoredStreamingReader>;

    /// Gets local snapshot manifest.
    async fn manifest(&self) -> Arc<MetaSnapshotManifest>;

    /// Refreshes local snapshot manifest.
    async fn refresh_manifest(&self) -> BackupResult<()>;

    /// Deletes snapshots by ids. Refuses, deleting nothing, if one of them is protected
    /// (`MetaSnapshotMetadata::protections`).
    async fn delete(&self, ids: &[MetaSnapshotId]) -> BackupResult<()>;

    /// Protects a snapshot against deletion on behalf of `holder`. Returns `false` if the holder
    /// already protected it.
    async fn protect(&self, id: MetaSnapshotId, holder: &str) -> BackupResult<bool>;

    /// Removes the protection of `holder` from a snapshot, or every protection if `holder` is
    /// `None`. Returns the holders removed and the holders left.
    async fn release(
        &self,
        id: MetaSnapshotId,
        holder: Option<&str>,
    ) -> BackupResult<(Vec<String>, Vec<String>)>;
}

/// Checks the name of the holder of a protection: non-empty, at most 128 characters among
/// ASCII letters, digits, `_`, `-`, `.` and `:`, so that it is safe to print and to pass on a
/// command line.
pub fn validate_protection_holder(holder: &str) -> BackupResult<()> {
    let valid = !holder.is_empty()
        && holder.len() <= 128
        && holder
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | ':'));
    if !valid {
        return Err(BackupError::Other(anyhow::anyhow!(
            "invalid protection holder {holder:?}: expected 1 to 128 characters among ASCII \
             letters, digits, '_', '-', '.' and ':'"
        )));
    }
    Ok(())
}

fn now_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// The refusal of the deletion of protected snapshots: names the snapshot, its holders, why, and
/// how to release a protection.
fn protected_error(protected: &[&MetaSnapshotMetadata]) -> BackupError {
    let details = protected
        .iter()
        .map(|m| {
            let holders = m.protections.iter().map(|p| p.holder.as_str()).join(", ");
            format!("meta snapshot {} is protected by: {}", m.id, holders)
        })
        .join("; ");
    let example = protected[0];
    BackupError::Protected(format!(
        "{details}. A protected snapshot pins the objects that a clone restored from it still \
         reads from this cluster's data directory: deleting it would let this cluster's GC \
         delete them and break the clone. Release the protection once the clone has detached its \
         base layer (`risectl hummock detach-clone-base` on the clone, then a restart of all its \
         nodes) or has been deleted: `risectl meta release-meta-snapshot --snapshot-id {} \
         --holder {}` (`--all-holders` for a stale protection whose holder is gone). Nothing was \
         deleted.",
        example.id, example.protections[0].holder
    ))
}

#[derive(Clone)]
pub struct ObjectStoreMetaSnapshotStorage {
    path: String,
    store: ObjectStoreRef,
    manifest: Arc<RwLock<Arc<MetaSnapshotManifest>>>,
}

// TODO #6482: purge stale snapshots that is not in manifest.
impl ObjectStoreMetaSnapshotStorage {
    pub async fn new(path: &str, store: ObjectStoreRef) -> BackupResult<Self> {
        let instance = Self {
            path: path.to_owned(),
            store,
            manifest: Default::default(),
        };
        instance.refresh_manifest().await?;
        Ok(instance)
    }

    async fn update_manifest(
        &self,
        update: impl FnOnce(MetaSnapshotManifest) -> MetaSnapshotManifest,
    ) -> BackupResult<()> {
        self.try_update_manifest(|m| Ok(Some(update(m)))).await
    }

    /// Like `update_manifest`, but `update` can refuse the change (error) or find nothing to
    /// change (`None`, nothing is written): the check and the change are made under the same
    /// lock.
    async fn try_update_manifest(
        &self,
        update: impl FnOnce(MetaSnapshotManifest) -> BackupResult<Option<MetaSnapshotManifest>>,
    ) -> BackupResult<()> {
        let mut guard = self.manifest.write().await;
        let Some(new_manifest) = update((**guard).clone())? else {
            return Ok(());
        };
        let bytes =
            serde_json::to_vec(&new_manifest).map_err(|e| BackupError::Encoding(e.into()))?;
        self.store
            .upload(&self.get_manifest_path(), bytes.into())
            .await?;
        *guard = Arc::new(new_manifest);
        Ok(())
    }

    async fn get_manifest(&self) -> BackupResult<Option<MetaSnapshotManifest>> {
        let manifest_path = self.get_manifest_path();
        let bytes = match self.store.read(&manifest_path, ..).await {
            Ok(bytes) => bytes,
            Err(e) => {
                if e.is_object_not_found_error() {
                    return Ok(None);
                }
                return Err(e.into());
            }
        };
        let manifest: MetaSnapshotManifest =
            serde_json::from_slice(&bytes).map_err(|e| BackupError::Encoding(e.into()))?;
        Ok(Some(manifest))
    }

    fn get_manifest_path(&self) -> String {
        format!("{}/manifest.json", self.path)
    }

    fn get_snapshot_path(&self, id: MetaSnapshotId) -> String {
        format!("{}/{}.snapshot", self.path, id)
    }

    #[expect(dead_code)]
    fn get_snapshot_id_from_path(path: &str) -> MetaSnapshotId {
        let split = path.split(&['/', '.']).collect_vec();
        debug_assert!(split.len() > 2);
        debug_assert!(split[split.len() - 1] == "snapshot");
        split[split.len() - 2]
            .parse::<MetaSnapshotId>()
            .expect("valid meta snapshot id")
    }
}

#[async_trait::async_trait]
impl MetaSnapshotStorage for ObjectStoreMetaSnapshotStorage {
    async fn create<S: Metadata>(
        &self,
        snapshot: &MetaSnapshot<S>,
        remarks: Option<String>,
    ) -> BackupResult<()> {
        let path = self.get_snapshot_path(snapshot.id);
        let uploader = self.store.streaming_upload(&path).await?;
        snapshot.encode_to_uploader(uploader).await?;
        self.update_manifest(|mut manifest: MetaSnapshotManifest| {
            manifest.manifest_id += 1;
            manifest.snapshot_metadata.push(MetaSnapshotMetadata::new(
                snapshot.id,
                snapshot.metadata.hummock_version_ref(),
                snapshot.format_version,
                remarks,
                snapshot.metadata.table_change_log_object_ids().into_iter(),
            ));
            manifest
        })
        .await?;
        Ok(())
    }

    async fn get<S: Metadata>(&self, id: MetaSnapshotId) -> BackupResult<MetaSnapshot<S>> {
        let reader = self.get_bytes_stream(id).await?;
        MetaSnapshot::decode_from_stream(reader).await
    }

    async fn get_bytes_stream(&self, id: MetaSnapshotId) -> BackupResult<MonitoredStreamingReader> {
        let path = self.get_snapshot_path(id);
        Ok(self.store.streaming_read(&path, ..).await?)
    }

    async fn manifest(&self) -> Arc<MetaSnapshotManifest> {
        self.manifest.read().await.clone()
    }

    async fn refresh_manifest(&self) -> BackupResult<()> {
        if let Some(manifest) = self.get_manifest().await? {
            let mut guard = self.manifest.write().await;
            if manifest.manifest_id > guard.manifest_id {
                *guard = Arc::new(manifest);
            }
        }
        Ok(())
    }

    async fn delete(&self, ids: &[MetaSnapshotId]) -> BackupResult<()> {
        let to_delete: HashSet<MetaSnapshotId> = HashSet::from_iter(ids.iter().cloned());
        self.try_update_manifest(|mut manifest: MetaSnapshotManifest| {
            let protected = manifest
                .snapshot_metadata
                .iter()
                .filter(|m| to_delete.contains(&m.id) && !m.protections.is_empty())
                .collect_vec();
            if !protected.is_empty() {
                return Err(protected_error(&protected));
            }
            manifest.manifest_id += 1;
            manifest
                .snapshot_metadata
                .retain(|m| !to_delete.contains(&m.id));
            Ok(Some(manifest))
        })
        .await?;
        let paths = ids
            .iter()
            .map(|id| self.get_snapshot_path(*id))
            .collect_vec();
        self.store.delete_objects(&paths).await?;
        Ok(())
    }

    async fn protect(&self, id: MetaSnapshotId, holder: &str) -> BackupResult<bool> {
        validate_protection_holder(holder)?;
        let mut added = false;
        self.try_update_manifest(|mut manifest: MetaSnapshotManifest| {
            let snapshot = find_snapshot(&mut manifest, id)?;
            if snapshot.protections.iter().any(|p| p.holder == holder) {
                return Ok(None);
            }
            snapshot.protections.push(MetaSnapshotProtection {
                holder: holder.to_owned(),
                created_at_unix_secs: now_unix_secs(),
            });
            manifest.manifest_id += 1;
            added = true;
            Ok(Some(manifest))
        })
        .await?;
        Ok(added)
    }

    async fn release(
        &self,
        id: MetaSnapshotId,
        holder: Option<&str>,
    ) -> BackupResult<(Vec<String>, Vec<String>)> {
        let mut released = vec![];
        let mut remaining = vec![];
        self.try_update_manifest(|mut manifest: MetaSnapshotManifest| {
            let snapshot = find_snapshot(&mut manifest, id)?;
            let (removed, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut snapshot.protections)
                .into_iter()
                .partition(|p| holder.is_none_or(|h| p.holder == h));
            snapshot.protections = kept;
            remaining = snapshot
                .protections
                .iter()
                .map(|p| p.holder.clone())
                .collect();
            if removed.is_empty() {
                // Idempotent: nothing to release, nothing to write.
                return Ok(None);
            }
            released = removed.into_iter().map(|p| p.holder).collect();
            manifest.manifest_id += 1;
            Ok(Some(manifest))
        })
        .await?;
        Ok((released, remaining))
    }
}

fn find_snapshot(
    manifest: &mut MetaSnapshotManifest,
    id: MetaSnapshotId,
) -> BackupResult<&mut MetaSnapshotMetadata> {
    manifest
        .snapshot_metadata
        .iter_mut()
        .find(|m| m.id == id)
        .ok_or_else(|| BackupError::Other(anyhow::anyhow!("meta snapshot {id} not found")))
}

impl From<ObjectError> for BackupError {
    fn from(e: ObjectError) -> Self {
        BackupError::BackupStorage(e.into())
    }
}

// #[cfg(test)]
pub async fn unused() -> ObjectStoreMetaSnapshotStorage {
    ObjectStoreMetaSnapshotStorage::new(
        "",
        Arc::new(ObjectStoreImpl::InMem(MonitoredObjectStore::new(
            InMemObjectStore::for_test(),
            Arc::new(ObjectStoreMetrics::unused()),
            Arc::new(ObjectStoreConfig::default()),
        ))),
    )
    .await
    .unwrap()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use risingwave_common::config::ObjectStoreConfig;
    use risingwave_hummock_sdk::HummockVersionId;
    use risingwave_meta_model::hummock_sequence;
    use risingwave_object_store::object::object_metrics::ObjectStoreMetrics;
    use risingwave_object_store::object::{
        InMemObjectStore, MonitoredObjectStore, ObjectStoreImpl,
    };

    use super::{MetaSnapshotStorage, ObjectStoreMetaSnapshotStorage, unused};
    use crate::BackupError;
    use crate::meta_snapshot::MetaSnapshot;
    use crate::meta_snapshot_v2::{MetadataV2, decode_hummock_sequences_from_stream};

    #[tokio::test]
    async fn test_create_v2_snapshot_with_streaming_upload() {
        let storage = unused().await;
        let mut metadata = MetadataV2::default();
        metadata.hummock_version.id = HummockVersionId::new(321);
        let snapshot = MetaSnapshot {
            format_version: 2,
            id: 123,
            metadata,
        };

        storage.create(&snapshot, None).await.unwrap();
        let decoded: MetaSnapshot<MetadataV2> = storage.get(snapshot.id).await.unwrap();

        assert_eq!(snapshot.format_version, decoded.format_version);
        assert_eq!(snapshot.id, decoded.id);
        assert_eq!(
            snapshot.metadata.hummock_version.id,
            decoded.metadata.hummock_version.id
        );
    }

    #[tokio::test]
    async fn test_decode_hummock_sequences_with_streaming_read() {
        let storage = unused().await;
        let snapshot = MetaSnapshot {
            format_version: 2,
            id: 456,
            metadata: MetadataV2 {
                hummock_sequences: vec![
                    hummock_sequence::Model {
                        name: "meta_backup".to_owned(),
                        seq: 42,
                    },
                    hummock_sequence::Model {
                        name: "sstable_object".to_owned(),
                        seq: 100,
                    },
                ],
                ..Default::default()
            },
        };

        storage.create(&snapshot, None).await.unwrap();
        let decoded = decode_hummock_sequences_from_stream(
            storage.get_bytes_stream(snapshot.id).await.unwrap(),
        )
        .await
        .unwrap();

        assert_eq!(decoded, snapshot.metadata.hummock_sequences);
    }

    async fn create_snapshot(storage: &impl MetaSnapshotStorage, id: u64) {
        let snapshot = MetaSnapshot {
            format_version: 2,
            id,
            metadata: MetadataV2::default(),
        };
        storage.create(&snapshot, None).await.unwrap();
    }

    fn snapshot_ids(manifest: &crate::MetaSnapshotManifest) -> Vec<u64> {
        manifest.snapshot_metadata.iter().map(|m| m.id).collect()
    }

    #[tokio::test]
    async fn test_protected_snapshot_cannot_be_deleted() {
        let storage = unused().await;
        create_snapshot(&storage, 1).await;
        create_snapshot(&storage, 2).await;
        assert!(storage.protect(1, "clone-a").await.unwrap());
        // Idempotent.
        assert!(!storage.protect(1, "clone-a").await.unwrap());
        assert!(storage.protect(1, "clone-b").await.unwrap());
        assert!(storage.protect(3, "clone-a").await.is_err());
        assert!(storage.protect(2, "").await.is_err());
        assert!(storage.protect(2, "bad holder").await.is_err());

        // The deletion of a protected snapshot is refused as a whole, with the holders and the
        // way to release them.
        let manifest_id = storage.manifest().await.manifest_id;
        let err = storage.delete(&[1, 2]).await.unwrap_err();
        assert!(matches!(err, BackupError::Protected(_)));
        let message = err.to_string();
        assert!(message.contains("meta snapshot 1 is protected by: clone-a, clone-b"));
        assert!(message.contains("release-meta-snapshot --snapshot-id 1 --holder clone-a"));
        assert_eq!(storage.manifest().await.manifest_id, manifest_id);
        assert_eq!(snapshot_ids(&*storage.manifest().await), vec![1, 2]);
        assert!(storage.get_bytes_stream(1).await.is_ok());

        // Unprotected snapshots are deleted as before.
        storage.delete(&[2]).await.unwrap();
        assert_eq!(snapshot_ids(&*storage.manifest().await), vec![1]);

        // Release one holder: still protected by the other.
        let (released, remaining) = storage.release(1, Some("clone-a")).await.unwrap();
        assert_eq!(
            (released, remaining),
            (vec!["clone-a".to_owned()], vec!["clone-b".to_owned()])
        );
        assert!(matches!(
            storage.delete(&[1]).await,
            Err(BackupError::Protected(_))
        ));
        // Releasing an absent holder is a no-op.
        let manifest_id = storage.manifest().await.manifest_id;
        let (released, remaining) = storage.release(1, Some("clone-a")).await.unwrap();
        assert!(released.is_empty());
        assert_eq!(remaining, vec!["clone-b".to_owned()]);
        assert_eq!(storage.manifest().await.manifest_id, manifest_id);
        assert!(storage.release(3, None).await.is_err());

        // Release every holder (stale protection), then the deletion succeeds.
        let (released, remaining) = storage.release(1, None).await.unwrap();
        assert_eq!(released, vec!["clone-b".to_owned()]);
        assert!(remaining.is_empty());
        storage.delete(&[1]).await.unwrap();
        assert!(storage.manifest().await.snapshot_metadata.is_empty());
    }

    #[tokio::test]
    async fn test_protection_is_persisted_in_the_manifest() {
        let store = Arc::new(ObjectStoreImpl::InMem(MonitoredObjectStore::new(
            InMemObjectStore::for_test(),
            Arc::new(ObjectStoreMetrics::unused()),
            Arc::new(ObjectStoreConfig::default()),
        )));
        let storage = ObjectStoreMetaSnapshotStorage::new("backup", store.clone())
            .await
            .unwrap();
        create_snapshot(&storage, 7).await;
        create_snapshot(&storage, 8).await;
        storage.protect(7, "clone-a").await.unwrap();

        // A new meta leader (or a meta node restored from an older meta store) reads the
        // protection back from the backup storage.
        let reloaded = ObjectStoreMetaSnapshotStorage::new("backup", store.clone())
            .await
            .unwrap();
        let manifest = reloaded.manifest().await;
        let protections = &manifest.snapshot_metadata[0].protections;
        assert_eq!(protections.len(), 1);
        assert_eq!(protections[0].holder, "clone-a");
        assert!(protections[0].created_at_unix_secs > 0);
        assert!(matches!(
            reloaded.delete(&[7]).await,
            Err(BackupError::Protected(_))
        ));

        // An unprotected snapshot keeps the upstream manifest format.
        let bytes = store.read("backup/manifest.json", ..).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(json["snapshot_metadata"][0].get("protections").is_some());
        assert!(json["snapshot_metadata"][1].get("protections").is_none());
    }
}
