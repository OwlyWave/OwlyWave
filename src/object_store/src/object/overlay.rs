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

//! Copy-on-write object store for a cloned cluster.
//!
//! A cloned cluster is restored from a meta backup of another cluster (the "parent") without
//! copying the parent's Hummock objects. The parent's data directory becomes a read-only *base
//! layer*: every Hummock object whose id is at most [`CloneBaseLayer::max_object_id`] is read from
//! it, and everything else goes to the clone's own store and data directory.
//!
//! Routing rules of [`OverlayObjectStore`]:
//! - `read`, `streaming_read`, `metadata` of a Hummock object path (`<dir>/<prefix><id>.<suffix>`)
//!   in the clone's data directory with `id <= max_object_id` go to the base layer, at the path
//!   the parent derives for that object (base directory, base store prefix rule).
//! - Every other read, and every `upload`, `streaming_upload`, `delete`, `delete_objects` and
//!   `list`, goes to the clone's own store. The base layer is held as a [`ReadOnlyObjectStore`],
//!   which has no write, delete or list method: the clone can never modify or list the parent's
//!   directory.
//! - Uploading a Hummock object whose id is at most `max_object_id` is rejected: it would be
//!   shadowed by the base layer on read, which means the id floor of the clone is broken.
//!
//! Without a base layer (the default, and the target state after repatriation), no overlay is
//! built and the object store is used directly.

use std::sync::Arc;

use bytes::Bytes;
use risingwave_common::config::ObjectStoreConfig;
use risingwave_common::system_param::reader::SystemParamsRead;

use super::object_metrics::ObjectStoreMetrics;
use super::{
    MonitoredStreamingReader, ObjectError, ObjectMetadata, ObjectMetadataIter, ObjectRangeBounds,
    ObjectResult, ObjectStoreImpl, ObjectStreamingUploader, build_remote_object_store,
};

/// Suffixes of Hummock object files, see `VALID_OBJECT_ID_SUFFIXES` in `risingwave_hummock_sdk`.
/// A test in `risingwave_hummock_sdk` checks both lists are equal.
pub const OVERLAY_OBJECT_SUFFIXES: [&str; 3] = ["data", "vector", "hnsw_graph"];

/// Settings of the read-only base layer of a cloned cluster, read from the system parameters
/// `clone_base_state_store`, `clone_base_data_directory` and `clone_base_max_object_id`.
#[derive(Clone, PartialEq, Eq)]
pub struct CloneBaseLayer {
    /// Object store URL of the base layer, without the `hummock+` prefix.
    pub url: String,
    /// Data directory of the base layer.
    pub data_directory: String,
    /// Objects whose id is at most this value are read from the base layer.
    pub max_object_id: u64,
}

impl std::fmt::Debug for CloneBaseLayer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The URL may contain credentials: print the scheme only.
        let scheme = self.url.split_once("://").map_or("", |(s, _)| s);
        f.debug_struct("CloneBaseLayer")
            .field("url_scheme", &scheme)
            .field("data_directory", &self.data_directory)
            .field("max_object_id", &self.max_object_id)
            .finish()
    }
}

impl CloneBaseLayer {
    /// Builds the base layer settings from raw parameter values.
    ///
    /// Returns `Ok(None)` when `state_store` is empty (no base layer). Fails when the settings are
    /// inconsistent, so that a misconfigured clone never starts writing.
    pub fn from_params(
        state_store: &str,
        data_directory: &str,
        max_object_id: u64,
    ) -> Result<Option<Self>, String> {
        let state_store = state_store.trim();
        if state_store.is_empty() {
            if !data_directory.is_empty() || max_object_id != 0 {
                return Err(format!(
                    "clone base layer is half configured: clone_base_state_store is empty but \
                     clone_base_data_directory={data_directory:?} and clone_base_max_object_id={max_object_id}"
                ));
            }
            return Ok(None);
        }
        let url = state_store
            .strip_prefix("hummock+")
            .unwrap_or(state_store)
            .to_owned();
        if !url.contains("://") && !url.starts_with("memory") {
            return Err("clone_base_state_store must be an object store URL".to_owned());
        }
        if data_directory.is_empty() {
            return Err("clone_base_data_directory must be set with clone_base_state_store".into());
        }
        if max_object_id == 0 {
            return Err("clone_base_max_object_id must be set with clone_base_state_store".into());
        }
        Ok(Some(Self {
            url,
            data_directory: data_directory.to_owned(),
            max_object_id,
        }))
    }

    /// Reads the base layer settings from the system parameters.
    ///
    /// # Panics
    /// If the settings are inconsistent. They are only read at startup.
    pub fn from_system_params(params: &impl SystemParamsRead) -> Option<Self> {
        Self::from_params(
            params.clone_base_state_store().expose(),
            params.clone_base_data_directory(),
            params.clone_base_max_object_id(),
        )
        .unwrap_or_else(|e| panic!("invalid clone base layer system parameters: {e}"))
    }

    /// Checks that the clone's own location does not overlap the base layer. Sharing or nesting
    /// the directories would let the full GC of one cluster list and delete the objects of the
    /// other.
    pub fn check_disjoint_from(
        &self,
        own_url: &str,
        own_data_directory: &str,
    ) -> Result<(), String> {
        let own_url = own_url.strip_prefix("hummock+").unwrap_or(own_url);
        if own_url != self.url {
            return Ok(());
        }
        let a = own_data_directory.trim_end_matches('/');
        let b = self.data_directory.trim_end_matches('/');
        let nested = |outer: &str, inner: &str| {
            outer.is_empty() || inner == outer || inner.starts_with(&format!("{outer}/"))
        };
        if nested(a, b) || nested(b, a) {
            return Err(format!(
                "the data directory of the clone ({own_data_directory:?}) must not be equal to, \
                 contain, or be contained in the data directory of the base layer ({:?}) in the same store",
                self.data_directory
            ));
        }
        Ok(())
    }
}

/// An object store handle that only exposes read operations. The base layer of a clone is always
/// held through this type.
pub struct ReadOnlyObjectStore(ObjectStoreImpl);

impl ReadOnlyObjectStore {
    pub fn new(store: ObjectStoreImpl) -> Self {
        Self(store)
    }

    pub async fn read(&self, path: &str, range: impl ObjectRangeBounds) -> ObjectResult<Bytes> {
        Box::pin(self.0.read(path, range)).await
    }

    pub async fn streaming_read(
        &self,
        path: &str,
        range: impl ObjectRangeBounds,
    ) -> ObjectResult<MonitoredStreamingReader> {
        Box::pin(self.0.streaming_read(path, range)).await
    }

    pub async fn metadata(&self, path: &str) -> ObjectResult<ObjectMetadata> {
        Box::pin(self.0.metadata(path)).await
    }

    pub fn get_object_prefix(&self, obj_id: u64, use_new_object_prefix_strategy: bool) -> String {
        self.0
            .get_object_prefix(obj_id, use_new_object_prefix_strategy)
    }
}

/// See the module documentation.
pub struct OverlayObjectStore {
    own: ObjectStoreImpl,
    own_data_directory: String,
    base: ReadOnlyObjectStore,
    base_data_directory: String,
    max_object_id: u64,
    use_new_object_prefix_strategy: bool,
}

/// A parsed Hummock object path.
#[derive(Debug, PartialEq, Eq)]
struct ObjectPath<'a> {
    id: u64,
    suffix: &'a str,
}

impl OverlayObjectStore {
    pub fn new(
        own: ObjectStoreImpl,
        own_data_directory: String,
        base_store: ReadOnlyObjectStore,
        base: &CloneBaseLayer,
        use_new_object_prefix_strategy: bool,
    ) -> Self {
        Self {
            own,
            own_data_directory,
            base: base_store,
            base_data_directory: base.data_directory.clone(),
            max_object_id: base.max_object_id,
            use_new_object_prefix_strategy,
        }
    }

    /// The clone's own store. Used to compute object prefixes of new objects.
    pub fn inner(&self) -> &ObjectStoreImpl {
        &self.own
    }

    pub fn max_object_id(&self) -> u64 {
        self.max_object_id
    }

    pub fn media_type(&self) -> &'static str {
        self.own.media_type()
    }

    /// Parses `path` as a Hummock object path in the clone's data directory, as derived by
    /// `get_object_data_path`: `<own_dir>/<own prefix of id><id>.<suffix>`.
    fn parse_own_object_path<'a>(&self, path: &'a str) -> Option<ObjectPath<'a>> {
        let rest = path
            .strip_prefix(self.own_data_directory.as_str())?
            .strip_prefix('/')?;
        let file = rest.rsplit_once('/').map_or(rest, |(_, file)| file);
        let (id, suffix) = file.split_once('.')?;
        if id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        if !OVERLAY_OBJECT_SUFFIXES.contains(&suffix) {
            return None;
        }
        let id: u64 = id.parse().ok()?;
        // The part before the file name must be exactly the prefix the clone derives for this id.
        let prefix = self
            .own
            .get_object_prefix(id, self.use_new_object_prefix_strategy);
        if rest.len() != prefix.len() + file.len() || !rest.starts_with(prefix.as_str()) {
            return None;
        }
        Some(ObjectPath { id, suffix })
    }

    /// Returns the path in the base layer if `path` must be read from the base layer.
    fn base_path(&self, path: &str) -> Option<String> {
        let object = self.parse_own_object_path(path)?;
        if object.id > self.max_object_id {
            return None;
        }
        // Same derivation as `get_object_data_path` in the parent cluster.
        let prefix = self
            .base
            .get_object_prefix(object.id, self.use_new_object_prefix_strategy);
        Some(format!(
            "{}/{}{}.{}",
            self.base_data_directory, prefix, object.id, object.suffix
        ))
    }

    fn check_writable(&self, path: &str) -> ObjectResult<()> {
        if let Some(object) = self.parse_own_object_path(path)
            && object.id <= self.max_object_id
        {
            return Err(ObjectError::internal(format!(
                "refusing to write object {} at or below the clone base threshold {}: \
                 the object id floor of this cloned cluster is broken",
                path, self.max_object_id
            )));
        }
        Ok(())
    }

    pub async fn upload(&self, path: &str, obj: Bytes) -> ObjectResult<()> {
        self.check_writable(path)?;
        Box::pin(self.own.upload(path, obj)).await
    }

    pub async fn streaming_upload(&self, path: &str) -> ObjectResult<OverlayStreamingUploader> {
        self.check_writable(path)?;
        let uploader = Box::pin(self.own.streaming_upload(path)).await?;
        Ok(OverlayStreamingUploader(Box::new(uploader)))
    }

    pub async fn read(&self, path: &str, range: impl ObjectRangeBounds) -> ObjectResult<Bytes> {
        match self.base_path(path) {
            Some(base_path) => self.base.read(&base_path, range).await,
            None => Box::pin(self.own.read(path, range)).await,
        }
    }

    pub async fn streaming_read(
        &self,
        path: &str,
        range: impl ObjectRangeBounds,
    ) -> ObjectResult<MonitoredStreamingReader> {
        match self.base_path(path) {
            Some(base_path) => self.base.streaming_read(&base_path, range).await,
            None => Box::pin(self.own.streaming_read(path, range)).await,
        }
    }

    pub async fn metadata(&self, path: &str) -> ObjectResult<ObjectMetadata> {
        match self.base_path(path) {
            Some(base_path) => self.base.metadata(&base_path).await,
            None => Box::pin(self.own.metadata(path)).await,
        }
    }

    /// Deletes in the clone's own store only. Objects of the base layer are never deleted: they
    /// belong to the parent cluster, which keeps them pinned by its backup.
    pub async fn delete(&self, path: &str) -> ObjectResult<()> {
        Box::pin(self.own.delete(path)).await
    }

    /// See [`Self::delete`].
    pub async fn delete_objects(&self, paths: &[String]) -> ObjectResult<()> {
        Box::pin(self.own.delete_objects(paths)).await
    }

    /// Lists the clone's own store only, so that a full GC never sees the base layer.
    pub async fn list(
        &self,
        prefix: &str,
        start_after: Option<String>,
        limit: Option<usize>,
    ) -> ObjectResult<ObjectMetadataIter> {
        Box::pin(self.own.list(prefix, start_after, limit)).await
    }
}

/// Streaming uploader of an [`OverlayObjectStore`]: always an uploader of the clone's own store.
pub struct OverlayStreamingUploader(Box<ObjectStreamingUploader>);

impl OverlayStreamingUploader {
    pub async fn write_bytes(&mut self, data: Bytes) -> ObjectResult<()> {
        Box::pin(self.0.write_bytes(data)).await
    }

    pub async fn finish(self) -> ObjectResult<()> {
        Box::pin(self.0.finish()).await
    }

    pub fn get_memory_usage(&self) -> u64 {
        self.0.get_memory_usage()
    }
}

/// Builds the object store of the Hummock data directory `data_directory` at `url`.
///
/// Without a base layer this is [`build_remote_object_store`]. With a base layer, the result
/// routes reads of base objects to the base layer, see [`OverlayObjectStore`].
pub async fn build_hummock_object_store(
    url: &str,
    data_directory: &str,
    base: Option<&CloneBaseLayer>,
    use_new_object_prefix_strategy: bool,
    metrics: Arc<ObjectStoreMetrics>,
    ident: &str,
    config: Arc<ObjectStoreConfig>,
) -> ObjectStoreImpl {
    let own = build_remote_object_store(url, metrics.clone(), ident, config.clone()).await;
    let Some(base) = base else {
        return own;
    };
    base.check_disjoint_from(url, data_directory)
        .unwrap_or_else(|e| panic!("invalid clone base layer: {e}"));
    tracing::info!(
        ?base,
        "reading Hummock objects at or below the threshold from the clone base layer"
    );
    let base_store =
        build_remote_object_store(&base.url, metrics, &format!("{ident} (clone base)"), config)
            .await;
    ObjectStoreImpl::Overlay(Box::new(OverlayObjectStore::new(
        own,
        data_directory.to_owned(),
        ReadOnlyObjectStore::new(base_store),
        base,
        use_new_object_prefix_strategy,
    )))
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;

    use super::*;
    use crate::object::{InMemObjectStore, ObjectStore};

    fn base_layer(max_object_id: u64) -> CloneBaseLayer {
        CloneBaseLayer::from_params("hummock+memory", "parent_dir", max_object_id)
            .unwrap()
            .unwrap()
    }

    /// Returns (overlay, handle on own store, handle on base store). The handles share data with
    /// the stores in the overlay because `InMemObjectStore::for_test` is cloned by reference.
    fn overlay(max_object_id: u64) -> (ObjectStoreImpl, InMemObjectStore, InMemObjectStore) {
        let own_mem = InMemObjectStore::for_test();
        let base_mem = InMemObjectStore::for_test();
        let wrap = |s: &InMemObjectStore| {
            ObjectStoreImpl::InMem(s.clone().monitored(
                Arc::new(ObjectStoreMetrics::unused()),
                Arc::new(ObjectStoreConfig::default()),
            ))
        };
        let store = ObjectStoreImpl::Overlay(Box::new(OverlayObjectStore::new(
            wrap(&own_mem),
            "clone_dir".to_owned(),
            ReadOnlyObjectStore::new(wrap(&base_mem)),
            &base_layer(max_object_id),
            true,
        )));
        (store, own_mem, base_mem)
    }

    async fn keys(store: &InMemObjectStore) -> Vec<String> {
        let mut keys: Vec<String> = store
            .list("", None, None)
            .await
            .unwrap()
            .map_ok(|m| m.key)
            .try_collect()
            .await
            .unwrap();
        keys.sort();
        keys
    }

    #[test]
    fn test_from_params() {
        assert_eq!(CloneBaseLayer::from_params("", "", 0).unwrap(), None);
        assert!(CloneBaseLayer::from_params("", "dir", 0).is_err());
        assert!(CloneBaseLayer::from_params("", "", 5).is_err());
        assert!(CloneBaseLayer::from_params("hummock+fs:///a", "", 5).is_err());
        assert!(CloneBaseLayer::from_params("hummock+fs:///a", "dir", 0).is_err());
        assert!(CloneBaseLayer::from_params("not a url", "dir", 5).is_err());
        let base = CloneBaseLayer::from_params("hummock+azblob://c@root", "dir", 5)
            .unwrap()
            .unwrap();
        assert_eq!(base.url, "azblob://c@root");
        assert_eq!(base.data_directory, "dir");
        assert_eq!(base.max_object_id, 5);
        // Credentials are not printed.
        let base = CloneBaseLayer::from_params("minio://user:secret@host/bucket", "dir", 5)
            .unwrap()
            .unwrap();
        assert!(!format!("{base:?}").contains("secret"));
    }

    #[test]
    fn test_check_disjoint() {
        let base = CloneBaseLayer::from_params("hummock+fs:///data", "hummock_001", 5)
            .unwrap()
            .unwrap();
        assert!(
            base.check_disjoint_from("hummock+fs:///data", "hummock_002")
                .is_ok()
        );
        assert!(
            base.check_disjoint_from("hummock+fs:///data", "hummock_0012")
                .is_ok()
        );
        assert!(
            base.check_disjoint_from("hummock+fs:///other", "hummock_001")
                .is_ok()
        );
        assert!(
            base.check_disjoint_from("hummock+fs:///data", "hummock_001")
                .is_err()
        );
        assert!(
            base.check_disjoint_from("fs:///data", "hummock_001/")
                .is_err()
        );
        assert!(
            base.check_disjoint_from("hummock+fs:///data", "hummock_001/clone")
                .is_err()
        );
        let nested = CloneBaseLayer::from_params("fs:///data", "clone/parent", 5)
            .unwrap()
            .unwrap();
        assert!(nested.check_disjoint_from("fs:///data", "clone").is_err());
        let root = CloneBaseLayer::from_params("fs:///data", "x", 5)
            .unwrap()
            .unwrap();
        assert!(root.check_disjoint_from("fs:///data", "").is_err());
    }

    #[test]
    fn test_path_routing() {
        let (store, _, _) = overlay(100);
        let ObjectStoreImpl::Overlay(overlay) = &store else {
            unreachable!()
        };
        // In-memory stores use no prefix.
        assert_eq!(
            overlay.base_path("clone_dir/100.data").as_deref(),
            Some("parent_dir/100.data")
        );
        assert_eq!(
            overlay.base_path("clone_dir/7.vector").as_deref(),
            Some("parent_dir/7.vector")
        );
        assert_eq!(
            overlay.base_path("clone_dir/0.hnsw_graph").as_deref(),
            Some("parent_dir/0.hnsw_graph")
        );
        // Above the threshold: own store.
        assert_eq!(overlay.base_path("clone_dir/101.data"), None);
        // Not an object path, or not in the clone's data directory: own store.
        assert_eq!(overlay.base_path("clone_dir/checkpoint/0"), None);
        assert_eq!(overlay.base_path("clone_dir/cluster_id/abc"), None);
        assert_eq!(overlay.base_path("clone_dir/5.unknown"), None);
        assert_eq!(overlay.base_path("clone_dir/a5.data"), None);
        assert_eq!(overlay.base_path("clone_dir/.data"), None);
        assert_eq!(overlay.base_path("clone_dir/3/5.data"), None);
        assert_eq!(overlay.base_path("clone_dir2/5.data"), None);
        assert_eq!(overlay.base_path("other/5.data"), None);
        assert_eq!(overlay.base_path("parent_dir/5.data"), None);
        assert_eq!(
            overlay.base_path("clone_dir/rw-cdc-schema-history/source-1/5.data"),
            None
        );
        assert_eq!(
            overlay.base_path("clone_dir/99999999999999999999999.data"),
            None
        );
    }

    #[cfg(not(madsim))]
    /// The clone and the parent use stores with a per-id prefix: the base path is derived with the
    /// base store's prefix rule, the same way the parent derived it when writing.
    #[tokio::test]
    async fn test_overlay_with_prefixed_fs_stores() {
        use crate::object::OpendalObjectStore;
        use crate::object::prefix::opendal_engine::get_object_prefix;

        let root = std::env::temp_dir().join(format!(
            "rw-overlay-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let fs = |sub: &str| {
            let dir = root.join(sub);
            std::fs::create_dir_all(&dir).unwrap();
            ObjectStoreImpl::Opendal(
                OpendalObjectStore::new_fs_engine(
                    dir.to_str().unwrap().to_owned(),
                    Arc::new(ObjectStoreConfig::default()),
                    Arc::new(ObjectStoreMetrics::unused()),
                )
                .unwrap()
                .monitored(
                    Arc::new(ObjectStoreMetrics::unused()),
                    Arc::new(ObjectStoreConfig::default()),
                ),
            )
        };
        let parent = fs("parent");
        let store = ObjectStoreImpl::Overlay(Box::new(OverlayObjectStore::new(
            fs("clone"),
            "clone_dir".to_owned(),
            ReadOnlyObjectStore::new(fs("parent")),
            &base_layer(1000),
            true,
        )));
        let ObjectStoreImpl::Overlay(overlay) = &store else {
            unreachable!()
        };

        let prefix = get_object_prefix(42, true);
        assert!(!prefix.is_empty());
        assert_eq!(store.get_object_prefix(42, true), prefix);
        // The parent wrote object 42 at its own derived path.
        let parent_path = format!("parent_dir/{prefix}42.data");
        parent
            .upload(&parent_path, Bytes::from_static(b"parent-42"))
            .await
            .unwrap();
        // The clone derives `clone_dir/<prefix>42.data` and reads it from the base layer.
        let clone_path = format!("clone_dir/{prefix}42.data");
        assert_eq!(overlay.base_path(&clone_path), Some(parent_path.clone()));
        assert_eq!(
            store.read(&clone_path, ..).await.unwrap(),
            Bytes::from_static(b"parent-42")
        );
        // A path without the prefix the clone would derive is not an object path.
        assert_eq!(overlay.base_path("clone_dir/42.data"), None);

        // New objects land in the clone's directory, and deleting never touches the parent.
        let new_path = format!("clone_dir/{}1001.data", get_object_prefix(1001, true));
        store
            .upload(&new_path, Bytes::from_static(b"clone-1001"))
            .await
            .unwrap();
        store.delete(&clone_path).await.unwrap();
        assert!(parent.metadata(&parent_path).await.is_ok());
        assert!(root.join("clone").join(&new_path).exists());
        assert!(!root.join("parent").join(&new_path).exists());

        std::fs::remove_dir_all(&root).unwrap();
    }

    #[tokio::test]
    async fn test_overlay_read_write_delete_list() {
        let (store, own, base) = overlay(100);

        // The parent wrote objects 1 and 100 in its directory, and a non-object file.
        base.upload("parent_dir/1.data", Bytes::from_static(b"base-1"))
            .await
            .unwrap();
        base.upload("parent_dir/100.data", Bytes::from_static(b"base-100"))
            .await
            .unwrap();
        base.upload("parent_dir/101.data", Bytes::from_static(b"parent-new"))
            .await
            .unwrap();
        let base_keys = keys(&base).await;

        // Reads of base objects go to the base layer.
        assert_eq!(
            store.read("clone_dir/1.data", ..).await.unwrap(),
            Bytes::from_static(b"base-1")
        );
        assert_eq!(
            store.read("clone_dir/100.data", 2..).await.unwrap(),
            Bytes::from_static(b"se-100")
        );
        assert_eq!(
            store
                .metadata("clone_dir/100.data")
                .await
                .unwrap()
                .total_size,
            8
        );
        let mut reader = store.streaming_read("clone_dir/1.data", ..).await.unwrap();
        assert_eq!(
            reader.read_bytes().await.unwrap().unwrap(),
            Bytes::from_static(b"base-1")
        );
        // Objects of the parent above the threshold are invisible to the clone.
        assert!(store.read("clone_dir/101.data", ..).await.is_err());

        // Writes of new objects go to the own store.
        store
            .upload("clone_dir/101.data", Bytes::from_static(b"own-101"))
            .await
            .unwrap();
        let mut uploader = store.streaming_upload("clone_dir/102.data").await.unwrap();
        uploader
            .write_bytes(Bytes::from_static(b"own-102"))
            .await
            .unwrap();
        uploader.finish().await.unwrap();
        store
            .upload("clone_dir/checkpoint/0", Bytes::from_static(b"ckpt"))
            .await
            .unwrap();
        assert_eq!(
            store.read("clone_dir/101.data", ..).await.unwrap(),
            Bytes::from_static(b"own-101")
        );
        assert_eq!(
            store.read("clone_dir/102.data", ..).await.unwrap(),
            Bytes::from_static(b"own-102")
        );
        assert_eq!(
            store.read("clone_dir/checkpoint/0", ..).await.unwrap(),
            Bytes::from_static(b"ckpt")
        );

        // Writing an object id at or below the threshold is refused.
        assert!(
            store
                .upload("clone_dir/100.data", Bytes::from_static(b"x"))
                .await
                .is_err()
        );
        assert!(store.streaming_upload("clone_dir/5.data").await.is_err());

        // Listing only sees the own store.
        let listed: Vec<String> = store
            .list("clone_dir/", None, None)
            .await
            .unwrap()
            .map_ok(|m| m.key)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(listed.len(), 3);
        assert!(listed.iter().all(|k| k.starts_with("clone_dir/")));

        // Deletes never reach the base layer, even for base object ids.
        store.delete("clone_dir/1.data").await.unwrap();
        store
            .delete_objects(&[
                "clone_dir/100.data".to_owned(),
                "clone_dir/101.data".to_owned(),
            ])
            .await
            .unwrap();
        assert_eq!(keys(&base).await, base_keys);
        assert_eq!(
            store.read("clone_dir/1.data", ..).await.unwrap(),
            Bytes::from_static(b"base-1")
        );
        assert_eq!(
            keys(&own).await,
            vec![
                "clone_dir/102.data".to_owned(),
                "clone_dir/checkpoint/0".to_owned()
            ]
        );
    }

    #[tokio::test]
    async fn test_build_without_base_is_plain_store() {
        let store = build_hummock_object_store(
            "memory-isolated-for-test",
            "dir",
            None,
            true,
            Arc::new(ObjectStoreMetrics::unused()),
            "test",
            Arc::new(ObjectStoreConfig::default()),
        )
        .await;
        assert!(matches!(store, ObjectStoreImpl::InMem(_)));
    }
}
