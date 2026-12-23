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

use risingwave_rpc_client::HummockMetaClient;

use crate::CtlContext;

/// Print an object id above every object id allocated so far: the `sstable_object` sequence
/// of the cluster. It allocates (and leaves unused) one object id.
///
/// Used as `restore-meta --as-clone --clone-base-object-id-floor` for a clone of the cluster.
pub async fn next_object_id(context: &CtlContext) -> anyhow::Result<()> {
    let meta_client = context.meta_client().await?;
    let range = meta_client.get_new_object_ids(1).await?;
    println!("{}", range.start_id);
    Ok(())
}
