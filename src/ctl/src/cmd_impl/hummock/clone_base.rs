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

use crate::CtlContext;

pub async fn repatriate_clone_base(
    context: &CtlContext,
    dry_run: bool,
    concurrency: u32,
    skip_checksum: bool,
) -> anyhow::Result<()> {
    let meta_client = context.meta_client().await?;
    let resp = meta_client
        .repatriate_clone_base(dry_run, concurrency, !skip_checksum)
        .await?;
    println!("{resp:#?}");
    Ok(())
}

pub async fn detach_clone_base(context: &CtlContext, concurrency: u32) -> anyhow::Result<()> {
    let meta_client = context.meta_client().await?;
    let resp = meta_client.detach_clone_base(concurrency).await?;
    println!("{resp:#?}");
    if resp.detached {
        println!(
            "The clone base layer is detached. Restart every node of the cluster (meta, compute, \
             compactor): they will no longer read from the base directory. Delete the base \
             directory only after the restart."
        );
    } else {
        println!("This cluster has no clone base layer.");
    }
    Ok(())
}
