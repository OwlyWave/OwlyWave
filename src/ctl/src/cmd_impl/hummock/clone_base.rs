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

use std::time::Duration;

use risingwave_pb::hummock::CloneBaseRepatriationStatus;
use risingwave_pb::hummock::clone_base_repatriation_status::State;

use crate::CtlContext;

pub async fn repatriate_clone_base(
    context: &CtlContext,
    dry_run: bool,
    concurrency: u32,
    skip_checksum: bool,
    background: bool,
    max_bytes_per_second: u64,
) -> anyhow::Result<()> {
    let meta_client = context.meta_client().await?;
    if background {
        anyhow::ensure!(!dry_run, "--dry-run cannot run in the background");
        let resp = meta_client
            .start_clone_base_repatriation(concurrency, !skip_checksum, max_bytes_per_second)
            .await?;
        println!("started: {}", resp.started);
        print_status(&resp.status.unwrap_or_default());
        return Ok(());
    }
    anyhow::ensure!(
        max_bytes_per_second == 0,
        "--max-bytes-per-second needs --background"
    );
    let resp = meta_client
        .repatriate_clone_base(dry_run, concurrency, !skip_checksum)
        .await?;
    println!("{resp:#?}");
    Ok(())
}

fn state_name(state: State) -> &'static str {
    match state {
        State::Unspecified => "unspecified",
        State::Idle => "idle",
        State::Running => "running",
        State::Done => "done",
        State::Failed => "failed",
    }
}

/// One `name: value` line per field, stable for scripts.
fn print_status(s: &CloneBaseRepatriationStatus) {
    println!("state: {}", state_name(s.state()));
    println!("phase: {}", s.phase);
    println!("has_base_layer: {}", s.has_base_layer);
    println!("started_at_ms: {}", s.started_at_ms);
    println!("finished_at_ms: {}", s.finished_at_ms);
    println!("concurrency: {}", s.concurrency);
    println!("verify_checksum: {}", s.verify_checksum);
    println!("max_bytes_per_second: {}", s.max_bytes_per_second);
    println!("max_object_id: {}", s.max_object_id);
    println!("inventory_objects: {}", s.inventory_objects);
    println!("total_objects: {}", s.total_objects);
    println!("total_bytes: {}", s.total_bytes);
    println!("processed_objects: {}", s.processed_objects);
    println!("processed_bytes: {}", s.processed_bytes);
    println!("already_present_objects: {}", s.already_present_objects);
    println!(
        "copied_server_side_objects: {}",
        s.copied_server_side_objects
    );
    println!("copied_streaming_objects: {}", s.copied_streaming_objects);
    println!("copied_bytes: {}", s.copied_bytes);
    println!("delta_objects: {}", s.delta_objects);
    println!("last_error: {}", s.last_error);
}

/// Prints the status of the repatriation job. With `wait`, polls every second while it runs,
/// printing one progress line each time, then prints the final status; fails if the job failed.
pub async fn clone_base_repatriation_status(
    context: &CtlContext,
    wait: bool,
) -> anyhow::Result<()> {
    let meta_client = context.meta_client().await?;
    let mut status = meta_client.get_clone_base_repatriation_status().await?;
    while wait && status.state() == State::Running {
        println!(
            "{}: {}/{} objects, {}/{} bytes",
            status.phase,
            status.processed_objects,
            status.total_objects,
            status.processed_bytes,
            status.total_bytes
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        status = meta_client.get_clone_base_repatriation_status().await?;
    }
    print_status(&status);
    if wait && status.state() == State::Failed {
        anyhow::bail!("the repatriation failed: {}", status.last_error);
    }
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
        match resp.parent_backup_id {
            Some(id) => println!(
                "After the restart, release the protection of the parent's meta backup {id} on \
                 the parent cluster: `risectl meta release-meta-snapshot --snapshot-id {id} \
                 --holder <name of this clone>`."
            ),
            None => println!(
                "After the restart, release the protection of the parent's meta backup this \
                 clone was restored from, on the parent cluster (`risectl meta \
                 release-meta-snapshot`)."
            ),
        }
    } else {
        println!("This cluster has no clone base layer.");
    }
    Ok(())
}
