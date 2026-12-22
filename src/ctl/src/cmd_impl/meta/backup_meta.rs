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

use std::time::Duration;

use risingwave_common::RW_VERSION;
use risingwave_pb::backup_service::BackupJobStatus;

use crate::CtlContext;

pub async fn backup_meta(
    context: &CtlContext,
    remarks: Option<String>,
    protect_for: Option<String>,
) -> anyhow::Result<()> {
    let meta_client = context.meta_client().await?;
    let job_id = meta_client
        .backup_meta_with_protection(remarks, protect_for.clone())
        .await?;
    loop {
        let (job_status, message) = meta_client.get_backup_job_status(job_id).await?;
        match job_status {
            BackupJobStatus::Running => {
                tracing::info!("backup job is still running: job {}, {}", job_id, message);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            BackupJobStatus::Succeeded => {
                tracing::info!("backup job succeeded: job {}, {}", job_id, message);
                tracing::info!("rw version: {}", RW_VERSION);
                if let Some(holder) = &protect_for {
                    println!("meta snapshot {job_id} protected for {holder}");
                }
                // The job id is the snapshot id: last line, for scripts.
                println!("{job_id}");
                break;
            }
            BackupJobStatus::NotFound => {
                return Err(anyhow::anyhow!(
                    "backup job status not found: job {}, {}",
                    job_id,
                    message
                ));
            }
            BackupJobStatus::Failed => {
                return Err(anyhow::anyhow!(
                    "backup job failed: job {}, {}",
                    job_id,
                    message
                ));
            }
            _ => unreachable!("unknown backup job status"),
        }
    }
    Ok(())
}

pub async fn delete_meta_snapshots(
    context: &CtlContext,
    snapshot_ids: &[u64],
) -> anyhow::Result<()> {
    let meta_client = context.meta_client().await?;
    meta_client.delete_meta_snapshot(snapshot_ids).await?;
    tracing::info!("delete meta snapshots succeeded: {:?}", snapshot_ids);
    Ok(())
}

pub async fn protect_meta_snapshot(
    context: &CtlContext,
    snapshot_id: u64,
    holder: String,
) -> anyhow::Result<()> {
    let meta_client = context.meta_client().await?;
    let added = meta_client
        .protect_meta_snapshot(snapshot_id, holder.clone())
        .await?;
    if added {
        println!("meta snapshot {snapshot_id} protected for {holder}");
    } else {
        println!("meta snapshot {snapshot_id} was already protected for {holder}");
    }
    Ok(())
}

pub async fn release_meta_snapshot(
    context: &CtlContext,
    snapshot_id: u64,
    holder: Option<String>,
) -> anyhow::Result<()> {
    let meta_client = context.meta_client().await?;
    let resp = meta_client
        .release_meta_snapshot(snapshot_id, holder.clone())
        .await?;
    if resp.released.is_empty() {
        println!(
            "meta snapshot {snapshot_id} was not protected by {}",
            holder.as_deref().unwrap_or("any holder")
        );
    } else {
        println!(
            "meta snapshot {snapshot_id}: released {}",
            resp.released.join(", ")
        );
    }
    if resp.remaining.is_empty() {
        println!("meta snapshot {snapshot_id} is not protected");
    } else {
        println!(
            "meta snapshot {snapshot_id} is still protected by: {}",
            resp.remaining.join(", ")
        );
    }
    Ok(())
}

pub async fn list_meta_snapshots(context: &CtlContext) -> anyhow::Result<()> {
    let meta_client = context.meta_client().await?;
    let manifest = meta_client.get_meta_snapshot_manifest().await?;
    println!("manifest id {}", manifest.manifest_id);
    for snapshot in &manifest.snapshot_metadata {
        let protections = snapshot
            .protections
            .iter()
            .map(|p| format!("{} (since {})", p.holder, p.created_at_unix_secs))
            .collect::<Vec<_>>();
        println!(
            "snapshot {} hummock_version_id {} remarks {:?} protected_by [{}]",
            snapshot.id,
            snapshot.hummock_version_id,
            snapshot.remarks.as_deref().unwrap_or(""),
            protections.join(", ")
        );
    }
    Ok(())
}
