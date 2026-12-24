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

//! Fork: clean-up of the exchanges added by the switch-over of an in-place alteration (see
//! `controller/alter_in_place_cleanup.rs`).

use risingwave_common::id::JobId;
use risingwave_meta_model::DatabaseId;
use thiserror_ext::AsReport;

use super::DdlController;
use crate::MetaResult;
use crate::barrier::{AlterInPlaceSwitchStep, Command};
use crate::controller::alter_in_place::test_pause_at;

impl DdlController {
    /// Fuses back the fragments of the switched jobs `job_ids` that only an exchange added in
    /// place of a chain separates, in one checkpoint barrier. The alteration has already
    /// succeeded: whatever happens here is only logged, and an exchange left in place is tried
    /// again by the next switch-over of its view. The caller holds the reschedule lock since
    /// before the switch-over.
    pub(super) async fn clean_up_after_alter_in_place(
        &self,
        database_id: DatabaseId,
        job_ids: &[JobId],
    ) {
        test_pause_at("alter_in_place_before_cleanup").await;
        match self
            .fuse_alter_in_place_fragments(database_id, job_ids)
            .await
        {
            Ok(0) => {}
            Ok(fused) => tracing::info!(
                ?job_ids,
                fused,
                "removed the exchanges added by an in-place alteration"
            ),
            Err(e) => tracing::warn!(
                ?job_ids,
                error = %e.as_report(),
                "the exchanges added by an in-place alteration are left in place: the alteration \
                 itself succeeded"
            ),
        }
        test_pause_at("alter_in_place_after_cleanup").await;
    }

    /// Returns the number of fragments removed.
    async fn fuse_alter_in_place_fragments(
        &self,
        database_id: DatabaseId,
        job_ids: &[JobId],
    ) -> MetaResult<usize> {
        let plan = self
            .metadata_manager
            .catalog_controller
            .plan_alter_in_place_cleanup(job_ids)
            .await?;
        let removed = plan.fused.iter().map(|fused| fused.merged.len()).sum();
        if removed == 0 {
            return Ok(0);
        }
        self.stream_manager
            .barrier_scheduler
            .run_command(
                database_id,
                Command::AlterInPlaceSwitch(AlterInPlaceSwitchStep::CleanUp(Box::new(plan))),
            )
            .await?;
        Ok(removed)
    }
}
