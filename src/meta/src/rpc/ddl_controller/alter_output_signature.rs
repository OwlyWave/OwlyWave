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

//! Fork: in-place `ALTER MATERIALIZED VIEW ... AS` whose output signature changes (section 8
//! of `docs/fork/alter-view-in-place.md`): the view is replaced by a complete new materialized
//! view built by the frontend, which takes its name and gets a new identifier.
//!
//! The replacement is one catalog transaction
//! ([`CatalogController::commit_alter_in_place_replacement`]); the replaced jobs are stopped
//! afterwards, as for a `DROP`. Crash safety: before the commit nothing changed; after it, the
//! recovery loads the new catalog, in which the replaced jobs no longer exist, and the purge of
//! the global recovery unregisters their state tables.
//!
//! [`CatalogController::commit_alter_in_place_replacement`]: crate::controller::catalog::CatalogController::commit_alter_in_place_replacement

use risingwave_meta_model::ObjectId;
use risingwave_pb::catalog::PbTable;
use thiserror_ext::AsReport;

use super::DdlController;
use super::alter_in_place::TestFailure;
use crate::controller::alter_output_signature::ReplacementRelease;
use crate::manager::NotificationVersion;
use crate::stream::SourceChange;
use crate::{MetaError, MetaResult};

impl DdlController {
    /// Replaces the materialized view `view` (its catalog in place) and its indexes by their
    /// shadows (`replacements`, the view first), built by the frontend with the new definition.
    /// Refused, with nothing changed, when the catalog is not as planned; the frontend then
    /// drops the shadows.
    pub(crate) async fn alter_materialized_view_by_replacement(
        &self,
        view: PbTable,
        replacements: Vec<(ObjectId, ObjectId)>,
        test_failure: String,
    ) -> MetaResult<NotificationVersion> {
        let test_failure = TestFailure::parse(&test_failure)?;
        if replacements.first().map(|(old, _)| *old) != Some(view.id.as_object_id()) {
            return Err(MetaError::invalid_parameter(
                "the first replacement must be the one of the view",
            ));
        }
        if matches!(
            test_failure,
            TestFailure::BeforeCatalogCommit | TestFailure::BeforeInstall
        ) {
            tracing::warn!("simulated crash before the catalog commit of a replacement");
            return Err(MetaError::invalid_parameter(
                "cannot replace the materialized view by its new definition: simulated crash \
                 before the catalog commit",
            ));
        }
        // As for a `DROP`: no reschedule nor source tick may race with the deleted fragments.
        let reschedule_guard = self.stream_manager.reschedule_lock_write_guard().await;
        let source_tick_pause_guard = self.source_manager.pause_tick().await;

        let (release, version) = self
            .metadata_manager
            .catalog_controller
            .commit_alter_in_place_replacement(&replacements)
            .await?;
        tracing::info!(
            view = %view.name,
            jobs = ?release.job_ids,
            "materialized view replaced by its new definition (output signature changed)"
        );
        let ReplacementRelease {
            database_id,
            job_ids,
            state_table_ids,
            source_fragments,
            fragments,
        } = release;

        self.env
            .notification_manager_ref()
            .notify_serving_fragment_mapping_delete(fragments.iter().map(|id| *id as _).collect());

        if test_failure == TestFailure::AfterCatalogCommit {
            // The replaced jobs are still running but no longer in the catalog: the recovery
            // must not bring them back.
            tracing::warn!("simulated crash after the catalog commit of a replacement");
            drop(reschedule_guard);
            drop(source_tick_pause_guard);
            // Never an error after the catalog commit: the frontend would drop the new view.
            if let Err(e) = self.barrier_manager.adhoc_recovery().await {
                tracing::warn!(error = %e.as_report(), "simulated recovery failed");
            }
        } else {
            self.stream_manager
                .drop_streaming_jobs(database_id, job_ids, state_table_ids, Default::default())
                .await;
        }
        self.source_manager
            .apply_source_change(SourceChange::DropMv {
                dropped_source_fragments: source_fragments,
            })
            .await;
        Ok(version)
    }
}
