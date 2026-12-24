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

//! The output that the sinks of the parent had prepared but not yet committed.
//!
//! A sink with a two-phase commit (Iceberg, Delta Lake) records in the meta store the epochs whose
//! files are written but not yet committed in its target. A cluster that starts commits them
//! first, even if the sink is paused. In a clone they would go into the target of the parent, or
//! into another target that does not own these files. They belong to the parent, which commits
//! them itself: the clone takes them as done, whatever it does with the sink, and starts with the
//! next epoch.

use std::collections::{BTreeMap, HashMap};

use risingwave_backup::error::BackupResult;
use risingwave_backup::meta_snapshot_v2::MetadataV2;
use risingwave_common::catalog::{FragmentTypeFlag, FragmentTypeMask};
use risingwave_meta_model::pending_sink_state::SinkState;
use risingwave_meta_model::{SinkId, pending_sink_state};
use sea_orm::ActiveValue::Set;
use sea_orm::{ActiveModelTrait, ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter};

use super::clone_overrides::other;

/// What remains of the recorded epochs of a sink.
#[derive(Debug, Default, PartialEq, Eq)]
struct Remaining {
    /// The last epoch committed, or prepared at the epoch of the backup: the sink starts after it.
    last_epoch: Option<i64>,
    /// How many epochs are left to the parent.
    left_to_parent: usize,
}

/// `committed_epoch` is the epoch of the state of the sink in the backup: an epoch prepared after
/// it is not in this state, the sink produces its output again.
fn remaining(rows: &[(i64, SinkState)], committed_epoch: Option<u64>) -> Remaining {
    let mut result = Remaining::default();
    for (epoch, state) in rows {
        let is_done = match state {
            SinkState::Committed => true,
            SinkState::Pending => committed_epoch.is_some_and(|max| *epoch as u64 <= max),
            SinkState::Aborted => false,
        };
        if is_done {
            result.last_epoch = result.last_epoch.max(Some(*epoch));
            result.left_to_parent += usize::from(*state == SinkState::Pending);
        }
    }
    result
}

/// Leaves the prepared epochs to the parent. Returns a line for each sink concerned.
pub(super) async fn leave_to_parent(
    txn: &DatabaseTransaction,
    metadata: &MetadataV2,
) -> BackupResult<HashMap<SinkId, String>> {
    let mut by_sink: BTreeMap<SinkId, Vec<(i64, SinkState)>> = BTreeMap::new();
    for row in &metadata.pending_sink_state {
        by_sink
            .entry(row.sink_id)
            .or_default()
            .push((row.epoch, row.sink_state.clone()));
    }
    let mut report = HashMap::new();
    for (sink_id, rows) in by_sink {
        if rows.iter().all(|(_, state)| *state == SinkState::Committed) {
            continue;
        }
        let committed_epoch = metadata
            .fragments
            .iter()
            .filter(|f| {
                f.job_id == sink_id.as_job_id()
                    && FragmentTypeMask::from(f.fragment_type_mask).contains(FragmentTypeFlag::Sink)
            })
            .flat_map(|f| f.state_table_ids.0.iter())
            .filter_map(|id| metadata.hummock_version.table_committed_epoch(*id))
            .min();
        let remaining = remaining(&rows, committed_epoch);
        pending_sink_state::Entity::delete_many()
            .filter(pending_sink_state::Column::SinkId.eq(sink_id))
            .exec(txn)
            .await
            .map_err(other)?;
        let Some(last_epoch) = remaining.last_epoch else {
            continue;
        };
        pending_sink_state::ActiveModel {
            sink_id: Set(sink_id),
            epoch: Set(last_epoch),
            sink_state: Set(SinkState::Committed),
            metadata: Set(None),
            schema_change: Set(None),
        }
        .insert(txn)
        .await
        .map_err(other)?;
        if remaining.left_to_parent > 0 {
            report.insert(
                sink_id,
                format!(
                    "{} epoch(s) prepared by the parent, up to {last_epoch}, are left to the \
                     parent: a target copied before the parent committed them does not have them",
                    remaining.left_to_parent
                ),
            );
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_remaining() {
        use SinkState::*;
        let check = |rows: &[(i64, SinkState)], committed, last_epoch, left_to_parent| {
            let expected = Remaining {
                last_epoch,
                left_to_parent,
            };
            assert_eq!(remaining(rows, committed), expected);
        };
        check(&[(1, Committed)], Some(5), Some(1), 0);
        check(
            &[(1, Committed), (3, Pending), (5, Pending)],
            Some(5),
            Some(5),
            2,
        );
        // Prepared after the state of the backup.
        check(
            &[(1, Committed), (3, Pending), (7, Pending)],
            Some(5),
            Some(3),
            1,
        );
        check(&[(7, Pending)], Some(5), None, 0);
        check(&[(1, Committed), (3, Aborted)], Some(5), Some(1), 0);
        check(&[(3, Pending)], None, None, 0);
    }
}
