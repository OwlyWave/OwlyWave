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

//! Fork: excludes the changes of the nodes of a fragment from the switch-overs of the in-place
//! alterations.
//!
//! A change of a rate limit writes the nodes of the fragments in the catalog, then sends them to
//! the barrier worker, which replaces its own with them (`InflightDatabaseInfo::pre_apply_throttle`).
//! A switch-over plans the new nodes of the same fragments, sends them with its barriers, and
//! writes them in the catalog afterwards. Mixed, a change made from the nodes of before the
//! switch-over could reach the barrier worker after its barriers: the next reschedule would build
//! actors of the old shape, reading fragments that are gone. The same holds for the properties of
//! a source embedded in a rebuilt fragment, which would be planned with the previous ones.
//!
//! The lock only delays the changes made during a switch-over, not each other. The sinks have
//! their own lock (`lock_cut_deadline_changes`), also taken by the switch-overs that rebuild them, so
//! that the pause of a sink does not wait for the switch-over of an unrelated view.
//!
//! Lock order: the reschedule lock, this lock, then `lock_cut_deadline_changes`.

use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

static FRAGMENT_NODES: RwLock<()> = RwLock::const_new(());

/// Held by a change of the nodes of fragments, from its catalog update to the end of its barrier
/// command.
pub async fn lock_fragment_nodes_for_change() -> RwLockReadGuard<'static, ()> {
    FRAGMENT_NODES.read().await
}

/// Held by a switch-over, from its planning to its catalog commit.
pub async fn lock_fragment_nodes_for_switch() -> RwLockWriteGuard<'static, ()> {
    FRAGMENT_NODES.write().await
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    /// The changes wait for a switch-over, and a switch-over for the changes in progress; the
    /// changes do not wait for each other.
    #[tokio::test]
    async fn test_changes_wait_for_a_switch() {
        let first = lock_fragment_nodes_for_change().await;
        let second = lock_fragment_nodes_for_change().now_or_never().unwrap();
        assert!(lock_fragment_nodes_for_switch().now_or_never().is_none());
        drop((first, second));
        let switch = lock_fragment_nodes_for_switch().await;
        assert!(lock_fragment_nodes_for_change().now_or_never().is_none());
        drop(switch);
        assert!(lock_fragment_nodes_for_change().now_or_never().is_some());
    }
}
