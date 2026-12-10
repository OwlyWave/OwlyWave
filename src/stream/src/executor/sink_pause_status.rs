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

//! The pause of the sink actors running in this process (`SINK_RATE_LIMIT = 0`), exposed by
//! `rw_catalog.rw_sink_pause_status` to tell when a paused sink no longer writes anything.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;
use risingwave_common::id::{ActorId, SinkId};
use risingwave_connector::sink::log_store::LogReaderPauseState;

/// The pause of the log reader of a sink actor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkActorPauseStatus {
    pub sink_id: SinkId,
    pub actor_id: ActorId,
    /// The sink reads its output from a log store that keeps the pending output while paused.
    pub decoupled: bool,
    pub paused: bool,
    pub idle: bool,
}

struct Entry {
    sink_id: SinkId,
    decoupled: bool,
    state: Arc<LogReaderPauseState>,
}

static SINK_ACTORS: LazyLock<Mutex<HashMap<ActorId, Entry>>> = LazyLock::new(Default::default);

/// Unregisters a sink actor when dropped.
pub struct SinkPauseRegistration {
    actor_id: ActorId,
    state: Arc<LogReaderPauseState>,
}

impl Drop for SinkPauseRegistration {
    fn drop(&mut self) {
        let mut actors = SINK_ACTORS.lock();
        // A new instance of the actor may have registered in the meantime.
        if actors
            .get(&self.actor_id)
            .is_some_and(|entry| Arc::ptr_eq(&entry.state, &self.state))
        {
            actors.remove(&self.actor_id);
        }
    }
}

/// Register the log reader of a sink actor, whose pause is then reported by [`list`].
pub fn register(
    sink_id: SinkId,
    actor_id: ActorId,
    decoupled: bool,
) -> (SinkPauseRegistration, Arc<LogReaderPauseState>) {
    let state = Arc::new(LogReaderPauseState::default());
    SINK_ACTORS.lock().insert(
        actor_id,
        Entry {
            sink_id,
            decoupled,
            state: state.clone(),
        },
    );
    (
        SinkPauseRegistration {
            actor_id,
            state: state.clone(),
        },
        state,
    )
}

/// The pause of every registered sink actor.
pub fn list() -> Vec<SinkActorPauseStatus> {
    SINK_ACTORS
        .lock()
        .iter()
        .map(|(actor_id, entry)| SinkActorPauseStatus {
            sink_id: entry.sink_id,
            actor_id: *actor_id,
            decoupled: entry.decoupled,
            paused: entry.state.is_paused(),
            idle: entry.state.is_idle(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_registration() {
        let actor_id = ActorId::new(987_654_321);
        let find = || list().into_iter().find(|s| s.actor_id == actor_id);
        let (registration, _state) = register(SinkId::new(42), actor_id, true);
        assert_eq!(
            find(),
            Some(SinkActorPauseStatus {
                sink_id: SinkId::new(42),
                actor_id,
                decoupled: true,
                paused: false,
                idle: false,
            })
        );
        // a new instance of the actor replaces the old one, dropping the old registration keeps it
        let (new_registration, _new_state) = register(SinkId::new(42), actor_id, true);
        drop(registration);
        assert!(find().is_some());
        drop(new_registration);
        assert!(find().is_none());
    }
}
