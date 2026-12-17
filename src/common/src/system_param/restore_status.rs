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

//! The value of the `restore_status` system parameter: the outcome of the meta backup restore
//! that created the meta store. It is both the completion marker of the restore and its
//! machine-readable result (`rw_catalog.rw_clone_bootstrap_status`).
//!
//! The restore writes the whole meta store in one transaction that ends by recording the state
//! `complete`. On MySQL, whose DDL commits implicitly, the transaction records `in_progress` and a
//! second one records `complete` once the remaining statements are done. A meta node refuses to
//! start on a meta store whose status is not `complete`. An empty value means that the meta store
//! was not created by a restore (normal bootstrap, or a restore made by an older version).
//!
//! The status never holds a secret: overrides list the names of the rewritten properties, never
//! their values.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestoreState {
    /// Part of the restore is committed, the rest is not. The meta store must be emptied.
    InProgress,
    Complete,
}

/// One object of the restored catalog changed by the clone overrides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreOverride {
    /// `source` or `sink`.
    pub object_type: String,
    /// The name given in the overrides file.
    pub name: String,
    pub id: u32,
    /// The names of the rewritten properties, `SINK_RATE_LIMIT = <n>`, and the number of CDC
    /// table fragments rewritten with a source. Never a property value.
    pub changes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreStatus {
    pub state: RestoreState,
    pub backup_id: u64,
    /// RFC 3339 time at which the restore wrote the meta store.
    pub restored_at: String,
    pub as_clone: bool,
    #[serde(default)]
    pub overrides: Vec<RestoreOverride>,
}

impl RestoreStatus {
    /// Parses the value of the `restore_status` system parameter. `Ok(None)` when empty.
    pub fn parse(value: &str) -> Result<Option<Self>, String> {
        if value.trim().is_empty() {
            return Ok(None);
        }
        serde_json::from_str(value)
            .map(Some)
            .map_err(|e| format!("invalid restore_status system parameter: {e}"))
    }

    pub fn to_param_value(&self) -> String {
        serde_json::to_string(self).expect("restore status serializes")
    }

    pub fn is_complete(&self) -> bool {
        self.state == RestoreState::Complete
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_round_trip() {
        assert_eq!(RestoreStatus::parse("").unwrap(), None);
        let status = RestoreStatus {
            state: RestoreState::InProgress,
            backup_id: 7,
            restored_at: "2026-12-17T10:00:00+00:00".to_owned(),
            as_clone: true,
            overrides: vec![RestoreOverride {
                object_type: "source".to_owned(),
                name: "public.pg_src".to_owned(),
                id: 5,
                changes: vec!["hostname".to_owned(), "password".to_owned()],
            }],
        };
        let value = status.to_param_value();
        assert!(value.contains("\"state\":\"in_progress\""));
        assert_eq!(RestoreStatus::parse(&value).unwrap(), Some(status));
        assert!(RestoreStatus::parse("{").is_err());
    }
}
