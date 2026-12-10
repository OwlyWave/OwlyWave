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

//! The fence of a Postgres CDC source: a temporary stop of the native reader at a chosen LSN.
//!
//! # Purpose
//!
//! A clone of an environment takes the state of RisingWave at a cut `L`, the position returned
//! by the creation of a new replication slot on the upstream database. The state of every CDC
//! source must then hold exactly the transactions committed before `L`: the transactions after
//! `L` reach the clone through the new slot. The fence stops the reader in front of the first
//! transaction committed at or after `L`, while the rest of the cluster keeps running, so that a
//! checkpoint and a backup capture the sources exactly at `L`.
//!
//! # Semantics
//!
//! With [`CDC_FENCE_LSN_KEY`] = `F`, the reader emits a transaction if and only if its commit
//! record starts before `F` (the `final_lsn` of its `BEGIN` message). This is the rule Postgres
//! uses to decide which transactions a new slot created at `F` streams (those whose commit record
//! starts at or after its consistent point), so the source and the slot never both have, or both
//! miss, a transaction.
//!
//! The reader *holds* (stops reading the stream, keeps reporting its status to the upstream and
//! keeps the slot confirmed up to the committed offsets) as soon as it knows that every
//! transaction committed before `F` has been emitted:
//!
//! - on the `BEGIN` of a transaction with `final_lsn >= F` (the stream is in commit order), or
//! - on a keepalive of the upstream with `wal_end >= F` received outside a transaction, which
//!   covers idle tables, or
//! - at start, when the resume position of the source is already at or after `F`.
//!
//! The commit position of the source then becomes exactly `F` and is persisted by an
//! immediate heartbeat, so that the offset of the source tells that the fence is reached:
//! `lsn_commit = F`. The idle advance of the commit position never goes beyond `F` while the
//! fence is set: a resume position after `F` would make a clone skip the changes written on
//! its branch after `F`.
//!
//! A source that already consumed a transaction committed after `F` before the fence was set
//! cannot go back: it holds where it is, and its `lsn_commit` stays above `F`. Setting
//! `F = 0/0` therefore holds every source at its current position, which is how a cut first
//! stops the sources before creating the slot that defines `L`, so that no source can pass
//! `L` before the fence at `L` is set.
//!
//! # Lifting
//!
//! A change of the option rebuilds the reader from the offset of the source (the
//! `ConnectorPropsChange` barrier), here `lsn_commit = F`: the new reader restarts the stream
//! at `F`, where Postgres skips the transactions whose commit record starts before `F` (all
//! emitted) and streams the others (none emitted). Nothing is lost or emitted twice. The slot
//! is never confirmed beyond the committed offsets, so the resume guard of the new reader is
//! satisfied.
//!
//! A source that stopped inside a transaction committed at or after `F` (only possible when it
//! consumed part of it before the fence was set) holds without moving its offset, which keeps
//! the position inside that transaction for the next reader.

use std::collections::BTreeMap;

use anyhow::Context;

use super::pgoutput::Lsn;
use super::resume_guard::parse_lsn_value;

/// The option that sets the fence, see the [module](self) documentation. An empty value
/// lifts it.
pub const CDC_FENCE_LSN_KEY: &str = "cdc.fence.lsn";

/// The fence of the source, `None` if the option is absent or empty.
pub fn fence_lsn(properties: &BTreeMap<String, String>) -> anyhow::Result<Option<Lsn>> {
    match properties.get(CDC_FENCE_LSN_KEY) {
        Some(value) if !value.trim().is_empty() => parse_lsn_value(value)
            .with_context(|| format!("invalid `{}`", CDC_FENCE_LSN_KEY))
            .map(Some),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fence_lsn() {
        let props = |v: &str| BTreeMap::from([(CDC_FENCE_LSN_KEY.to_owned(), v.to_owned())]);
        assert_eq!(fence_lsn(&BTreeMap::new()).unwrap(), None);
        assert_eq!(fence_lsn(&props(" ")).unwrap(), None);
        assert_eq!(fence_lsn(&props("0/0")).unwrap(), Some(0));
        assert_eq!(
            fence_lsn(&props("16/B374D848")).unwrap(),
            Some(0x16_B374_D848)
        );
        assert!(fence_lsn(&props("1234")).is_err());
    }

    #[test]
    fn test_fence_is_alterable() {
        use crate::allow_alter_on_fly_fields::check_source_allow_alter_on_fly_fields;
        check_source_allow_alter_on_fly_fields("postgres-cdc", &[CDC_FENCE_LSN_KEY.to_owned()])
            .unwrap();
    }
}
