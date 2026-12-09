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

//! The guard that prevents a Postgres CDC source from resuming with a silent gap.
//!
//! # The gap
//!
//! A source resumes the stream of its replication slot from the `lsn_commit` of its persisted
//! offset (the resume position `R`). Postgres ignores any requested start position below the
//! `confirmed_flush_lsn` of the slot (`S`): if `S > R`, the stream silently starts at `S`, and
//! the transactions committed in `(R, S]` are never delivered, without any error.
//!
//! # The invariant
//!
//! Both engines only confirm (flush) to the slot an LSN that is the `lsn_commit` of an offset
//! already persisted by a committed checkpoint:
//!
//! - The native reader sends `flush = ` the value of its ack channel, which only moves forward
//!   when [`super::commit_offset`] is called by the `WaitCheckpointWorker` of the source
//!   executor, after the epoch holding that offset is committed. The keepalive positions
//!   (`wal_end`) are never confirmed directly: they only advance the commit position of the
//!   translator, which reaches the slot through a heartbeat message whose offset is persisted
//!   and committed like any other. The channel starts at `0` (nothing confirmed), not at the
//!   start offset: the start offset of a reader rebuilt after an error or a property change is
//!   the in-memory state of the executor, which may not be committed yet.
//! - The Debezium engine flushes only in `commitOffset`, called with the offsets committed by
//!   RisingWave (`lsn_commit`, or `lsn_proc` when there is no `lsn_commit` yet), and its
//!   replication stream is opened without the automatic flush of the JDBC driver.
//!
//! The `lsn_commit` of the persisted offsets never goes backwards, and a recovery restores the
//! latest committed checkpoint. Hence, as long as the slot is only consumed by this source:
//!
//! ```text
//! confirmed_flush_lsn(slot) <= lsn_commit(offset restored at the start of the reader)
//! ```
//!
//! A slot ahead of the resume position therefore means that the state does not belong to the
//! slot: a restore from an older backup, a switch to another slot, a slot advanced by another
//! consumer or by `pg_replication_slot_advance`, or an offset injected backwards. In all these
//! cases the changes in `(R, S]` would be lost, so the reader refuses to start.
//!
//! # Certified cut
//!
//! A clone of an environment restores the state of a source at a cut `R` and reads a new slot
//! created after the cut, on a database branched from the original one: the slot is ahead of
//! the resume position although nothing is lost. The operator certifies it with the option
//! [`CDC_RESUME_CUT_LSN_KEY`] = `C`, which states:
//!
//! > No transaction changing the published tables was committed on the upstream database
//! > between the resume position of the source and `C` (both included).
//!
//! The guard then accepts a slot with `R < S <= C`, since the skipped range `(R, S]` is inside
//! the certified range. A slot beyond `C` is still refused, so the option expires by itself as
//! soon as the source has durably consumed changes after `C`: from then on `S > R >= C` can
//! only be a real gap. A resume position inside a transaction is never accepted with a slot
//! ahead of it, since that transaction commits after `R`.
//!
//! For a clone, `C` is the position returned by `pg_create_logical_replication_slot` for the
//! new slot (its initial `confirmed_flush_lsn`), the slot being created on the branch before
//! any write, and the state of the source being taken at the branch point.

use std::collections::BTreeMap;

use anyhow::{Context, bail};
use tokio_postgres::types::PgLsn;

use super::pgoutput::Lsn;
use super::protocol::{format_lsn, parse_lsn};
use super::reader::parse_start_position;
use crate::connector_common::postgres::{create_pg_client, pg_connection_config_from_properties};

/// The option that certifies a cut, see the [module](self) documentation.
pub const CDC_RESUME_CUT_LSN_KEY: &str = "cdc.resume.cut.lsn";

const SLOT_NAME_KEY: &str = "slot.name";

/// Parse a Postgres LSN in its textual form `XXXXXXXX/XXXXXXXX`.
pub fn parse_lsn_value(value: &str) -> anyhow::Result<Lsn> {
    parse_lsn(value.trim()).with_context(|| {
        format!(
            "invalid LSN `{}`, expect the Postgres format `XXXXXXXX/XXXXXXXX`",
            value
        )
    })
}

/// The certified cut of the source, `None` if the option is absent or empty.
pub fn resume_cut_lsn(properties: &BTreeMap<String, String>) -> anyhow::Result<Option<Lsn>> {
    match properties.get(CDC_RESUME_CUT_LSN_KEY) {
        Some(value) if !value.trim().is_empty() => parse_lsn_value(value)
            .with_context(|| format!("invalid `{}`", CDC_RESUME_CUT_LSN_KEY))
            .map(Some),
        _ => Ok(None),
    }
}

/// Why the guard lets the source resume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeCheck {
    /// The slot is not ahead of the resume position: nothing can be skipped.
    SlotNotAhead,
    /// The slot is ahead of the resume position, within the certified cut.
    CertifiedCut,
}

/// Check that resuming the slot `slot` at its `confirmed_flush_lsn` `slot_lsn` does not skip
/// any change after `resume_lsn`, the `lsn_commit` of the persisted offset of the source.
/// `in_transaction` tells that the source stopped inside a transaction committed after
/// `resume_lsn`. See the [module](self) documentation.
pub fn check_resume_position(
    slot: &str,
    slot_lsn: Lsn,
    resume_lsn: Lsn,
    in_transaction: bool,
    cut: Option<Lsn>,
) -> anyhow::Result<ResumeCheck> {
    if slot_lsn <= resume_lsn {
        return Ok(ResumeCheck::SlotNotAhead);
    }
    let gap = format!(
        "replication slot `{slot}` starts at {slot_pos}, after the position up to which this source \
         has consumed the changes ({resume_pos}). The transactions committed between these two \
         positions would be skipped without any error.",
        slot = slot,
        slot_pos = format_lsn(slot_lsn),
        resume_pos = format_lsn(resume_lsn),
    );
    match cut {
        None => bail!(
            "{gap}\n\
             This happens when the state of RisingWave was restored from an older backup, when \
             the source was switched to another slot, or when the slot was advanced by another \
             consumer.\n\
             HINT: If no change of the published tables was committed between {resume_pos} and \
             {slot_pos} (e.g. the slot was created on a database branched at the position of the \
             source, before any write), certify it with:\n\
             ALTER SOURCE <source_name> CONNECTOR WITH ({key} = '{slot_pos}');\n\
             Otherwise, recreate the source and its tables.",
            gap = gap,
            resume_pos = format_lsn(resume_lsn),
            slot_pos = format_lsn(slot_lsn),
            key = CDC_RESUME_CUT_LSN_KEY,
        ),
        Some(_) if in_transaction => bail!(
            "{gap}\n\
             The source stopped inside a transaction committed after {resume_pos}, so the \
             certified cut `{key}` cannot apply.",
            gap = gap,
            resume_pos = format_lsn(resume_lsn),
            key = CDC_RESUME_CUT_LSN_KEY,
        ),
        Some(cut) if slot_lsn > cut => bail!(
            "{gap}\n\
             The certified cut `{key}` = '{cut}' only covers the changes up to {cut}, the slot is \
             beyond it. Check that `{key}` is the position of the slot at its creation.",
            gap = gap,
            key = CDC_RESUME_CUT_LSN_KEY,
            cut = format_lsn(cut),
        ),
        Some(_) => Ok(ResumeCheck::CertifiedCut),
    }
}

/// The same guard as the native reader, for a Postgres CDC source read by the Debezium engine,
/// run before the engine starts. The slot is created by Debezium if it does not exist, which
/// Debezium refuses itself when the source has an offset.
pub async fn check_debezium_postgres_resume(
    source_id: u64,
    properties: &BTreeMap<String, String>,
    start_offset: Option<&str>,
) -> anyhow::Result<()> {
    let start = parse_start_position(start_offset)?;
    let Some(resume_lsn) = start.commit_lsn else {
        // Nothing consumed yet, the stream starts from the slot.
        return Ok(());
    };
    let cut = resume_cut_lsn(properties)?;
    let slot = properties
        .get(SLOT_NAME_KEY)
        .with_context(|| format!("missing `{}` in postgres-cdc properties", SLOT_NAME_KEY))?;
    let config = pg_connection_config_from_properties(properties)?;
    let client = create_pg_client(&config, None)
        .await
        .context("failed to connect to the upstream Postgres to check the replication slot")?;
    let row = client
        .query_opt(
            "SELECT confirmed_flush_lsn FROM pg_catalog.pg_replication_slots \
             WHERE slot_name = $1::text AND database = $2::text",
            &[slot, &config.database],
        )
        .await
        .context("failed to query the replication slot")?;
    let Some(slot_lsn) = row.and_then(|row| row.get::<_, Option<PgLsn>>(0)) else {
        return Ok(());
    };
    let check = check_resume_position(
        slot,
        u64::from(slot_lsn),
        resume_lsn,
        start.resume.is_some(),
        cut,
    )?;
    if check == ResumeCheck::CertifiedCut {
        tracing::warn!(
            source_id,
            %slot,
            slot_lsn = %format_lsn(slot_lsn.into()),
            resume_lsn = %format_lsn(resume_lsn),
            "the replication slot is ahead of the source, accepted by the certified cut"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_slot_not_ahead() {
        // the slot lags the persisted offset by the checkpoints not yet acknowledged
        assert_eq!(
            check_resume_position("s", 100, 200, false, None).unwrap(),
            ResumeCheck::SlotNotAhead
        );
        assert_eq!(
            check_resume_position("s", 200, 200, false, None).unwrap(),
            ResumeCheck::SlotNotAhead
        );
        // inside a transaction, the transaction is replayed from the commit position
        assert_eq!(
            check_resume_position("s", 200, 200, true, None).unwrap(),
            ResumeCheck::SlotNotAhead
        );
        // a cut does not matter when nothing is skipped
        assert_eq!(
            check_resume_position("s", 200, 300, false, Some(100)).unwrap(),
            ResumeCheck::SlotNotAhead
        );
    }

    #[test]
    fn test_slot_ahead_without_cut() {
        let err = check_resume_position("rw_slot", 0x1_0000_0300, 0x1_0000_0200, false, None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("`rw_slot` starts at 1/300"), "{err}");
        assert!(err.contains("(1/200)"), "{err}");
        assert!(
            err.contains(
                "ALTER SOURCE <source_name> CONNECTOR WITH (cdc.resume.cut.lsn = '1/300')"
            ),
            "{err}"
        );
    }

    #[test]
    fn test_certified_cut() {
        // the slot of a clone, created at the cut
        assert_eq!(
            check_resume_position("s", 300, 200, false, Some(300)).unwrap(),
            ResumeCheck::CertifiedCut
        );
        // anywhere inside the certified range
        assert_eq!(
            check_resume_position("s", 250, 200, false, Some(300)).unwrap(),
            ResumeCheck::CertifiedCut
        );
        // the slot moved beyond the certified range
        let err = check_resume_position("s", 301, 200, false, Some(300))
            .unwrap_err()
            .to_string();
        assert!(err.contains("only covers the changes up to 0/12C"), "{err}");
        // the source consumed changes after the cut: the cut no longer excuses anything
        assert!(check_resume_position("s", 500, 400, false, Some(300)).is_err());
        // stopped inside a transaction committed after the resume position
        let err = check_resume_position("s", 300, 200, true, Some(300))
            .unwrap_err()
            .to_string();
        assert!(err.contains("inside a transaction"), "{err}");
    }

    #[test]
    fn test_resume_cut_lsn() {
        let props = |v: &str| BTreeMap::from([(CDC_RESUME_CUT_LSN_KEY.to_owned(), v.to_owned())]);
        assert_eq!(resume_cut_lsn(&BTreeMap::new()).unwrap(), None);
        assert_eq!(resume_cut_lsn(&props("")).unwrap(), None);
        assert_eq!(
            resume_cut_lsn(&props("16/B374D848")).unwrap(),
            Some(0x16_B374_D848)
        );
        assert_eq!(resume_cut_lsn(&props(" 0/12C ")).unwrap(), Some(300));
        assert!(resume_cut_lsn(&props("300")).is_err());
        assert!(resume_cut_lsn(&props("x/1")).is_err());
    }

    #[test]
    fn test_postgres_cdc_alterable_fields() {
        use crate::allow_alter_on_fly_fields::check_source_allow_alter_on_fly_fields;
        for field in [
            "hostname",
            "port",
            "username",
            "password",
            "slot.name",
            "publication.name",
            CDC_RESUME_CUT_LSN_KEY,
        ] {
            check_source_allow_alter_on_fly_fields("postgres-cdc", &[field.to_owned()])
                .unwrap_or_else(|e| panic!("`{field}` should be alterable: {e}"));
        }
        for field in ["database.name", "schema.name", "cdc.engine"] {
            assert!(
                check_source_allow_alter_on_fly_fields("postgres-cdc", &[field.to_owned()])
                    .is_err(),
                "`{field}` should not be alterable"
            );
        }
    }
}
