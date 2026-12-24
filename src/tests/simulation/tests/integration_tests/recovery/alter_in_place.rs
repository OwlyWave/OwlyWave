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

//! Fork: crash of the meta node or of a compute node at each phase of the switch-over of an
//! in-place `ALTER MATERIALIZED VIEW` (`docs/fork/alter-view-in-place.md`, sections 6.5 and
//! 14.3). The node is really killed and restarted; the phase is reached with test fail points
//! that pause the switch-over (`test_pause_at` in the meta service and in the reconcile
//! executor), and the test kills the node once the pause has begun (`<fail point>_hit`).
//!
//! After each recovery:
//!
//! - the view has the old definition (rolled back) or the new one (rolled forward), as the
//!   phase requires, and the statement, when it answers, agrees with it;
//! - the view and the views downstream hold what views freshly created with the definition in
//!   force give, multiplicities included, before and after new writes;
//! - no shadow, no creating job, no fragment or internal table of a dropped job, and no state
//!   table registered in Hummock outside the catalog is left;
//! - a further alteration of the same view still works, and gives the same results.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Result, anyhow, bail};
use risingwave_simulation::cluster::{Cluster, Configuration, Session};
use tokio::time::sleep;

use crate::utils::{member_table_ids, wait_all_database_recovered};

/// How long a fail point pauses the switch-over: much longer than the kill and the recovery.
pub(super) const PAUSE_MS: u64 = 60_000;

/// The node killed in the middle of the switch-over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Crash {
    Meta,
    Compute,
}

impl Crash {
    pub(super) fn node(self) -> &'static str {
        match self {
            Crash::Meta => "meta-1",
            Crash::Compute => "compute-1",
        }
    }
}

/// The phase of the switch-over at which the node is killed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    /// The shadow is being built (backfill throttled by `backfill_rate_limit`).
    ShadowBackfill,
    /// The shadow has caught up, the switch-over is not planned yet (no intent).
    BeforeSwitch,
    /// The intent is persisted, no barrier is injected.
    BeforeInstall,
    /// The switch barrier `B` is committed and the changelog emitted, the barrier `B + 1` that
    /// ends the switch-over is held by the reconcile actors.
    BetweenBarriers,
    /// Both barriers are committed, the catalog is not.
    BeforeCatalogCommit,
    /// The catalog is committed, the tables it dropped are not yet removed from Hummock.
    AfterCatalogCommit,
    /// The switch-over is complete, the clean-up of the added exchanges is not planned yet.
    BeforeCleanup,
    /// The barrier of the clean-up is collected, its epoch is not committed.
    BeforeCleanupEpochCommit,
    /// The barrier of the clean-up is committed, the catalog still has the added exchanges.
    BeforeCleanupCommit,
    /// The clean-up is complete, the statement has not answered yet.
    AfterCleanup,
}

/// What the recovery must do with the switch-over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Outcome {
    /// The view keeps its old definition.
    RolledBack,
    /// The view has the new definition.
    RolledForward,
}

impl Phase {
    pub(super) fn fail_point(self) -> Option<&'static str> {
        match self {
            Phase::ShadowBackfill => None,
            Phase::BeforeSwitch => Some("alter_in_place_before_switch"),
            Phase::BeforeInstall => Some("alter_in_place_before_install"),
            Phase::BetweenBarriers => Some("alter_in_place_reconcile_after_merge"),
            Phase::BeforeCatalogCommit => Some("alter_in_place_before_catalog_commit"),
            Phase::AfterCatalogCommit => Some("alter_in_place_after_catalog_commit"),
            Phase::BeforeCleanup => Some("alter_in_place_before_cleanup"),
            Phase::BeforeCleanupEpochCommit => Some("alter_in_place_before_cleanup_epoch_commit"),
            Phase::BeforeCleanupCommit => Some("alter_in_place_before_cleanup_commit"),
            Phase::AfterCleanup => Some("alter_in_place_after_cleanup"),
        }
    }

    /// The outcome the recovery must give, `None` when either is correct.
    fn expected(self, crash: Crash) -> Option<Outcome> {
        match (self, crash) {
            // The shadow is not switched to: the alteration fails, or, if the statement survives
            // the crash of a compute node, completes.
            (Phase::ShadowBackfill, _) => None,
            // A crash of the meta node loses the statement. A compute node only delays it: it
            // plans the switch-over once the pause ends, on the recovered cluster.
            (Phase::BeforeSwitch, Crash::Meta) => Some(Outcome::RolledBack),
            (Phase::BeforeSwitch, Crash::Compute) => Some(Outcome::RolledForward),
            (Phase::BeforeInstall | Phase::BetweenBarriers, _) => Some(Outcome::RolledBack),
            (
                Phase::BeforeCatalogCommit
                | Phase::AfterCatalogCommit
                | Phase::BeforeCleanup
                | Phase::BeforeCleanupEpochCommit
                | Phase::BeforeCleanupCommit
                | Phase::AfterCleanup,
                _,
            ) => Some(Outcome::RolledForward),
        }
    }
}

/// The definition of the view under test: a join whose expression above the join (`a * mul`)
/// and filter below it (`a > min_a`) are altered in turn. Altering the expression rebuilds the
/// fragment of the consumer of the high cut, which leaves the view with chained old fragments
/// for the next alteration (successive switch-overs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Def {
    pub(super) mul: i32,
    pub(super) min_a: i32,
}

impl Def {
    fn query(self) -> String {
        format!(
            "SELECT t.k, t.a * {} AS b2, u.b FROM t JOIN u ON t.k = u.k WHERE t.a > {}",
            self.mul, self.min_a
        )
    }

    /// The text `SHOW CREATE MATERIALIZED VIEW` gives for this definition.
    fn shown(self) -> String {
        format!(
            "CREATE MATERIALIZED VIEW m AS SELECT t.k, t.a * {} AS b2, u.b FROM t JOIN u ON t.k = u.k WHERE t.a > {}",
            self.mul, self.min_a
        )
    }
}

pub(super) fn cluster_config() -> Configuration {
    madsim::runtime::init_logger();
    Configuration {
        compute_nodes: 2,
        compute_node_cores: 2,
        per_session_queries: vec![
            "SET RW_IMPLICIT_FLUSH TO true".to_owned(),
            "SET alter_in_place TO true".to_owned(),
        ]
        .into(),
        ..Default::default()
    }
}

/// Rows inserted next into `t` and `u` (each call writes new keys and values).
pub(super) struct Writer {
    pub(super) next: i32,
}

impl Writer {
    pub(super) async fn write(&mut self, session: &mut Session, rows: i32) -> Result<()> {
        let (lo, hi) = (self.next, self.next + rows - 1);
        self.next += rows;
        session
            .run(format!(
                "INSERT INTO t SELECT x % 40, x FROM generate_series({lo}, {hi}) t(x)"
            ))
            .await?;
        session
            .run(format!(
                "INSERT INTO u SELECT x % 40, x FROM generate_series({lo}, {hi}) t(x)"
            ))
            .await?;
        Ok(())
    }
}

pub(super) async fn setup(session: &mut Session, def: Def, writer: &mut Writer) -> Result<()> {
    session.run("CREATE TABLE t (k INT, a INT)").await?;
    session.run("CREATE TABLE u (k INT, b INT)").await?;
    writer.write(session, 400).await?;
    session
        .run(format!("CREATE MATERIALIZED VIEW m AS {}", def.query()))
        .await?;
    session
        .run(
            "CREATE MATERIALIZED VIEW m_down AS \
             SELECT k, count(*) AS n, sum(b2) AS s2, sum(b) AS sb FROM m GROUP BY k",
        )
        .await?;
    session
        .run("CREATE MATERIALIZED VIEW m_total AS SELECT count(*) AS c, sum(s2) AS s FROM m_down")
        .await?;
    Ok(())
}

/// Polls `sql` until it returns `expected`, for up to `secs` seconds.
pub(super) async fn wait_for(
    session: &mut Session,
    sql: &str,
    expected: &str,
    secs: u64,
) -> Result<()> {
    let mut last = String::new();
    for _ in 0..secs {
        match session.run(sql).await {
            Ok(out) if out == expected => return Ok(()),
            Ok(out) => last = out,
            Err(e) => last = format!("error: {e}"),
        }
        sleep(Duration::from_secs(1)).await;
    }
    bail!("`{sql}` still returns {last:?} instead of {expected:?} after {secs} s")
}

/// The definition of `m` in force, among `candidates`.
async fn current_def(session: &mut Session, candidates: &[Def]) -> Result<Def> {
    let shown = session.run("SHOW CREATE MATERIALIZED VIEW m").await?;
    candidates
        .iter()
        .copied()
        .find(|def| shown.ends_with(&def.shown()))
        .ok_or_else(|| anyhow!("unexpected definition of m: {shown}"))
}

/// No shadow, no creating job, no fragment or internal table of a job that no longer exists,
/// and no table registered in Hummock that no fragment holds.
pub(super) async fn check_no_leftovers(session: &mut Session) -> Result<()> {
    wait_for(
        session,
        "SELECT count(*) FROM rw_catalog.rw_relations WHERE name LIKE '%alter_in_place_shadow'",
        "0",
        120,
    )
    .await?;
    wait_for(session, "SHOW JOBS", "", 60).await?;
    let orphan_fragments = session
        .run(
            "SELECT count(*) FROM rw_catalog.rw_fragments f WHERE f.table_id::BIGINT NOT IN \
             (SELECT id::BIGINT FROM rw_catalog.rw_relations)",
        )
        .await?;
    if orphan_fragments != "0" {
        bail!("{orphan_fragments} fragments of jobs that no longer exist");
    }
    let orphan_tables = session
        .run(
            "SELECT count(*) FROM rw_catalog.rw_internal_tables i WHERE i.job_id::BIGINT NOT IN \
             (SELECT id::BIGINT FROM rw_catalog.rw_relations)",
        )
        .await?;
    if orphan_tables != "0" {
        bail!("{orphan_tables} internal tables of jobs that no longer exist");
    }
    // The tables dropped by a switch-over are removed from Hummock by the statement, or by the
    // purge of the next recovery.
    let mut stale = vec![];
    for _ in 0..60 {
        let state_tables: std::collections::HashSet<u32> = session
            .run(
                "SELECT DISTINCT unnest(state_table_ids) FROM rw_catalog.rw_fragments \
                 UNION SELECT id::INT FROM rw_catalog.rw_tables \
                 UNION SELECT id::INT FROM rw_catalog.rw_materialized_views",
            )
            .await?
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| l.trim().parse())
            .collect::<std::result::Result<_, _>>()?;
        stale = member_table_ids(session)
            .await?
            .difference(&state_tables)
            .copied()
            .collect::<Vec<_>>();
        if stale.is_empty() {
            return Ok(());
        }
        sleep(Duration::from_secs(1)).await;
    }
    bail!("tables still registered in Hummock but in no fragment: {stale:?}")
}

/// `m`, `m_down` and `m_total` hold what views freshly created with `def` give, multiplicities
/// included, before and after new writes.
pub(super) async fn check_contents(
    session: &mut Session,
    def: Def,
    writer: &mut Writer,
) -> Result<()> {
    session
        .run(format!("CREATE MATERIALIZED VIEW r AS {}", def.query()))
        .await?;
    session
        .run(
            "CREATE MATERIALIZED VIEW r_down AS \
             SELECT k, count(*) AS n, sum(b2) AS s2, sum(b) AS sb FROM r GROUP BY k",
        )
        .await?;
    session
        .run("CREATE MATERIALIZED VIEW r_total AS SELECT count(*) AS c, sum(s2) AS s FROM r_down")
        .await?;
    for round in 0..2 {
        if round == 1 {
            writer.write(session, 100).await?;
        }
        let rows = session.run("SELECT count(*) FROM m").await?;
        if rows == "0" {
            bail!("m is empty");
        }
        let diff = session
            .run(
                "SELECT count(*) FROM \
                 (SELECT k, b2, b, count(*) AS n FROM m GROUP BY k, b2, b) x \
                 FULL JOIN (SELECT k, b2, b, count(*) AS n FROM r GROUP BY k, b2, b) y \
                 ON x.k = y.k AND x.b2 = y.b2 AND x.b = y.b AND x.n = y.n \
                 WHERE x.n IS NULL OR y.n IS NULL",
            )
            .await?;
        if diff != "0" {
            bail!("m differs from a fresh view of {def:?} on {diff} rows (round {round})");
        }
        let diff = session
            .run(
                "SELECT count(*) FROM m_down x FULL JOIN r_down y \
                 ON x.k = y.k AND x.n = y.n AND x.s2 = y.s2 AND x.sb = y.sb \
                 WHERE x.k IS NULL OR y.k IS NULL",
            )
            .await?;
        if diff != "0" {
            bail!("m_down differs from a fresh view of {def:?} on {diff} rows (round {round})");
        }
        let same = session
            .run(
                "SELECT (SELECT c FROM m_total) = (SELECT c FROM r_total) \
                 AND (SELECT s FROM m_total) IS NOT DISTINCT FROM (SELECT s FROM r_total)",
            )
            .await?;
        if same != "t" {
            bail!("m_total differs from a fresh view of {def:?} (round {round})");
        }
    }
    session.run("DROP MATERIALIZED VIEW r_total").await?;
    session.run("DROP MATERIALIZED VIEW r_down").await?;
    session.run("DROP MATERIALIZED VIEW r").await?;
    Ok(())
}

/// An alteration without failure, checked.
pub(super) async fn alter_and_check(
    session: &mut Session,
    def: Def,
    writer: &mut Writer,
) -> Result<()> {
    session
        .run(format!("ALTER MATERIALIZED VIEW m AS {}", def.query()))
        .await?;
    if current_def(session, &[def]).await? != def {
        bail!("the alteration to {def:?} did not apply");
    }
    check_no_leftovers(session).await?;
    check_contents(session, def, writer).await
}

/// Alters `m` from `from` to `to`, kills `crash` at `phase`, and checks the recovery. Returns
/// the definition in force afterwards.
pub(super) async fn crash_during_alter(
    cluster: &mut Cluster,
    from: Def,
    to: Def,
    phase: Phase,
    crash: Crash,
    writer: &mut Writer,
) -> Result<Def> {
    let alter_sql = format!("ALTER MATERIALIZED VIEW m AS {}", to.query());
    let answer = interrupt(cluster, alter_sql, phase, crash).await?;

    let mut session = cluster.start_session();
    check_no_leftovers(&mut session).await?;
    let def = current_def(&mut session, &[from, to]).await?;
    let outcome = if def == to {
        Outcome::RolledForward
    } else {
        Outcome::RolledBack
    };
    if let Some(expected) = phase.expected(crash)
        && outcome != expected
    {
        bail!("{phase:?} with a crash of {crash:?}: {outcome:?}, expected {expected:?}");
    }
    check_answer(&answer, outcome)?;
    check_contents(&mut session, def, writer).await?;
    Ok(def)
}

/// Runs the DDL statement `sql` in its own session, kills `crash` once the statement reaches
/// `phase`, waits for the recovery, and returns the answer of the statement.
pub(super) async fn interrupt(
    cluster: &mut Cluster,
    sql: String,
    phase: Phase,
    crash: Crash,
) -> Result<Result<String>> {
    let hit = Arc::new(AtomicBool::new(false));
    if let Some(fp) = phase.fail_point() {
        fail::cfg(fp, &format!("return({PAUSE_MS})")).unwrap();
        let hit = hit.clone();
        fail::cfg_callback(format!("{fp}_hit"), move || {
            hit.store(true, Ordering::SeqCst)
        })
        .unwrap();
    }

    let mut alter_session = cluster.start_session();
    if phase == Phase::ShadowBackfill {
        alter_session.run("SET backfill_rate_limit = 5").await?;
    }
    let alter = tokio::spawn(async move { alter_session.run(sql).await });

    // Wait until the phase is reached.
    let mut session = cluster.start_session();
    let mut reached = false;
    for _ in 0..600 {
        reached = match phase.fail_point() {
            Some(_) => hit.load(Ordering::SeqCst),
            None => {
                session
                    .run("SELECT count(*) FROM rw_catalog.rw_ddl_progress")
                    .await?
                    != "0"
            }
        };
        if reached || alter.is_finished() {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    if !reached {
        if alter.is_finished() {
            let answer = alter.await;
            bail!("{phase:?} was not reached, the statement answered {answer:?}");
        }
        bail!("{phase:?} was not reached");
    }
    // Let the shadow make some progress before the crash.
    if phase == Phase::ShadowBackfill {
        sleep(Duration::from_secs(3)).await;
    }

    tracing::info!(
        ?phase,
        ?crash,
        "killing {} during the switch-over",
        crash.node()
    );
    cluster.kill_nodes_and_restart([crash.node()], 2).await;
    if let Some(fp) = phase.fail_point() {
        fail::remove(fp);
        fail::remove(format!("{fp}_hit"));
    }
    sleep(Duration::from_secs(10)).await;
    wait_all_database_recovered(cluster).await;

    // The statement answers once the switch-over is resolved (a crash of the meta node makes it
    // fail at once). The caller checks that it agrees with the catalog.
    let answer = tokio::time::timeout(Duration::from_millis(PAUSE_MS + 300_000), alter)
        .await
        .map_err(|_| anyhow!("the ALTER statement did not answer"))?
        .map_err(|e| anyhow!("the ALTER task panicked: {e}"))?;
    tracing::info!(?answer, "answer of the interrupted ALTER statement");
    Ok(answer)
}

/// The answer of an interrupted statement agrees with the outcome: never a success with the
/// old definition, never a reported rollback with the new one.
pub(super) fn check_answer(answer: &Result<String>, outcome: Outcome) -> Result<()> {
    match (answer, outcome) {
        (Ok(_), Outcome::RolledBack) => {
            bail!("the ALTER statement succeeded but the old definition is in force")
        }
        (Err(e), Outcome::RolledForward) if e.to_string().contains("rolled back") => {
            bail!("the ALTER statement reported a rollback but the alteration applied: {e}")
        }
        _ => Ok(()),
    }
}

/// The number of rows that differ between the relations `x` and `y` on the columns `cols`,
/// multiplicities included (0 when they hold the same multiset of rows).
pub(super) async fn diff_rows(
    session: &mut Session,
    x: &str,
    y: &str,
    cols: &[&str],
) -> Result<u64> {
    let list = cols.join(", ");
    let on = cols
        .iter()
        .map(|c| format!("x.{c} IS NOT DISTINCT FROM y.{c}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let rows = session
        .run(format!(
            "SELECT count(*) FROM \
             (SELECT {list}, count(*) AS cnt_ FROM {x} GROUP BY {list}) x \
             FULL JOIN (SELECT {list}, count(*) AS cnt_ FROM {y} GROUP BY {list}) y \
             ON {on} AND x.cnt_ = y.cnt_ WHERE x.cnt_ IS NULL OR y.cnt_ IS NULL"
        ))
        .await?;
    Ok(rows.trim().parse()?)
}

/// A first switch-over interrupted at `phase`, then a further alteration.
async fn first_switch(phase: Phase, crash: Crash) -> Result<()> {
    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    let base = Def { mul: 2, min_a: 100 };
    setup(&mut session, base, &mut writer).await?;

    let to = Def { mul: 2, min_a: 300 };
    let def = crash_during_alter(&mut cluster, base, to, phase, crash, &mut writer).await?;

    // A further alteration still works, on the definition in force.
    let mut session = cluster.start_session();
    let next = Def {
        mul: 3,
        min_a: def.min_a,
    };
    alter_and_check(&mut session, next, &mut writer).await?;
    Ok(())
}

/// A second switch-over of the same view, after one that left chained old fragments, interrupted
/// at `phase`, then a third one.
async fn second_switch(phase: Phase, crash: Crash) -> Result<()> {
    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    let base = Def { mul: 2, min_a: 100 };
    setup(&mut session, base, &mut writer).await?;

    // The first alteration rebuilds the consumer of the high cut (the expression above the
    // join): without the clean-up, the view has one fragment more than its plan.
    session.run("SET alter_in_place_cleanup TO false").await?;
    let first = Def { mul: 3, min_a: 100 };
    alter_and_check(&mut session, first, &mut writer).await?;
    let fragments = session
        .run(
            "SELECT count(*) FROM rw_catalog.rw_fragments f JOIN rw_catalog.rw_materialized_views \
             v ON f.table_id::BIGINT = v.id::BIGINT WHERE v.name = 'm'",
        )
        .await?;
    tracing::info!(fragments, "fragments of m after the first switch-over");

    // The second one changes the filter below the join, on the chained fragments.
    let second = Def { mul: 3, min_a: 250 };
    let def = crash_during_alter(&mut cluster, first, second, phase, crash, &mut writer).await?;

    let mut session = cluster.start_session();
    let third = Def {
        mul: 2,
        min_a: def.min_a,
    };
    alter_and_check(&mut session, third, &mut writer).await?;
    // And back on the other side of the marked exchange.
    let fourth = Def {
        mul: 2,
        min_a: def.min_a + 50,
    };
    alter_and_check(&mut session, fourth, &mut writer).await?;
    Ok(())
}

macro_rules! crash_tests {
    ($($name:ident: $runner:ident($phase:ident, $crash:ident);)*) => {
        $(
            #[tokio::test]
            async fn $name() -> Result<()> {
                $runner(Phase::$phase, Crash::$crash).await
            }
        )*
    };
}

crash_tests! {
    test_alter_in_place_meta_crash_during_shadow_backfill: first_switch(ShadowBackfill, Meta);
    test_alter_in_place_compute_crash_during_shadow_backfill: first_switch(ShadowBackfill, Compute);
    test_alter_in_place_meta_crash_before_switch: first_switch(BeforeSwitch, Meta);
    test_alter_in_place_compute_crash_before_switch: first_switch(BeforeSwitch, Compute);
    test_alter_in_place_meta_crash_before_install: first_switch(BeforeInstall, Meta);
    test_alter_in_place_compute_crash_before_install: first_switch(BeforeInstall, Compute);
    test_alter_in_place_meta_crash_between_barriers: first_switch(BetweenBarriers, Meta);
    test_alter_in_place_compute_crash_between_barriers: first_switch(BetweenBarriers, Compute);
    test_alter_in_place_meta_crash_before_catalog_commit: first_switch(BeforeCatalogCommit, Meta);
    test_alter_in_place_compute_crash_before_catalog_commit: first_switch(BeforeCatalogCommit, Compute);
    test_alter_in_place_meta_crash_after_catalog_commit: first_switch(AfterCatalogCommit, Meta);
    test_alter_in_place_compute_crash_after_catalog_commit: first_switch(AfterCatalogCommit, Compute);
    test_alter_in_place_second_switch_meta_crash_between_barriers: second_switch(BetweenBarriers, Meta);
    test_alter_in_place_second_switch_compute_crash_between_barriers: second_switch(BetweenBarriers, Compute);
    test_alter_in_place_second_switch_meta_crash_before_catalog_commit: second_switch(BeforeCatalogCommit, Meta);
    test_alter_in_place_second_switch_compute_crash_before_catalog_commit: second_switch(BeforeCatalogCommit, Compute);
}

/// `RW_ALTER_IN_PLACE_FORCE_ROLLBACK` only acts on unexpected states: with it set, the expected
/// states are resolved as without it (a switch-over whose barrier `B + 1` is committed is still
/// rolled forward, one interrupted between the barriers is still rolled back).
#[tokio::test]
async fn test_alter_in_place_force_rollback_keeps_expected_outcomes() -> Result<()> {
    // SAFETY: the simulation runs on one thread; the meta node reads the variable at each
    // recovery.
    unsafe { std::env::set_var("RW_ALTER_IN_PLACE_FORCE_ROLLBACK", "true") };
    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    let base = Def { mul: 2, min_a: 100 };
    setup(&mut session, base, &mut writer).await?;

    let to = Def { mul: 2, min_a: 300 };
    let def = crash_during_alter(
        &mut cluster,
        base,
        to,
        Phase::BeforeCatalogCommit,
        Crash::Meta,
        &mut writer,
    )
    .await?;
    assert_eq!(def, to);
    let to2 = Def { mul: 2, min_a: 200 };
    let def = crash_during_alter(
        &mut cluster,
        def,
        to2,
        Phase::BetweenBarriers,
        Crash::Compute,
        &mut writer,
    )
    .await?;
    assert_eq!(def, to);
    unsafe { std::env::remove_var("RW_ALTER_IN_PLACE_FORCE_ROLLBACK") };
    let mut session = cluster.start_session();
    alter_and_check(&mut session, Def { mul: 3, min_a: 300 }, &mut writer).await?;
    Ok(())
}

/// A definition with two high cuts: the filters of both sides of a join (`a > min_a`,
/// `b > min_b`) are altered at once, each cut with its staging table and reconcile fragment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TwoCutDef {
    min_a: i32,
    min_b: i32,
}

impl TwoCutDef {
    fn query(self) -> String {
        format!(
            "SELECT l.k, l.a, r.b FROM (SELECT k, a FROM t WHERE a > {}) AS l \
             JOIN (SELECT k, b FROM u WHERE b > {}) AS r ON l.k = r.k",
            self.min_a, self.min_b
        )
    }
}

const TWO_CUT_DOWN: &str = "SELECT k, count(*) AS n, sum(a + b) AS s FROM {} GROUP BY k";

/// The definition of `mc` in force, among `candidates`.
async fn current_two_cut_def(session: &mut Session, candidates: &[TwoCutDef]) -> Result<TwoCutDef> {
    let shown = session.run("SHOW CREATE MATERIALIZED VIEW mc").await?;
    candidates
        .iter()
        .copied()
        .find(|def| shown.ends_with(&format!("CREATE MATERIALIZED VIEW mc AS {}", def.query())))
        .ok_or_else(|| anyhow!("unexpected definition of mc: {shown}"))
}

/// `mc` and `mc_down` hold what views freshly created with `def` give, before and after new
/// writes.
async fn check_two_cut_contents(
    session: &mut Session,
    def: TwoCutDef,
    writer: &mut Writer,
) -> Result<()> {
    session
        .run(format!("CREATE MATERIALIZED VIEW rc AS {}", def.query()))
        .await?;
    session
        .run(format!(
            "CREATE MATERIALIZED VIEW rc_down AS {}",
            TWO_CUT_DOWN.replace("{}", "rc")
        ))
        .await?;
    for round in 0..2 {
        if round == 1 {
            writer.write(session, 100).await?;
        }
        if session.run("SELECT count(*) FROM mc").await? == "0" {
            bail!("mc is empty");
        }
        for (x, y, cols) in [
            ("mc", "rc", &["k", "a", "b"][..]),
            ("mc_down", "rc_down", &["k", "n", "s"][..]),
        ] {
            let diff = diff_rows(session, x, y, cols).await?;
            if diff != 0 {
                bail!("{x} differs from a fresh view of {def:?} on {diff} rows (round {round})");
            }
        }
    }
    session.run("DROP MATERIALIZED VIEW rc_down").await?;
    session.run("DROP MATERIALIZED VIEW rc").await?;
    Ok(())
}

/// A switch-over with two high cuts interrupted at `phase`, then a further one.
async fn two_cut_switch(phase: Phase, crash: Crash) -> Result<()> {
    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    session.run("CREATE TABLE t (k INT, a INT)").await?;
    session.run("CREATE TABLE u (k INT, b INT)").await?;
    writer.write(&mut session, 400).await?;
    let base = TwoCutDef {
        min_a: 100,
        min_b: 100,
    };
    session
        .run(format!("CREATE MATERIALIZED VIEW mc AS {}", base.query()))
        .await?;
    session
        .run(format!(
            "CREATE MATERIALIZED VIEW mc_down AS {}",
            TWO_CUT_DOWN.replace("{}", "mc")
        ))
        .await?;

    let to = TwoCutDef {
        min_a: 200,
        min_b: 300,
    };
    let answer = interrupt(
        &mut cluster,
        format!("ALTER MATERIALIZED VIEW mc AS {}", to.query()),
        phase,
        crash,
    )
    .await?;
    let mut session = cluster.start_session();
    check_no_leftovers(&mut session).await?;
    let def = current_two_cut_def(&mut session, &[base, to]).await?;
    let outcome = if def == to {
        Outcome::RolledForward
    } else {
        Outcome::RolledBack
    };
    if let Some(expected) = phase.expected(crash)
        && outcome != expected
    {
        bail!("{phase:?} with a crash of {crash:?}: {outcome:?}, expected {expected:?}");
    }
    check_answer(&answer, outcome)?;
    check_two_cut_contents(&mut session, def, &mut writer).await?;

    // A further alteration of both cuts still works.
    let next = TwoCutDef {
        min_a: def.min_a + 50,
        min_b: def.min_b + 50,
    };
    session
        .run(format!("ALTER MATERIALIZED VIEW mc AS {}", next.query()))
        .await?;
    if current_two_cut_def(&mut session, &[next]).await? != next {
        bail!("the alteration to {next:?} did not apply");
    }
    check_no_leftovers(&mut session).await?;
    check_two_cut_contents(&mut session, next, &mut writer).await
}

crash_tests! {
    test_alter_in_place_two_cuts_meta_crash_between_barriers: two_cut_switch(BetweenBarriers, Meta);
    test_alter_in_place_two_cuts_compute_crash_between_barriers: two_cut_switch(BetweenBarriers, Compute);
    test_alter_in_place_two_cuts_meta_crash_before_catalog_commit: two_cut_switch(BeforeCatalogCommit, Meta);
    test_alter_in_place_two_cuts_compute_crash_before_catalog_commit: two_cut_switch(BeforeCatalogCommit, Compute);
}
