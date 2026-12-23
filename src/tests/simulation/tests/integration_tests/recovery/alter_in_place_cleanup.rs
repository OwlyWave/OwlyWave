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

//! Fork: crash of the meta node or of a compute node around the clean-up that follows the
//! switch-over of an in-place alteration (`docs/fork/alter-view-in-place.md`, section 6): the
//! fragments that only an added exchange separates are fused back, in one checkpoint barrier.
//! Same method and checks as `alter_in_place.rs`. The alteration itself has succeeded: whatever
//! the crash, the new definition is in force, and the graph is either the one before the
//! clean-up or the one after it.
//!
//! In every scenario, the graph that the clean-up gives is then recovered, altered again and
//! rescaled, with writes and a comparison with fresh views after each step: a graph whose
//! persisted form is wrong only shows once the actors are built again from the catalog.

use anyhow::{Result, bail};
use itertools::Itertools;
use risingwave_simulation::cluster::{Cluster, Session};

use super::alter_in_place::{
    self, Crash, Phase, Writer, check_no_leftovers, cluster_config, interrupt,
};
use super::alter_view_in_place::{self, Shape};
use crate::utils::wait_all_database_recovered;

/// The number of fragments of a materialized view.
async fn fragments(session: &mut Session, name: &str) -> Result<u64> {
    let count = session
        .run(format!(
            "SELECT count(*) FROM rw_catalog.rw_fragments f \
             JOIN rw_catalog.rw_materialized_views v ON f.table_id::BIGINT = v.id::BIGINT \
             WHERE v.name = '{name}'"
        ))
        .await?;
    Ok(count.trim().parse()?)
}

/// The number of fragments of each of `names`.
async fn all_fragments(session: &mut Session, names: &[&str]) -> Result<Vec<u64>> {
    let mut counts = vec![];
    for name in names {
        counts.push(fragments(session, name).await?);
    }
    Ok(counts)
}

/// The fragments of the altered views after a crash at `phase`, against those of the views before
/// any alteration (`fresh`): the graph before the clean-up or the one after it.
fn check_after_crash(phase: Phase, crash: Crash, fresh: &[u64], now: &[u64]) -> Result<()> {
    let cleaned = now == fresh;
    let expected = match (phase, crash) {
        (Phase::AfterCleanup, _) => cleaned,
        (_, Crash::Meta) => !cleaned,
        // A compute node only delays the clean-up planned after the pause, and the recovery waits
        // for the transaction that a pause holds.
        (_, Crash::Compute) => true,
    };
    let fewer = now.iter().zip_eq(fresh).any(|(now, fresh)| now < fresh);
    if !expected || fewer {
        bail!("{phase:?}, {crash:?}: {now:?} fragments, {fresh:?} in fresh views");
    }
    Ok(())
}

/// Builds every actor again from the catalog.
async fn recover(cluster: &mut Cluster) -> Result<Session> {
    cluster.start_session().run("RECOVER").await?;
    wait_all_database_recovered(cluster).await;
    Ok(cluster.start_session())
}

/// Clean-up after an `ALTER MATERIALIZED VIEW`, interrupted at `phase`.
async fn one_view(phase: Phase, crash: Crash) -> Result<()> {
    use alter_in_place::{Def, alter_and_check, check_contents, crash_during_alter, setup};

    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    let base = Def { mul: 2, min_a: 100 };
    setup(&mut session, base, &mut writer).await?;
    let fresh = all_fragments(&mut session, &["m"]).await?;

    // The expression above the join: the fragment that materializes the view is rebuilt behind
    // an added exchange.
    let to = Def { mul: 3, min_a: 100 };
    let def = crash_during_alter(&mut cluster, base, to, phase, crash, &mut writer).await?;
    let mut session = cluster.start_session();
    check_after_crash(
        phase,
        crash,
        &fresh,
        &all_fragments(&mut session, &["m"]).await?,
    )?;

    let mut session = recover(&mut cluster).await?;
    check_contents(&mut session, def, &mut writer).await?;

    // The next alterations remove what the interrupted clean-up left.
    for next in [Def { mul: 5, min_a: 100 }, Def { mul: 5, min_a: 250 }] {
        alter_and_check(&mut session, next, &mut writer).await?;
        let now = all_fragments(&mut session, &["m"]).await?;
        if now != fresh {
            bail!("{now:?} fragments after the alteration to {next:?}, {fresh:?} in a fresh view");
        }
        session = recover(&mut cluster).await?;
        check_contents(&mut session, next, &mut writer).await?;
    }
    for parallelism in ["1", "3", "ADAPTIVE"] {
        session
            .run(format!(
                "ALTER MATERIALIZED VIEW m SET PARALLELISM = {parallelism}"
            ))
            .await?;
        check_contents(&mut session, Def { mul: 5, min_a: 250 }, &mut writer).await?;
    }
    Ok(())
}

/// Clean-up after an `ALTER VIEW` of several materialized views, in one barrier for all of them.
async fn views(phase: Phase, crash: Crash, shape: Shape) -> Result<()> {
    use alter_view_in_place::{Def, check_contents, current_def, ids, setup};

    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    let base = Def {
        mul: 2,
        min_a: 100,
        extra: false,
    };
    setup(&mut session, base, &mut writer, shape).await?;
    let names: Vec<_> = shape.readers().iter().map(|(name, ..)| *name).collect();
    let fresh = all_fragments(&mut session, &names).await?;
    let before = ids(&mut session, shape).await?;

    let to = Def { mul: 3, ..base };
    let answer = interrupt(
        &mut cluster,
        format!("ALTER VIEW v AS {}", to.query()),
        phase,
        crash,
    )
    .await?;
    if crash == Crash::Compute && answer.is_err() {
        bail!("the statement failed because of the clean-up: {answer:?}");
    }
    let mut session = cluster.start_session();
    check_no_leftovers(&mut session).await?;
    current_def(&mut session, &[to]).await?;
    check_after_crash(
        phase,
        crash,
        &fresh,
        &all_fragments(&mut session, &names).await?,
    )?;
    check_contents(&mut session, to, &mut writer, shape).await?;
    let mut session = recover(&mut cluster).await?;
    check_contents(&mut session, to, &mut writer, shape).await?;

    let next = Def { mul: 5, ..base };
    session
        .run(format!("ALTER VIEW v AS {}", next.query()))
        .await?;
    check_no_leftovers(&mut session).await?;
    let now = all_fragments(&mut session, &names).await?;
    if now != fresh {
        bail!("{now:?} fragments of {names:?} after a further alteration, {fresh:?} when fresh");
    }
    if ids(&mut session, shape).await? != before {
        bail!("a reader or an index changed identifier");
    }
    let mut session = recover(&mut cluster).await?;
    check_contents(&mut session, next, &mut writer, shape).await?;
    for name in &names {
        session
            .run(format!(
                "ALTER MATERIALIZED VIEW {name} SET PARALLELISM = 2"
            ))
            .await?;
    }
    check_contents(&mut session, next, &mut writer, shape).await
}

async fn view_indexes(phase: Phase, crash: Crash) -> Result<()> {
    views(phase, crash, Shape::Indexes).await
}

async fn view_chain(phase: Phase, crash: Crash) -> Result<()> {
    views(phase, crash, Shape::Chain).await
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
    test_cleanup_meta_crash_before: one_view(BeforeCleanup, Meta);
    test_cleanup_compute_crash_before: one_view(BeforeCleanup, Compute);
    test_cleanup_meta_crash_before_commit: one_view(BeforeCleanupCommit, Meta);
    test_cleanup_compute_crash_before_commit: one_view(BeforeCleanupCommit, Compute);
    test_cleanup_meta_crash_after: one_view(AfterCleanup, Meta);
    test_cleanup_compute_crash_after: one_view(AfterCleanup, Compute);
    test_cleanup_indexes_meta_crash_before_commit: view_indexes(BeforeCleanupCommit, Meta);
    test_cleanup_indexes_compute_crash_before_commit: view_indexes(BeforeCleanupCommit, Compute);
    test_cleanup_chain_meta_crash_before: view_chain(BeforeCleanup, Meta);
    test_cleanup_chain_meta_crash_before_commit: view_chain(BeforeCleanupCommit, Meta);
    test_cleanup_chain_compute_crash_before_commit: view_chain(BeforeCleanupCommit, Compute);
    test_cleanup_chain_meta_crash_after: view_chain(AfterCleanup, Meta);
    test_cleanup_chain_compute_crash_after: view_chain(AfterCleanup, Compute);
}
