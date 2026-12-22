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

//! Fork: crash of the meta node or of a compute node during the `COMMIT` of a DDL transaction
//! (`docs/fork/alter-view-in-place.md`, section 11), which alters a simple view and several
//! materialized views: every object has its old definition, or every one has its new definition.
//!
//! - in place: `ma` and `mc` are altered, `mb` between them is not, with the view `v` that `mw`
//!   reads;
//! - by replacement: a column of `ma` goes away, its reader `mb` is altered in the same
//!   transaction, and every materialized view of the chain gets a new identifier.
//!
//! After the recovery the chain equals a fresh one, multiplicities included, before and after new
//! writes, nothing is left over, and a further transaction works.

use anyhow::{Result, bail};
use risingwave_simulation::cluster::{Cluster, Configuration, Session};

use super::alter_in_place::{
    Crash, Outcome, Phase, Writer, check_answer, check_no_leftovers, cluster_config, diff_rows,
    interrupt,
};

/// The definitions of the chain: name, whether it is a simple view, query (`{p}` is the prefix of
/// the objects it reads) and columns.
type Chain = [(&'static str, bool, &'static str, &'static [&'static str]); 5];

const BASE: Chain = [
    (
        "v",
        true,
        "SELECT k, a FROM t WHERE a > 100",
        &["k", "a"],
    ),
    (
        "ma",
        false,
        "SELECT k, count(*) AS n, sum(a) AS s FROM t GROUP BY k",
        &["k", "n", "s"],
    ),
    (
        "mb",
        false,
        "SELECT n % 5 AS g, count(*) AS c, sum(s) AS s FROM {p}ma GROUP BY n % 5",
        &["g", "c", "s"],
    ),
    (
        "mc",
        false,
        "SELECT g, c, s FROM {p}mb WHERE c > 0",
        &["g", "c", "s"],
    ),
    (
        "mw",
        false,
        "SELECT k, count(*) AS n FROM {p}v GROUP BY k",
        &["k", "n"],
    ),
];

/// The chain altered without changing any output signature.
fn in_place() -> Chain {
    let mut chain = BASE;
    chain[0].2 = "SELECT k, a FROM t WHERE a > 200";
    chain[1].2 = "SELECT k, count(*) AS n, sum(a) AS s FROM t WHERE a > 50 GROUP BY k";
    chain[3].2 = "SELECT g, c, s FROM {p}mb WHERE c > 1";
    chain
}

/// The chain altered with a column less in `ma`.
fn replacement() -> Chain {
    let mut chain = in_place();
    chain[1].2 = "SELECT k, count(*) AS n FROM t WHERE a > 50 GROUP BY k";
    chain[1].3 = &["k", "n"];
    chain[2].2 = "SELECT n % 5 AS g, count(*) AS c, sum(k) AS s FROM {p}ma GROUP BY n % 5";
    chain
}

fn transaction_config() -> Configuration {
    let mut config = cluster_config();
    let mut queries = config.per_session_queries.to_vec();
    queries.push("SET ddl_transaction TO true".to_owned());
    config.per_session_queries = queries.into();
    config
}

async fn create(session: &mut Session, chain: &Chain, prefix: &str) -> Result<()> {
    for (name, view, query, _) in chain {
        session
            .run(format!(
                "CREATE {} {prefix}{name} AS {}",
                if *view { "VIEW" } else { "MATERIALIZED VIEW" },
                query.replace("{p}", prefix)
            ))
            .await?;
    }
    Ok(())
}

/// The transaction that alters what differs between `from` and `to`, readers first.
fn transaction(from: &Chain, to: &Chain) -> String {
    let mut sql = "BEGIN; ".to_owned();
    for ((name, view, query, _), old) in to.iter().zip(from).rev() {
        // A reader that takes a column that its producer only gets later would not bind.
        if *query != old.2 {
            sql.push_str(&format!(
                "ALTER {} {name} AS {}; ",
                if *view { "VIEW" } else { "MATERIALIZED VIEW" },
                query.replace("{p}", "")
            ));
        }
    }
    sql + "COMMIT"
}

/// Whether every object has its definition in `chain`; an error if only some of them do.
async fn has_definitions(session: &mut Session, chain: &Chain, other: &Chain) -> Result<bool> {
    let mut matching = vec![];
    for ((name, view, query, _), other) in chain.iter().zip(other) {
        if *query == other.2 {
            continue;
        }
        let shown = session
            .run(format!(
                "SHOW CREATE {} {name}",
                if *view { "VIEW" } else { "MATERIALIZED VIEW" }
            ))
            .await?;
        matching.push(shown.ends_with(&query.replace("{p}", "")));
    }
    if matching.iter().any(|m| *m != matching[0]) {
        bail!("the transaction was applied in part: {matching:?}");
    }
    Ok(matching[0])
}

async fn check_contents(session: &mut Session, chain: &Chain, writer: &mut Writer) -> Result<()> {
    create(session, chain, "r_").await?;
    for round in 0..2 {
        if round == 1 {
            writer.write(session, 100).await?;
        }
        for (name, _, _, cols) in chain {
            if session.run(format!("SELECT count(*) FROM {name}")).await? == "0" {
                bail!("{name} is empty");
            }
            let diff = diff_rows(session, name, &format!("r_{name}"), cols).await?;
            if diff != 0 {
                bail!("{name} differs from a fresh one on {diff} rows (round {round})");
            }
        }
    }
    for (name, view, ..) in chain.iter().rev() {
        session
            .run(format!(
                "DROP {} r_{name}",
                if *view { "VIEW" } else { "MATERIALIZED VIEW" }
            ))
            .await?;
    }
    Ok(())
}

async fn commit_crash(phase: Phase, crash: Crash, to: Chain, expected: Outcome) -> Result<()> {
    let mut cluster = Cluster::start(transaction_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    session.run("CREATE TABLE t (k INT, a INT)").await?;
    session.run("CREATE TABLE u (k INT, b INT)").await?;
    writer.write(&mut session, 400).await?;
    create(&mut session, &BASE, "").await?;

    let answer = interrupt(&mut cluster, transaction(&BASE, &to), phase, crash).await?;
    let mut session = cluster.start_session();
    check_no_leftovers(&mut session).await?;
    let outcome = if has_definitions(&mut session, &to, &BASE).await? {
        Outcome::RolledForward
    } else {
        Outcome::RolledBack
    };
    if outcome != expected {
        bail!("{phase:?} with a crash of {crash:?}: {outcome:?}, expected {expected:?}");
    }
    check_answer(&answer, outcome)?;
    let in_force = if outcome == Outcome::RolledForward {
        to
    } else {
        BASE
    };
    check_contents(&mut session, &in_force, &mut writer).await?;

    // A further transaction works: the same one, or the other kind.
    let next = if outcome == Outcome::RolledForward {
        let mut next = to;
        next[0].2 = "SELECT k, a FROM t WHERE a > 300";
        next[3].2 = "SELECT g, c, s FROM {p}mb WHERE c > 2";
        next
    } else {
        to
    };
    session.run(transaction(&in_force, &next)).await?;
    if !has_definitions(&mut session, &next, &in_force).await? {
        bail!("the further transaction was not applied");
    }
    check_no_leftovers(&mut session).await?;
    check_contents(&mut session, &next, &mut writer).await
}

macro_rules! crash_tests {
    ($($name:ident: $to:ident($phase:ident, $crash:ident) => $outcome:ident;)*) => {
        $(
            #[tokio::test]
            async fn $name() -> Result<()> {
                commit_crash(Phase::$phase, Crash::$crash, $to(), Outcome::$outcome).await
            }
        )*
    };
}

crash_tests! {
    test_alter_in_place_transaction_meta_crash_before_switch: in_place(BeforeSwitch, Meta) => RolledBack;
    test_alter_in_place_transaction_meta_crash_before_install: in_place(BeforeInstall, Meta) => RolledBack;
    test_alter_in_place_transaction_meta_crash_between_barriers: in_place(BetweenBarriers, Meta) => RolledBack;
    test_alter_in_place_transaction_compute_crash_between_barriers: in_place(BetweenBarriers, Compute) => RolledBack;
    test_alter_in_place_transaction_meta_crash_before_catalog_commit: in_place(BeforeCatalogCommit, Meta) => RolledForward;
    test_alter_in_place_transaction_compute_crash_before_catalog_commit: in_place(BeforeCatalogCommit, Compute) => RolledForward;
    test_alter_in_place_transaction_replacement_meta_crash_before_catalog_commit: replacement(BeforeCatalogCommit, Meta) => RolledBack;
    test_alter_in_place_transaction_replacement_meta_crash_after_catalog_commit: replacement(AfterCatalogCommit, Meta) => RolledForward;
}
