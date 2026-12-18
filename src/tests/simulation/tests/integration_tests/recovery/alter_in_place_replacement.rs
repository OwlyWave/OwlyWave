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

//! Fork: crash of the meta node or of a compute node during an in-place
//! `ALTER MATERIALIZED VIEW` that changes the output signature of the view, which is replaced by
//! a new materialized view (`docs/fork/alter-view-in-place.md`, sections 6.5 and 8):
//!
//! - with compatible consumers rewired onto the new view (intent, install barrier `B`, finish
//!   barrier `B + 1`, catalog commit), killed at each phase;
//! - with a mix of rewired and rebuilt consumers;
//! - without any rewired consumer (plain replacement: one catalog transaction, the descendance
//!   rebuilt), killed before and after the catalog commit.
//!
//! After the recovery: the replacement is rolled back or forward as the phase requires and the
//! statement agrees; the replaced view has its old identifier and definition, or a new identifier
//! and the new definition; the rewired consumers keep their identifiers on a roll forward and
//! nothing changes identifier on a rollback; every view equals a fresh copy of the chain,
//! multiplicities included, before and after new writes; nothing is left over; and a further
//! alteration works.

use anyhow::{Result, anyhow, bail};
use risingwave_simulation::cluster::{Cluster, Session};
use tokio::time::sleep;

use super::alter_in_place::{
    Crash, Outcome, Phase, check_answer, check_no_leftovers, cluster_config, diff_rows, interrupt,
};

/// The definition of the replaced view `ma`: each change of its output signature selects which
/// consumers can be rewired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Def {
    /// A column `mi` added: read by no consumer, every consumer is rewired.
    mi: bool,
    /// `mx` turned into a `BIGINT`: `mc`, which reads it, is rebuilt.
    mx_big: bool,
    /// `n` turned into an `INT`: `mb` and `mc` read it and are rebuilt, `md` with `mb`.
    n_int: bool,
}

const BASE: Def = Def {
    mi: false,
    mx_big: false,
    n_int: false,
};

impl Def {
    fn query(self) -> String {
        format!(
            "SELECT k, sum(a) AS sa, count(*){} AS n, max(b){} AS mx{} FROM t GROUP BY k",
            if self.n_int { "::INT" } else { "" },
            if self.mx_big { "::BIGINT" } else { "" },
            if self.mi { ", min(b) AS mi" } else { "" },
        )
    }

    /// The columns of `ma` with their types, as `information_schema.columns` gives them.
    fn signature(self) -> String {
        let mut cols = vec![
            "k integer",
            "sa bigint",
            if self.n_int { "n integer" } else { "n bigint" },
            if self.mx_big {
                "mx bigint"
            } else {
                "mx integer"
            },
        ];
        if self.mi {
            cols.push("mi integer");
        }
        cols.join(", ")
    }

    fn columns(self) -> Vec<&'static str> {
        let mut cols = vec!["k", "sa", "n", "mx"];
        if self.mi {
            cols.push("mi");
        }
        cols
    }
}

/// The consumers of `ma`: `mb` and `mc` read it, `md` reads `mb`. `{}` is the relation read.
const CONSUMERS: [(&str, &str, &[&str]); 3] = [
    (
        "mb",
        "SELECT k, sa, n * 2 AS n2 FROM {} WHERE k % 2 = 0",
        &["k", "sa", "n2"],
    ),
    ("mc", "SELECT k, mx, n FROM {}", &["k", "mx", "n"]),
    (
        "md",
        "SELECT n2 % 3 AS g, sum(sa) AS ssa, count(*) AS c FROM {} GROUP BY n2 % 3",
        &["g", "ssa", "c"],
    ),
];

/// The relation a consumer reads, among views named with `prefix`.
fn input(name: &str, prefix: &str) -> String {
    if name == "md" {
        format!("{prefix}mb")
    } else {
        format!("{prefix}ma")
    }
}

/// What a roll forward from `BASE` to `to` does to a consumer: kept (rewired, or not touched)
/// or rebuilt with a new identifier.
fn rebuilt(to: Def, name: &str) -> bool {
    match name {
        "mb" | "md" => to.n_int,
        "mc" => to.n_int || to.mx_big,
        _ => unreachable!(),
    }
}

/// The outcome the recovery must give, `None` when either is correct.
fn expected(phase: Phase, crash: Crash) -> Option<Outcome> {
    match (phase, crash) {
        (Phase::ShadowBackfill, _) => None,
        // Nothing is planned: a crash of the meta node loses the statement, a compute node only
        // delays it.
        (Phase::BeforeSwitch, Crash::Meta) => Some(Outcome::RolledBack),
        (Phase::BeforeSwitch, Crash::Compute) => Some(Outcome::RolledForward),
        (Phase::BeforeInstall | Phase::BetweenBarriers, _) => Some(Outcome::RolledBack),
        (Phase::BeforeCatalogCommit | Phase::AfterCatalogCommit, _) => Some(Outcome::RolledForward),
    }
}

/// The phase outcome of a plain replacement (no rewiring, no barrier before the commit): the
/// catalog transaction decides alone.
fn expected_plain(phase: Phase, crash: Crash) -> Option<Outcome> {
    match (phase, crash) {
        (Phase::BeforeCatalogCommit, Crash::Meta) => Some(Outcome::RolledBack),
        (Phase::BeforeCatalogCommit, Crash::Compute) | (Phase::AfterCatalogCommit, _) => {
            Some(Outcome::RolledForward)
        }
        _ => None,
    }
}

/// Rows inserted next into `t`.
struct Writer {
    next: i32,
}

impl Writer {
    async fn write(&mut self, session: &mut Session, rows: i32) -> Result<()> {
        let (lo, hi) = (self.next, self.next + rows - 1);
        self.next += rows;
        session
            .run(format!(
                "INSERT INTO t SELECT x % 20, x, x % 7 FROM generate_series({lo}, {hi}) t(x)"
            ))
            .await?;
        // Some updates and deletes too, so that the consumers see retractions.
        session
            .run(format!(
                "UPDATE t SET b = b + 1 WHERE a BETWEEN {lo} AND {hi} AND a % 5 = 0"
            ))
            .await?;
        session
            .run(format!(
                "DELETE FROM t WHERE a BETWEEN {lo} AND {hi} AND a % 11 = 0"
            ))
            .await?;
        Ok(())
    }
}

async fn setup(session: &mut Session, writer: &mut Writer) -> Result<()> {
    session.run("CREATE TABLE t (k INT, a INT, b INT)").await?;
    writer.write(session, 600).await?;
    session
        .run(format!("CREATE MATERIALIZED VIEW ma AS {}", BASE.query()))
        .await?;
    for (name, query, _) in CONSUMERS {
        session
            .run(format!(
                "CREATE MATERIALIZED VIEW {name} AS {}",
                query.replace("{}", &input(name, ""))
            ))
            .await?;
    }
    Ok(())
}

/// The identifiers of `ma` and of its consumers, in this order.
async fn ids(session: &mut Session) -> Result<Vec<String>> {
    let mut ids = vec![];
    for name in ["ma", "mb", "mc", "md"] {
        ids.push(
            session
                .run(format!(
                    "SELECT id FROM rw_catalog.rw_materialized_views WHERE name = '{name}'"
                ))
                .await?,
        );
    }
    Ok(ids)
}

/// The definition of `ma` in force, among `candidates`, from its columns and their types.
async fn current_def(session: &mut Session, candidates: &[Def]) -> Result<Def> {
    let signature = session
        .run(
            "SELECT string_agg(column_name || ' ' || data_type, ', ' ORDER BY ordinal_position) \
             FROM information_schema.columns WHERE table_name = 'ma'",
        )
        .await?;
    candidates
        .iter()
        .copied()
        .find(|def| def.signature() == signature)
        .ok_or_else(|| anyhow!("unexpected columns of ma: {signature}"))
}

/// The chain holds what a chain freshly created with `def` gives, before and after new writes.
async fn check_contents(session: &mut Session, def: Def, writer: &mut Writer) -> Result<()> {
    session
        .run(format!("CREATE MATERIALIZED VIEW f_ma AS {}", def.query()))
        .await?;
    for (name, query, _) in CONSUMERS {
        session
            .run(format!(
                "CREATE MATERIALIZED VIEW f_{name} AS {}",
                query.replace("{}", &input(name, "f_"))
            ))
            .await?;
    }
    for round in 0..2 {
        if round == 1 {
            writer.write(session, 200).await?;
        }
        if session.run("SELECT count(*) FROM mc").await? == "0" {
            bail!("mc is empty");
        }
        let ma_cols = def.columns();
        let mut pairs = vec![("ma", &ma_cols[..])];
        pairs.extend(CONSUMERS.iter().map(|(name, _, cols)| (*name, *cols)));
        for (name, cols) in pairs {
            let diff = diff_rows(session, name, &format!("f_{name}"), cols).await?;
            if diff != 0 {
                bail!(
                    "{name} differs from a fresh chain of {def:?} on {diff} rows (round {round})"
                );
            }
        }
    }
    for name in ["md", "mc", "mb", "ma"] {
        session
            .run(format!("DROP MATERIALIZED VIEW f_{name}"))
            .await?;
    }
    Ok(())
}

/// After the recovery of an alteration from `from` to `to`: the outcome, the identifiers, the
/// answer, the contents, nothing left over. Returns the definition in force.
async fn check_recovered(
    session: &mut Session,
    from: Def,
    to: Def,
    before: &[String],
    answer: &Result<String>,
    expected: Option<Outcome>,
    writer: &mut Writer,
) -> Result<Def> {
    check_no_leftovers(session).await?;
    let def = current_def(session, &[from, to]).await?;
    let outcome = if def == to {
        Outcome::RolledForward
    } else {
        Outcome::RolledBack
    };
    if let Some(expected) = expected
        && outcome != expected
    {
        bail!("{outcome:?}, expected {expected:?}");
    }
    check_answer(answer, outcome)?;
    let after = ids(session).await?;
    for (i, name) in ["ma", "mb", "mc", "md"].into_iter().enumerate() {
        let changes = match outcome {
            Outcome::RolledBack => false,
            Outcome::RolledForward => name == "ma" || rebuilt(to, name),
        };
        if changes == (before[i] == after[i]) {
            bail!(
                "{outcome:?} to {to:?}: the identifier of {name} is {} instead of {} (changes: \
                 {changes})",
                after[i],
                before[i]
            );
        }
    }
    check_contents(session, def, writer).await?;
    Ok(def)
}

/// A replacement from `BASE` to `to` interrupted at `phase`, then a further alteration that
/// rewires every consumer (a column added or removed).
async fn replacement(to: Def, phase: Phase, crash: Crash, expected: Option<Outcome>) -> Result<()> {
    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    setup(&mut session, &mut writer).await?;
    let before = ids(&mut session).await?;

    let answer = interrupt(
        &mut cluster,
        format!("ALTER MATERIALIZED VIEW ma AS {}", to.query()),
        phase,
        crash,
    )
    .await?;
    let mut session = cluster.start_session();
    let def = check_recovered(
        &mut session,
        BASE,
        to,
        &before,
        &answer,
        expected,
        &mut writer,
    )
    .await
    .map_err(|e| anyhow!("{phase:?} with a crash of {crash:?}: {e}"))?;

    // A further alteration still works: the consumers are rewired onto the new view.
    let before = ids(&mut session).await?;
    let next = Def { mi: !def.mi, ..def };
    // The frontend may still be catching up with the catalog of the recovery.
    sleep(std::time::Duration::from_secs(2)).await;
    session
        .run(format!("ALTER MATERIALIZED VIEW ma AS {}", next.query()))
        .await?;
    if current_def(&mut session, &[next]).await? != next {
        bail!("the alteration to {next:?} did not apply");
    }
    let after = ids(&mut session).await?;
    if before[0] == after[0] || before[1..] != after[1..] {
        bail!("further alteration: identifiers {before:?} became {after:?}");
    }
    check_no_leftovers(&mut session).await?;
    check_contents(&mut session, next, &mut writer).await
}

/// Every consumer rewired.
async fn rewire(phase: Phase, crash: Crash) -> Result<()> {
    let to = Def { mi: true, ..BASE };
    replacement(to, phase, crash, expected(phase, crash)).await
}

/// `mb` rewired, `mc` rebuilt.
async fn mixed(phase: Phase, crash: Crash) -> Result<()> {
    let to = Def {
        mx_big: true,
        ..BASE
    };
    replacement(to, phase, crash, expected(phase, crash)).await
}

/// No consumer rewired: the whole descendance is rebuilt by one catalog transaction.
async fn plain(phase: Phase, crash: Crash) -> Result<()> {
    let to = Def {
        n_int: true,
        ..BASE
    };
    replacement(to, phase, crash, expected_plain(phase, crash)).await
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
    test_alter_in_place_rewire_meta_crash_before_switch: rewire(BeforeSwitch, Meta);
    test_alter_in_place_rewire_compute_crash_before_switch: rewire(BeforeSwitch, Compute);
    test_alter_in_place_rewire_meta_crash_before_install: rewire(BeforeInstall, Meta);
    test_alter_in_place_rewire_compute_crash_before_install: rewire(BeforeInstall, Compute);
    test_alter_in_place_rewire_meta_crash_between_barriers: rewire(BetweenBarriers, Meta);
    test_alter_in_place_rewire_compute_crash_between_barriers: rewire(BetweenBarriers, Compute);
    test_alter_in_place_rewire_meta_crash_before_catalog_commit: rewire(BeforeCatalogCommit, Meta);
    test_alter_in_place_rewire_compute_crash_before_catalog_commit: rewire(BeforeCatalogCommit, Compute);
    test_alter_in_place_rewire_meta_crash_after_catalog_commit: rewire(AfterCatalogCommit, Meta);
    test_alter_in_place_rewire_compute_crash_after_catalog_commit: rewire(AfterCatalogCommit, Compute);
    test_alter_in_place_rewire_mixed_meta_crash_before_switch: mixed(BeforeSwitch, Meta);
    test_alter_in_place_rewire_mixed_meta_crash_between_barriers: mixed(BetweenBarriers, Meta);
    test_alter_in_place_rewire_mixed_compute_crash_between_barriers: mixed(BetweenBarriers, Compute);
    test_alter_in_place_rewire_mixed_meta_crash_before_catalog_commit: mixed(BeforeCatalogCommit, Meta);
    test_alter_in_place_plain_replacement_meta_crash_before_catalog_commit: plain(BeforeCatalogCommit, Meta);
    test_alter_in_place_plain_replacement_compute_crash_before_catalog_commit: plain(BeforeCatalogCommit, Compute);
    test_alter_in_place_plain_replacement_meta_crash_after_catalog_commit: plain(AfterCatalogCommit, Meta);
    test_alter_in_place_plain_replacement_compute_crash_after_catalog_commit: plain(AfterCatalogCommit, Compute);
}
