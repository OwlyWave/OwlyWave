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
//! - with a consumer that reads a widened column and is converted in place: its fragments are
//!   rebuilt at `B` with the same identifiers of job and tables, and its state rows are rewritten
//!   in the wider type at `B`, so a crash before the commit of `B` must leave the narrow rows;
//! - without any rewired consumer (plain replacement: one catalog transaction, the descendance
//!   rebuilt), killed before and after the catalog commit;
//! - with an index on the replaced view, on a rewired consumer and on a rebuilt one: the indexes
//!   of the replaced and rebuilt views are rebuilt as shadows of their own, which the startup of
//!   the meta service abandons together with the shadows of their views;
//! - with nested `SELECT *` simple views on the replaced view, whose stored columns follow it, and a
//!   consumer that reads it through them.
//!
//! After the recovery: the replacement is rolled back or forward as the phase requires and the
//! statement agrees; the replaced view has its old identifier and definition, or a new identifier
//! and the new definition; the rewired consumers keep their identifiers on a roll forward and
//! nothing changes identifier on a rollback (an index follows its view); every view and index
//! equals a fresh copy of the chain, multiplicities included, before and after new writes;
//! nothing is left over; and a further alteration works.
//!
//! Meanwhile, a loop reads a consumer of the view: each read gives the right values or an error,
//! never values decoded with other column types than those of the rows.

use std::sync::{Arc, Mutex};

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
    /// `mx` turned into a `BIGINT`: `mc`, which reads it, is converted in place when nothing
    /// reads it (its `mx + 1` is exact in `BIGINT` as no evaluation error was ever recorded for
    /// it), and rebuilt when it has an index (its own output widens).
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
    (
        "mc",
        "SELECT k, mx, mx + 1 AS mx1, n FROM {}",
        &["k", "mx", "mx1", "n"],
    ),
    (
        "md",
        "SELECT n2 % 3 AS g, sum(sa) AS ssa, count(*) AS c FROM {} GROUP BY n2 % 3",
        &["g", "ssa", "c"],
    ),
];

/// The indexes of the shape with indexes: name, indexed view, indexed column, and the columns
/// compared (those of the view when the index was created, all included by default).
const INDEXES: [(&str, &str, &str, &[&str]); 3] = [
    // Rebuilt with `ma` on every roll forward.
    ("ma_idx", "ma", "sa", &["k", "sa", "n", "mx"]),
    // `mb` is rewired by `mi` and `mx_big`, rebuilt by `n_int`.
    ("mb_idx", "mb", "sa", &["k", "sa", "n2"]),
    // `mc` is rewired by `mi`, rebuilt by `mx_big` (its output widens and the index reads it)
    // and `n_int`.
    ("mc_idx", "mc", "mx", &["k", "mx", "mx1", "n"]),
];

/// The relations whose identifiers are checked: the views, then the indexes if `indexes`.
fn relations(indexes: bool) -> Vec<&'static str> {
    let mut names = vec!["ma", "mb", "mc", "md"];
    if indexes {
        names.extend(INDEXES.iter().map(|(name, ..)| *name));
    }
    names
}

/// The view a relation of `relations` follows: itself, or the view an index is on.
fn view_of(name: &str) -> &str {
    INDEXES
        .iter()
        .find(|(index, ..)| *index == name)
        .map_or(name, |(_, view, ..)| *view)
}

/// The relation a consumer reads, among views named with `prefix`.
fn input(name: &str, prefix: &str) -> String {
    if name == "md" {
        format!("{prefix}mb")
    } else {
        format!("{prefix}ma")
    }
}

/// What a roll forward from `BASE` to `to` does to a consumer: kept (rewired, converted in
/// place, or not touched) or rebuilt with a new identifier. With `indexes`, a consumer whose
/// own output widens is rebuilt, since an index reads it.
fn rebuilt(to: Def, name: &str, indexes: bool) -> bool {
    match name {
        "mb" | "md" => to.n_int,
        "mc" => to.n_int || (to.mx_big && indexes),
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
        (
            Phase::BeforeCleanup
            | Phase::BeforeCleanupEpochCommit
            | Phase::BeforeCleanupCommit
            | Phase::AfterCleanup,
            _,
        ) => unreachable!("a replacement adds no exchange to clean up"),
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

async fn setup(session: &mut Session, writer: &mut Writer, indexes: bool) -> Result<()> {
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
    if indexes {
        for (name, view, column, _) in INDEXES {
            session
                .run(format!("CREATE INDEX {name} ON {view}({column})"))
                .await?;
        }
    }
    Ok(())
}

/// The identifiers of the relations of `relations(indexes)`, in this order.
async fn ids(session: &mut Session, indexes: bool) -> Result<Vec<String>> {
    let mut ids = vec![];
    for name in relations(indexes) {
        let catalog = if view_of(name) == name {
            "rw_materialized_views"
        } else {
            "rw_indexes"
        };
        let id = session
            .run(format!(
                "SELECT id FROM rw_catalog.{catalog} WHERE name = '{name}'"
            ))
            .await?;
        if id.trim().is_empty() {
            bail!("{name} does not exist");
        }
        ids.push(id);
    }
    Ok(ids)
}

/// The definition of `ma` in force, among `candidates`, from its columns and their types.
async fn current_def(session: &mut Session, candidates: &[Def]) -> Result<Def> {
    let signature = stored_columns(session, "ma").await?;
    candidates
        .iter()
        .copied()
        .find(|def| def.signature() == signature)
        .ok_or_else(|| anyhow!("unexpected columns of ma: {signature}"))
}

/// The chain (and its indexes, if `indexes`) holds what a chain freshly created with `def` gives,
/// before and after new writes. An index is read directly, as a table.
async fn check_contents(
    session: &mut Session,
    def: Def,
    writer: &mut Writer,
    indexes: bool,
) -> Result<()> {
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
        if indexes {
            for (name, view, _, cols) in INDEXES {
                let diff = diff_rows(session, name, &format!("f_{view}"), cols).await?;
                if diff != 0 {
                    bail!(
                        "the index {name} differs from a fresh {view} of {def:?} on {diff} rows \
                         (round {round})"
                    );
                }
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
    indexes: bool,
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
    let after = ids(session, indexes).await?;
    for (i, name) in relations(indexes).into_iter().enumerate() {
        let view = view_of(name);
        let changes = match outcome {
            Outcome::RolledBack => false,
            Outcome::RolledForward => view == "ma" || rebuilt(to, view, indexes),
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
    check_contents(session, def, writer, indexes).await?;
    Ok(def)
}

/// Reads `mc` in a loop, in committed and uncommitted mode, while nothing writes: returns the
/// results that differ from `expected`. `mx`, converted in place by `mx_big`, is followed by other
/// columns, which a plan with the types of before the conversion would read at a wrong offset.
fn read_loop(cluster: &mut Cluster, expected: String) -> (tokio::task::JoinHandle<()>, WrongReads) {
    let wrong = WrongReads::default();
    let mut session = cluster.start_session();
    let result = wrong.clone();
    let task = tokio::spawn(async move {
        loop {
            for mode in ["default", "all"] {
                // An error is fine: the cluster recovers, or the statement must be retried.
                let set = session
                    .run(format!("SET visibility_mode TO '{mode}'"))
                    .await;
                if set.is_ok()
                    && let Ok(row) = session.run(READ_MC).await
                    && row != expected
                {
                    wrong.lock().unwrap().push(format!("{mode}: {row}"));
                }
            }
            sleep(std::time::Duration::from_millis(50)).await;
        }
    });
    (task, result)
}

type WrongReads = Arc<Mutex<Vec<String>>>;

const READ_MC: &str =
    "SELECT count(*), count(k), sum(k), sum(mx), count(mx1), sum(mx1), count(n), sum(n) FROM mc";

/// A replacement from `BASE` to `to` interrupted at `phase`, then a further alteration that
/// rewires every consumer (a column added or removed). With `indexes`, the views carry the
/// indexes of `INDEXES`.
async fn replacement(
    to: Def,
    phase: Phase,
    crash: Crash,
    expected: Option<Outcome>,
    indexes: bool,
) -> Result<()> {
    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    setup(&mut session, &mut writer, indexes).await?;
    let before = ids(&mut session, indexes).await?;

    let expected_read = session.run(READ_MC).await?;
    let (reader, wrong_reads) = read_loop(&mut cluster, expected_read.clone());
    let answer = interrupt(
        &mut cluster,
        format!("ALTER MATERIALIZED VIEW ma AS {}", to.query()),
        phase,
        crash,
    )
    .await?;
    reader.abort();
    let wrong_reads = std::mem::take(&mut *wrong_reads.lock().unwrap());
    if !wrong_reads.is_empty() {
        bail!(
            "{phase:?} with a crash of {crash:?}: {} wrong reads of mc instead of {expected_read}: \
             {:?}",
            wrong_reads.len(),
            &wrong_reads[..wrong_reads.len().min(5)]
        );
    }
    let mut session = cluster.start_session();
    let def = check_recovered(
        &mut session,
        BASE,
        to,
        &before,
        &answer,
        expected,
        &mut writer,
        indexes,
    )
    .await
    .map_err(|e| anyhow!("{phase:?} with a crash of {crash:?}: {e}"))?;

    // A further alteration still works: the consumers are rewired onto the new view, and only
    // `ma` and its index change identifiers.
    let before = ids(&mut session, indexes).await?;
    let next = Def { mi: !def.mi, ..def };
    // The frontend may still be catching up with the catalog of the recovery.
    sleep(std::time::Duration::from_secs(2)).await;
    session
        .run(format!("ALTER MATERIALIZED VIEW ma AS {}", next.query()))
        .await?;
    if current_def(&mut session, &[next]).await? != next {
        bail!("the alteration to {next:?} did not apply");
    }
    let after = ids(&mut session, indexes).await?;
    for (i, name) in relations(indexes).into_iter().enumerate() {
        if (view_of(name) == "ma") == (before[i] == after[i]) {
            bail!("further alteration: identifiers {before:?} became {after:?}");
        }
    }
    check_no_leftovers(&mut session).await?;
    check_contents(&mut session, next, &mut writer, indexes).await
}

/// The columns of `relation` with their types, as `information_schema.columns` gives them.
async fn stored_columns(session: &mut Session, relation: &str) -> Result<String> {
    session
        .run(format!(
            "SELECT string_agg(column_name || ' ' || data_type, ', ' ORDER BY ordinal_position) \
             FROM information_schema.columns WHERE table_name = '{relation}'"
        ))
        .await
}

/// The `SELECT *` views on `ma` have the columns of `def`, and the view `me` that reads them
/// holds what its query gives.
async fn check_star_views(session: &mut Session, def: Def) -> Result<()> {
    for view in ["sv1", "sv2"] {
        let columns = stored_columns(session, view).await?;
        if columns != def.signature() {
            bail!("the columns of {view} are ({columns}) with {def:?}");
        }
        // The binder compares them with those of the query.
        if diff_rows(session, view, "ma", &def.columns()).await? != 0 {
            bail!("{view} differs from ma with {def:?}");
        }
    }
    session
        .run(format!(
            "CREATE MATERIALIZED VIEW f_me AS SELECT k, n FROM ({}) s",
            def.query()
        ))
        .await?;
    let diff = diff_rows(session, "me", "f_me", &["k", "n"]).await?;
    session.run("DROP MATERIALIZED VIEW f_me").await?;
    if diff != 0 {
        bail!("me differs from a fresh view of {def:?} on {diff} rows");
    }
    Ok(())
}

/// A replacement from `BASE` to `to` interrupted at `phase`, with nested `SELECT *` views on `ma`
/// and a view `me` that reads `n` through them (rewired by `mi`, rebuilt by `n_int`): the stored
/// columns of the views follow the outcome, and a further alteration changes them again.
async fn star_views(to: Def, phase: Phase, crash: Crash, expected: Option<Outcome>) -> Result<()> {
    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    setup(&mut session, &mut writer, false).await?;
    for sql in [
        "CREATE VIEW sv1 AS SELECT * FROM ma",
        "CREATE VIEW sv2 AS SELECT v.* FROM sv1 v",
        "CREATE MATERIALIZED VIEW me AS SELECT k, n FROM sv2",
    ] {
        session.run(sql).await?;
    }
    check_star_views(&mut session, BASE).await?;
    let before = ids(&mut session, false).await?;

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
        false,
    )
    .await
    .map_err(|e| anyhow!("{phase:?} with a crash of {crash:?}: {e}"))?;
    check_star_views(&mut session, def).await?;

    let next = Def { mi: !def.mi, ..def };
    // The frontend may still be catching up with the catalog of the recovery.
    sleep(std::time::Duration::from_secs(2)).await;
    session
        .run(format!("ALTER MATERIALIZED VIEW ma AS {}", next.query()))
        .await?;
    check_no_leftovers(&mut session).await?;
    check_star_views(&mut session, next).await?;
    writer.write(&mut session, 200).await?;
    check_star_views(&mut session, next).await
}

/// The views follow a replacement that rewires every consumer.
async fn star_rewire(phase: Phase, crash: Crash) -> Result<()> {
    let to = Def { mi: true, ..BASE };
    star_views(to, phase, crash, expected(phase, crash)).await
}

/// The views follow a plain replacement.
async fn star_plain(phase: Phase, crash: Crash) -> Result<()> {
    let to = Def {
        n_int: true,
        ..BASE
    };
    star_views(to, phase, crash, expected_plain(phase, crash)).await
}

/// Every consumer rewired.
async fn rewire(phase: Phase, crash: Crash) -> Result<()> {
    let to = Def { mi: true, ..BASE };
    replacement(to, phase, crash, expected(phase, crash), false).await
}

/// `mb` rewired, `mc` converted in place.
async fn converted(phase: Phase, crash: Crash) -> Result<()> {
    let to = Def {
        mx_big: true,
        ..BASE
    };
    replacement(to, phase, crash, expected(phase, crash), false).await
}

/// `mb` rewired, `mc` rebuilt (its output widens), with an index on `ma`, `mb` and `mc`: the
/// indexes of `ma` and `mc` are rebuilt as shadows, the index of `mb` absorbs the diff of its
/// view.
async fn mixed_indexes(phase: Phase, crash: Crash) -> Result<()> {
    let to = Def {
        mx_big: true,
        ..BASE
    };
    replacement(to, phase, crash, expected(phase, crash), true).await
}

/// No consumer rewired: the whole descendance is rebuilt by one catalog transaction.
async fn plain(phase: Phase, crash: Crash) -> Result<()> {
    let to = Def {
        n_int: true,
        ..BASE
    };
    replacement(to, phase, crash, expected_plain(phase, crash), false).await
}

/// A plain replacement with an index on `ma`, `mb` and `mc`: every index is rebuilt as a shadow,
/// in the same catalog transaction as the views.
async fn plain_indexes(phase: Phase, crash: Crash) -> Result<()> {
    let to = Def {
        n_int: true,
        ..BASE
    };
    replacement(to, phase, crash, expected_plain(phase, crash), true).await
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
    test_alter_in_place_conversion_meta_crash_before_switch: converted(BeforeSwitch, Meta);
    test_alter_in_place_conversion_meta_crash_before_install: converted(BeforeInstall, Meta);
    test_alter_in_place_conversion_compute_crash_before_install: converted(BeforeInstall, Compute);
    test_alter_in_place_conversion_meta_crash_between_barriers: converted(BetweenBarriers, Meta);
    test_alter_in_place_conversion_compute_crash_between_barriers: converted(BetweenBarriers, Compute);
    test_alter_in_place_conversion_meta_crash_before_catalog_commit: converted(BeforeCatalogCommit, Meta);
    test_alter_in_place_conversion_compute_crash_before_catalog_commit: converted(BeforeCatalogCommit, Compute);
    test_alter_in_place_conversion_meta_crash_after_catalog_commit: converted(AfterCatalogCommit, Meta);
    test_alter_in_place_plain_replacement_meta_crash_before_catalog_commit: plain(BeforeCatalogCommit, Meta);
    test_alter_in_place_plain_replacement_compute_crash_before_catalog_commit: plain(BeforeCatalogCommit, Compute);
    test_alter_in_place_plain_replacement_meta_crash_after_catalog_commit: plain(AfterCatalogCommit, Meta);
    test_alter_in_place_plain_replacement_compute_crash_after_catalog_commit: plain(AfterCatalogCommit, Compute);
    test_alter_in_place_rewire_indexes_meta_crash_before_switch: mixed_indexes(BeforeSwitch, Meta);
    test_alter_in_place_rewire_indexes_meta_crash_between_barriers: mixed_indexes(BetweenBarriers, Meta);
    test_alter_in_place_rewire_indexes_compute_crash_between_barriers: mixed_indexes(BetweenBarriers, Compute);
    test_alter_in_place_rewire_indexes_meta_crash_before_catalog_commit: mixed_indexes(BeforeCatalogCommit, Meta);
    test_alter_in_place_plain_replacement_indexes_meta_crash_before_catalog_commit: plain_indexes(BeforeCatalogCommit, Meta);
    test_alter_in_place_plain_replacement_indexes_meta_crash_after_catalog_commit: plain_indexes(AfterCatalogCommit, Meta);
    test_alter_in_place_star_views_rewire_meta_crash_between_barriers: star_rewire(BetweenBarriers, Meta);
    test_alter_in_place_star_views_rewire_meta_crash_before_catalog_commit: star_rewire(BeforeCatalogCommit, Meta);
    test_alter_in_place_star_views_rewire_compute_crash_before_catalog_commit: star_rewire(BeforeCatalogCommit, Compute);
    test_alter_in_place_star_views_plain_meta_crash_before_catalog_commit: star_plain(BeforeCatalogCommit, Meta);
    test_alter_in_place_star_views_plain_meta_crash_after_catalog_commit: star_plain(AfterCatalogCommit, Meta);
}
