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
//! in-place `ALTER VIEW`, which switches every materialized view that reads the simple view in
//! one atomic switch-over (`docs/fork/alter-view-in-place.md`, sections 6.5 and 10). Same
//! method and checks as `alter_in_place.rs`: after the recovery, the view has the old or the new
//! definition as the phase requires, all the materialized views (and the one downstream of one
//! of them) equal fresh ones of the definition in force, nothing is left over, and a further
//! `ALTER VIEW` works.
//!
//! A second shape puts an index on each materialized view that reads `v`. The views keep their
//! identifiers (no shadow of an index): each index absorbs the diff of its view at the switch
//! barrier like a materialized view downstream, and must equal the fresh view after a rollback
//! or a roll forward.
//!
//! A third shape adds a column to `v` with the alteration, and a simple view `vs` that reads `v`
//! with a `SELECT *`: its stored columns must follow the outcome.

use anyhow::{Result, anyhow, bail};
use risingwave_simulation::cluster::{Cluster, Session};

use super::alter_in_place::{
    Crash, Outcome, Phase, Writer, check_answer, check_no_leftovers, cluster_config, diff_rows,
    interrupt,
};

/// The query of the simple view `v` (same shape as the view of `alter_in_place.rs`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Def {
    mul: i32,
    min_a: i32,
    /// One more column, which only `vs` reads.
    extra: bool,
}

impl Def {
    fn query(self) -> String {
        format!(
            "SELECT t.k, t.a * {} AS b2, u.b{} FROM t JOIN u ON t.k = u.k WHERE t.a > {}",
            self.mul,
            if self.extra { ", t.a + u.b AS ab" } else { "" },
            self.min_a
        )
    }

    fn columns(self) -> Vec<&'static str> {
        let mut columns = vec!["k", "b2", "b"];
        if self.extra {
            columns.push("ab");
        }
        columns
    }
}

/// The materialized views that read `v` (switched together), and one downstream of `v1` that
/// does not read `v` (it only absorbs the diff). `{}` is the relation read.
const READERS: [(&str, &str, &[&str]); 3] = [
    ("v1", "SELECT k, b2, b FROM {}", &["k", "b2", "b"]),
    (
        "v2",
        "SELECT k, count(*) AS n, sum(b2) AS s2, sum(b) AS sb FROM {} GROUP BY k",
        &["k", "n", "s2", "sb"],
    ),
    (
        "v1_total",
        "SELECT count(*) AS c, sum(b2) AS s FROM {}",
        &["c", "s"],
    ),
];

/// The indexes of the shape with indexes: name, indexed view, indexed column. The comparison
/// uses the columns of the view (all included by default).
const INDEXES: [(&str, &str, &str); 2] = [("v1_idx", "v1", "b2"), ("v2_idx", "v2", "s2")];

/// The relation `v1_total` reads.
fn reader_input(name: &str, view: &str, prefix: &str) -> String {
    if name == "v1_total" {
        format!("{prefix}v1")
    } else {
        view.to_owned()
    }
}

/// The phase outcome, as for one materialized view: the statement plans the switch-overs once
/// the pause ends if only a compute node was killed.
fn expected(phase: Phase, crash: Crash) -> Option<Outcome> {
    match (phase, crash) {
        (Phase::ShadowBackfill, _) => None,
        (Phase::BeforeSwitch, Crash::Meta) => Some(Outcome::RolledBack),
        (Phase::BeforeSwitch, Crash::Compute) => Some(Outcome::RolledForward),
        (Phase::BeforeInstall | Phase::BetweenBarriers, _) => Some(Outcome::RolledBack),
        (Phase::BeforeCatalogCommit | Phase::AfterCatalogCommit, _) => Some(Outcome::RolledForward),
    }
}

async fn setup(session: &mut Session, def: Def, writer: &mut Writer, indexes: bool) -> Result<()> {
    session.run("CREATE TABLE t (k INT, a INT)").await?;
    session.run("CREATE TABLE u (k INT, b INT)").await?;
    writer.write(session, 400).await?;
    session
        .run(format!("CREATE VIEW v AS {}", def.query()))
        .await?;
    for (name, query, _) in READERS {
        session
            .run(format!(
                "CREATE MATERIALIZED VIEW {name} AS {}",
                query.replace("{}", &reader_input(name, "v", ""))
            ))
            .await?;
    }
    if indexes {
        for (name, view, column) in INDEXES {
            session
                .run(format!("CREATE INDEX {name} ON {view}({column})"))
                .await?;
        }
    }
    Ok(())
}

/// The identifiers of the readers and of the indexes, if `indexes`: an in-place switch-over
/// changes none of them.
async fn ids(session: &mut Session, indexes: bool) -> Result<Vec<String>> {
    let mut ids = vec![];
    for (name, ..) in READERS {
        ids.push(
            session
                .run(format!(
                    "SELECT id FROM rw_catalog.rw_materialized_views WHERE name = '{name}'"
                ))
                .await?,
        );
    }
    if indexes {
        for (name, ..) in INDEXES {
            ids.push(
                session
                    .run(format!(
                        "SELECT id FROM rw_catalog.rw_indexes WHERE name = '{name}'"
                    ))
                    .await?,
            );
        }
    }
    if ids.iter().any(|id| id.trim().is_empty()) {
        bail!("a reader or an index is missing: {ids:?}");
    }
    Ok(ids)
}

/// The definition of `v` in force, among `candidates`.
async fn current_def(session: &mut Session, candidates: &[Def]) -> Result<Def> {
    let shown = session.run("SHOW CREATE VIEW v").await?;
    candidates
        .iter()
        .copied()
        .find(|def| shown.ends_with(&format!("CREATE VIEW v AS {}", def.query())))
        .ok_or_else(|| anyhow!("unexpected definition of v: {shown}"))
}

/// Every reader (and index, if `indexes`, read directly as a table) equals a fresh one created
/// on the query `def`, before and after new writes.
async fn check_contents(
    session: &mut Session,
    def: Def,
    writer: &mut Writer,
    indexes: bool,
) -> Result<()> {
    let fresh_view = format!("({}) AS fv", def.query());
    for (name, query, _) in READERS {
        session
            .run(format!(
                "CREATE MATERIALIZED VIEW r_{name} AS {}",
                query.replace("{}", &reader_input(name, &fresh_view, "r_"))
            ))
            .await?;
    }
    for round in 0..2 {
        if round == 1 {
            writer.write(session, 100).await?;
        }
        if session.run("SELECT count(*) FROM v1").await? == "0" {
            bail!("v1 is empty");
        }
        for (name, _, cols) in READERS {
            let diff = diff_rows(session, name, &format!("r_{name}"), cols).await?;
            if diff != 0 {
                bail!("{name} differs from a fresh view of {def:?} on {diff} rows (round {round})");
            }
        }
        if indexes {
            for (name, view, _) in INDEXES {
                let cols = READERS
                    .iter()
                    .find(|(reader, ..)| *reader == view)
                    .map(|(_, _, cols)| *cols)
                    .unwrap();
                let diff = diff_rows(session, name, &format!("r_{view}"), cols).await?;
                if diff != 0 {
                    bail!(
                        "the index {name} differs from a fresh {view} of {def:?} on {diff} rows \
                         (round {round})"
                    );
                }
            }
        }
    }
    for (name, _, _) in READERS.iter().rev() {
        session
            .run(format!("DROP MATERIALIZED VIEW r_{name}"))
            .await?;
    }
    Ok(())
}

/// The view `vs` (`SELECT * FROM v`) has the columns of `def`, and can be read.
async fn check_star_view(session: &mut Session, def: Def) -> Result<()> {
    let columns = session
        .run(
            "SELECT string_agg(column_name, ', ' ORDER BY ordinal_position) \
             FROM information_schema.columns WHERE table_name = 'vs'",
        )
        .await?;
    if columns != def.columns().join(", ") {
        bail!("the columns of vs are ({columns}) with {def:?}");
    }
    if diff_rows(session, "vs", "v", &def.columns()).await? != 0 {
        bail!("vs differs from v with {def:?}");
    }
    Ok(())
}

/// An `ALTER VIEW` of two materialized views interrupted at `phase`, then a further one.
async fn view_switch(phase: Phase, crash: Crash) -> Result<()> {
    view_switch_shape(phase, crash, false, false).await
}

/// The same, with an index on each materialized view that reads `v`.
async fn view_switch_indexes(phase: Phase, crash: Crash) -> Result<()> {
    view_switch_shape(phase, crash, true, false).await
}

/// The same, with one more column of `v`, that the view `vs` reads with a `SELECT *`.
async fn view_switch_columns(phase: Phase, crash: Crash) -> Result<()> {
    view_switch_shape(phase, crash, false, true).await
}

async fn view_switch_shape(phase: Phase, crash: Crash, indexes: bool, star: bool) -> Result<()> {
    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    let base = Def {
        mul: 2,
        min_a: 100,
        extra: false,
    };
    setup(&mut session, base, &mut writer, indexes).await?;
    if star {
        session.run("CREATE VIEW vs AS SELECT * FROM v").await?;
        check_star_view(&mut session, base).await?;
    }
    let before = ids(&mut session, indexes).await?;

    let to = Def {
        mul: 2,
        min_a: 300,
        extra: star,
    };
    let answer = interrupt(
        &mut cluster,
        format!("ALTER VIEW v AS {}", to.query()),
        phase,
        crash,
    )
    .await?;
    let mut session = cluster.start_session();
    check_no_leftovers(&mut session).await?;
    let def = current_def(&mut session, &[base, to]).await?;
    let outcome = if def == to {
        Outcome::RolledForward
    } else {
        Outcome::RolledBack
    };
    if let Some(expected) = expected(phase, crash)
        && outcome != expected
    {
        bail!("{phase:?} with a crash of {crash:?}: {outcome:?}, expected {expected:?}");
    }
    check_answer(&answer, outcome)?;
    if ids(&mut session, indexes).await? != before {
        bail!("{phase:?} with a crash of {crash:?}: a reader or an index changed identifier");
    }
    check_contents(&mut session, def, &mut writer, indexes).await?;
    if star {
        check_star_view(&mut session, def).await?;
    }

    // A further alteration of the view still works, on the definition in force.
    let next = Def {
        mul: 3,
        min_a: def.min_a,
        extra: star && !def.extra,
    };
    session
        .run(format!("ALTER VIEW v AS {}", next.query()))
        .await?;
    if current_def(&mut session, &[next]).await? != next {
        bail!("the alteration to {next:?} did not apply");
    }
    check_no_leftovers(&mut session).await?;
    if ids(&mut session, indexes).await? != before {
        bail!("further alteration: a reader or an index changed identifier");
    }
    if star {
        check_star_view(&mut session, next).await?;
    }
    check_contents(&mut session, next, &mut writer, indexes).await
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
    test_alter_view_in_place_meta_crash_before_switch: view_switch(BeforeSwitch, Meta);
    test_alter_view_in_place_compute_crash_before_switch: view_switch(BeforeSwitch, Compute);
    test_alter_view_in_place_meta_crash_before_install: view_switch(BeforeInstall, Meta);
    test_alter_view_in_place_compute_crash_before_install: view_switch(BeforeInstall, Compute);
    test_alter_view_in_place_meta_crash_between_barriers: view_switch(BetweenBarriers, Meta);
    test_alter_view_in_place_compute_crash_between_barriers: view_switch(BetweenBarriers, Compute);
    test_alter_view_in_place_meta_crash_before_catalog_commit: view_switch(BeforeCatalogCommit, Meta);
    test_alter_view_in_place_compute_crash_before_catalog_commit: view_switch(BeforeCatalogCommit, Compute);
    test_alter_view_in_place_meta_crash_after_catalog_commit: view_switch(AfterCatalogCommit, Meta);
    test_alter_view_in_place_compute_crash_after_catalog_commit: view_switch(AfterCatalogCommit, Compute);
    test_alter_view_in_place_indexes_meta_crash_before_switch: view_switch_indexes(BeforeSwitch, Meta);
    test_alter_view_in_place_indexes_meta_crash_between_barriers: view_switch_indexes(BetweenBarriers, Meta);
    test_alter_view_in_place_indexes_compute_crash_between_barriers: view_switch_indexes(BetweenBarriers, Compute);
    test_alter_view_in_place_indexes_meta_crash_before_catalog_commit: view_switch_indexes(BeforeCatalogCommit, Meta);
    test_alter_view_in_place_columns_meta_crash_between_barriers: view_switch_columns(BetweenBarriers, Meta);
    test_alter_view_in_place_columns_meta_crash_before_catalog_commit: view_switch_columns(BeforeCatalogCommit, Meta);
}
