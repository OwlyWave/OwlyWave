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
//! A third shape is a chain: `v3` and `v4` read `v` and also read materialized views that are
//! switched with them, `v2` directly and `v1` through a materialized view that is not switched.
//! All of them roll back or forward together.
//!
//! A fourth shape adds a column to `v` with the alteration, and a simple view `vs` that reads `v`
//! with a `SELECT *`: its stored columns must follow the outcome.
//!
//! A last test puts sinks directly on a simple view: one without state, whose diff is computed by
//! a scan of the upstream table, one with an aggregation, and a materialized view switched with
//! them. The tables that the sinks fill must equal fresh views.

use anyhow::{Result, anyhow, bail};
use risingwave_simulation::cluster::{Cluster, Session};

use super::alter_in_place::{
    Crash, Outcome, Phase, Writer, check_answer, check_no_leftovers, cluster_config, diff_rows,
    interrupt,
};

/// The query of the simple view `v` (same shape as the view of `alter_in_place.rs`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Def {
    pub(super) mul: i32,
    pub(super) min_a: i32,
    /// One more column, which only `vs` reads.
    pub(super) extra: bool,
}

impl Def {
    pub(super) fn query(self) -> String {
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

/// The materialized views around `v`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Shape {
    /// Independent materialized views read `v`.
    Independent,
    /// The same, with an index on each of them.
    Indexes,
    /// More of them read `v` and other materialized views that read `v`.
    Chain,
    /// The alteration adds a column to `v`, which a simple view reads with a `SELECT *`.
    Columns,
}

/// A materialized view: name, query and columns. In the query, `{v}` is the simple view and
/// `{p}` the prefix of the materialized views read.
pub(super) type Reader = (&'static str, &'static str, &'static [&'static str]);

/// The materialized views that read `v` (switched together), and one downstream of `v1` that
/// does not read `v` (it only absorbs the diff).
const READERS: [Reader; 3] = [
    (
        "v1",
        "SELECT r.k, r.b2, r.b FROM {v} AS r",
        &["k", "b2", "b"],
    ),
    (
        "v2",
        "SELECT r.k, count(*) AS n, sum(r.b2) AS s2, sum(r.b) AS sb FROM {v} AS r GROUP BY r.k",
        &["k", "n", "s2", "sb"],
    ),
    (
        "v1_total",
        "SELECT count(*) AS c, sum(b2) AS s FROM {p}v1",
        &["c", "s"],
    ),
];

/// The materialized views that the shape with a chain adds. `v1_by_k` and `v4_total` do not read
/// `v`.
const CHAIN_READERS: [Reader; 4] = [
    (
        "v3",
        "SELECT r.k, r.b2, m.n, m.s2 FROM {v} AS r JOIN {p}v2 AS m ON r.k = m.k",
        &["k", "b2", "n", "s2"],
    ),
    (
        "v1_by_k",
        "SELECT k, sum(b2) AS s FROM {p}v1 GROUP BY k",
        &["k", "s"],
    ),
    (
        "v4",
        "SELECT r.k, count(*) AS n, sum(r.b2 + m.s) AS x FROM {v} AS r \
         JOIN {p}v1_by_k AS m ON r.k = m.k GROUP BY r.k",
        &["k", "n", "x"],
    ),
    (
        "v4_total",
        "SELECT count(*) AS c, sum(a.x) AS x, sum(b.n) AS n FROM {p}v4 AS a \
         JOIN {p}v3 AS b ON a.k = b.k",
        &["c", "x", "n"],
    ),
];

impl Shape {
    /// Every materialized view, those read by others first.
    pub(super) fn readers(self) -> Vec<Reader> {
        let mut readers = READERS.to_vec();
        if self == Self::Chain {
            readers.extend(CHAIN_READERS);
        }
        readers
    }

    fn indexes(self) -> &'static [(&'static str, &'static str, &'static str)] {
        if self == Self::Indexes { &INDEXES } else { &[] }
    }
}

/// The query of a materialized view that reads `view` and the ones prefixed by `prefix`.
fn reader_query(query: &str, view: &str, prefix: &str) -> String {
    query.replace("{v}", view).replace("{p}", prefix)
}

/// The indexes of the shape with indexes: name, indexed view, indexed column. The comparison
/// uses the columns of the view (all included by default).
const INDEXES: [(&str, &str, &str); 2] = [("v1_idx", "v1", "b2"), ("v2_idx", "v2", "s2")];

/// The phase outcome, as for one materialized view: the statement plans the switch-overs once
/// the pause ends if only a compute node was killed.
fn expected(phase: Phase, crash: Crash) -> Option<Outcome> {
    match (phase, crash) {
        (Phase::ShadowBackfill, _) => None,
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

pub(super) async fn setup(
    session: &mut Session,
    def: Def,
    writer: &mut Writer,
    shape: Shape,
) -> Result<()> {
    session.run("CREATE TABLE t (k INT, a INT)").await?;
    session.run("CREATE TABLE u (k INT, b INT)").await?;
    writer.write(session, 400).await?;
    session
        .run(format!("CREATE VIEW v AS {}", def.query()))
        .await?;
    for (name, query, _) in shape.readers() {
        session
            .run(format!(
                "CREATE MATERIALIZED VIEW {name} AS {}",
                reader_query(query, "v", "")
            ))
            .await?;
    }
    for (name, view, column) in shape.indexes() {
        session
            .run(format!("CREATE INDEX {name} ON {view}({column})"))
            .await?;
    }
    Ok(())
}

/// The identifiers of the readers and of the indexes: an in-place switch-over changes none of
/// them.
pub(super) async fn ids(session: &mut Session, shape: Shape) -> Result<Vec<String>> {
    let mut ids = vec![];
    for (name, ..) in shape.readers() {
        ids.push(
            session
                .run(format!(
                    "SELECT id FROM rw_catalog.rw_materialized_views WHERE name = '{name}'"
                ))
                .await?,
        );
    }
    for (name, ..) in shape.indexes() {
        ids.push(
            session
                .run(format!(
                    "SELECT id FROM rw_catalog.rw_indexes WHERE name = '{name}'"
                ))
                .await?,
        );
    }
    if ids.iter().any(|id| id.trim().is_empty()) {
        bail!("a reader or an index is missing: {ids:?}");
    }
    Ok(ids)
}

/// The definition of `v` in force, among `candidates`.
pub(super) async fn current_def(session: &mut Session, candidates: &[Def]) -> Result<Def> {
    let shown = session.run("SHOW CREATE VIEW v").await?;
    candidates
        .iter()
        .copied()
        .find(|def| shown.ends_with(&format!("CREATE VIEW v AS {}", def.query())))
        .ok_or_else(|| anyhow!("unexpected definition of v: {shown}"))
}

/// Every reader (and index, read directly as a table) equals a fresh one created
/// on the query `def`, before and after new writes.
pub(super) async fn check_contents(
    session: &mut Session,
    def: Def,
    writer: &mut Writer,
    shape: Shape,
) -> Result<()> {
    let fresh_view = format!("({})", def.query());
    for (name, query, _) in shape.readers() {
        session
            .run(format!(
                "CREATE MATERIALIZED VIEW r_{name} AS {}",
                reader_query(query, &fresh_view, "r_")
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
        for (name, _, cols) in shape.readers() {
            let diff = diff_rows(session, name, &format!("r_{name}"), cols).await?;
            if diff != 0 {
                bail!("{name} differs from a fresh view of {def:?} on {diff} rows (round {round})");
            }
        }
        for (name, view, _) in shape.indexes() {
            let cols = READERS
                .iter()
                .find(|(reader, ..)| reader == view)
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
    for (name, _, _) in shape.readers().iter().rev() {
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
    view_switch_shape(phase, crash, Shape::Independent).await
}

/// The same, with an index on each materialized view that reads `v`.
async fn view_switch_indexes(phase: Phase, crash: Crash) -> Result<()> {
    view_switch_shape(phase, crash, Shape::Indexes).await
}

/// The same, with materialized views that read `v` and each other.
async fn view_switch_chain(phase: Phase, crash: Crash) -> Result<()> {
    view_switch_shape(phase, crash, Shape::Chain).await
}

/// The same, with one more column of `v`, that the view `vs` reads with a `SELECT *`.
async fn view_switch_columns(phase: Phase, crash: Crash) -> Result<()> {
    view_switch_shape(phase, crash, Shape::Columns).await
}

async fn view_switch_shape(phase: Phase, crash: Crash, shape: Shape) -> Result<()> {
    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let mut writer = Writer { next: 1 };
    let star = shape == Shape::Columns;
    let base = Def {
        mul: 2,
        min_a: 100,
        extra: false,
    };
    setup(&mut session, base, &mut writer, shape).await?;
    if star {
        session.run("CREATE VIEW vs AS SELECT * FROM v").await?;
        check_star_view(&mut session, base).await?;
    }
    let before = ids(&mut session, shape).await?;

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
    if ids(&mut session, shape).await? != before {
        bail!("{phase:?} with a crash of {crash:?}: a reader or an index changed identifier");
    }
    check_contents(&mut session, def, &mut writer, shape).await?;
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
    if ids(&mut session, shape).await? != before {
        bail!("further alteration: a reader or an index changed identifier");
    }
    if star {
        check_star_view(&mut session, next).await?;
    }
    check_contents(&mut session, next, &mut writer, shape).await
}

/// The query of the view `sv` that sinks read: a function of one row of the table `s`.
fn sink_view_query(def: Def) -> String {
    format!(
        "SELECT id, k, a * {} AS c FROM s WHERE a > {}",
        def.mul, def.min_a
    )
}

/// What reads `sv`: the relation that holds the result, its query (`{v}` is the view) and its
/// columns. The first two are tables filled by the sinks `s_copy` and `s_by_k`.
const SINK_READERS: [Reader; 3] = [
    (
        "t_copy",
        "SELECT r.id, r.k, r.c FROM {v} AS r",
        &["id", "k", "c"],
    ),
    (
        "t_by_k",
        "SELECT r.k, count(*) AS n, sum(r.c) AS s FROM {v} AS r GROUP BY r.k",
        &["k", "n", "s"],
    ),
    (
        "m_max",
        "SELECT r.k, max(r.c) AS mx FROM {v} AS r GROUP BY r.k",
        &["k", "mx"],
    ),
];

async fn current_sink_view(session: &mut Session, candidates: &[Def]) -> Result<Def> {
    let shown = session.run("SHOW CREATE VIEW sv").await?;
    candidates
        .iter()
        .copied()
        .find(|def| shown.ends_with(&format!("CREATE VIEW sv AS {}", sink_view_query(*def))))
        .ok_or_else(|| anyhow!("unexpected definition of sv: {shown}"))
}

/// Inserts rows after `next`, updates and deletes some of the previous ones.
async fn write_sink_input(session: &mut Session, next: &mut i32) -> Result<()> {
    let (lo, hi) = (*next, *next + 99);
    *next += 100;
    session
        .run(format!(
            "INSERT INTO s SELECT x, x % 40, x FROM generate_series({lo}, {hi}) t(x)"
        ))
        .await?;
    session
        .run(format!(
            "UPDATE s SET a = a + 250 WHERE id % 9 = {}",
            lo % 9
        ))
        .await?;
    session
        .run(format!("DELETE FROM s WHERE id % 13 = {}", lo % 13))
        .await?;
    session.run("FLUSH").await?;
    Ok(())
}

/// The tables filled by the sinks and the materialized view equal fresh views of `def`, before
/// and after new writes.
async fn check_sink_contents(session: &mut Session, def: Def, next: &mut i32) -> Result<()> {
    let view = format!("({})", sink_view_query(def));
    for (name, query, _) in SINK_READERS {
        session
            .run(format!(
                "CREATE MATERIALIZED VIEW r_{name} AS {}",
                query.replace("{v}", &view)
            ))
            .await?;
    }
    for round in 0..2 {
        if round == 1 {
            write_sink_input(session, next).await?;
        }
        for (name, _, cols) in SINK_READERS {
            if session.run(format!("SELECT count(*) FROM {name}")).await? == "0" {
                bail!("{name} is empty");
            }
            let diff = diff_rows(session, name, &format!("r_{name}"), cols).await?;
            if diff != 0 {
                bail!("{name} differs from a fresh view of {def:?} on {diff} rows (round {round})");
            }
        }
    }
    for (name, ..) in SINK_READERS {
        session
            .run(format!("DROP MATERIALIZED VIEW r_{name}"))
            .await?;
    }
    Ok(())
}

/// An `ALTER VIEW` of a view read by sinks and a materialized view interrupted at `phase`, then a
/// further one.
async fn view_switch_sinks(phase: Phase, crash: Crash) -> Result<()> {
    let mut cluster = Cluster::start(cluster_config()).await?;
    let mut session = cluster.start_session();
    let base = Def {
        mul: 2,
        min_a: 100,
        extra: false,
    };
    let mut next = 1;
    session
        .run("CREATE TABLE s (id INT PRIMARY KEY, k INT, a INT)")
        .await?;
    for _ in 0..4 {
        write_sink_input(&mut session, &mut next).await?;
    }
    session
        .run(format!("CREATE VIEW sv AS {}", sink_view_query(base)))
        .await?;
    session
        .run("CREATE TABLE t_copy (id INT PRIMARY KEY, k INT, c INT)")
        .await?;
    session
        .run("CREATE TABLE t_by_k (k INT PRIMARY KEY, n BIGINT, s BIGINT)")
        .await?;
    session
        .run("CREATE SINK s_copy INTO t_copy FROM sv")
        .await?;
    session
        .run(format!(
            "CREATE SINK s_by_k INTO t_by_k AS {}",
            SINK_READERS[1].1.replace("{v}", "sv")
        ))
        .await?;
    session
        .run(format!(
            "CREATE MATERIALIZED VIEW m_max AS {}",
            SINK_READERS[2].1.replace("{v}", "sv")
        ))
        .await?;
    let sink_ids = "SELECT id, name FROM rw_catalog.rw_sinks ORDER BY name";
    let before = session.run(sink_ids).await?;

    let to = Def {
        mul: 3,
        min_a: 300,
        extra: false,
    };
    let answer = interrupt(
        &mut cluster,
        format!("ALTER VIEW sv AS {}", sink_view_query(to)),
        phase,
        crash,
    )
    .await?;
    let mut session = cluster.start_session();
    check_no_leftovers(&mut session).await?;
    let def = current_sink_view(&mut session, &[base, to]).await?;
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
    check_sink_contents(&mut session, def, &mut next).await?;

    let further = Def {
        mul: 5,
        min_a: 200,
        extra: false,
    };
    session
        .run(format!("ALTER VIEW sv AS {}", sink_view_query(further)))
        .await?;
    current_sink_view(&mut session, &[further]).await?;
    check_no_leftovers(&mut session).await?;
    if session.run(sink_ids).await? != before {
        bail!("a sink changed identifier");
    }
    check_sink_contents(&mut session, further, &mut next).await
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
    test_alter_view_in_place_chain_meta_crash_before_switch: view_switch_chain(BeforeSwitch, Meta);
    test_alter_view_in_place_chain_compute_crash_before_switch: view_switch_chain(BeforeSwitch, Compute);
    test_alter_view_in_place_chain_meta_crash_before_install: view_switch_chain(BeforeInstall, Meta);
    test_alter_view_in_place_chain_compute_crash_before_install: view_switch_chain(BeforeInstall, Compute);
    test_alter_view_in_place_chain_meta_crash_between_barriers: view_switch_chain(BetweenBarriers, Meta);
    test_alter_view_in_place_chain_compute_crash_between_barriers: view_switch_chain(BetweenBarriers, Compute);
    test_alter_view_in_place_chain_meta_crash_before_catalog_commit: view_switch_chain(BeforeCatalogCommit, Meta);
    test_alter_view_in_place_chain_compute_crash_before_catalog_commit: view_switch_chain(BeforeCatalogCommit, Compute);
    test_alter_view_in_place_chain_meta_crash_after_catalog_commit: view_switch_chain(AfterCatalogCommit, Meta);
    test_alter_view_in_place_chain_compute_crash_after_catalog_commit: view_switch_chain(AfterCatalogCommit, Compute);
    test_alter_view_in_place_sinks_meta_crash_before_switch: view_switch_sinks(BeforeSwitch, Meta);
    test_alter_view_in_place_sinks_compute_crash_before_switch: view_switch_sinks(BeforeSwitch, Compute);
    test_alter_view_in_place_sinks_meta_crash_before_install: view_switch_sinks(BeforeInstall, Meta);
    test_alter_view_in_place_sinks_compute_crash_before_install: view_switch_sinks(BeforeInstall, Compute);
    test_alter_view_in_place_sinks_meta_crash_between_barriers: view_switch_sinks(BetweenBarriers, Meta);
    test_alter_view_in_place_sinks_compute_crash_between_barriers: view_switch_sinks(BetweenBarriers, Compute);
    test_alter_view_in_place_sinks_meta_crash_before_catalog_commit: view_switch_sinks(BeforeCatalogCommit, Meta);
    test_alter_view_in_place_sinks_compute_crash_before_catalog_commit: view_switch_sinks(BeforeCatalogCommit, Compute);
    test_alter_view_in_place_sinks_meta_crash_after_catalog_commit: view_switch_sinks(AfterCatalogCommit, Meta);
    test_alter_view_in_place_sinks_compute_crash_after_catalog_commit: view_switch_sinks(AfterCatalogCommit, Compute);
    test_alter_view_in_place_columns_meta_crash_between_barriers: view_switch_columns(BetweenBarriers, Meta);
    test_alter_view_in_place_columns_meta_crash_before_catalog_commit: view_switch_columns(BeforeCatalogCommit, Meta);
}
