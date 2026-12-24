#!/usr/bin/env python3
# Copyright 2026 RisingWave Labs
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Views, CDC tables and sinks across a change of version.

Complements `connector_matrix.py` with what the in-place alterations and the corrections of
OwlyWave 1.1.0 touch: views with `SELECT *` or with a list of column names, materialized views with
NUMERIC keys that several representations equal (1.00, 1.0, 1), Postgres CDC tables (native and
Debezium engine) that change upstream while the cluster is stopped, and a sink whose options were
altered before the upgrade.

Usage: upgrade_views.py --port 4577 <phase>, with Postgres in the PG* variables. Phases:
  create         with the former version: create the objects
  while-stopped  the cluster is stopped: change the upstream tables
  check          compare every object with its definition computed again and with the upstream,
                 before and after new writes. Changes no definition
  alter          with 1.1.0: repair the altered sink, add a column to a table read by `SELECT *`
                 views, alter views in place, and compare after each change
  unfinished <variant>   with a debug build of 1.1.0: start an alteration that hangs in the middle
                 of its switch-over, for a restart (see UNFINISHED)
  dump <file>    save the rows of every table and view of the database that does not change by
                 itself
  compare <file> compare the rows of the relations of a dump with their rows now
"""

import argparse
import json
import os
import subprocess
import sys
import time
from decimal import Decimal, InvalidOperation

# `python3 -I` does not put the directory of the script in the path.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import connector_matrix as matrix  # noqa: E402
from connector_matrix import CheckFailed, eventually, pg, rw, while_recovering  # noqa: E402

FAILURES = []


def session(*statements, timeout=900):
    """Run statements in one session (a `SET` applies to the next ones), return the output."""
    cmd = ["psql", "-h", "localhost", "-p", str(matrix.ARGS.port), "-d", "dev", "-U", "root", "-X",
           "-q", "-At", "-v", "ON_ERROR_STOP=1"]
    for stmt in statements:
        cmd += ["-c", stmt]
    return matrix.sh(cmd, timeout=timeout).strip()


def step(name, fn):
    """Run one check, and go on with the next ones if it fails."""
    started = time.time()
    try:
        note = fn() or ""
        status = "OK"
    except (CheckFailed, subprocess.TimeoutExpired) as e:
        note, status = str(e)[:900], "FAILED"
        FAILURES.append(name)
    print(f"[{status}] {name}: {note} ({time.time() - started:.0f}s)", flush=True)


# The definition of each object on the tables only, kept up to date by the alterations: what the
# object must hold is this query, computed from scratch.
JOIN = ("select a.id, m.n, a.k from u_num a join u_dim m on a.k = m.k and a.v >= m.minv")
EXPECTED = {
    "u_star": "select * from u_num",
    "u_star2": "select * from u_num",
    "u_named": "select id, k, v from u_num",
    "u_named_star": "select * from u_num",
    "u_star_mv": "select id, k, v from u_num",
    "u_named_mv": "select id, k, v from u_num where v > 0",
    "u_group": "select k, count(*), sum(v) from u_num group by k",
    "u_rows": "select id, k, v from u_num",
    "u_by_key": "select id, k, v from u_num",
    "u_join": JOIN,
    "u_text": f"select k::text, count(*) from ({JOIN}) as j group by k::text",
    "u_v": "select id, k, v * 2 from u_num",
    "u_v_mv": "select k, sum(v * 2) from u_num group by k",
    "u_cdc_mv": "select k, count(*), sum(v) from u_cdc_n group by k",
    "u_cdc_down": "select count(*), sum(v) from u_cdc_n where k is not null",
    "u_cdc_star": "select * from u_cdc_d",
}
# The group key is a NUMERIC: which of its equal representations is kept depends on the order of
# the rows.
ANY_REPRESENTATION = {"u_group", "u_v_mv", "u_cdc_mv"}
# What the sink writes, from the table.
SINK_FACTOR = 2


def state_file():
    """The definitions in force, for the phases that run after `alter`."""
    return os.path.join(os.environ.get("OUT", "."), "upgrade-views-state.json")


def save_state():
    with open(state_file(), "w") as f:
        json.dump({"expected": EXPECTED, "sink_factor": SINK_FACTOR}, f)


def load_state():
    global SINK_FACTOR
    with open(state_file()) as f:
        state = json.load(f)
    EXPECTED.update(state["expected"])
    SINK_FACTOR = state["sink_factor"]


def rows_of(sql, any_representation=False):
    rows = rw(sql).splitlines()
    if any_representation:
        def normal(field):
            try:
                return format(Decimal(field).normalize(), "f")
            except InvalidOperation:
                return field
        rows = ["|".join(normal(f) for f in r.split("|")) for r in rows]
    return sorted(rows)


def difference(actual, expected):
    missing = list(expected)
    extra = []
    for r in actual:
        if r in missing:
            missing.remove(r)
        else:
            extra.append(r)
    return f"{len(actual)} rows, expected {len(expected)}; missing {missing[:5]}, extra {extra[:5]}"


def compare_views(when):
    def one(name, definition):
        loose = name in ANY_REPRESENTATION
        actual = rows_of(f"select * from {name}", loose)
        expected = rows_of(definition, loose)
        if actual != expected:
            raise CheckFailed(difference(actual, expected))
        return f"{len(actual)} rows"
    for name, definition in EXPECTED.items():
        step(f"{when}: {name}", lambda n=name, d=definition: one(n, d))


def compare_fresh_views(when):
    """The same materialized views created from scratch."""
    for name in ("u_group", "u_rows", "u_join", "u_text", "u_cdc_mv"):
        def one(name=name):
            loose = name in ANY_REPRESENTATION
            columns = len(rw(f"select * from {name} limit 1").split("|"))
            names = ", ".join(f"c{i}" for i in range(columns))
            rw(f"create materialized view u_fresh ({names}) as {EXPECTED[name]}")
            try:
                actual = rows_of(f"select * from {name}", loose)
                expected = rows_of("select * from u_fresh", loose)
            finally:
                rw("drop materialized view u_fresh")
            if actual != expected:
                raise CheckFailed(difference(actual, expected))
        step(f"{when}: {name} and a fresh view", one)


def compare_upstream(when):
    for engine in ("n", "d"):
        sql = "select id, k::text, v, note from {} order by id"
        step(f"{when}: CDC table u_cdc_{engine} and its upstream",
             lambda e=engine: eventually("rows", lambda: rw(sql.format(f"u_cdc_{e}")),
                                         pg(sql.format(f"u_in_{e}")), 120))


def compare_sink(when):
    def one():
        want = rw(f"select id, k::text, v * {SINK_FACTOR} from u_num order by id")
        eventually("target", lambda: pg("select id, k::text, w from u_out order by id"), want, 120)
        return f"{len(want.splitlines())} rows"
    step(f"{when}: target of the JDBC sink", one)


def compare_all(when, fresh=False):
    compare_upstream(when)
    rw("flush")
    compare_views(when)
    if fresh:
        compare_fresh_views(when)
    compare_sink(when)


WRITES = [0]


def write(when):
    """New rows, updates and deletes of older rows, with other representations of the same keys."""
    WRITES[0] += 1
    base = int(time.time()) % 1000000 * 100

    def one():
        while_recovering(lambda: rw(
            f"insert into u_num (id, k, v) values ({base}, 1.000, 7), ({base + 1}, 1, -4), "
            f"({base + 2}, 2.5, 9), ({base + 3}, 4.0, 3), ({base + 4}, null, 2)"))
        rw(f"update u_num set v = v + 1 where id in (1, 4, {base})")
        rw(f"update u_num set k = 1.0 where id = {base + 3}")
        rw(f"delete from u_num where id in ({WRITES[0] + 9}, {base + 1})")
        rw(f"insert into u_dim (n, k, minv) values ({base}, 2.50, 0)")
        rw("flush")
    step(f"{when}: writes", one)
    change_upstream(base)


def change_upstream(base):
    for t in ("u_in_n", "u_in_d"):
        pg(f"begin; insert into {t} values ({base}, 1.00, 5, 'new'), ({base + 1}, 1, 6, null), "
           f"({base + 2}, 3.50, -1, 'x'); update {t} set v = v + 100, k = 1.0 where id = 2; "
           f"delete from {t} where id = {base + 1}; commit")


# --------------------------------------------------------------------------------------------
# Phases
# --------------------------------------------------------------------------------------------

def phase_create():
    pg("drop table if exists u_out")
    pg("create table u_out (id int primary key, k numeric, w bigint)")
    pg("do $$ begin if not exists (select from pg_roles where rolname = 'u_writer') then "
       "create role u_writer superuser login password 'pw'; end if; end $$")
    host, port = os.environ["PGHOST"], os.environ.get("PGPORT", "5432")
    database = os.environ.get("PGDATABASE", "postgres")
    password = os.environ.get("PGPASSWORD", "")
    for t, engine in (("n", "native"), ("d", "debezium")):
        slot = f"u_slot_{t}"
        pg("select pg_terminate_backend(active_pid) from pg_replication_slots "
           f"where slot_name = '{slot}' and active_pid is not null")
        pg("select pg_drop_replication_slot(slot_name) from pg_replication_slots "
           f"where slot_name = '{slot}'")
        pg(f"drop publication if exists u_pub_{t}")
        pg(f"drop table if exists u_in_{t}")
        pg(f"create table u_in_{t} (id int primary key, k numeric, v int, note varchar)")
        pg(f"insert into u_in_{t} select i, (array[1.00, 1.0, 1, 2.50, 2.5])[i % 5 + 1], i, 'n' || i "
           "from generate_series(1, 200) g(i)")
        rw(f"""create source u_src_{t} with (connector = 'postgres-cdc', hostname = '{host}',
          port = '{port}', username = '{os.environ["PGUSER"]}', password = '{password}',
          database.name = '{database}', schema.name = 'public', slot.name = '{slot}',
          publication.name = 'u_pub_{t}', cdc.engine = '{engine}')""")
        rw(f"create table u_cdc_{t} (id int primary key, k numeric, v int, note varchar) "
           f"from u_src_{t} table 'public.u_in_{t}'")
    rw("create table u_num (id int primary key, k numeric, v int)")
    rw("insert into u_num values (1, 1.00, 10), (2, 1.0, 20), (3, 1, 30), (4, 2.50, 40), "
       "(5, 2.5, 50), (6, null, 60), (7, -3.10, 70), (8, 0.0, 80), (9, 100, -90)")
    rw("insert into u_num select i, i % 7 + 1.00, i from generate_series(10, 300) g(i)")
    rw("create table u_dim (n int primary key, k numeric, minv int)")
    rw("insert into u_dim values (1, 1, 0), (2, 1.000, 5), (3, 2.500, 0), (4, 3, 100)")
    rw("create view u_star as select * from u_num")
    rw("create view u_star2 as select * from u_star")
    rw("create view u_named (ident, price, quantity) as select id, k, v from u_num")
    rw("create view u_named_star (a, b, c) as select * from u_num")
    rw("create materialized view u_star_mv as select * from u_star2")
    rw("create materialized view u_named_mv as "
       "select ident, price, quantity from u_named where quantity > 0")
    rw("create materialized view u_group as select k, count(*) as c, sum(v) as s from u_num group by k")
    rw("create materialized view u_rows as select id, k, v from u_num")
    rw("create materialized view u_by_key as select id, k, v from u_rows order by k")
    # Before `u_join`, which then reads `u_rows` through its index.
    rw("create index u_rows_k on u_rows (k)")
    rw("create materialized view u_join as select a.id, m.n, a.k from u_rows a "
       "join u_dim m on a.k = m.k and a.v >= m.minv")
    rw("create materialized view u_text as select k::text as p, count(*) as c from u_join group by k::text")
    rw("create view u_v as select id, k, v * 2 as w from u_num")
    rw("create materialized view u_v_mv as select k, sum(w) as s from u_v group by k")
    rw("create materialized view u_cdc_mv as "
       "select k, count(*) as c, sum(v) as s from u_cdc_n group by k")
    rw("create materialized view u_cdc_down as "
       "select sum(c)::bigint as c, sum(s)::bigint as s from u_cdc_mv where k is not null")
    rw("create view u_cdc_star as select * from u_cdc_d")
    session("set sink_decouple = true",
            f"""create sink u_sink from u_v with (connector = 'jdbc',
              jdbc.url = 'jdbc:postgresql://{host}:{port}/{database}',
              user = '{os.environ["PGUSER"]}', password = '{password}', table.name = 'u_out',
              type = 'upsert', primary_key = 'id')""")
    # The option is a keyword: up to 1.0.2 the definition then holds it twice.
    compare_sink("created")
    rw("alter sink u_sink connector with (user = 'u_writer', password = 'pw')")
    print("option user in the definition of the sink:", user_options())
    compare_all("created")


def user_options():
    return int(rw("select regexp_count(definition, '[( \"]user\"? = ') from rw_sinks "
                  "where name = 'u_sink'"))


def phase_while_stopped():
    change_upstream(int(time.time()) % 1000000 * 100)


def phase_check():
    compare_all("unchanged", fresh=True)
    write("unchanged")
    compare_all("after writes")


def alter(*statements):
    return session("set alter_in_place = true", *statements)


def expect_error(text, *statements):
    try:
        alter(*statements)
    except CheckFailed as e:
        if text not in str(e):
            raise CheckFailed(f"expected an error with {text!r}, got: {e}") from e
        return str(e).split("ERROR:")[-1].strip()[:200]
    raise CheckFailed(f"the statement succeeded, expected an error with {text!r}")


def phase_alter():
    altered_view = "alter view u_v as select id, k, v * 3 as w from u_num"
    duplicated = user_options()
    print("option user in the definition of the sink after the upgrade:", duplicated)
    if duplicated > 1:
        step("altering a view read by the damaged sink is refused",
             lambda: expect_error("Duplicated option", altered_view))
        compare_all("after the refusal")

    def repair():
        rw("alter sink u_sink connector with (user = 'u_writer')")
        if user_options() != 1:
            raise CheckFailed(f"the option is still there {user_options()} times")
    step("a second ALTER SINK repairs the definition", repair)

    def alter_sink_view():
        global SINK_FACTOR
        alter(altered_view)
        SINK_FACTOR = 3
        EXPECTED["u_v"] = "select id, k, v * 3 from u_num"
        EXPECTED["u_v_mv"] = "select k, sum(v * 3) from u_num group by k"
    step("ALTER VIEW read by the repaired sink and by a materialized view", alter_sink_view)
    compare_all("sink view altered")

    def same_output():
        alter("alter materialized view u_group as "
              "select k, count(*) as c, sum(v * 2) as s from u_num where v <> 11 group by k")
        EXPECTED["u_group"] = "select k, count(*), sum(v * 2) from u_num where v <> 11 group by k"
    step("ALTER MATERIALIZED VIEW, same output, NUMERIC group key", same_output)

    def cdc():
        alter("alter materialized view u_cdc_mv as "
              "select k, count(*) as c, sum(v) as s from u_cdc_n where v > 20 group by k")
        EXPECTED["u_cdc_mv"] = "select k, count(*), sum(v) from u_cdc_n where v > 20 group by k"
        EXPECTED["u_cdc_down"] = ("select count(*), sum(v) from u_cdc_n "
                                  "where v > 20 and k is not null")
    step("ALTER MATERIALIZED VIEW on a CDC table, with a view downstream", cdc)

    def named():
        alter("alter materialized view u_named_mv as "
              "select ident, price, quantity from u_named where quantity > 15")
        EXPECTED["u_named_mv"] = "select id, k, v from u_num where v > 15"
    step("ALTER MATERIALIZED VIEW on a view with given names", named)

    def star():
        alter("alter materialized view u_star_mv as select * from u_star2 where v <> 12")
        EXPECTED["u_star_mv"] = "select id, k, v from u_num where v <> 12"
    step("ALTER MATERIALIZED VIEW on SELECT * views", star)
    compare_all("altered, same outputs", fresh=True)
    write("altered, same outputs")
    compare_all("altered, same outputs, after writes")

    def converted():
        # `u_join` reads `u_rows` through its index: it is built again.
        ids = "select id from rw_materialized_views where name = 'u_by_key'"
        before = rw(ids)
        alter("alter materialized view u_rows as select id, k, v::bigint as v from u_num")
        if rw(ids) != before:
            raise CheckFailed("the view downstream was rebuilt instead of converted in place")
        types = rw("select data_type from information_schema.columns "
                   "where table_name in ('u_rows', 'u_by_key') and column_name = 'v'").split()
        if types != ["bigint", "bigint"]:
            raise CheckFailed(f"types of the column: {types}")
    step("widened column: view with a NUMERIC key converted in place, reader through an index",
         converted)
    compare_all("widened", fresh=True)
    write("widened")
    compare_all("widened, after writes", fresh=True)

    def star_columns():
        rw("alter table u_num add column extra varchar")
        rw("update u_num set extra = 'e' || id::varchar where id < 5")
        rw("flush")
        for view in ("u_star", "u_star2", "u_named_star"):
            fields = len(rw(f"select * from {view} where extra = 'e1'").split("|"))
            if fields != 4:
                raise CheckFailed(f"{view}: {fields} columns, expected 4")
    step("SELECT * views follow a column added to their table", star_columns)
    compare_all("column added", fresh=True)
    write("column added")
    compare_all("column added, after writes")


# Alterations left unfinished: point where the switch-over hangs, statement.
SAME_OUTPUT = ("alter materialized view u_group as "
               "select k, count(*) as c, sum(v * 2) as s from u_num where v <> 11 group by k")
UNFINISHED = {
    # Recorded, no barrier has run.
    "before-switch": ("hang_before_install", SAME_OUTPUT),
    # The data is switched and committed, the catalog is not.
    "switched-same-output": ("hang_before_catalog_commit", SAME_OUTPUT),
    "switched-widened": ("hang_before_catalog_commit",
                         "alter materialized view u_rows as select id, k, v::bigint as v from u_num"),
}


def phase_unfinished(variant):
    failure, statement = UNFINISHED[variant]
    offset = matrix.meta_log_size()
    subprocess.Popen(
        ["psql", "-h", "localhost", "-p", str(matrix.ARGS.port), "-d", "dev", "-U", "root", "-X",
         "-c", "set alter_in_place = true", "-c", f"set alter_in_place_test_failure = '{failure}'",
         "-c", statement],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True)
    eventually("the switch-over hangs",
               lambda: "simulated hang" in matrix.meta_log_since(offset), True, 300)
    if variant == "switched-same-output":
        # The next recovery finishes the alteration.
        EXPECTED["u_group"] = "select k, count(*), sum(v * 2) from u_num where v <> 11 group by k"
        save_state()


def relations():
    return rw("select t.name from rw_catalog.rw_tables t join rw_catalog.rw_schemas s "
              "on t.schema_id = s.id where s.name = 'public'"
              " union all select t.name from rw_catalog.rw_materialized_views t "
              "join rw_catalog.rw_schemas s on t.schema_id = s.id where s.name = 'public'"
              " union all select t.name from rw_catalog.rw_views t "
              "join rw_catalog.rw_schemas s on t.schema_id = s.id where s.name = 'public' "
              "order by 1").split()


def contents(names):
    result = {}
    for name in names:
        try:
            result[name] = sorted(rw(f"select * from {name}").splitlines())
        except CheckFailed as e:
            result[name] = [f"error: {str(e).split('ERROR:')[-1].strip()[:400]}"]
    return result


def phase_dump(path):
    time.sleep(5)
    rw("flush")
    names = relations()
    first = contents(names)
    time.sleep(8)
    second = contents(names)
    stable = {n: r for n, r in second.items() if r == first[n]}
    print(f"{len(stable)} relations saved, {sum(map(len, stable.values()))} rows; left out because "
          f"they change by themselves: {sorted(set(names) - set(stable))}; unreadable: "
          f"{sorted(n for n, r in stable.items() if r and r[0].startswith('error: '))}")
    with open(path, "w") as f:
        json.dump(stable, f)


def phase_compare(path):
    with open(path) as f:
        saved = json.load(f)
    now = contents(saved)
    same = [n for n in saved if now[n] == saved[n]]
    print(f"{len(same)} of {len(saved)} relations are identical")
    for name in sorted(set(saved) - set(same)):
        def differs(name=name):
            raise CheckFailed(difference(now[name], saved[name]))
        step(f"rows of {name}", differs)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=4566)
    parser.add_argument("phase")
    parser.add_argument("file", nargs="?")
    # The helpers of connector_matrix.py read its arguments.
    matrix.ARGS = args = parser.parse_args()
    phases = {"create": phase_create, "while-stopped": phase_while_stopped, "check": phase_check,
              "alter": phase_alter, "dump": phase_dump, "compare": phase_compare,
              "unfinished": phase_unfinished}
    phase = phases[args.phase]
    if args.phase == "create":
        save_state()
    load_state()
    try:
        phase(args.file) if args.file else phase()
    except CheckFailed as e:
        FAILURES.append(f"{args.phase}: {e}")
        print(f"[FAILED] {args.phase}: {e}")
    save_state()
    print(f"phase {args.phase}: {len(FAILURES)} failed {FAILURES}")
    sys.exit(1 if FAILURES else 0)


if __name__ == "__main__":
    main()
