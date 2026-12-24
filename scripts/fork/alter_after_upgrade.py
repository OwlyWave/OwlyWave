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

"""In-place alterations on a production image, on objects created by the former version.

Complements `upgrade_views.py`, with statements that need no failure injection: `EXPLAIN ALTER`, a
materialized view whose output changes, a reader through an index, and a DDL transaction. After each
change, every object is compared with its definition computed from scratch and with a fresh view.

Usage: alter_after_upgrade.py --port 4566 <create|alter|check>
"""

import argparse
import os
import sys

# `python3 -I` does not put the directory of the script in the path.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../selective_barriers"))
import upgrade_views as views  # noqa: E402
from upgrade_views import CheckFailed, alter, difference, rows_of, rw, session, step  # noqa: E402

TOTALS = "select k, count(*) as n, sum(v) as s from x_t group by k"
TOTALS_FILTERED = "select k, count(*) as n, sum(v) as s from x_t where v % 7 <> 0 group by k"
TOTALS_WIDER = "select k, count(*) as n, sum(v) as s, max(v) as m from x_t where v % 7 <> 0 group by k"
VIEW = "select id, k from x_t where v > 10"
VIEW_ALTERED = "select id, k + 1 as k from x_t where v > 40"


def readers(totals, view):
    """The materialized views that read `x_a` or `x_v`."""
    return {
        "x_b": f"select n % 5 as g, count(*) as c, sum(s) as s from {totals} group by n % 5",
        "x_v_mv": f"select k, count(*) as n from {view} group by k",
        # Reads `x_a` through its index.
        "x_j": f"select t.id, a.s from x_t t join {totals} a on t.id = a.n",
    }


def compare(when, totals, view):
    rw("flush")
    definitions = {"x_a": totals, "x_v": view}
    definitions.update(readers(f"({totals}) as totals", f"({view}) as filtered"))
    # `a` is the alias of the join.
    definitions["x_j"] = f"select t.id, a.s from x_t t join ({totals}) a on t.id = a.n"

    def one(name, definition):
        actual, expected = rows_of(f"select * from {name}"), rows_of(definition)
        if actual != expected:
            raise CheckFailed(difference(actual, expected))
        if name == "x_v":
            return f"{len(actual)} rows"
        rw(f"create materialized view x_fresh as {definition}")
        try:
            fresh = rows_of("select * from x_fresh")
        finally:
            rw("drop materialized view x_fresh")
        if actual != fresh:
            raise CheckFailed("fresh view: " + difference(actual, fresh))
        return f"{len(actual)} rows, as a fresh view"
    for name, definition in definitions.items():
        step(f"{when}: {name}", lambda n=name, d=definition: one(n, d))


def write(when):
    def one():
        first = int(rw("select max(id) from x_t")) + 1
        views.while_recovering(lambda: rw(
            f"insert into x_t select i, i % 25, i % 90 from generate_series({first}, {first + 40}) g(i)"))
        rw("update x_t set v = v + 3 where id % 11 = 0")
        rw(f"delete from x_t where id % 17 = {first % 17}")
        rw("flush")
    step(f"{when}: writes", one)


def compare_and_write(when, totals, view):
    compare(when, totals, view)
    write(when)
    compare(f"{when}, after writes", totals, view)


def phase_create():
    rw("create table x_t (id int primary key, k int, v int)")
    rw("insert into x_t select i, i % 25, i % 90 from generate_series(1, 3000) g(i)")
    rw(f"create view x_v as {VIEW}")
    rw(f"create materialized view x_a as {TOTALS}")
    rw("create index x_ix on x_a (n) include (s)")
    for name, definition in readers("x_a", "x_v").items():
        rw(f"create materialized view {name} as {definition}")
    compare("created", TOTALS, VIEW)


def phase_alter():
    same_output = f"alter materialized view x_a as {TOTALS_FILTERED}"
    changed_output = f"alter materialized view x_a as {TOTALS_WIDER}"
    identifier = "select id from rw_materialized_views where name = 'x_a'"
    compare_and_write("unchanged", TOTALS, VIEW)

    def explain(statement):
        catalog = "select id, name, definition from rw_materialized_views order by id"
        before = rw(catalog)
        plan = alter(f"explain {statement}")
        if rw(catalog) != before or "Fragments:" not in plan:
            raise CheckFailed(f"EXPLAIN changed the views, or shows no plan: {plan[:300]}")
    step("EXPLAIN ALTER, same output", lambda: explain(same_output))
    compare("after EXPLAIN", TOTALS, VIEW)

    def alter_same_output():
        before = rw(identifier)
        alter(same_output)
        if rw(identifier) != before:
            raise CheckFailed("the view has a new identifier")
    step("ALTER MATERIALIZED VIEW, same output, reader through an index", alter_same_output)
    compare_and_write("same output", TOTALS_FILTERED, VIEW)

    step("EXPLAIN ALTER, changed output", lambda: explain(changed_output))

    def transaction():
        before = rw(identifier)
        statements = ["set alter_in_place = true", "set ddl_transaction = true", "begin",
                      f"alter view x_v as {VIEW_ALTERED}", changed_output]
        session(*statements, "rollback")
        if rw(identifier) != before:
            raise CheckFailed("ROLLBACK changed the view")
        session(*statements, "commit")
        if rw(identifier) == before:
            raise CheckFailed("the output changed, but not the identifier")
    step("DDL transaction: a simple view, and a view whose output changes", transaction)
    compare_and_write("transaction", TOTALS_WIDER, VIEW_ALTERED)


def phase_check():
    compare_and_write("check", TOTALS_WIDER, VIEW_ALTERED)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=4566)
    phases = {"create": phase_create, "alter": phase_alter, "check": phase_check}
    parser.add_argument("phase", choices=phases)
    views.matrix.ARGS = args = parser.parse_args()
    phases[args.phase]()
    print(f"phase {args.phase}: {len(views.FAILURES)} failed {views.FAILURES}")
    sys.exit(1 if views.FAILURES else 0)


if __name__ == "__main__":
    main()
