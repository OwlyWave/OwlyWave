"""Generates `e2e_test/streaming/sink_fragment_reduction.slt`, the differential test of
`streaming_exists_gate_dynamic_filter` (an uncorrelated `[NOT] EXISTS` tested by a dynamic filter
on `count(*)`) and `streaming_sink_derived_key_shard` (no shuffle before a sink whose input is
hashed by deterministic functions of its key).

Every query is planned in four configurations, all with `streaming_allow_cross_join` and
`streaming_broadcast_small_join_side` (the gate and the salt of the cross joins): both variables
off (`off`), the dynamic filter gate (`df`), the derived key shard (`ds`), both (`all`). Each
query is materialized in each configuration and must hold the rows of the batch query, with the
same multiplicities; each sink writes into a table of its own. Upsert sinks must hold the rows of
the batch query. Append-only sinks with `force_append_only` keep every insert ever sent and drop
the deletes, so their content depends on the transient states of the plan, which differ between
plans (a backfill that reads the outer side before the gate, a no-op update re-sent): they are
compared with a reference that batch queries fill after every change: each time a row enters
the result of the query (in it after the change, not before), one more copy of the row. Each
statement is its own epoch (`RW_IMPLICIT_FLUSH`), so a plan exact at every barrier sends each
row that enters at least once more (no row lost when the gate opens again), and sends no row that
the query never had at a barrier; it may send a row more often (a no-op update sent again). So
the sink must hold the same distinct rows as the reference, each at least as many times. For this
to hold from the start, the
append-only sinks are created on empty tables (no backfill); the views and the upsert sinks are
created after the first rows (backfill). Checked after the backfill and after each round of
changes, among which the gate table going from no row to one, to several, back to none and to
one again, with 4 actors per fragment.

Usage: python3 e2e_test/streaming/sink_fragment_reduction.gen.py e2e_test/streaming/sink_fragment_reduction.slt
"""
import sys

FACTS, DONE, FLAG, RATES = 'sfr_facts', 'sfr_done', 'sfr_flag', 'sfr_rates'
BASE = ['streaming_allow_cross_join = true', 'streaming_broadcast_small_join_side = true']
CONFIGS = {
    'off': ['streaming_exists_gate_dynamic_filter = false',
            'streaming_sink_derived_key_shard = false'],
    'df': ['streaming_exists_gate_dynamic_filter = true',
           'streaming_sink_derived_key_shard = false'],
    'ds': ['streaming_exists_gate_dynamic_filter = false',
           'streaming_sink_derived_key_shard = true'],
    'all': ['streaming_exists_gate_dynamic_filter = true',
            'streaming_sink_derived_key_shard = true'],
}

PENDING = (f"with pending as (select * from {FACTS} f where not exists "
           f"(select 1 from {DONE} d where d.id = f.id)) ")
FONE = f"(select id, v, w, 1 as one from {FACTS})"
MAIN = f"(select rate, 1 as one from {RATES} where name = 'main')"

# (name, columns, query): materialized views.
CASES = [
    ('exists', 'id int, v int', f"select id, v from {FACTS} where exists (select 1 from {FLAG})"),
    ('not_exists', 'id int, v int',
     f"select id, v from {FACTS} where not exists (select 1 from {FLAG})"),
    ('exists_filtered', 'id int, v int',
     f"select id, v from {FACTS} where exists (select 1 from {FLAG} where x > 1)"),
    ('exists_and_cond', 'id int, v int',
     f"select id, v from {FACTS} where v > 3 and exists (select 1 from {FLAG})"),
    ('exists_const', 'id int, v int',
     f"select f.id, f.v from {FONE} f where exists "
     f"(select 1 from {FLAG} g where g.x = 1 and g.x = f.one)"),
    ('not_exists_const', 'id int, v int',
     f"select f.id, f.v from {FONE} f where not exists "
     f"(select 1 from {FLAG} g where g.x = 1 and g.x = f.one)"),
    ('exists_const_cond', 'id int, v int',
     f"select f.id, f.v from {FONE} f where exists "
     f"(select 1 from {FLAG} g where g.x = 1 and g.x = f.one and f.v > 3)"),
    ('pending_gate', 'id int, v int, w varchar',
     PENDING + f"select id, v, w from pending where exists (select 1 from {FLAG})"),
    ('gate_agg', 'v int, c bigint',
     f"select v, count(*) as c from {FACTS} where exists (select 1 from {FLAG}) group by v"),
]

# (name, columns, query, sink options, primary key): sinks into a table each. Append-only sinks
# (`force_append_only`) keep every insert in their target, compared with the rows that enter the
# result of the query at each barrier (`sfr_<name>_seen`, see `covers`); upsert sinks write into a table keyed by
# `primary key`, compared with the batch query.
SINKS = [
    ('ao_pending', 'id int, v int, w varchar',
     PENDING + f"select id, v, w from pending where exists (select 1 from {FLAG})",
     "type = 'append-only', force_append_only = 'true'", None),
    ('ao_not_exists', 'id int, v int, w varchar',
     f"select id, v, w from {FACTS} where not exists (select 1 from {FLAG})",
     "type = 'append-only', force_append_only = 'true'", None),
    ('ao_cross', 'id int, v int, rate int',
     f"select f.id, f.v, r.rate from {FONE} f join {MAIN} r on f.one = r.one",
     "type = 'append-only', force_append_only = 'true'", None),
    ('up_gate', 'id int, v int, w varchar',
     f"select id, v, w from {FACTS} where exists (select 1 from {FLAG})", None, 'id'),
    ('up_pending', 'id int, v int, w varchar',
     PENDING + f"select id, v, w from pending where exists (select 1 from {FLAG})", None, 'id'),
    ('up_cross', 'id int, v int, rate int',
     f"select f.id, f.v, r.rate from {FONE} f join {MAIN} r on f.one = r.one", None, 'id'),
]

# Sinks to a connector (`blackhole`), with a log store (`sink_decouple`): the derived key shard
# applies to them only (not to sinks into a table), and may add a hidden column computing the hash
# key again. Their output is not read back: they must be created and keep running (the log store
# writes each row in a virtual node of its actor) while the rows flow.
BLACKHOLES = [
    ('bh_pending', PENDING + f"select id, v, w from pending where exists (select 1 from {FLAG})",
     "type = 'append-only', force_append_only = 'true'"),
    ('bh_cross', f"select f.id, f.v, r.rate from {FONE} f join {MAIN} r on f.one = r.one",
     "type = 'append-only', force_append_only = 'true'"),
    ('bh_up_gate', f"select id, v, w from {FACTS} where exists (select 1 from {FLAG})",
     "type = 'upsert', primary_key = 'id'"),
    ('bh_up_cross', f"select f.id, f.v, r.rate from {FONE} f join {MAIN} r on f.one = r.one",
     "type = 'upsert', primary_key = 'id'"),
]

out = []


def stmt(sql):
    out.append(f"statement ok\n{sql};\n")


def query(types, sql, rows):
    out.append(f"query {types}\n{sql};\n----\n" + "\n".join(rows) + "\n")


def columns(cols):
    return ', '.join(col.split()[0] for col in cols.split(', '))


def same_rows(a, b, cols):
    """Both relations hold the same rows, each the same number of times."""
    grouped = lambda t: f"select {cols}, count(*) as sfr_rows from {t} group by {cols}"
    query('III',
          f"select\n  (select count(*) from ({grouped(a)} except {grouped(b)}) x),\n"
          f"  (select count(*) from ({grouped(b)} except {grouped(a)}) y),\n"
          f"  (select count(*) from {a}) - (select count(*) from {b})",
          ["0 0 0"])


def covers(sink, seen, cols):
    """`sink` holds the distinct rows of `seen`, and no other, each at least as many times."""
    on = " and ".join(f"s.{c} is not distinct from k.{c}" for c in cols.split(', '))
    grouped = lambda t: f"select {cols}, count(*) as sfr_rows from {t} group by {cols}"
    query('III',
          f"select\n  (select count(*) from (select {cols} from {sink} except select {cols} from {seen}) x),\n"
          f"  (select count(*) from (select {cols} from {seen} except select {cols} from {sink}) y),\n"
          f"  (select count(*) from ({grouped(seen)}) s join ({grouped(sink)}) k on {on} "
          f"where k.sfr_rows < s.sfr_rows)",
          ["0 0 0"])


def append_only(sink):
    return sink[4] is None


def change(sql):
    """A change of the base tables, in an epoch of its own, then one more copy in the reference
    table of each append-only query (`sfr_<name>_seen`) of each row that enters its result
    (`sfr_<name>_now`: its result before the change)."""
    stmt(sql)
    for name, cols, query_sql, _, _ in filter(append_only, SINKS):
        c = columns(cols)
        stmt(f"insert into sfr_{name}_seen select {c} from ({query_sql}) q "
             f"except select {c} from sfr_{name}_now")
        stmt(f"delete from sfr_{name}_now")
        stmt(f"insert into sfr_{name}_now select {c} from ({query_sql}) q")


def compare_all(title):
    out.append(f"# {title}: every configuration holds the rows of the batch query (views and "
               f"upsert sinks), or each row each time it entered the result of the query (append-only "
               f"sinks).\n")
    for name, cols, sql in CASES:
        c = columns(cols)
        for cfg in CONFIGS:
            same_rows(f"sfr_{name}_{cfg}", f"({sql}) q", c)
    for name, cols, sql, _, pk in SINKS:
        c = columns(cols)
        for cfg in CONFIGS:
            if pk is None:
                covers(f"sfr_{name}_{cfg}", f"sfr_{name}_seen", c)
            else:
                same_rows(f"sfr_{name}_{cfg}", f"({sql}) q", c)


out.append("""# Differential test of `streaming_exists_gate_dynamic_filter` and
# `streaming_sink_derived_key_shard`: every query is materialized, and sunk into a table, with each
# variable on and off; the results must hold the rows of the batch query, with the same
# multiplicities (views, upsert sinks), or each row each time it enters the result of the query at
# a barrier (append-only sinks with `force_append_only`), after the backfill and after each round of changes.
#
# Generated by `python3 e2e_test/streaming/sink_fragment_reduction.gen.py <this file>`: edit the
# list of queries there and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
stmt("set streaming_parallelism = 4")
stmt(f"create table {FACTS} (id int primary key, v int, w varchar)")
stmt(f"create table {DONE} (id int primary key)")
stmt(f"create table {FLAG} (x int)")
stmt(f"create table {RATES} (name varchar primary key, rate int)")
for name, cols, _, _, _ in filter(append_only, SINKS):
    stmt(f"create table sfr_{name}_seen ({cols})")
    stmt(f"create table sfr_{name}_now ({cols})")
for variable in BASE:
    stmt(f"set {variable}")


def set_config(cfg):
    for variable in CONFIGS[cfg]:
        stmt(f"set {variable}")


def create_sinks(cfg, sinks):
    for name, cols, sql, options, pk in sinks:
        key = f", primary key ({pk})" if pk is not None else ""
        stmt(f"create table sfr_{name}_{cfg} ({cols}{key})")
        with_options = f" with ({options})" if options is not None else ""
        stmt(f"create sink sfr_{name}_{cfg}_sink into sfr_{name}_{cfg} as {sql}{with_options}")


out.append("# The append-only sinks, created on empty tables: their output is every row that their "
           "query has at some barrier.\n")
for cfg in CONFIGS:
    set_config(cfg)
    create_sinks(cfg, filter(append_only, SINKS))
out.append("# Rows present before the other jobs are created: they go through the backfill. The "
           "facts come first, the gate table still empty: `not exists` lets them through, then the "
           "gate row closes it.\n")
change(f"insert into {FACTS} values " + ", ".join(
    f"({k}, {(k * 7) % 11 if k % 6 else 'null'}, 'w{k % 4}')" for k in range(1, 41)))
change(f"insert into {DONE} values " + ", ".join(f"({k})" for k in range(1, 41, 5)))
change(f"insert into {RATES} values ('main', 5), ('other', 9)")
change(f"insert into {FLAG} values (1)")
for cfg in CONFIGS:
    set_config(cfg)
    for name, _, sql in CASES:
        stmt(f"create materialized view sfr_{name}_{cfg} as {sql}")
    create_sinks(cfg, [sink for sink in SINKS if not append_only(sink)])
    stmt("set sink_decouple = true")
    for name, sql, options in BLACKHOLES:
        stmt(f"create sink sfr_{name}_{cfg} as {sql} with (connector = 'blackhole', {options})")
    stmt("set sink_decouple = default")
stmt("set streaming_exists_gate_dynamic_filter = false")
stmt("set streaming_sink_derived_key_shard = false")
stmt("set streaming_broadcast_small_join_side = false")

compare_all("After the backfill, the gate open (one row)")

ROUNDS = [
    ("New rows and an update while the gate is open", [
        f"insert into {FACTS} values " + ", ".join(
            f"({k}, {k % 9}, 'n{k % 3}')" for k in range(41, 61)),
        f"update {FACTS} set v = v + 1 where id % 4 = 0",
        f"insert into {DONE} values (2), (3), (41)",
    ]),
    ("The gate with two rows, then one (no change of the gate)", [
        f"insert into {FLAG} values (2)",
        f"delete from {FLAG} where x = 1",
    ]),
    ("The gate closed (no row), changes while closed", [
        f"delete from {FLAG}",
        f"insert into {FACTS} values (61, 4, 'c'), (62, null, 'c')",
        f"update {FACTS} set w = 'u' where id % 5 = 1",
        f"delete from {FACTS} where id % 7 = 0",
        f"insert into {DONE} values (4)",
    ]),
    ("The gate open again (one row), the cross join side changed", [
        f"insert into {FLAG} values (1)",
        f"update {RATES} set rate = 6 where name = 'main'",
        f"delete from {DONE} where id = 1",
    ]),
    ("Several gate rows at once, then an update of the gate rows", [
        f"insert into {FLAG} values (3), (1), (null)",
        f"delete from {FLAG} where x is null or x = 3",
        f"update {FLAG} set x = 2 where x = 1",
        f"update {FACTS} set v = 10 where id in (5, 6, 61)",
    ]),
    ("The cross join side gone, then back", [
        f"delete from {RATES} where name = 'main'",
        f"insert into {FACTS} values (63, 1, 'z')",
        f"insert into {RATES} values ('main', 7)",
    ]),
]
for title, statements in ROUNDS:
    for sql in statements:
        change(sql)
    compare_all(title)

out.append("# The sinks to a connector are still running.\n")
query('I', "select count(*) from rw_sinks where name like 'sfr_bh_%'",
      [str(len(BLACKHOLES) * len(CONFIGS))])
for cfg in reversed(list(CONFIGS)):
    for name, _, _ in reversed(BLACKHOLES):
        stmt(f"drop sink sfr_{name}_{cfg}")
    for name, _, _, _, _ in reversed(SINKS):
        stmt(f"drop sink sfr_{name}_{cfg}_sink")
        stmt(f"drop table sfr_{name}_{cfg}")
    for name, _, _ in reversed(CASES):
        stmt(f"drop materialized view sfr_{name}_{cfg}")
for name, _, _, _, _ in reversed(list(filter(append_only, SINKS))):
    stmt(f"drop table sfr_{name}_now")
    stmt(f"drop table sfr_{name}_seen")
for table in (RATES, FLAG, DONE, FACTS):
    stmt(f"drop table {table}")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'views,', len(SINKS), 'sinks,',
      sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
