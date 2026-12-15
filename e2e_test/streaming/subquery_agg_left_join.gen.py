"""Generates `e2e_test/streaming/subquery_agg_left_join.slt`, the differential test of
`streaming_subquery_agg_left_join` and `batch_subquery_agg_left_join` (a correlated
aggregating subquery compared with expressions of the outer row becomes a left join with the
aggregation grouped by the inner expressions).

Every query is materialized with and without the variable, under four actors per fragment, and
both materialized views must hold the same rows, with the same multiplicities, as the batch query
planned without the batch variable, and as the batch query planned with it, after the backfill and
after each round of changes. The data covers what the rewrite must get right: outer rows whose
expression is NULL, inner rows whose expression is NULL, outer rows without any inner match (count
0, min NULL), several outer rows with the same correlation value (duplicated jsonb fields), an
empty inner table, inner rows that move from one group to another, and the elements of a jsonb
array expanded by `jsonb_array_elements`.

Usage: python3 e2e_test/streaming/subquery_agg_left_join.gen.py e2e_test/streaming/subquery_agg_left_join.slt
"""
import sys

P = 'sal_'
VARS = ['streaming_subquery_agg_left_join']
BATCH_VAR = 'batch_subquery_agg_left_join'
COMMON = [('streaming_parallelism', '4')]

TABLES = [
    ('o', 'id int primary key, doc jsonb, arr jsonb, s varchar'),
    ('t', 'id int primary key, rk varchar, seen_at timestamp, amount int, txt varchar'),
]

# (name, columns of the result, query)
CASES = [
    ('min_field', 'id, m',
     "select o.id, (select min(t.seen_at) from {p}t t where t.rk = (o.doc ->> 'rk')) as m from {p}o o"),
    ('count_field', 'id, n',
     "select o.id, (select count(*) from {p}t t where t.rk = (o.doc ->> 'rk')) as n from {p}o o"),
    ('sum_avg_field', 'id, s, a',
     "select o.id, (select sum(t.amount) from {p}t t where t.rk = (o.doc -> 'x' ->> 'rk')) as s, "
     "(select avg(t.amount) from {p}t t where t.rk = (o.doc -> 'x' ->> 'rk')) as a from {p}o o"),
    ('inner_expr', 'id, m',
     "select o.id, (select max(t.amount) from {p}t t where coalesce(t.rk, t.txt) = (o.doc ->> 'k') and t.amount > 0) as m from {p}o o"),
    ('two_keys', 'id, m',
     "select o.id, (select string_agg(t.txt, ',' order by t.id) from {p}t t where t.rk = (o.doc ->> 'rk') and t.txt = o.s) as m from {p}o o"),
    ('array_case', 'id, ord, first_at',
     "select o.id, e.ord, case when e.v ->> 'kind' = 'deferred' then "
     "(select min(t.seen_at) from {p}t t where t.rk = (e.v ->> 'key')) end as first_at "
     "from {p}o o cross join jsonb_array_elements(o.arr) with ordinality as e(v, ord)"),
    ('in_where', 'id',
     "select o.id from {p}o o where coalesce((select count(*) from {p}t t where t.rk = (o.doc ->> 'rk')), 0) >= 2"),
    # Left in the general way (a cast that may fail): the result must not change either.
    ('kept_cast', 'id, m',
     "select o.id, (select min(t.seen_at) from {p}t t where t.amount = (o.doc ->> 'n')::int) as m from {p}o o"),
]

ROUNDS = [
    ('First data', [
        "insert into {p}o values "
        "(1, '{\"rk\": \"a\", \"k\": \"x\", \"x\": {\"rk\": \"a\"}, \"n\": \"1\"}', '[{\"kind\": \"deferred\", \"key\": \"a\"}, {\"kind\": \"manual\", \"key\": \"b\"}]', 'x'), "
        "(2, '{\"rk\": \"a\", \"k\": \"y\", \"x\": {\"rk\": \"b\"}, \"n\": \"2\"}', '[{\"kind\": \"deferred\", \"key\": \"b\"}]', 'y'), "
        "(3, '{\"rk\": \"b\", \"x\": {}}', '[]', null), "
        "(4, '{\"other\": 1}', '[{\"kind\": \"deferred\"}, {\"kind\": \"deferred\", \"key\": \"zz\"}]', 'x'), "
        "(5, null, null, 'x'), "
        "(6, '{\"rk\": null, \"k\": \"X\"}', '[{\"kind\": \"deferred\", \"key\": null}]', null), "
        "(7, '{\"rk\": \"c\", \"x\": {\"rk\": \"c\"}, \"n\": \"3\"}', '[{\"kind\": \"deferred\", \"key\": \"c\"}, {\"kind\": \"deferred\", \"key\": \"c\"}]', 'z')",
        "insert into {p}t values "
        "(10, 'a', '2026-01-01 10:00:00', 5, 'x'), (11, 'a', '2026-01-01 09:00:00', -1, 'X'), "
        "(12, 'b', '2026-01-02 00:00:00', 7, 'y'), (13, null, '2025-12-31 00:00:00', 1, 'x'), "
        "(14, 'a', null, null, null), (15, 'q', '2026-03-01 00:00:00', 2, 'x')",
    ]),
    ('Second data: inner rows move between groups, outer fields change', [
        "update {p}t set rk = 'c' where id = 15",
        "update {p}t set rk = 'b', amount = 9 where id = 11",
        "update {p}o set doc = '{\"rk\": \"q\", \"k\": \"x\"}' where id = 3",
        "insert into {p}t values (16, 'c', '2026-02-01 00:00:00', 3, 'z'), (17, 'zz', '2026-04-01 00:00:00', 4, 'X')",
        "update {p}o set arr = '[{\"kind\": \"deferred\", \"key\": \"q\"}]' where id = 2",
    ]),
    ('Third data: duplicated correlation values, rows deleted', [
        "insert into {p}o values (8, '{\"rk\": \"a\", \"k\": \"x\", \"x\": {\"rk\": \"a\"}, \"n\": \"5\"}', '[{\"kind\": \"deferred\", \"key\": \"a\"}]', 'x'), "
        "(9, '{\"rk\": \"a\"}', '[{\"kind\": \"deferred\", \"key\": \"a\"}, {\"kind\": \"deferred\", \"key\": \"a\"}]', 'X')",
        "delete from {p}t where id in (10, 13)",
        "update {p}t set amount = 5 where id = 12",
        "delete from {p}o where id = 1",
    ]),
    ('Fourth data: the inner table emptied, then filled again', [
        "delete from {p}t",
        "insert into {p}t values (20, 'a', '2027-01-01 00:00:00', 1, 'x'), (21, 'c', '2027-01-02 00:00:00', 2, 'z')",
    ]),
]

out = []


def stmt(sql):
    out.append(f"statement ok\n{sql};\n")


def query(types, sql, rows):
    out.append(f"query {types}\n{sql};\n----\n" + "\n".join(rows) + "\n")


def same_rows(a, b, cols):
    """Both relations hold the same rows, each the same number of times."""
    grouped = lambda t: f"select {cols}, count(*) as {P}rows from {t} group by {cols}"
    query('III',
          f"select\n  (select count(*) from ({grouped(a)} except {grouped(b)}) x),\n"
          f"  (select count(*) from ({grouped(b)} except {grouped(a)}) y),\n"
          f"  (select count(*) from {a}) - (select count(*) from {b})",
          ["0 0 0"])


def sql_of(sql):
    return sql.replace('{p}', P)


def compare_all(title):
    out.append(f"# {title}: with and without the variables, every materialized view holds the rows "
               f"of the batch query, planned with and without `{BATCH_VAR}`.\n")
    for batch in ('false', 'true'):
        stmt(f"set {BATCH_VAR} = {batch}")
        for name, cols, sql in CASES:
            if batch == 'false':
                same_rows(f"{P}{name}_on", f"{P}{name}_off", cols)
            same_rows(f"{P}{name}_on", f"({sql_of(sql)}) q", cols)
    stmt(f"set {BATCH_VAR} = false")


out.append(f"""# Differential test of `streaming_subquery_agg_left_join` and `{BATCH_VAR}`: every query
# is materialized twice, with and without the variable, and both materialized views must hold the
# rows of the batch query, planned with and without the batch variable, with the same
# multiplicities, after the backfill and after each round of changes.
#
# Generated by `python3 e2e_test/streaming/subquery_agg_left_join.gen.py <this file>`: edit the
# list of queries there and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
for variable, value in COMMON:
    stmt(f"set {variable} = {value}")
for name, columns in TABLES:
    stmt(f"create table {P}{name} ({columns})")
title, statements = ROUNDS[0]
out.append(f"# {title}: before the materialized views are created, through the backfill.\n")
for sql in statements:
    stmt(sql_of(sql))

for sfx in ('off', 'on'):
    for variable in VARS:
        stmt(f"set {variable} = {'true' if sfx == 'on' else 'false'}")
    for name, _, sql in CASES:
        stmt(f"create materialized view {P}{name}_{sfx} as {sql_of(sql)}")
for variable in VARS:
    stmt(f"set {variable} = false")
compare_all("After the backfill")

for title, statements in ROUNDS[1:]:
    out.append(f"# {title}.\n")
    for sql in statements:
        stmt(sql_of(sql))
    compare_all(f"After: {title}")

out.append("# Cleanup.\n")
for sfx in ('on', 'off'):
    for name, _, _ in reversed(CASES):
        stmt(f"drop materialized view {P}{name}_{sfx}")
for name, _ in reversed(TABLES):
    stmt(f"drop table {P}{name}")
for v in VARS + [BATCH_VAR] + [variable for variable, _ in COMMON]:
    stmt(f"set {v} = default")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
