"""Generates `e2e_test/streaming/narrow_join_inputs.slt`, the differential test of
`streaming_narrow_join_inputs` (the jsonb fields of a join input column read above the
join only through them are computed below the join).

Every query is materialized with and without the variable, under four actors per fragment, and
both materialized views must hold the same rows, with the same multiplicities, as the batch query,
after the backfill and after each round of changes. The data covers NULL documents, missing keys,
values of another kind (an array where an object is expected, a number read as text), the rows of
NULLs that outer joins pad, documents updated in place (the fields change while the join key does
not), and join keys updated (a delete and an insert through two actors).

Usage: python3 e2e_test/streaming/narrow_join_inputs.gen.py e2e_test/streaming/narrow_join_inputs.slt
"""
import sys

P = 'nji_'
VARS = ['streaming_narrow_join_inputs']
COMMON = [('streaming_parallelism', '4')]

TABLES = [
    ('item', 'id int primary key, grp_id int, body jsonb, other jsonb'),
    ('grp', 'id int primary key, name varchar, info jsonb'),
]

# (name, columns of the result, query)
CASES = [
    ('two_fields', 'id, a, c, name',
     "select t.id, t.body ->> 'a' as a, t.body -> 'b' ->> 'c' as c, o.name from {p}item t join {p}grp o on t.grp_id = o.id"),
    ('left_both_sides', 'id, e0, region',
     "select t.id, t.body -> 0 as e0, o.info ->> 'region' as region from {p}item t left join {p}grp o on t.grp_id = o.id"),
    ('prefix', 'id, b, c',
     "select t.id, t.body -> 'b' as b, t.body -> 'b' ->> 'c' as c from {p}item t join {p}grp o on t.grp_id = o.id"),
    ('cast_above', 'id, n, name',
     "select t.id, (t.body ->> 'n')::int as n, o.name from {p}item t join {p}grp o on t.grp_id = o.id where t.body ->> 'n' ~ '^[0-9]+$'"),
    ('two_joins', 'id, a, name, name2',
     "select t.id, t.body ->> 'a' as a, o.name, o2.name as name2 from {p}item t join {p}grp o on t.grp_id = o.id "
     "left join {p}grp o2 on (t.other ->> 'x') = o2.name"),
    ('full_outer', 'a, b',
     "select t.body ->> 'a' as a, o.info ->> 'b' as b from {p}item t full join {p}grp o on t.grp_id = o.id"),
    ('agg_above', 'region, n, mx',
     "select o.info ->> 'region' as region, count(*) as n, max(t.body ->> 'a') as mx from {p}item t join {p}grp o on t.grp_id = o.id group by o.info ->> 'region'"),
    # Left as they are: the column is read whole too.
    ('kept_whole', 'id, a, body',
     "select t.id, t.body ->> 'a' as a, t.body from {p}item t join {p}grp o on t.grp_id = o.id"),
]

ROUNDS = [
    ('First data', [
        "insert into {p}item values "
        "(1, 1, '{\"a\": \"x\", \"b\": {\"c\": \"y\"}, \"n\": \"5\"}', '{\"x\": \"n1\"}'), "
        "(2, 1, '{\"a\": 1.5, \"b\": {\"c\": [1, 2]}}', '{\"x\": \"n2\"}'), "
        "(3, 2, '[\"first\", {\"a\": 1}]', null), "
        "(4, 3, null, '{}'), "
        "(5, null, '{\"a\": null, \"b\": \"text\"}', '{\"x\": \"n1\"}'), "
        "(6, 9, '{\"a\": \"orphan\", \"n\": \"12\"}', '{\"x\": null}'), "
        "(7, 2, '{\"b\": {}}', '{\"x\": \"n3\"}')",
        "insert into {p}grp values (1, 'n1', '{\"region\": \"eu\", \"b\": true}'), (2, 'n2', '{\"region\": \"us\"}'), "
        "(3, 'n3', null), (4, 'n4', '{\"region\": [\"eu\"], \"b\": 2}')",
    ]),
    ('Second data: documents changed in place, join keys changed', [
        "update {p}item set body = '{\"a\": \"x2\", \"b\": {\"c\": \"y2\"}, \"n\": \"6\"}' where id = 1",
        "update {p}item set grp_id = 4 where id in (2, 3)",
        "update {p}grp set info = '{\"region\": \"apac\"}' where id = 3",
        "update {p}grp set name = 'n9' where id = 2",
        "insert into {p}item values (8, 4, '{\"a\": \"z\", \"b\": {\"c\": null}}', '{\"x\": \"n4\"}')",
    ]),
    ('Third data: rows deleted and written again', [
        "delete from {p}grp where id = 1",
        "delete from {p}item where id = 7",
        "insert into {p}grp values (1, 'n1', '{\"region\": \"eu2\"}'), (9, 'n9b', '{\"b\": \"nine\"}')",
        "update {p}item set body = null where id = 5",
        "update {p}item set grp_id = null where id = 8",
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
    out.append(f"# {title}: with and without the variable, every materialized view holds the rows "
               f"of the batch query.\n")
    for name, cols, sql in CASES:
        same_rows(f"{P}{name}_on", f"{P}{name}_off", cols)
        same_rows(f"{P}{name}_on", f"({sql_of(sql)}) q", cols)


out.append("""# Differential test of `streaming_narrow_join_inputs`: every query is materialized twice,
# with and without the variable, and both materialized views must hold the rows of the batch
# query, with the same multiplicities, after the backfill and after each round of changes.
#
# Generated by `python3 e2e_test/streaming/narrow_join_inputs.gen.py <this file>`: edit the list
# of queries there and regenerate rather than editing by hand.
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
for v in VARS + [variable for variable, _ in COMMON]:
    stmt(f"set {v} = default")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
