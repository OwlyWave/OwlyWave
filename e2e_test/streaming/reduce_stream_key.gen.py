"""Generates `e2e_test/streaming/reduce_stream_key.slt`, the differential test of
`streaming_reduce_stream_key`: the primary key of a materialized view made of visible columns that
determine the stream key of its plan for every row taken alone (a call of an injective function, a
column that tells the branches of a union apart), without the hidden columns of that key.

Every query is materialized with and without the variable, under four actors per fragment, and
both materialized views must hold the same rows, with the same multiplicities, as the batch query,
after the backfill and after each round of changes. The changes are the ones that a wrong key
would lose: rows moved from one branch of a union to the other (a delete and an insert with the
same value of the new key when the function ignores the branch, with another one otherwise),
updates of the columns that the key is computed from (a delete and an insert through two actors),
updates that keep the key, deletes followed by inserts of the same key. Jobs created afterwards
read the views (a backfill in the order of the new key, then changes) and join them on the key.

Usage: python3 e2e_test/streaming/reduce_stream_key.gen.py e2e_test/streaming/reduce_stream_key.slt
       python3 e2e_test/streaming/reduce_stream_key.gen.py e2e_test/streaming/reduce_stream_key_default.slt default
"""
import sys

# `python3 .. <file> default` generates the test of the default path: the reductions that cost no
# exchange (`streaming_reduce_stream_key_with_exchange` left off).
DEFAULT_PATH = len(sys.argv) > 2 and sys.argv[2] == 'default'
P = 'rsd_' if DEFAULT_PATH else 'rsk_'
VARS = ['streaming_reduce_stream_key', 'streaming_reduce_join_stream_key',
        'streaming_distributed_union_widen_key']
if not DEFAULT_PATH:
    VARS.append('streaming_reduce_stream_key_with_exchange')
BATCH_VARS = ['batch_extended_unique_keys', 'batch_simplify_on_unique_key']
COMMON = [('streaming_parallelism', '4'), ('streaming_simplify_on_unique_key', 'true'),
          ('streaming_preserve_mv_key', 'true'), ('streaming_merge_union_scans', 'true'),
          ('streaming_extended_unique_keys', 'true'), ('streaming_expand_branch_keys', 'true')]

FUNCTIONS = [
    ('hid_inner', f"create function {P}hid_inner(p_prefix varchar, p_key varchar, p_extra varchar[], p_disc bigint) returns varchar language sql as $$ select substr(md5(p_prefix || array_to_string(array[p_key] || p_extra, ',') || ',' || p_disc), 1, 24) $$ with (unsafe_assume_injective = true)"),
    ('hid', f"create function {P}hid(p_prefix varchar, p_key varchar, p_extra varchar[]) returns varchar language sql as $$ select {P}hid_inner(p_prefix, p_key, p_extra, 0::bigint) $$"),
]

TABLES = [
    ('a', 'id varchar primary key, amount int, c1 int, c2 int, tag varchar'),
    ('b', 'id varchar primary key, a_id varchar, x int'),
    ('n', 'k int, id varchar, v int, primary key (k, id)'),
    ('c', 'id varchar primary key, a_id varchar, y int'),
    ('l', 'k int primary key, v int'),
    ('r', 'k int primary key, v int'),
]

BRANCHES = ("select {p}hid('ns', id, array['k1']) as bid, amount, tag from {p}a where c1 is not null "
            "union all select {p}hid('ns', id, array['k2']) as bid, amount, tag from {p}a where c2 is not null")

# Materialized views read by the cases, created in each mode before them: `{sfx}` is `on` or `off`.
BASES = [
    # Keyed by the injective call; by the constant column of the branches; of two tables.
    ('vh', "select {p}hid('ns', id, array['k']) as bid, amount, tag from {p}a"),
    ('vu', "select 'k1' as kind, id, amount from {p}a union all select 'k2' as kind, id, x as amount from {p}b"),
    ('vm', "select 'k1' as kind, id, amount from {p}a where c1 > 0 union all select 'k2' as kind, id, amount from {p}a where c2 > 0"),
    ('vt', "select bid, max(amount) as amount, count(*) as n from (" + BRANCHES + ") u group by bid"),
]

# (name, columns of the result, query)
CASES = [
    ('top_merged', 'bid, amount, n, tags',
     "select bid, max(amount) as amount, count(*) as n, string_agg(tag, ',') as tags from (" + BRANCHES + ") u group by bid"),
    ('top_two', 'bid, amount, n',
     "select bid, max(amount) as amount, count(*) as n from ("
     "select {p}hid('ns', id, array['k1']) as bid, amount from {p}a union all "
     "select {p}hid('ns', id, array['k2']) as bid, x as amount from {p}b) u group by bid"),
    ('call', 'bid, amount, tag',
     "select {p}hid('ns', id, array['k']) as bid, amount, tag from {p}a"),
    ('call_two_columns', 'bid, v',
     "select {p}hid('ns', id, array[k::varchar]) as bid, v from {p}n"),
    ('union_kind', 'kind, id, amount',
     "select 'k1' as kind, id, amount from {p}a union all select 'k2' as kind, id, x as amount from {p}b"),
    ('merged_kind', 'kind, id, amount',
     "select 'k1' as kind, id, amount from {p}a where c1 > 0 union all select 'k2' as kind, id, amount from {p}a where c2 > 0"),
    ('merged_call', 'bid, amount',
     "select {p}hid('ns', id, array['k1']) as bid, amount from {p}a where c1 > 0 union all "
     "select {p}hid('ns', id, array['k2']) as bid, amount from {p}a where c2 > 0"),
    ('constant', 'kind, id, n, s',
     "select kind, id, count(*) as n, sum(amount) as s from (select 'k' as kind, id, amount from {p}a) t group by kind, id"),
    ('join_call', 'id, aid, x, amount',
     "select b.id, {p}hid('ns', a.id, array['k']) as aid, b.x, a.amount from {p}a a join {p}b b on a.id = b.a_id"),
    # A key column equal to another one through an inner join.
    ('eq_chain', 'id, bid, cid, x, y',
     "select a.id, b.id as bid, c.id as cid, b.x, c.y from {p}a a join {p}b b on a.id = b.a_id join {p}c c on b.a_id = c.a_id"),
    # The merged column of a full outer join.
    ('foj_merged', 'k, lv, rv',
     "select coalesce(l.k, r.k) as k, l.v as lv, r.v as rv from {p}l l full join {p}r r on l.k = r.k"),
    ('foj_merged_agg', 'k, lv, rs',
     "select coalesce(l.k, r.k) as k, l.v as lv, r.s as rs from {p}l l full join (select k, sum(v) as s from {p}n group by k) r on l.k = r.k"),
    # The inputs of a union shuffled by columns that are not in its key.
    ('widen_agg', 'tag, n, s',
     "select tag, count(*) as n, sum(amount) as s from (select tag, amount from {p}a union all select a_id as tag, x as amount from {p}b) u group by tag"),
    ('widen_join', 'id, amount, y',
     "select u.id, u.amount, c.y from (select id, tag, amount from {p}a union all select id, a_id as tag, x as amount from {p}b) u join {p}c c on u.tag = c.a_id"),
    # Jobs that read the views keyed by the new key.
    ('down_agg', 'bid, amount, n',
     'select bid, sum(amount) as amount, count(*) as n from {p}vh_{sfx} group by bid'),
    ('down_join', 'bid, amount, top_amount, n',
     'select h.bid, h.amount, t.amount as top_amount, t.n from {p}vh_{sfx} h left join {p}vt_{sfx} t on h.bid = t.bid'),
    ('down_union', 'kind, n, s',
     'select kind, count(*) as n, sum(amount) as s from {p}vu_{sfx} group by kind'),
    ('down_merged', 'id, kinds, s',
     "select id, string_agg(kind, ',' order by kind) as kinds, sum(amount) as s from {p}vm_{sfx} group by id"),
    # Left as they are.
    ('kept_plain', 'bid, amount',
     "select substr(md5(id), 1, 20) as bid, amount from {p}a"),
    ('kept_union', 'id, amount',
     "select id, amount from {p}a union all select id, x as amount from {p}b"),
    ('kept_join', 'aid, x',
     "select {p}hid('ns', a.id, array['k']) as aid, b.x from {p}a a join {p}b b on a.id = b.a_id"),
]

NULL_KEY_CASES = set()

ROUNDS = [
    ('First data: rows in one branch, in both, in none', [
        "insert into {p}a values ('a1', 10, 1, null, 't1'), ('a2', 20, null, 2, 't2'), ('a3', 30, 3, 3, null), ('a4', null, null, null, 't4'), ('a5', 50, 5, -5, 't5')",
        "insert into {p}a select 'g' || i::varchar, i, case when i % 3 = 0 then null else i end, case when i % 2 = 0 then null else i end, 'tg' from generate_series(1, 200) as s(i)",
        "insert into {p}b values ('b1', 'a1', 100), ('b2', 'a2', 200), ('b3', 'a2', 201), ('b4', 'a9', 900), ('b5', null, 0), ('a1', 'a3', 7)",
        "insert into {p}n values (1, 'x', 1), (2, 'x', 2), (1, 'y', 3), (11, '', 4)",
        "insert into {p}c values ('c1', 'a1', 1), ('c2', 'a2', 2), ('c3', 'a2', 3), ('c4', 't2', 4), ('c5', null, 5)",
        "insert into {p}l select i, i * 10 from generate_series(1, 60) as s(i)",
        "insert into {p}r select i, i * 100 from generate_series(40, 100) as s(i)",
    ]),
    ('Second data: rows written again with an existing primary key, more rows', [
        "insert into {p}a values ('a6', 60, 6, 6, 't6'), ('a1', 11, 1, 1, 't1b')",
        "insert into {p}b values ('b6', 'a6', 600), ('b1', 'a1', 101)",
        "insert into {p}n values (1, 'x', 10), (3, 'z', 5)",
        "insert into {p}c values ('c6', 'a6', 6), ('c1', 'a2', 11)",
        "update {p}l set v = v + 1 where k % 2 = 0",
        "update {p}r set v = v + 1 where k % 3 = 0",
    ]),
    ('Third data: rows moved between the branches, join columns changed, deletes', [
        "update {p}a set c1 = null, c2 = 7 where id = 'a1'",
        "update {p}a set c1 = 8, c2 = null where id = 'a2'",
        "update {p}a set c1 = null where id = 'a3'",
        "update {p}a set amount = 41, c1 = 4 where id = 'a4'",
        "update {p}a set c1 = c2, c2 = c1 where id like 'g%'",
        "update {p}a set amount = amount + 1000 where id like 'g1%'",
        "update {p}b set a_id = 'a5' where id = 'b3'",
        "update {p}b set a_id = 'a1', x = 202 where id = 'b2'",
        "delete from {p}b where id = 'b5'",
        "delete from {p}a where id = 'a6'",
        "delete from {p}n where k = 1 and id = 'x'",
        "insert into {p}n values (1, 'x', 11)",
        "update {p}n set v = v + 1",
        "update {p}c set a_id = 'a1' where id in ('c2', 'c4')",
        "update {p}c set y = y + 100",
        "delete from {p}l where k between 45 and 55",
        "delete from {p}r where k between 50 and 70",
        "insert into {p}l select i, -i from generate_series(101, 120) as s(i)",
        "insert into {p}r select i, -i from generate_series(1, 10) as s(i)",
    ]),
    ('Fourth data: deletes and inserts of the same keys, many rows at once', [
        "delete from {p}a where id like 'g%' and amount % 2 = 0",
        "insert into {p}a select 'g' || i::varchar, -i, i, i, 'again' from generate_series(1, 200) as s(i) where i % 2 = 0",
        "update {p}a set c1 = null where id like 'g%' and amount % 5 = 0",
        "update {p}a set c2 = 1, c1 = 1 where id like 'g%' and amount % 7 = 0",
        "delete from {p}b",
        "insert into {p}b select 'b' || i::varchar, 'g' || (i % 50)::varchar, i from generate_series(1, 100) as s(i)",
        "update {p}b set a_id = 'g' || (x % 30)::varchar where x % 3 = 0",
        "insert into {p}c select 'cc' || i::varchar, 'g' || (i % 40)::varchar, i from generate_series(1, 120) as s(i)",
        "delete from {p}r where k % 2 = 1",
        "insert into {p}l select i, 1 from generate_series(45, 55) as s(i)",
        "delete from {p}c where y % 4 = 0",
    ]),
    ('Fifth data: emptied, then filled again', [
        'delete from {p}a',
        'delete from {p}n',
        'delete from {p}l where k > 5',
        'delete from {p}c where id like \'cc%\'',
        "insert into {p}a values ('a1', 1, 1, 1, 'x'), ('a7', null, null, 7, null), ('g1', 5, 5, null, 'g')",
        "insert into {p}n values (1, 'x', 1)",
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


def sql_of(sql, sfx):
    return sql.replace('{sfx}', sfx).replace('{p}', P)


def compare_all(title):
    out.append(f"# {title}: with and without the variable, every materialized view holds the rows "
               f"of the batch query.\n")
    for name, cols in [('vh', 'bid, amount, tag'), ('vu', 'kind, id, amount'),
                       ('vm', 'kind, id, amount'), ('vt', 'bid, amount, n')]:
        same_rows(f"{P}{name}_on", f"{P}{name}_off", cols)
    for name, cols, sql in CASES:
        same_rows(f"{P}{name}_on", f"{P}{name}_off", cols)
        if name in NULL_KEY_CASES:
            same_rows(f"(select * from {P}{name}_on where k is not null) m",
                      f"(select * from ({sql_of(sql, 'off')}) q0 where k is not null) q", cols)
        else:
            same_rows(f"{P}{name}_on", f"({sql_of(sql, 'off')}) q", cols)


out.append(f"""# Differential test of {', '.join('`' + v + '`' for v in VARS)}: every query is
# materialized twice, with and without the variable, and both materialized views must hold the
# rows of the batch query, with the same multiplicities, after the backfill and after each round of
# changes.
#
# Generated by `python3 e2e_test/streaming/reduce_stream_key.gen.py <this file>`: edit the list of
# queries there and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
for variable, value in COMMON:
    stmt(f"set {variable} = {value}")
for _, sql in FUNCTIONS:
    stmt(sql)
for name, columns in TABLES:
    stmt(f"create table {P}{name} ({columns})")
title, statements = ROUNDS[0]
out.append(f"# {title}: before the materialized views are created, through the backfill.\n")
for sql in statements:
    stmt(sql.replace('{p}', P))

for sfx in ('off', 'on'):
    for variable in VARS:
        stmt(f"set {variable} = {'true' if sfx == 'on' else 'false'}")
    for name, sql in BASES:
        stmt(f"create materialized view {P}{name}_{sfx} as {sql_of(sql, sfx)}")
    for name, _, sql in CASES:
        stmt(f"create materialized view {P}{name}_{sfx} as {sql_of(sql, sfx)}")
for variable in VARS:
    stmt(f"set {variable} = false")
for variable in BATCH_VARS:
    stmt(f"set {variable} = true")
compare_all("After the backfill")

for title, statements in ROUNDS[1:]:
    out.append(f"# {title}.\n")
    for sql in statements:
        stmt(sql.replace('{p}', P))
    compare_all(f"After: {title}")

out.append("# Cleanup.\n")
for sfx in ('on', 'off'):
    for name, _, _ in reversed(CASES):
        stmt(f"drop materialized view {P}{name}_{sfx}")
    for name, _ in reversed(BASES):
        stmt(f"drop materialized view {P}{name}_{sfx}")
for name, _ in reversed(TABLES):
    stmt(f"drop table {P}{name}")
for name, _ in reversed(FUNCTIONS):
    stmt(f"drop function {P}{name}")
for v in VARS + BATCH_VARS + [variable for variable, _ in COMMON]:
    stmt(f"set {v} = default")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
