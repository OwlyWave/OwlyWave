"""Generates `e2e_test/streaming/reduce_covered_outer_joins.slt`, the differential test of
`streaming_reduce_covered_outer_joins` and `batch_reduce_covered_outer_joins` (rule
`CoveredOuterJoinRule`: an outer join below a filter on its optional side, whose preserved rows
are all proven to match with the inclusions recorded in the catalog of the materialized views,
becomes an inner join): every query
is materialized with and without the variable, and both materialized views must hold the same
rows, with the same multiplicities, as the batch query planned with and without its variable,
after the backfill and after each round of changes.

Usage: python3 e2e_test/streaming/reduce_covered_outer_joins.gen.py e2e_test/streaming/reduce_covered_outer_joins.slt
"""
import sys

T, A, B, N = 'coj_t', 'coj_a', 'coj_b', 'coj_n'
VAR = 'streaming_reduce_covered_outer_joins'
BATCH_VAR = 'batch_reduce_covered_outer_joins'

# The views that the queries read, created with the variable on: their inclusions are recorded.
VIEWS = [
    # One row per row of the table, whatever the other tables hold.
    ('coj_st',
     f"select t.id as tid, a.approved, coalesce(b.state, 'new') as status, "
     f"case when a.approved then b.state end as progress "
     f"from {T} t left join {A} a on t.id = a.id left join {B} b on t.id = b.id"),
    # A view over the view.
    ('coj_st2', "select tid, status, progress from coj_st"),
    # One row per value of `kind`, `NULL` included.
    ('coj_g', f"select kind, count(*) as n, sum(amount) as total from {T} group by kind"),
    # A union: one row per row of each table.
    ('coj_u', f"select id as tid, 'a' as src, approved::varchar as v from {A} "
              f"union all select id, 'b', state from {B}"),
    # A part of the table.
    ('coj_big', f"select id, amount from {T} where amount > 100"),
    # An inner join that loses no row: still one row per row of the table.
    ('coj_i', f"select t.id as tid, t.kind, s.status from {T} t join coj_st s on t.id = s.tid"),
    # One row per row of a table whose key may be `NULL` and may repeat.
    ('coj_nv', f"select n.id as nid, n.v, a.approved from {N} n left join {A} a on n.id = a.id"),
    # Does not hold every row of the table: never reduced.
    ('coj_f', f"select t.id as tid, b.state from {T} t left join {B} b on t.id = b.id "
              f"where t.kind is distinct from 'x'"),
]

# (name, columns of the result, query).
CASES = [
    ('status', 'id int, amount int, status varchar',
     f"select t.id, t.amount, s.status from {T} t left join coj_st s on t.id = s.tid "
     f"where s.progress is null and coalesce(s.status, '') not in ('done', 'failed')"),
    ('filtered_join', 'id int, approved boolean, status varchar',
     f"select t.id, a.approved, s.status from {T} t join {A} a on t.id = a.id "
     f"left join coj_st s on t.id = s.tid where t.kind = 'k1' and s.progress is null"),
    ('chain', 'id int, status varchar',
     f"select t.id, s.status from {T} t left join coj_st2 s on t.id = s.tid "
     f"where s.progress is null"),
    ('within', 'id int, amount int, status varchar',
     f"select g.id, g.amount, s.status from coj_big g left join coj_st s on g.id = s.tid "
     f"where s.status is distinct from 'done'"),
    ('inner_view', 'id int, status varchar',
     f"select t.id, s.status from {T} t left join coj_i s on t.id = s.tid "
     f"where s.status is distinct from 'done'"),
    ('right_join', 'id int, status varchar',
     f"select t.id, s.status from coj_st s right join {T} t on t.id = s.tid "
     f"where s.progress is null"),
    ('full_join', 'id int, tid int, status varchar',
     f"select t.id, s.tid, s.status from {T} t full join coj_st s on t.id = s.tid "
     f"where s.status is distinct from 'done'"),
    ('full_join_both', 'id int, tid int, status varchar',
     f"select t.id, s.tid, s.status from {T} t full join coj_st s on t.id = s.tid "
     f"where s.status is distinct from 'done' and t.kind is distinct from 'x'"),
    ('fallible', 'id int, n bigint',
     f"select t.id, g.n from {T} t left join coj_g g on t.kind is not distinct from g.kind "
     f"where (g.n + 1) is distinct from 3"),
    ('self_join', 'id int, amount int',
     f"select t1.id, t2.amount from {T} t1 left join {T} t2 on t1.id = t2.id "
     f"where t2.kind is distinct from 'k2'"),
    ('group_view', 'id int, n bigint',
     f"select t.id, g.n from {T} t left join coj_g g on t.kind = g.kind "
     f"where t.kind is not null and g.n is distinct from 1"),
    ('group_view_nullable', 'id int, n bigint',
     f"select t.id, g.n from {T} t left join coj_g g on t.kind = g.kind "
     f"where g.n is distinct from 1"),
    ('group_view_null_safe', 'id int, total bigint',
     f"select t.id, g.total from {T} t left join coj_g g on t.kind is not distinct from g.kind "
     f"where g.n is distinct from 1"),
    ('union_view', 'id int, src varchar, v varchar',
     f"select b.id, u.src, u.v from {B} b left join coj_u u on b.id = u.tid "
     f"where u.v is distinct from 'done'"),
    ('aggregated', 'status varchar, cnt bigint, total bigint',
     f"select s.status, count(*) as cnt, sum(t.amount) as total from {T} t "
     f"left join coj_st s on t.id = s.tid where s.approved is not true group by s.status"),
    ('nullable_key', 'id int, v int, approved boolean',
     f"select n.id, n.v, s.approved from {N} n left join coj_nv s on n.id = s.nid "
     f"where s.approved is not true"),
    ('nullable_key_filtered', 'id int, v int, approved boolean',
     f"select n.id, n.v, s.approved from {N} n left join coj_nv s on n.id = s.nid "
     f"where n.id is not null and s.approved is not true"),
    ('filtered_view', 'id int, state varchar',
     f"select t.id, f.state from {T} t left join coj_f f on t.id = f.tid where f.state is null"),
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
    grouped = lambda t: f"select {cols}, count(*) as coj_rows from {t} group by {cols}"
    query('III',
          f"select\n  (select count(*) from ({grouped(a)} except {grouped(b)}) x),\n"
          f"  (select count(*) from ({grouped(b)} except {grouped(a)}) y),\n"
          f"  (select count(*) from {a}) - (select count(*) from {b})",
          ["0 0 0"])


def compare_all(title):
    out.append(f"# {title}: with and without the rule, every materialized view holds the rows of "
               f"the batch query, planned without and with the rule.\n")
    for name, cols, _ in CASES:
        same_rows(f"coj_{name}_on", f"coj_{name}_off", columns(cols))
    for value in ('false', 'true'):
        stmt(f"set {BATCH_VAR} = {value}")
        for name, cols, sql in CASES:
            same_rows(f"coj_{name}_on", f"({sql}) q", columns(cols))
    stmt(f"set {BATCH_VAR} = false")


out.append(f"""# Differential test of `{VAR}` and `{BATCH_VAR}`: every query is
# materialized twice, with and without the variable, and both materialized views must hold the rows
# of the batch query (planned without and with its variable), with the same multiplicities, after
# the backfill and after each round of changes.
#
# Generated by `python3 e2e_test/streaming/reduce_covered_outer_joins.gen.py <this file>`: edit the
# list of queries there and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
stmt(f"create table {T} (id int not null primary key, kind varchar, amount int)")
stmt(f"create table {A} (id int not null primary key, approved boolean)")
stmt(f"create table {B} (id int not null primary key, state varchar)")
# A key that is not declared `NOT NULL`: the join on it is not reduced unless filtered.
stmt(f"create table {N} (id int, v int)")

out.append("# Rows present before the materialized views are created: they go through the "
           "backfill. Rows with\n# and without a match in the other tables, `NULL`s, and enough "
           "rows for several chunks.\n")
kinds = ["'k1'", "'k2'", "'x'", 'null']
states = ["'new'", "'done'", "'failed'", "'open'", 'null']
stmt(f"insert into {T} values " + ", ".join(
    f"({k}, {kinds[k % 4]}, {k * 7 % 250})" for k in range(1, 81)))
stmt(f"insert into {T} select g, 'k' || (g % 5)::varchar, g % 300 from generate_series(1000, 3999) g")
stmt(f"insert into {A} values " + ", ".join(
    f"({k}, {['true', 'false', 'null'][k % 3]})" for k in range(1, 121, 2)))
stmt(f"insert into {B} values " + ", ".join(
    f"({k}, {states[k % 5]})" for k in range(2, 140, 3)))
stmt(f"insert into {B} select g, case when g % 4 = 0 then 'done' else 'open' end "
     f"from generate_series(1000, 3999, 3) g")
stmt(f"insert into {N} values (1, 1), (1, 2), (2, 3), (null, 4), (null, 5), (7, 6), (300, 7)")

out.append("# The views that the queries read record their inclusions.\n")
stmt(f"set {VAR} = true")
for name, sql in VIEWS:
    stmt(f"create materialized view {name} as {sql}")

for sfx in ('off', 'on'):
    stmt(f"set {VAR} = {'true' if sfx == 'on' else 'false'}")
    for name, _, sql in CASES:
        stmt(f"create materialized view coj_{name}_{sfx} as {sql}")
stmt(f"set {VAR} = false")

compare_all("After the backfill")

out.append("# First round: new keys in the table (the views get their rows in the same epoch), "
           "rows written\n# again, a key that changes.\n")
stmt(f"insert into {T} values (81, 'k1', 500), (82, null, 5), (1, 'k2', 300), (83, 'x', 120)")
stmt(f"insert into {T} select g, 'k1', g % 400 from generate_series(5000, 6999) g")
stmt(f"update {T} set kind = 'k1' where id % 6 = 0")
stmt(f"insert into {T} select id + 10000, kind, amount from {T} where id between 1000 and 1100")
stmt(f"delete from {T} where id between 1000 and 1100")
compare_all("After the first round")

out.append("# Second round: the other tables change what the views hold for an existing key: "
           "rows start and\n# stop passing the filters on the columns of the views.\n")
stmt(f"insert into {A} values (81, true), (82, false), (2, true), (5000, null)")
stmt(f"insert into {N} values (null, 8), (2, 9), (81, 10)")
stmt(f"delete from {N} where v in (1, 4)")
stmt(f"insert into {B} values (81, 'done'), (83, 'open'), (5001, 'failed')")
stmt(f"update {A} set approved = not approved where id % 5 = 0")
stmt(f"update {B} set state = 'done' where id % 7 = 0")
stmt(f"update {B} set state = null where id % 11 = 0")
compare_all("After the second round")

out.append("# Third round: deletes on both sides.\n")
stmt(f"delete from {T} where id % 9 = 0")
stmt(f"delete from {T} where id between 5000 and 5500")
stmt(f"delete from {A} where id % 4 = 1")
stmt(f"delete from {B} where id % 5 = 2")
compare_all("After the third round")

out.append("# Fourth round: deleted keys come back, a kind disappears and comes back.\n")
stmt(f"insert into {T} values (9, 'k2', 150), (18, null, 10), (27, 'x', 260)")
stmt(f"update {T} set kind = 'k9' where kind = 'k2'")
compare_all("After the fourth round")
stmt(f"update {T} set kind = 'k2' where id % 2 = 0 and kind = 'k9'")
stmt(f"delete from {B}")
compare_all("After the fifth round")
stmt(f"delete from {T}")
compare_all("With an empty table")
stmt(f"insert into {T} values (1, 'k1', 110), (2, null, 20)")
stmt(f"insert into {B} values (1, 'done'), (3, 'open')")
compare_all("After the last round")

out.append("# A view with recorded inclusions that other objects read keeps its query: the plans "
           "of the jobs\n# that read it may rely on them.\n")
out.append(f"statement error recorded inclusions\n"
           f"alter materialized view coj_st as select t.id as tid, a.approved, "
           f"coalesce(b.state, 'new') as status, case when a.approved then b.state end as progress "
           f"from {T} t left join {A} a on t.id = a.id left join {B} b on t.id = b.id "
           f"where t.amount > 0;\n")

out.append("# Cleanup.\n")
for sfx in ('on', 'off'):
    for name, _, _ in reversed(CASES):
        stmt(f"drop materialized view coj_{name}_{sfx}")

out.append("# A view that nothing reads can be altered; it then records no inclusion, and a new "
           "job that reads it\n# is not reduced: it holds the rows of the batch query.\n")
stmt(f"drop materialized view coj_i")
stmt(f"drop materialized view coj_st2")
stmt(f"insert into {T} values (3, 'k1', -5), (4, 'k2', 70)")
stmt(f"alter materialized view coj_st as select t.id as tid, a.approved, "
     f"coalesce(b.state, 'new') as status, case when a.approved then b.state end as progress "
     f"from {T} t left join {A} a on t.id = a.id left join {B} b on t.id = b.id "
     f"where t.amount > 0")
stmt(f"insert into {T} values (5, 'k1', -7), (6, 'k2', 90)")
stmt(f"set {VAR} = true")
name, cols, sql = CASES[0]
stmt(f"create materialized view coj_{name}_altered as {sql}")
stmt(f"set {VAR} = false")
for value in ('false', 'true'):
    stmt(f"set {BATCH_VAR} = {value}")
    same_rows(f"coj_{name}_altered", f"({sql}) q", columns(cols))
stmt(f"set {BATCH_VAR} = false")
stmt(f"drop materialized view coj_{name}_altered")

for name, _ in reversed(VIEWS):
    if name not in ('coj_i', 'coj_st2'):
        stmt(f"drop materialized view {name}")
for table in (N, B, A, T):
    stmt(f"drop table {table}")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
