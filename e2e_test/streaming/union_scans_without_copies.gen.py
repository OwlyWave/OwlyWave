"""Generates `e2e_test/streaming/union_scans_without_copies.slt`, the differential test of the
single read of the branches of a union without useless copies:

- `streaming_merge_disjoint_union_scans`: branches that no row can pass together give at most one
  row per row of the table, without an `Expand`;
- `streaming_merge_union_scans_conditional_copies`: overlapping branches make a copy of a row only
  for the branches whose filter is true;
- `streaming_expand_branch_column_key`: a projection over the branches keyed by a column that tells
  them apart instead of the flag;
- `streaming_project_set_element_key`: a set-returning function that yields distinct values keyed
  by the value instead of its position;

and of the batch counterparts of the first two (`batch_merge_disjoint_union_scans`,
`batch_merge_union_scans_conditional_copies`).

Every query is materialized with all these variables on, and with the union read branch by branch
(`streaming_merge_union_scans` off, the other variables off), with four actors per fragment. Both
materialized views must hold the same multiset of rows, and the rows of the query computed in
batch with the batch variables on, after the backfill and after each round of changes (rows moved
between branches, to and from `NULL`, deletes).

Every query names its output columns c1, c2, ...: the materialized views are compared as multisets
(each distinct row with its number of occurrences), since the rewrite must keep the duplicates.

Usage: python3 e2e_test/streaming/union_scans_without_copies.gen.py \
    e2e_test/streaming/union_scans_without_copies.slt
"""
import sys

T, U, J = 'usc_t', 'usc_u', 'usc_j'

EIGHT = " union all ".join(
    f"select k as c1, a as c2, 'e{i}' as c3 from {T} where st = 's{i}'" if i == 0 else
    f"select k, a + {i}, 'e{i}' from {T} where st = 's{i}'"
    for i in range(8))
EIGHT_OVERLAP = " union all ".join(
    f"select k as c1, b as c2, {i} as c3 from {T} where a > {i - 4}" if i == 0 else
    f"select k, b, {i} from {T} where a > {i - 4}"
    for i in range(8))

# (name, comment, number of output columns, query)
CASES = [
    # Disjoint branches: no copy, keyed by the key of the table.
    ('d_eq', 'equalities to different constants, three branches', 3,
     f"select k as c1, a as c2, 'a' as c3 from {T} where st = 'a' "
     f"union all select k, b, 'b' from {T} where st = 'b' "
     f"union all select k, a + b, 'c' from {T} where st = 'c'"),
    ('d_range', 'ranges that do not overlap', 2,
     f"select k as c1, 'neg' as c2 from {T} where a < 0 "
     f"union all select k, 'small' from {T} where a >= 0 and a < 5 "
     f"union all select k, 'big' from {T} where a >= 5"),
    ('d_null', 'IS NULL against a comparison', 3,
     f"select k as c1, b as c2, 'none' as c3 from {T} where a is null "
     f"union all select k, a, 'pos' from {T} where a > 0"),
    ('d_bool', 'a boolean column and its negation', 2,
     f"select k as c1, x as c2 from {T} where flag "
     f"union all select k, y from {T} where not flag"),
    ('d_neq', 'an equality and its exclusion', 3,
     f"select k as c1, a as c2, b as c3 from {T} where st = 'a' "
     f"union all select k, b, a from {T} where st <> 'a'"),
    ('d_eight', 'eight disjoint branches', 3, EIGHT),
    ('d_dup', 'disjoint branches over a table without a primary key', 2,
     f"select k as c1, 'p' as c2 from {U} where v > 0 "
     f"union all select k, 'n' from {U} where v < 0"),
    ('d_share', 'disjoint branches over a shared sub-plan', 3,
     f"with c as (select k, a, b, st from {T} where b is not null) "
     f"select k as c1, a as c2, 'a' as c3 from c where st = 'a' "
     f"union all select k, b, 'b' from c where st = 'b'"),
    ('d_common', 'disjoint branches with a conjunct common to both', 2,
     f"select k as c1, a as c2 from {T} where b > 0 and st = 'a' "
     f"union all select k, b from {T} where st = 'b' and b > 0"),
    # Overlapping branches: conditional copies.
    ('o_two', 'overlapping filters, a constant per branch', 3,
     f"select k as c1, a as c2, 'pa' as c3 from {T} where a > 0 "
     f"union all select k, b, 'pb' from {T} where b > 0"),
    ('o_three', 'three overlapping filters, NULL filters', 3,
     f"select k as c1, a as c2, 1 as c3 from {T} where a > b "
     f"union all select k, b, 2 from {T} where not (a > b) "
     f"union all select k, a, 3 from {T} where x = y"),
    ('o_nokind', 'overlapping filters, no column tells the branches apart', 2,
     f"select k as c1, a as c2 from {T} where a > 0 "
     f"union all select k, a from {T} where b > 0"),
    ('o_eight', 'eight overlapping branches', 3, EIGHT_OVERLAP),
    ('o_open', 'a branch without a filter and one with a filter', 3,
     f"select k as c1, 'all' as c2, a as c3 from {T} "
     f"union all select k, 'some', b from {T} where a > 2"),
    ('o_same', 'the same branch twice', 2,
     f"select k as c1, a as c2 from {T} where a > 0 "
     f"union all select k, a from {T} where a > 0"),
    # Operators above the merged branches, keyed by the column that tells them apart.
    ('a_agg', 'aggregation grouped by the kind column', 3,
     f"select c3 as c1, count(*) as c2, sum(c2) as c3 from ("
     f"select k as c1, a as c2, 'pa' as c3 from {T} where a > 0 "
     f"union all select k, b, 'pb' from {T} where b > 0) s group by c3"),
    ('a_join', 'join of the merged branches', 3,
     f"select s.c1 as c1, s.c3 as c2, u.v as c3 from ("
     f"select k as c1, a as c2, 'pa' as c3 from {T} where a > 0 "
     f"union all select k, b, 'pb' from {T} where b > 0) s join {U} u on s.c1 = u.k"),
    ('a_join_disjoint', 'join of disjoint branches', 3,
     f"select s.c1 as c1, s.c3 as c2, u.v as c3 from ("
     f"select k as c1, a as c2, 'a' as c3 from {T} where st = 'a' "
     f"union all select k, b, 'b' from {T} where st = 'b') s join {U} u on s.c1 = u.k"),
    ('a_top1', 'top-1 per key above overlapping branches', 2,
     f"select c1, c2 from (select c1, c2, row_number() over (partition by c1 order by c3 desc, c2) as rn from ("
     f"select k as c1, 'low' as c2, 1 as c3 from {T} where a > 0 "
     f"union all select k, 'high', 2 from {T} where b > 2) v) r where rn = 1"),
    ('a_minmax', 'min and max per kind', 3,
     f"select c3 as c1, min(c2) as c2, max(c2) as c3 from ("
     f"select k as c1, a as c2, 'x' as c3 from {T} where a > 0 "
     f"union all select k, b, 'y' from {T} where b > 0 "
     f"union all select k, a + b, 'z' from {T} where st = 'a') s group by c3"),
    # Set-returning functions keyed by the value they yield.
    ('s_series', 'generate_series over a column', 2,
     f"select k as c1, generate_series(1, a) as c2 from {T}"),
    ('s_keys', 'jsonb_object_keys', 2,
     f"select r as c1, jsonb_object_keys(f) as c2 from {J}"),
    ('s_subscripts', 'generate_subscripts', 2,
     f"select r as c1, generate_subscripts(arr, 1) as c2 from {J}"),
    ('s_agg', 'aggregation over generate_series', 2,
     f"select g as c1, count(*) as c2 from (select k, generate_series(0, b) as g from {T}) s group by g"),
    ('s_two', 'two set-returning functions: keyed by the position', 3,
     f"select r as c1, jsonb_object_keys(f) as c2, unnest(arr) as c3 from {J}"),
]

out = []
STREAMING = ('streaming_merge_disjoint_union_scans', 'streaming_merge_union_scans_conditional_copies',
             'streaming_expand_branch_column_key', 'streaming_project_set_element_key')
BATCH = ('batch_merge_union_scans', 'batch_merge_disjoint_union_scans',
         'batch_merge_union_scans_conditional_copies')


def switch(on):
    stmt(f"set streaming_merge_union_scans = {'true' if on else 'false'}")
    for var in STREAMING:
        stmt(f"set {var} = {'true' if on else 'false'}")


def batch(on):
    for var in BATCH:
        stmt(f"set {var} = {'true' if on else 'false'}")


def stmt(sql):
    out.append(f"statement ok\n{sql};\n")


def query(types, sql, rows):
    out.append(f"query {types}\n{sql};\n----\n" + "\n".join(rows) + "\n")


def counted(relation, width):
    columns = ", ".join(f"c{i}" for i in range(1, width + 1))
    return f"select {columns}, count(*) as n from {relation} group by {columns}"


def same_multiset(a, b, width):
    return (f"select\n  (select count(*) from ({counted(a, width)} except {counted(b, width)}) x),\n"
            f"  (select count(*) from ({counted(b, width)} except {counted(a, width)}) y),\n"
            f"  (select count(*) from {a}) - (select count(*) from {b})")


def compare_all(title):
    out.append(f"# {title}: with and without the variables, every materialized view holds the same rows.\n")
    for name, _, width, _ in CASES:
        query('III', same_multiset(f"usc_{name}_on", f"usc_{name}_off", width), ["0 0 0"])
    out.append(f"# {title}: the rows of each query, computed in batch with the batch variables on.\n")
    batch(True)
    for name, _, width, sql in CASES:
        query('III', same_multiset(f"usc_{name}_off", f"({sql}) q", width), ["0 0 0"])
    batch(False)


out.append("""# Differential test of the single read of the branches of a union without useless copies
# (`streaming_merge_disjoint_union_scans`, `streaming_merge_union_scans_conditional_copies`,
# `streaming_expand_branch_column_key`, `streaming_project_set_element_key`, and the batch
# counterparts): every query is materialized twice, with these variables and with the union read
# branch by branch, with four actors per fragment, and both materialized views must hold the same
# multiset of rows, and the rows of the query computed in batch, after the backfill and after each
# round of changes.
#
# Generated by `python3 e2e_test/streaming/union_scans_without_copies.gen.py <this file>`: edit
# the list of queries there and regenerate rather than editing by hand.
""")
stmt("SET RW_IMPLICIT_FLUSH TO true")
stmt("set streaming_parallelism = 4")
stmt(f"create table {T} (k int primary key, a int, b int, x varchar, y varchar, flag boolean, st varchar)")
stmt(f"create table {U} (k int, v int)")
stmt(f"create table {J} (r int primary key, f jsonb, arr int[])")
out.append("# Rows present before the materialized views are created: they go through the backfill.\n")
stmt(f"insert into {T} values (1, 1, 2, 'A', 'A', true, 'a'), (2, 3, null, 'B', 'x', false, 'b'), "
     f"(3, null, 4, 'in', null, null, 'c'), (4, -1, -2, 'out', 'out', true, 's1'), "
     f"(5, 6, 1, null, 'y', false, 's2'), (6, 0, 0, 'A', 'B', null, null), (7, 2, 2, 'B', 'B', true, 's0'), "
     f"(8, null, null, null, null, null, 'a'), (9, 7, 9, 'in', 'A', false, 's7'), (10, 4, 5, 'A', 'A', true, 's5')")
stmt(f"insert into {U} values (1, 5), (1, -5), (2, 0), (3, 2), (7, null), (8, 1), (9, -4), (11, 3)")
stmt(f"""insert into {J} values (1, '{{"a": 1, "b": 2}}', array[1, 2]), (2, '{{"a": 1}}', array[3]), """
     f"""(3, '{{}}', array[]::int[]), (4, null, null), (5, '{{"x": 1, "y": 2, "z": 3}}', array[1, 1, 2])""")

for sfx in ('off', 'on'):
    switch(sfx == 'on')
    for name, comment, _, sql in CASES:
        out.append(f"# {comment}\n")
        stmt(f"create materialized view usc_{name}_{sfx} as {sql}")
switch(False)

compare_all("After the backfill")

out.append("# Spot checks of the rows themselves.\n")
query('IIT', "select c1, c2, c3 from usc_o_two_on order by c1, c3",
      ["1 1 pa", "1 2 pb", "2 3 pa", "3 4 pb", "5 6 pa", "5 1 pb", "7 2 pa", "7 2 pb",
       "9 7 pa", "9 9 pb", "10 4 pa", "10 5 pb"])
query('IT', "select c1, c2 from usc_d_range_on order by c1",
      ["1 small", "2 small", "4 neg", "5 big", "6 small", "7 small", "9 big", "10 small"])

out.append("# First round of changes: new rows, some written again with an existing primary key.\n")
stmt(f"insert into {T} values (11, 5, 5, 'A', 'B', true, 's3'), (12, null, 3, 'B', 'B', false, 'b'), "
     f"(13, 8, -8, 'out', null, null, 's6')")
stmt(f"insert into {T} values (1, 2, 1, 'B', 'A', false, 'b')")
stmt(f"insert into {U} values (12, 6), (1, 1), (13, null)")
stmt(f"""insert into {J} values (6, '{{"k": [1], "l": null}}', array[4, 5, 6])""")
compare_all("After the inserts")

out.append("# Second round of changes: updates that move rows between branches, to and from NULL.\n")
stmt(f"update {T} set st = 'b' where k in (1, 8)")
stmt(f"update {T} set st = 'a' where k = 2")
stmt(f"update {T} set st = 's4' where k = 4")
stmt(f"update {T} set st = null where k = 3")
stmt(f"update {T} set flag = not flag where k in (1, 2, 4)")
stmt(f"update {T} set flag = null where k = 7")
stmt(f"update {T} set a = -a, b = b + 3 where k in (5, 9, 11)")
stmt(f"update {T} set a = null where k = 7")
stmt(f"update {T} set a = 4, b = 1 where k = 8")
stmt(f"update {T} set a = 6, b = -1 where k = 10")
stmt(f"update {T} set x = 'A', y = 'A' where k = 2")
stmt(f"update {U} set v = -v where k in (1, 9)")
stmt(f"""update {J} set f = '{{"b": 2, "c": 3}}', arr = array[7] where r = 1""")
stmt(f"""update {J} set f = '{{"n": 0}}' where r = 4""")
compare_all("After the updates")

out.append("# Third round of changes: deletes.\n")
stmt(f"delete from {T} where k in (3, 9)")
stmt(f"delete from {T} where a is null")
stmt(f"delete from {U} where k = 1")
stmt(f"delete from {J} where r = 5")
compare_all("After the deletes")

out.append("# Fourth round of changes: the table is emptied and filled again.\n")
stmt(f"delete from {T}")
compare_all("After the deletion of the whole table")
stmt(f"insert into {T} values (1, 1, 1, 'A', 'A', true, 'a'), (2, 1, 1, 'A', 'A', true, 'b'), "
     f"(3, null, 5, 'B', 'in', false, 's3'), (4, 9, null, 'out', 'B', null, 's3')")
compare_all("After the table is filled again")

out.append("# Cleanup.\n")
for sfx in ('on', 'off'):
    for name, _, _, _ in reversed(CASES):
        stmt(f"drop materialized view usc_{name}_{sfx}")
for table in (J, U, T):
    stmt(f"drop table {table}")
stmt("set streaming_parallelism = default")

open(sys.argv[1], 'w').write("\n".join(out))
print(len(CASES), 'cases,', sum(1 for o in out if o.startswith(('statement', 'query'))), 'records')
