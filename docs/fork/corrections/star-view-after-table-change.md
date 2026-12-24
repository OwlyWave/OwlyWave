# A `SELECT *` view became unreadable once a column was added to its table

- **Kind**: upstream bug, found on 2026-12-22 while the in-place alterations of the fork learned to
  refresh the columns of such views.
- **Affected versions**: upstream `v3.1.2`; every fork build before OwlyWave 1.1.0.

## Symptom

```sql
create table t (k int, a int);
create view v as select * from t;
create view w as select * from v;
alter table t add column b int;
select * from v;
```

Correct result: the rows of `t`, with the column `b`. Before the fix, `select * from v`, `select *
from w` and any new object that reads them fail with `failed to bind view v. The SQL's schema is
different from catalog's schema`, until the views are dropped and created again. `ALTER TABLE ..
DROP COLUMN`, a schema refresh, `ALTER SOURCE .. ADD COLUMN` and the automatic schema change of a
CDC table (`auto.schema.change`) go through the same code. The materialized views already created
on the view keep working.

## Cause

A simple view is stored as its query and the list of its columns, computed at its creation. The
query keeps its `*`, which the binder expands on the current columns of the table, then compares
with the stored list. Nothing updated this list when the table changed.

## Fix

The columns of a view with a `SELECT *` are computed again when the columns of a table or a source
that it reads change, directly or through other simple views, and stored in the catalog
transaction of the change. The setting `alter_in_place` does not matter. The frontend that plans
the change binds the views without checking privileges, first with the search path of the session,
then with the schemas of the view and of what it reads; the relations found must be those recorded
for the view.

Unchanged:

- a column dropped while a view names it: the statement succeeds, and the view is not readable as
  long as the column is missing. A notice now names the view and the reason;
- the materialized views already created on the view keep their columns.

A view created with a list of column names (`create view v (x, y) as select * ..`) follows too. Each
name stays with the column it was given to and goes away with it; an added column keeps its own name.
Upstream compares only the number and the types of the columns: after `add column b int` and `drop
column a`, `y` silently gave the values of `b`. The catalog now stores the name that the query gives to
each column (`Field.view_query_name`), and reading the view compares them. The view gives an error, and
the statement a notice, if an added column has a name of the list, or if a join gives several columns
of one name and one of them comes or goes. A view created before this was recorded gets it at the next
change of its table; if the columns had already changed, it has to be created again.

New refusals, when a statement meets another one: `CREATE VIEW` on a table whose columns are being
changed, and the change of the table if a view that reads it was created or altered since it was
planned. Both ask to retry; the automatic schema change of a CDC table plans again by itself.
`CREATE VIEW` is also refused, with the same request to retry, if the columns of a relation that it
reads changed between its planning and its recording: its stored columns would be out of date.

Branch `work/star-views-follow-table-columns`; code in `alter_view_columns.rs` (frontend and meta).

## Tests

- `e2e_test/streaming/alter_in_place/star_views_of_tables.slt`: tables and sources.
- `e2e_test/source_inline/cdc/postgres/postgres_schema_change_star_view.slt`: automatic schema change.
- `e2e_test/streaming/alter_in_place/table_change_race.slt`: `CREATE VIEW`, `ALTER VIEW` and DDL
  transactions planned before the change of a table and applied after it.
- Unit tests `test_view_columns_of_alterations` and `test_bound_relation_columns` of the meta service:
  concurrent statements.

## Upstream status

Not checked on upstream `main` after `v3.1.2`.
