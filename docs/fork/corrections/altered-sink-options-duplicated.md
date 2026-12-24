# An altered sink option was added a second time to the stored definition

- **Kind**: upstream bug (a sink can no longer be planned again from its definition). Found by the
  end-to-end test of in-place alterations in an environment clone.
- **Affected versions**: upstream `v3.1.2` and the fork up to OwlyWave 1.0.2 included.

## Symptom

An option whose name, or a part of it, is an SQL keyword (`database`, `user`, `table.name`,
`properties.message.max.bytes`) is changed by `ALTER SINK ... CONNECTOR WITH`, by the alteration of an
Iceberg table, or by the overrides of an environment clone. The sink runs with the new value, but its
definition holds the option twice:

```sql
CREATE SINK s FROM v WITH (connector = 'postgres', database = 'production', "database" = 'branch')
```

Any statement that plans the sink again from this definition fails with `Duplicated option: database`:
an in-place alteration of the view that it reads, or replaying the output of `SHOW CREATE SINK`.

## Cause

The altered options were matched with those of the definition by their parsed name, whose equality
includes the quotes. The name built from the altered property is quoted when it is a keyword, the one
written by the user usually is not. Sources and tables already compared the names without the quotes.

## Fix

`update_stmt_with_props` (`src/meta/src/controller/streaming_job.rs`) uses the same
`merge_with_options` as sources and tables. It also removes the duplicates already present.

## Limits

A definition damaged by an earlier version is not repaired by the upgrade. Altering the option again,
even to its current value, repairs it.

## Tests

- `test_altered_sink_options_are_not_duplicated` (`streaming_job.rs`): keywords, an option held as a
  secret, a definition that already has a duplicate.
- `e2e_test/sink/alter_in_place_altered_sink_postgres.slt`: `ALTER SINK ... CONNECTOR WITH` changes the
  user and the URL of a JDBC sink, then the view that it reads is altered in place. Each option is
  once in the definition, and the target records that the new user writes the rows.
- `scripts/fork/clone_alter_in_place_e2e.sh`: a view is altered in a clone whose overrides change the
  database, the user and the password of the sink. The definition keeps the overridden target, and
  nothing is written to the production one.

## Upstream status

Still present on upstream `main` on 2026-12-23 (read, not run). No issue searched or opened.
