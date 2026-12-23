# Altered connector properties were lost by a rescheduling

- **Kind**: upstream bug (a sink writes to its previous target again, a source reads its previous
  system again). Found by reading the code, while reviewing `ALTER ... CONNECTOR WITH` next to the
  in-place alterations.
- **Affected versions**: upstream `v3.1.2` and the fork up to OwlyWave 1.0.2 included.

## Symptom

1. `ALTER SINK s CONNECTOR WITH (...)` changes the target of a sink: its actors move to the new one.
2. The job is rescheduled without a recovery: `ALTER SINK s SET PARALLELISM`, a compute node that
   joins with an adaptive parallelism, or the end of a backfill that had its own parallelism.
3. The sink writes to the **previous** target, without any error, until the next recovery (or the
   next change of its rate limit), which loads the right properties from the catalog.

`ALTER SOURCE` and `ALTER CONNECTION` had the same defect. A job created with a snapshot backfill
had it without any rescheduling: its actors are built again at the end of the backfill.

## Cause

A rescheduling rebuilds all the actors of a fragment from the plan that the barrier worker holds in
memory. The change was written to the catalog and sent to the running actors, but not applied to
that plan. A change of rate limit did update it.

## Fix

`Command::ConnectorPropsChange` also updates the plans in memory, those of the jobs that are being
backfilled included (`ConnectorPropsChange::apply_to_nodes`), with the same rules as the catalog.
The secrets stay references there: only the running actors receive their values.

## Limits

The actors of a job created with a snapshot backfill do not receive the change before the end of
its backfill (upstream behaviour, unchanged): until then, its sink keeps writing to the previous
target. The new actors, at the end of the backfill, use the new properties.

## Workaround

`RECOVER` after the `ALTER` rebuilds every actor from the catalog, with the new properties. It
applies during a snapshot backfill, and, on the versions without this fix, after an `ALTER` or after
the rescheduling that follows it. Rows already written to the previous target stay there.

## Tests

`barrier/checkpoint/state.rs`, module `connector_props_tests`: a sink, then a source with a secret,
is changed then rescheduled, and the test reads the plan sent to the compute node for the new
actors.

## Upstream status

Still present on upstream `main` on 2026-12-23 (read, not run): the command does not update the plans
in memory. No issue searched or opened.
