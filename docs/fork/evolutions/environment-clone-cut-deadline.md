# Deadline of the fence and of the sink pause of a clone cut

| | |
|---|---|
| Kind | operations |
| Branch | `work/clone-cut-deadline` |
| Status | candidate |
| Configuration | source option `cdc.fence.deadline` (none), `ALTER SINK ... SET SINK_RATE_LIMIT = n UNTIL '<timestamptz>'`, `rw_catalog.rw_cdc_fence_status`, columns `rate_limit_deadline` and `rate_limit_expired` of `rw_catalog.rw_sink_pause_status`, `scripts/fork/clone_cut.py --deadline-seconds` |

## Summary

The [cut of an environment clone](environment-clone-cut.md) pauses the read sinks
(`SINK_RATE_LIMIT = 0`) and fences the Postgres CDC sources (`cdc.fence.lsn`). Both are catalog
state: if the orchestrator of the cut dies in the middle (crash, loss of its host or of its
connection), the sources stay held and the sinks stay paused, even across a restart of the
cluster. This change bounds both with a deadline: at the deadline, the meta node lifts the fence
and gives the sink its rate limit of before by itself, and records the expiry in the catalog, so
that the orchestrator, when it comes back, or the check that follows the backup, knows that the
cut is invalid. Without a deadline nothing changes.

## Usage

```sql
-- Pause a sink until a deadline (the time zone is required).
ALTER SINK read_a SET SINK_RATE_LIMIT = 0 UNTIL '2026-12-17 10:05:00+00:00';

-- Fence a source, with a deadline set in the same statement as the fence.
ALTER SOURCE pg_src CONNECTOR WITH (
    cdc.fence.lsn = '16/B374D848',
    cdc.fence.deadline = '2026-12-17 10:05:00+00:00'
);

-- What the orchestrator checks.
SELECT sink_name, quiesced, rate_limit_deadline, rate_limit_expired
FROM rw_catalog.rw_sink_pause_status;
SELECT source_name, fence_lsn, fence_deadline, expired_fence_lsn
FROM rw_catalog.rw_cdc_fence_status;
```

`scripts/fork/clone_cut.py --deadline-seconds N` (`freeze` and `cut`) sets the same deadline,
N seconds after the start of the freeze, on every pause and every fence of the cut, and keeps it
in its state file.

### Sink

- `UNTIL '<timestamptz>'` is accepted after `ALTER SINK ... SET SINK_RATE_LIMIT = n` only (any
  `n`, `DEFAULT` included). Elsewhere (`ALTER TABLE`, `ALTER SOURCE`, `ALTER FRAGMENT`, other
  rate limits) it is refused.
- The meta node stores the deadline and the rate limit to restore next to the rate limit, in the
  sink node of the fragment (`SinkNode.rate_limit_deadline`). The rate limit to restore is the one
  the sink had before the statement, or, when a temporary rate limit is already pending, the one
  that this pending one restores: pausing twice still restores the rate of before the first pause.
- At the deadline, the meta node sets the rate limit to restore and marks the deadline `expired`.
  `rw_sink_pause_status.rate_limit_deadline` shows the deadline (also after it expired) and
  `rate_limit_expired` the expiry; `rw_rate_limit` shows the rate limit as usual.
- Any other change of the rate limit (`ALTER SINK ... SET SINK_RATE_LIMIT` without `UNTIL`,
  `ALTER FRAGMENT`, `risectl throttle`, `restore-meta --clone-overrides`) removes the deadline and
  its expiry.

### Fence

- `cdc.fence.deadline` must be set in the same `ALTER SOURCE` as a non-empty `cdc.fence.lsn`;
  the frontend stores it in a single spelling (`2026-12-17 10:05:00+00:00`).
- Any change of `cdc.fence.lsn` (a new fence or the lift) removes the deadline and the expiry of
  the previous fence, unless they are given again. The meta node applies this rule to every way of
  changing the properties of a source (SQL, `risectl`, `restore-meta --clone-overrides`): a clone
  restored from the backup of a cut, whose overrides set `cdc.fence.lsn = L`, never inherits the
  deadline of the cut of its parent, which would have passed by then.
- `cdc.fence.expired` is set by the meta node only: it is refused in `ALTER SOURCE`.
- At the deadline, the meta node applies `cdc.fence.lsn = ''` and `cdc.fence.expired = <the
  fence>`, keeping `cdc.fence.deadline`. `rw_cdc_fence_status` shows one row per Postgres CDC
  source of the current database: `fence_lsn` (NULL when not fenced), `fence_deadline`,
  `expired_fence_lsn`.
- The Debezium engine still refuses the fence, and with it its deadline.

## Design

### Who applies the deadline: the meta node

A worker of the meta node (`src/meta/src/stream/cut_deadline.rs`) applies the deadlines:

1. it reads the catalog: the sources with a fence and a deadline, and the sink nodes with a
   pending temporary rate limit;
2. under the write lock of the catalog, in one transaction, it re-reads and updates every
   expired one, exactly as the corresponding statement would (`apply_source_props_in_txn`, the
   same fragment update as `ALTER SINK ... SET SINK_RATE_LIMIT`), and notifies the frontends;
3. it sends the barrier command of that statement: `ConnectorPropsChange` for a source (the
   reader is rebuilt from the offset of the source, see the lift in
   [the cut](environment-clone-cut.md#the-cdc-fence-cdcfencelsn)), `Throttle` for a sink;
4. it sleeps until the earliest pending deadline, at most 60 s, and wakes up at once when a
   deadline is set (`ALTER SINK ... UNTIL`, `ALTER SOURCE ... cdc.fence.deadline`).

The worker starts with the meta node and scans the catalog right away: a deadline that passed
while the cluster was down, or during a change of leader, is applied at the next start. A
recovery does not stop the worker; a failed barrier command after the catalog update is covered
by the recovery that follows, which rebuilds the actors from the updated catalog.

The reader of the CDC source and the sink executor do not know about the deadlines. This keeps a
single implementation of the lift and of the resume, with the semantics already proven for the
manual ones, the exactness of the fence included: an expired fence is a lifted fence, nothing
more. It also follows the selective barriers rules unchanged: the expiry goes through the same
command barriers as the statements, which reach every actor concerned.

The write lock and the re-read make the expiry atomic with respect to a concurrent statement:
a fence set again or a sink paused again in the meantime is never lifted by an old deadline.
The barrier commands keep the order of the catalog updates: the worker, a change of the rate limit
of a sink (`ALTER SINK ... SET SINK_RATE_LIMIT`, `ALTER FRAGMENT`, `risectl throttle`) and a change
of the properties of a source each hold one lock of the meta node from their catalog update to the
end of their barrier command, and a statement that sets a deadline wakes the worker only once its
own command is done. Without this, a deadline already past (or a statement concurrent with an
expiry) could reach the actors after the expiry, leaving a sink paused or a source fenced while
the catalog says resumed, until the next recovery.

### Clock: the wall clock of the meta node

The deadline is an absolute time (a timestamp with time zone), compared with the wall clock of
the meta node leader.

- **Meta rather than compute.** A compute-side deadline would expire each source and each sink
  against the clock of the node that runs it: with clocks that differ, one source of a cut could
  resume while another still holds, and a recovery could move an actor to a node whose clock is
  behind. On the meta node there is one clock for the whole cut and the expiry is a single
  catalog transaction.
- **Wall clock rather than epoch physical time.** The epochs are derived from the same wall
  clock of the meta node, so the two agree to within a barrier interval. Reading the wall clock
  directly works even when no barrier flows (a stuck cluster is exactly when the safety net
  matters, and the worker must apply a deadline that passed while the cluster was down as soon as
  it starts), and needs no hook in the barrier loop.
- **Clocks that differ.** The orchestrator computes the deadline with its own clock
  (`clone_cut.py` uses the clock of its host). A difference between its clock and the clock of
  the meta node only moves the moment of the expiry, it never makes a wrong cut: an early expiry
  is detected by the checks below and the cut is retried; a late one holds longer, as without
  deadline. Choose the deadline well beyond the budget of the cut (`ckpt + marge`) plus the
  expected clock difference (NTP: milliseconds), e.g. one minute. A change of the meta leader uses
  the clock of the new leader, with the same argument.

### How the orchestrator detects an expiry

An expiry is written to the catalog before the barrier that resumes the sink or the source, so
any data that passes the cut because of an expiry comes after the catalog says so. The
`fence` step of `clone_cut.py` therefore fails with "the deadline of the cut ... passed":

- before fencing at `L`, if a pause or a hold of the freeze already expired;
- while it waits for the sources to reach `L`;
- after `BACKUP`, together with the existing re-check (sources still at `L`, sinks still
  quiesced). A backup taken after an expiry is thus never presented as a backup at `L`, even when
  the sources did not move (idle upstream tables) or the sinks had nothing to write.

The check reads `rw_cdc_fence_status.expired_fence_lsn` and
`rw_sink_pause_status.rate_limit_expired`. An orchestrator that comes back after a crash runs its
usual idempotent thaw (G3); the thaw removes the deadlines and the expiry marks
(`cdc.fence.lsn = ''`, `SINK_RATE_LIMIT = <previous>`).

## Tests

- Unit tests: `fence::tests::test_fence_deadline` (parsing, the time zone is required) and
  `test_fence_is_alterable`; parser test of `UNTIL`.
- `e2e_test/streaming/sink_rate_limit_deadline.slt` (streaming step of the validation workflow):
  refusals, a pending pause kept across a recovery, the rate limit of before kept when pausing
  twice, a pause that expires across a recovery and gives back the rate limit of before on the
  actors, a deadline already past, and the removal of the deadline by a plain `SET`.
- `e2e_test/source_inline/cdc/postgres/postgres_native_engine_fence_deadline.slt` (step
  `cdc-postgres`): refusals, a fence held across a recovery, a fence that expires across a
  recovery (the source reads again, `expired_fence_lsn` is set), a new fence without deadline that
  removes the deadline and the expiry, and `clone_cut.py --deadline-seconds` abandoned after
  `freeze`: the source and the sink resume by themselves and `fence` refuses to go on.

- `scripts/fork/clone_meta_backends_e2e.sh` (job `clone-meta-backends`, on a Postgres and on a
  MySQL meta store, the clone running with two meta nodes): a pause whose deadline passes while
  every process is down (killed) is expired by the meta node at its start; a pause whose deadline
  passes after the leader meta node is killed is expired by the new leader. In both cases the rate
  limit of before is back on the actors (`paused_actor_count = 0`).
- `scripts/fork/clone_env_e2e.sh` (job `clone-env`): the cut runs with `--deadline-seconds`;
  production keeps no deadline after the thaw, and the clone, restored from the backup of the cut,
  inherits neither the deadline of the fence nor those of the pauses: once they passed, it still
  holds at the cut and its sinks stay paused until `finish`.

## Limits

- The expiry happens at most about one second after the deadline (the worker is woken up at the
  earliest deadline), plus the time of the barrier command.
- The `keep` policy of `clone_env.py` leaves the sinks of the clone as in the backup: a sink paused
  with a deadline by the cut of the parent would resume on the clone at the deadline. The other
  policies set the rate limit of every sink of the clone, which removes the deadline.
- Two concurrent statements on the same source or sink (without the worker) keep the upstream
  behaviour: their barrier commands may reach the actors in the other order than their catalog
  updates, until the next recovery. Only the expiry is ordered with the statements.
