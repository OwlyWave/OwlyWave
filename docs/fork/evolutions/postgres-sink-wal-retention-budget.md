# Budget of retained WAL for Postgres sinks

| | |
|---|---|
| Kind | feature (connector) |
| Branch | `fork/postgres-sink-wal-retention-budget` (continues `fork/postgres-sink-group`) |
| Status | candidate |
| Configuration | sink or `postgres` connection options `wal_retention.max_bytes` (`32GB`; `off` or `0` disables), `wal_retention.resume_bytes` (80 % of the maximum), `wal_retention.poll_interval` (`5s`) |
| Code | `src/connector/src/sink/postgres_wal_retention.rs` |

## Summary

The Postgres sinks that write into a database hold their writes while the replication slots of
the Postgres CDC sources of RisingWave on that same database retain more WAL than a budget given
in bytes, and write again once the retained WAL is back under a lower size. The other slots of
the server (other subscribers and consumers) are ignored. The budget is on by default (32GB) for
every decoupled Postgres sink, including the sinks created before it existed. While held, a sink stops reading its log store, which grows in the
storage of RisingWave: the rest of the streaming graph keeps checkpointing.

## Motivation

The database that the sinks write into can also be a CDC source of RisingWave: its logical
replication slot keeps the WAL from its `restart_lsn` on, so every byte that the sinks write stays
on disk until the CDC source confirms it. During a deployment, many sinks writing at full speed
fill the WAL volume of the database faster than the slot advances. A limit in time (a rate limit,
a delay) does not bound the volume; a limit in bytes on what Postgres itself reports does.

## What it does

```sql
CREATE CONNECTION pg_target WITH (
    type = 'postgres', host = '...', port = '5432', user = '...', password = '...',
    database = 'target', wal_retention.max_bytes = '20GB');

CREATE SINK s_f FROM f WITH (
    connector = 'postgres', connection = pg_target, table = 'f',
    type = 'upsert', primary_key = 'id');
```

- Only the slots of RisingWave count. Each Postgres CDC reader (a shared CDC source or a CDC
  table, Debezium or native engine) records its `slot.name` (the one given, or the
  `rw_cdc_<uuid>` that the frontend generates and stores in the catalog when none is given)
  with its upstream (`hostname`, `port`, `database.name`) and credentials, in a registry of the
  process, when it starts. The entry stays when the reader stops: a paused, failing or
  recovering source is the one whose slot retains the most. A slot dropped with its source is no
  longer in `pg_replication_slots` and counts for nothing.
- Same database: a slot counts for a target when its upstream is the same database of the same
  server. Host strings are not compared (aliases, addresses, a proxy): the monitor reads
  `SELECT system_identifier, current_database() FROM pg_control_system()` on the target, and on
  each upstream once, with the credentials of its source, and compares the two pairs. When the
  identity of an upstream can not be read (the attempt is repeated every minute, with a warning
  the first time), its slot counts only if its host (case ignored), port and database equal those
  of the sink. A physical standby has the identifier of its primary; its slots are not in the
  `pg_replication_slots` of the primary anyway.
- One monitor per target database (host, port, database) and per process, shared by every
  Postgres sink with a budget that writes into it, with or without a connection. Every
  `wal_retention.poll_interval`, on its own connection with the credentials of one of these
  sinks, it reads:

  ```sql
  SELECT slot_name, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, wal_status, safe_wal_size
  FROM pg_replication_slots
  WHERE restart_lsn IS NOT NULL AND database = current_database() AND slot_name::text = ANY($1)
  ORDER BY 2 DESC LIMIT 1
  ```

  where `$1` holds the names of the slots of RisingWave on the target. Without such a slot, the
  retained WAL is 0 and the budget never holds.
- No cost without CDC source: as long as no CDC slot of RisingWave has an upstream database of
  the name of the target (a scan of the registry of the process, in memory), the monitor opens no
  connection and runs no query; it connects when such a slot appears, and closes its connection
  when there is none. Since every Postgres sink has a budget by default, this keeps the sinks of
  databases without CDC source free of any extra connection; the cheap query alone would still
  cost one connection per target and per process, held forever.
- Hysteresis: the sinks hold when the retained WAL is above `wal_retention.max_bytes`, and write
  again when it is at or under `wal_retention.resume_bytes`. The changes of state are logged with
  the slot that retains the most, its `wal_status` and its `safe_wal_size`.
- A sink waits for the state "write" before it reads the next item of its log store: a held sink
  finishes the chunk it is writing, then reads nothing, commits nothing and truncates nothing.
- When several sinks of one database give different values, the smallest maximum, the smallest
  resume size and the shortest interval apply, as long as these sinks run.
- Fail open: when the retained WAL can not be read (missing privilege, connection failure, a
  timeout of 30 s), the monitor logs a warning (once per series of failures), counts the failure
  and lets the sinks write. A budget set explicitly that can not be measured at all is refused
  when the sink or the connection is created; the default budget is not checked at creation and
  fails open at run time (see below).
- The monitor stops with the last sink of its database in the process.

## Configuration

- `wal_retention.max_bytes`: the budget. A size in bytes, with an optional unit `B`, `kB`, `MB`,
  `GB` or `TB` (multiples of 1024, as in the settings of Postgres): `'21474836480'` or `'20GB'`.
  Default `32GB` (34359738368 bytes). `'off'` (case ignored) or `'0'` disables the budget of the
  sink; any other value that is not a size is refused.
- `wal_retention.resume_bytes`: same format, at most the maximum (the default one included).
  Default: 80 % of the maximum in force for the sink.
- `wal_retention.poll_interval`: `500ms`, `5s`, `1min`, `1h`, or seconds alone. At least 100 ms.
  Default `5s`.
- The three options are accepted in the sink and in its `postgres` connection; the value of the
  sink wins. With `off`, the two others are checked and ignored.
- The user of the sink must be able to read `pg_replication_slots` and call
  `pg_current_wal_lsn()` and `pg_control_system()` (all allowed to every user by default on
  Postgres 15 to 17; grant it `pg_monitor` where they are restricted).
- The budget needs a decoupled sink (`sink_decouple`, the default of the Postgres sink). With
  `SET sink_decouple = false`:
  - a budget set explicitly (`wal_retention.max_bytes` other than `off` / `0`, in the sink or its
    connection) is refused with
    ``"`wal_retention.max_bytes` requires sink_decouple to be enabled"``;
  - without option, the sink is created and the default budget does not apply: a notice to the
    session and an info log at creation, and an info log at each start of the sink (the compute
    node gives it `wal_retention.max_bytes = 'off'` when it builds the sink executor on an
    in-memory log store).
- Sinks created before the default existed: their catalog has no option, so the compute node
  gives them the default budget when it builds them (decoupled), or none (not decoupled): no
  migration and no change of catalog.

### Why the default fails open instead of refusing the sink

The default applies to every Postgres sink, which did not ask for it: refusing a `CREATE SINK`
or a `CREATE CONNECTION` because the role can not read `pg_replication_slots`, or because the
upstream of a CDC source can not be identified, would break sinks that work today for a feature
the user did not request. So the default is never checked at creation; at run time an
unreadable measure is a warning (once per series of failures) and the metric
`postgres_sink_wal_retention_poll_failures`, and the sinks write. A budget set explicitly is
still checked at creation (the target queries): whoever sets it expects it to work, and a silent
budget that never holds would be worse than an error. Run time failures of an explicit budget
fail open too, for the same reason as before (a fault of the measure must not stop the sinks for
good).

### Why refuse an explicit budget on a sink that is not decoupled, rather than decouple it

Without a log store, the sink executor writes in the path of the barriers: a held sink would
stop the barriers, hence the checkpoints of every streaming job, for as long as the WAL stays
above the budget, which is the stall the feature must not cause. Decoupling the sink anyway would
silently override a setting that the user chose explicitly (`sink_decouple` is on by default for
the Postgres sink, so a non-decoupled sink is always a deliberate choice), and would change other
behavior of the sink (latency of delivery, storage used by its log store) without saying so. The
refusal, with the hint `SET sink_decouple = true`, is explicit and changes nothing behind the
user's back; it is the rule already applied to `sink_order = 'last'`, which waits in the same
place for the same reason.

## Metrics

On the compute node (and the standalone process), label `target` = `host:port/database`:

| Metric | Type | Meaning |
|---|---|---|
| `postgres_sink_wal_retained_bytes` | gauge | WAL retained by the slots of RisingWave on the target, at the last successful read |
| `postgres_sink_wal_retention_slots` | gauge | number of slots of RisingWave counted for the target |
| `postgres_sink_wal_retention_max_bytes` | gauge | budget in force (smallest maximum of the sinks) |
| `postgres_sink_wal_retention_held` | gauge | 1 while the sinks of the target hold their writes |
| `postgres_sink_wal_retention_held_milliseconds` | counter | time spent held |
| `postgres_sink_wal_retention_poll_failures` | counter | failed reads (the sinks then write) |

The size of the log store of a held sink shows in the usual log store metrics
(`log_store_latest_write_epoch` against `log_store_latest_read_epoch`).

## The CDC slot when only other tables change

The question: does the Postgres CDC source of RisingWave advance its slot when the WAL only
holds changes to tables that it does not capture (here, the writes of the sinks)?

Yes, but only once per heartbeat interval, `debezium.heartbeat.interval.ms`, whose upstream
default is 300000 ms (5 minutes) with both engines:

- Debezium engine (`postgres.properties`): `pgoutput` of Postgres 15 and later sends nothing for a
  transaction that touches no table of the publication, so the offset of the source does not move
  with the writes of the sinks. Every heartbeat interval without messages, Debezium runs the
  `heartbeat.action.query` (`pg_logical_emit_message(true, 'heartbeat', ...)`, a transactional
  logical message that `pgoutput` forwards since Postgres 14 with `messages = true`); its arrival
  moves the offset to the current end of the WAL and emits a heartbeat. RisingWave commits this
  offset to Debezium after the next checkpoint (`WaitCheckpointTask::CommitCdcOffset`), which
  marks it processed in the embedded engine; the engine confirms it to the slot (`flushLsn`) at
  its next offset flush. The engine only considers a flush when RisingWave commits an offset (after
  a change or a heartbeat has moved it), and flushes then if `offset.flush.interval.ms` has elapsed
  since the previous flush: a lone change is confirmed at the next change or heartbeat. Upstream, this interval is 60 s,
  written without placeholder in `debezium.properties`, and the `debezium.*` options of a source
  are only added when absent (`putIfAbsent`), so a source could not lower it. Observed locally
  and in CI with the upstream defaults: the slot moved about 65 s after a change of a captured
  table.
- Native engine (`cdc.engine = 'native'`): it learns the current end of the WAL from the
  keepalives of the server (requested every 10 s) and emits a heartbeat with it at most once per
  `debezium.heartbeat.interval.ms`; the position is confirmed to the slot right after the next
  checkpoint (no flush delay).

The `restart_lsn` then follows the confirmed position at the next `xl_running_xacts` record, and
stays behind any transaction that was running at that point.

### New defaults: `fork/cdc-slot-advance-defaults`

The branch `fork/cdc-slot-advance-defaults` (continues `fork/pg-cdc-native-engine`, whose
native engine holds the default heartbeat) changes the two delays:

| Option of the CDC source | Engines | Upstream default | Fork default |
|---|---|---|---|
| `debezium.heartbeat.interval.ms` | Postgres, Debezium and native | 300000 (5 min) | 60000 (60 s) |
| `debezium.offset.flush.interval.ms` | every Debezium source (Postgres, MySQL, SQL Server, MongoDB) | 60000, not settable | 30000 (30 s), settable per source |

- `offset.flush.interval.ms` is now `${debezium.offset.flush.interval.ms:-30000}` in
  `debezium.properties`: the placeholder takes the value of the source, which therefore wins
  (the same mechanism as the heartbeat; the `putIfAbsent` that adds the other `debezium.*`
  options is unchanged, so no other option changes behavior).
- Behavior change: without option, a Debezium source may confirm its position to its slot every
  30 s instead of every 60 s (at the first offset commit after that interval), and a Postgres source with idle captured tables
  moves its slot every 60 s instead of every 5 minutes. The cost is one tiny transactional WAL
  message per minute per Debezium Postgres source (the heartbeat action query) and nothing for
  the native engine; the heartbeat needs no other object or privilege on the upstream
  (`pg_logical_emit_message` is executable by every user, the native engine only reads
  keepalives). It works for shared CDC sources and for CDC tables with the Debezium engine (both
  read `postgres.properties`); the native engine only exists for shared sources.
- The native engine has no offset flush: it confirms right after the checkpoint, so only its
  heartbeat default changes.
- With the new defaults, the slot of a source whose captured tables are idle lags by at most
  about 60 s (native) or 120 s (Debezium) plus a checkpoint. Debezium commits the heartbeat in
  two steps one checkpoint apart (the heartbeat record carries the position reached before the
  heartbeat message, the message itself follows); the flush happens at the first step, and the
  second falls within the 30 s flush interval, so the slot reaches the heartbeat's own position
  only at the next heartbeat. Observed locally: native slot moved 55 s after the writes, Debezium
  slot 115 s after. Lower values remain a setting of the
  source, for instance `debezium.heartbeat.interval.ms = '10000'` and
  `debezium.offset.flush.interval.ms = '5000'`.
- Test: `e2e_test/streaming/cdc_slot_advance.slt`: with `debezium.offset.flush.interval.ms = '1000'`
  and changes every second, the slot confirms a captured change within about a second (instead of
  about 65 s); without any option,
  the slots of a Debezium and of a native source move after writes to a table that no source
  captures within the window of the new defaults.

With the budget above, a lagging slot holds the sinks instead of filling the disk; with these
defaults it rarely needs to.

## Correctness / safety argument

- A held sink only stops reading its log store: no row is dropped, the log store keeps them in
  the storage of RisingWave, and the sink writes them in order once the budget allows it. The
  guarantee of the Postgres sink is unchanged (at least once; exactly once in the absence of a
  connection failure during a commit).
- The barriers do not depend on the reader of a decoupled log store; an explicit budget on a
  non-decoupled sink is refused, and the default one is turned off for it by the compute node,
  also for sinks created before the default: holding never stops the checkpoints of the graph.
- The monitor fails open: a fault of the measure can not stop the sinks for good.
- Sinks of a group with `sink_order = 'last'`: they write into the same database, so they are held
  together; a `last` sink keeps waiting for the others as before.

## Status and versions

Candidate on `fork/postgres-sink-wal-retention-budget`.

## Tests

- Unit tests (`postgres_wal_retention.rs`): parsing of sizes and durations, defaults and refusals
  of the options, the hysteresis, the smallest values of several sinks, one shared monitor and
  state per target database (a new monitor once the last member is gone), fail open with a
  failure counted, the choice of the slots of RisingWave for a target (same identity under
  another host name counts, another server behind the same address or another database does
  not, unknown identity falls back to host, port and database, no slot counts nothing), the
  registry of the CDC slots, the default (32GB, resume at 80 %, other options applied to it),
  `off` / `0` in any case or unit, which values count as an explicit budget, and no connection
  (no failure counted) without a CDC slot on the database of the target.
- `e2e_test/streaming/sink_group/wal_retention.slt`: refused options (a resume size above the
  default maximum, a value that is neither a size nor `off`) and a refused explicit budget on a
  non-decoupled sink; a non-decoupled sink without option is created and is never held; a sink
  without option gets the default (metric 34359738368) and then shares the smallest budget of the
  others; a sink with `off` is never held; three sinks of one database (one through a connection,
  one with its own values, one with the default) share a budget of 16MB;
  a foreign logical slot that nobody consumes, lagging by 25MB, does not hold them; a shared CDC
  source of RisingWave on the same database, reached as `127.0.0.1` while the sinks use
  `localhost`, is counted (metric), and 25MB of writes to a table that it does not capture make
  its slot lag past the budget (its heartbeat is 5 minutes away): the sinks hold (metric), while
  `FLUSH` returns and a materialized view sees the new rows and updates; nothing reaches Postgres
  while held; a change of the captured table moves the slot and the sinks write again although
  the foreign slot lags by more than the budget; every row arrives exactly once (an append-only
  target without key counts duplicates) with the final values, and the time held is counted.

## Limits and risks

- Only the slots of RisingWave are watched: a foreign slot that fills the WAL volume does not hold
  the sinks (by design; watch it with the usual Postgres monitoring).
- The registry of the CDC slots is local to the process: in `risingwave standalone`, the
  deployment of the fork, it sees every CDC source. In a cluster of several compute nodes, a sink
  only sees the CDC sources whose readers ran on its own compute node since it started; a source
  read on another node does not count there. Reading the slots from the catalog of the meta node
  would lift this limit (there is no such call for a compute node today).
- After a restart of the process, a slot counts once the reader of its source has started again
  (both are rebuilt by the same recovery). A slot left behind by a dropped source still counts
  while it exists in Postgres, if its source ran in the process since its start.
- A held sink does not truncate its log store, which grows in the storage of RisingWave for the
  duration of the hold.
- The budget is read every poll interval: the sinks overshoot it by what they write during one
  interval, and a held sink finishes the chunk it is writing.
- The monitors of several compute nodes read the same server independently; each holds the sinks
  of its own process.

## Upstream relation

Not proposed upstream. Upstream v3.1.2 has no back-pressure of a sink on the state of its target.
