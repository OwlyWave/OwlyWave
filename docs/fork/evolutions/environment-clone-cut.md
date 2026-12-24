# Cut of an environment clone on the production cluster

| | |
|---|---|
| Kind | operations |
| Branch | `work/env-clone-cut` |
| Status | candidate |
| Configuration | source option `cdc.fence.lsn` (none), `rw_catalog.rw_sink_pause_status`, `risectl hummock next-object-id`, `scripts/fork/clone_cut.py` |

## Summary

A clone of a Neon + RisingWave environment needs a backup of RisingWave whose state matches one
position `L` of the upstream Postgres. `L` is the position returned when a new logical
replication slot (`clone_feed`) is created on the production database. Neon branches at `L`, and
`clone_feed` carries everything committed after `L`. This change provides the cut at `L` on the
running production cluster. The sinks and the CDC sources pause for a few seconds; queries keep
being served.

## Sequence

1. **Pause the read sinks** (`ALTER SINK ... SET SINK_RATE_LIMIT = 0`). Wait until
   `rw_catalog.rw_sink_pause_status.quiesced` is true for each of them. A quiesced sink has
   applied the pause on every actor, and every writer is waiting for its next item, so everything
   it received has been written. Its pending output stays in its log store, which is part of the
   backup. Only decoupled sinks qualify (`decoupled = true`). A paused sink that is not decoupled
   blocks its upstream and the checkpoints once its buffer is full: `ALTER SINK` raises a notice,
   and the cut refuses such a sink. Sinks into tables have no rate limit (already refused by
   `ALTER SINK`) and do not appear in the table. The cut assumes upsert sinks: the clone may
   write again a few rows that the production had already written before `L`.
2. **Hold the Postgres CDC sources**: `ALTER SOURCE src CONNECTOR WITH (cdc.fence.lsn = '0/0')`.
   Each source stops where it is. Without this step, a source would already be past `L` by the
   time the fence at `L` is set, because sources read close to live.
3. **Create the slot** on the upstream database:
   `SELECT lsn FROM pg_create_logical_replication_slot('clone_feed', 'pgoutput')`. The returned
   LSN is `L`. The call waits for the transactions already open upstream to finish.
4. **Fence at `L`**: `ALTER SOURCE src CONNECTOR WITH (cdc.fence.lsn = 'L')`. Wait until the
   committed offset of every source has `lsn_commit = L` (read from the state table of the source).
   An offset above `L` means the source passed `L`: the cut fails.
5. **`FLUSH`, then `BACKUP`**: record the backup id. With `risectl hummock next-object-id`,
   also record the object id floor for `restore-meta --as-clone --clone-base-object-id-floor`.
   Also protect the backup against deletion on behalf of the clone
   (`risectl meta protect-meta-snapshot`, holder `--clone-name`): production then refuses to
   delete it until `clone_cut.py release` ([backup protection](environment-clone-backup-protection.md)).
6. **Lift the fences** (`cdc.fence.lsn = ''`) and give each sink back its previous rate limit
   (`DEFAULT` when it had none).

`scripts/fork/clone_cut.py` runs this sequence:

```bash
# all in one, creating the slot itself (on failure: thaw and drop the slot)
scripts/fork/clone_cut.py cut --state cut.json --sinks read_a,read_b --sources pg_src \
    --create-slot-dsn 'host=... dbname=app user=...' --slot-name clone_feed \
    --risectl 'risingwave risectl' \
    --clone-name clone-a                    # with RW_META_ADDR: object id floor, protection
# or step by step, the operator creating the slot between freeze and fence
scripts/fork/clone_cut.py freeze --state cut.json --sinks read_a,read_b --sources pg_src
scripts/fork/clone_cut.py fence  --state cut.json --lsn 16/B374D848 \
    --risectl 'risingwave risectl' --clone-name clone-a
scripts/fork/clone_cut.py thaw   --state cut.json    # also the way back after any failure
# once the clone has detached its base layer and restarted, or has been deleted
scripts/fork/clone_cut.py release --state cut.json --risectl 'risingwave risectl'
```

RisingWave connection: `--rw-host`, `--rw-port`, `--rw-user`, `--rw-password`, `--rw-database`.
The state file, also printed as JSON, is the input of the clone-side tool:

```json
{
  "phase": "cut",
  "paused_sinks": [{"name": "read_a", "id": 12, "previous_rate_limit": null}],
  "sources": [{"name": "pg_src", "id": 7, "lsn_commit": "16/B374D848"}],
  "slot": {"name": "clone_feed", "lsn": "16/B374D848"},
  "cut_lsn": "16/B374D848",
  "backup_id": 42,
  "protection": {"holder": "clone-a", "released": false},
  "object_id_floor": 123456
}
```

The catalog in the backup still has `cdc.fence.lsn = L` on every source. A restored clone
therefore reads nothing beyond `L` until its tool switches the sources to the branch:
`hostname`, `slot.name`, `cdc.resume.cut.lsn` = the LSN of the slot created on the branch, and
`cdc.fence.lsn = ''`.

With `--deadline-seconds N`, the pauses and the fences carry a deadline: if the script dies in
the middle of the cut, the meta node resumes the sinks and lifts the fences by itself, and the
`fence` step refuses a cut whose deadline passed. See
[the deadline of the fence and of the sink pause](environment-clone-cut-deadline.md).

## The CDC fence (`cdc.fence.lsn`)

Only the native engine supports the fence (`cdc.engine = 'native'`). `ALTER SOURCE` and the
Debezium reader refuse it on any other engine. The full semantics are documented in
`src/connector/src/source/cdc/native/fence.rs`:

- The reader emits a transaction only if its commit record starts before the fence (`final_lsn`
  of `BEGIN`). A new slot uses the same rule to decide which transactions it streams, so no
  transaction ends up in both the source and the slot, or in neither.
- The reader holds as soon as it knows that every transaction before the fence has been emitted:
  on the first `BEGIN` at or after the fence, on a keepalive with `wal_end >= fence` outside a
  transaction (idle tables), or at start when its offset is already at or after the fence. It then
  stops reading the stream, keeps sending status updates (the connection stays up), moves its
  commit position to the fence, and persists it right away with a heartbeat. The idle advance never
  goes beyond the fence.
- Lifting or moving the fence rebuilds the reader from the offset (`ConnectorPropsChange`
  barrier). At `lsn_commit = L`, Postgres streams again exactly the transactions whose commit
  record starts at or after `L`. Nothing is lost or emitted twice. The slot is only confirmed up
  to committed offsets, never beyond `L`, so the resume guard is satisfied.
- A source holding inside a partially emitted transaction keeps its position inside that
  transaction.

## Sink pause status (`rw_catalog.rw_sink_pause_status`)

One row per sink of the current database (sinks into tables excluded): `decoupled`,
`actor_count` (from meta), `reported_actor_count`, `paused_actor_count`, `idle_actor_count`, and
`quiesced`. The compute nodes report their sink actors through the new monitor RPC
`GetSinkPauseStatus`, read from the rate-limited log reader of each actor
(`LogReaderPauseState`). A node that does not answer fails the query rather than report a partial
state. `idle` means the writer is waiting for its next item while paused. This makes it safe
for sinks that write each item before asking for the next one, such as the Postgres sink. Sinks
whose writes complete asynchronously (Kafka, ...) may still have deliveries in flight. A `last`
sink of a [Postgres sink group](postgres-sink-group.md) waits for the other sinks of its group,
so pause the whole group.

## Cut while a view is altered in place

A backup is the image that a crash of the meta node would leave: the first recovery of the clone
resolves an alteration in progress (`alter_in_place`) as the recovery of the source cluster would.

- While the shadow is built, or before the finish barrier is committed: the clone keeps the old
  definition and drops the shadow.
- After the finish barrier, before the commit of the catalog: the clone finishes the alteration.
  The sinks that it rebuilds keep the properties, the secrets and the rate limit written in the
  catalog by the overrides of the restore, not those planned on the source cluster.

On the source cluster, `ALTER SINK` (properties, `SINK_RATE_LIMIT` with or without `UNTIL`) and the
expiry of a deadline wait for the end of a switch-over that rebuilds sinks. The other changes of
connector properties and of rate limits, the CDC fence included, wait for the end of any
switch-over (`stream/fragment_node_lock.rs`). Nothing is committed
during the switch epoch, so a cut waits for its end: choose deadlines longer than it, or do not
cut during an alteration.

## Tests

- Unit tests: `translator::tests::test_fence_*` (between transactions, keepalive, start, partially
  emitted transaction, lifting), `fence::tests`, `log_store::tests::test_rate_limited_reader_pause_state`,
  `sink_pause_status::tests`.
- `e2e_test/source_inline/cdc/postgres/postgres_native_engine_clone_cut.slt` (step
  `cdc-postgres` of the validation workflow). An upstream writer commits 5000 one-row transactions.
  During the writes, the test refuses a sink that is not decoupled, freezes, creates a
  `test_decoding` slot, fences and backs up. While the fence holds (the writer finishes), RisingWave
  has exactly ids `1..M` and the slot exactly `M+1..5000`. The test then thaws and checks that all
  5000 rows arrive and that the sink writes what it kept while paused.

## Limits

- No new CDC table (backfill) during the cut. Tables created from a shared source read the
  upstream directly during their backfill.
- Duplicates are not visible on primary-key tables. Exactly-once delivery after the lift is
  covered by the unit tests of the restart position and by the row counts of the e2e test.
