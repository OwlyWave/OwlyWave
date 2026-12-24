# Clone of a Neon + RisingWave environment: the clone side

| | |
|---|---|
| Kind | operations |
| Branch | `work/env-clone-tool` |
| Status | candidate |
| Configuration | `risectl meta restore-meta --clone-overrides <file>`, `--clone-overrides-template`, source option `scan.resume.require.saved.offset` (none), `scripts/fork/clone_env.py` |

## Summary

The [cut](environment-clone-cut.md) leaves a backup of the production RisingWave whose state
matches the position `L` of the slot `clone_feed` of the production database. `clone_env.py`
turns it into a running clone: a branch of the database at `L` (Neon API), the slot `rw_clone` on
the branch, a RisingWave cluster restored from the backup with copy-on-write storage
(`restore-meta --as-clone`), its CDC sources reading the branch, its sinks redirected to the
branch, paused or kept, and optionally the branch following production by logical replication. The
design (in French) is [clone-neon-risingwave](../clone-neon-risingwave.md).

## Isolation of the clone from production

The catalog of the backup points to production: the CDC sources to the production database and
its slot, the sinks to the production targets. Unless it was
[decided otherwise](#a-decision-for-each-external-object), the clone must not connect to them, not
even once.

`pause_on_next_bootstrap` is **not** enough. At startup the meta node builds a split enumerator for
every source (`SourceManager::new` lists every source); for a Postgres CDC source of the native
engine, building it runs `validate_postgres_source`, which connects to the database of the source
and may create or alter its publication. The compute nodes build the source readers and the sink
writers (the Postgres sink connects to its target) whatever the pause. A pause only stops the data
flow, and the `ALTER` that would fix the properties can only run once the cluster is up.

So the properties are rewritten **offline, in the restored meta store, before the first start**:
`risectl meta restore-meta ... --clone-overrides <file.json>`. The rewrite uses the code of
`ALTER SOURCE/SINK ... CONNECTOR WITH` (extracted into `apply_source_props_in_txn` and
`apply_sink_props_in_txn` in `src/meta/src/controller/streaming_job.rs`): catalog row,
`definition`, secret dependencies (a property held by a secret becomes plaintext), source nodes of
the fragments, and also the connection properties of the CDC tables created from the source
(`StreamCdcScan`, read during a backfill), which `ALTER SOURCE` does not touch. A `CONNECTION` is
rewritten with every copy of its options. There is no
restriction to the properties alterable on the fly (offline, nothing is running). The whole
rewrite is one transaction, after the restore of the snapshot. The restore never reads the value of a
secret (`ConnectorProperties::check_without_secrets`): neither `risectl` nor the meta node that restores at
its first start has a secret manager at that point.

```json
{
  "sources": {"public.pg_src": {"hostname": "branch-host", "port": "5432", "username": "u",
                                "password": "p", "slot.name": "rw_clone",
                                "cdc.resume.cut.lsn": "16/B3750000", "cdc.fence.lsn": "16/B374D848"}},
  "sinks": {"public.read_sink": {"properties": {"host": "branch-host"}, "rate_limit": 0},
            "public.fact_sink": {"rate_limit": 0}},
  "require_all_postgres_cdc_sources": true,
  "pause_unlisted_sinks": true
}
```

- Names: `name` (schema `public`), `schema.name` or `database.schema.name`.
- `require_all_postgres_cdc_sources`: also refuses a `postgres-cdc` source that is not listed when the
  restore is not one of a clone. A clone always does.
- `pause_unlisted_sinks`: every other sink gets `SINK_RATE_LIMIT = 0` (sinks into tables
  excepted); the restore is refused, with the list, if some are not decoupled (they cannot be paused).
- `format_encode` (of a source or of a sink): its [schema registry](#schema-registries).
- Unknown keys are refused, so a typo cannot silently keep production. The restore prints one
  `clone override:` line per object, changed or kept, with the names of the properties, never their
  values.

The workers of the parent are removed from the restored meta store (`restore-meta --as-clone`):
otherwise the meta node of the clone contacts the parent's compute nodes at their recorded
addresses at its first start, takes over their control stream and sends the running parent into
recovery (found by the end-to-end check with both clusters running).

`database.name` is not overridden by the tool: a Neon branch keeps the database names. Network
isolation (Neon IP allow list of production without the clone hosts) remains the defence in depth
against a mistake in the overrides.

## A decision for each external object

A clone may stay on the sources and the sinks of its parent, or leave them. This is decided **before
its first start**, never after:

- a source cannot be moved later without reading it all again;
- a sink that writes into the systems of the parent by mistake is a real damage.

So `restore-meta --as-clone` (and the [bootstrap](environment-clone-bootstrap.md), which uses the
same code) needs a decision for every external source, table with a connector, sink and
`CONNECTION`. If one is missing, the restore is refused **before anything is written**, in the
storage or in the meta store, also when no file is given. The error lists every such object at once,
with its present address (never its credentials), what it would do to the parent, and the line to
add to the file.

### The file

Print it from a backup, then replace each empty decision:

```bash
risectl meta restore-meta --clone-overrides-template --meta-snapshot-id 12 \
    --backup-storage-url s3://parent-bucket --backup-storage-directory backup \
    --hummock-storage-url memory
# or, with the state file of a cut:
scripts/fork/clone_env.py template --cut-state cut.json --risectl 'risingwave risectl' \
    --restore-args '--backup-storage-url ... --backup-storage-directory ... --hummock-storage-url memory'
```

```json
{
  "objects_of_the_parent": {
    "connection public.pg_conn": "postgres, host = prod, port = 5432, database = app",
    "sink public.facts": "postgres, host = prod, port = 5432, database = app, table = facts",
    "sink public.reads": "postgres, host = prod, port = 5432, database = app, table = reads",
    "source public.orders": "kafka, properties.bootstrap.server = prod:9092, topic = orders; if it is kept, it only reads, ..."
  },
  "sources": {"public.orders": "keep"},
  "sinks": {"public.facts": "pause", "public.reads": ""},
  "connections": {"public.pg_conn": {"host": "clone-host", "password": "p"}},
  "keep_unlisted_sources": false,
  "pause_unlisted_sinks": false
}
```

| Decision | For | Effect |
|---|---|---|
| `""` | all | Not decided: the restore is refused. |
| `"keep"` | all | The object stays where it is. A kept sink writes into the target of the parent. |
| `"pause"` | sinks | The sink stays on the target of the parent and writes nothing until it is resumed. Decoupled sinks only. |
| an object with options | all | The object goes to the address given. New credentials alone are not an address. |

- A source or a sink created on a redirected `CONNECTION` follows it: no other decision is needed
  (`reads` above). It cannot stay behind. An option that comes from a `CONNECTION` is changed in the
  connection, not in the object: the restore refuses the file otherwise.
- A redirected `CONNECTION` is rewritten with every copy of its options. A sink created on it in the
  clone goes to the system of the clone. The definitions do not change (`connection = pg_conn`), so an
  in-place alteration can plan the sinks again. A sink created in the clone on a **kept** connection
  writes into the system of the parent: the report of the restore says so.
- `keep_unlisted_sources` keeps every source that is not listed, if it only reads (table below).
- `pause_unlisted_sinks` pauses every sink that is not listed. There is no such line to keep the
  sinks: each one is named.
- Options of a sink: `properties`, `format_encode`, `rate_limit` (`0`: paused), and `redirected: true`,
  which refuses the restore if the sink still leads to the target of the parent, even paused.
- Objects that do not leave RisingWave need no decision: `datagen`, `nexmark` and webhook sources,
  sinks into tables, `blackhole`.
- Secrets and UDF endpoints are not covered.

### What a kept source does to the parent

| Connector | If the clone keeps it | How to keep it |
|---|---|---|
| Kafka | Only reads. Reports its offsets under the same consumer group (monitoring only) | `keep` or the global line. `group.id.prefix` gives it its own group |
| Kinesis | Only reads. Shares the read quota of the shards | `keep` or the global line |
| MongoDB CDC, SQL Server CDC, S3, GCS, Azure Blob, Iceberg, Snowflake (ADBC) | Only reads | `keep` or the global line |
| Postgres CDC, Citus CDC | **Consumes the replication slot of the parent, which loses changes** | by name; a `slot.name` of its own avoids it |
| MySQL CDC | Same `server.id`: MySQL disconnects one of the two | by name; a `server.id` of its own avoids it |
| Google Pub/Sub | **Takes and acknowledges the messages of the parent** | by name; a `pubsub.subscription` of its own avoids it |
| NATS | **Takes and acknowledges the messages of the parent** (durable consumer) | by name; a `consumer.durable_name` of its own avoids it |
| MQTT | May use the same client id: the broker disconnects one of the two | by name; a `client_prefix` of its own avoids it |
| Pulsar | May use the same exclusive subscription: one of the two is refused | by name; a `subscription.name.prefix` of its own avoids it |
| Any other | Not known | by name |

"By name" means that `keep_unlisted_sources` does not cover it. The refusal explains, for each source,
what it would do and which option makes it safe. This table comes from the code; only Kafka and Postgres
CDC are checked end to end.

### Sinks

- A **paused** sink still opens a connection to its target. It writes nothing, through a recovery, a
  rescale and a restart, until `ALTER SINK ... SET SINK_RATE_LIMIT = DEFAULT`; it then writes what it held.
- Pausing is not enough for `snowflake_v2` (creates its pipe and its MERGE task), `redshift` (runs its
  periodic COPY and MERGE) and `mqtt` (client id): the restore asks for another target.
- **Epochs prepared by the parent.** A sink with a two-phase commit (Iceberg, Delta Lake) records in the
  meta store the epochs that are written but not yet committed. A cluster that starts commits them first,
  even if the sink is paused. They belong to the parent, which commits them itself. The clone takes them
  as done, whether the sink is kept, paused or redirected, and starts with the next epoch. The restore
  names the sink, how many epochs and up to which one. **If the sink is redirected, check that its new
  target has them**: a target copied before the parent committed them does not.

### Position in a source

A clone goes on from the position saved in the backup. A redirected source needs, at its new address,
**the same history at the same positions**: a copy of the topic with the same offsets, a branch of the
database. A tool that writes the messages again with other offsets does not give that.

- **Kafka**: a missing offset is an error, never a jump. The restore sets
  `scan.resume.require.saved.offset = 'true'` on every Kafka source, kept (the backup may be older than
  what the topic still holds) or redirected. The source then stops, retries every second and writes
  `cannot resume topic ... at the saved offset ...` in the log of the compute node when the offset has
  left the topic, or is after its end. The rest of the clone runs.
  - To accept the loss and go on from the oldest message:
    `ALTER SOURCE <source> CONNECTOR WITH (scan.resume.require.saved.offset = 'false')`.
  - If the topic is shorter, complete it: the source goes on by itself. It also does if other messages
    fill the gap: **this check is made when the reader starts, not on the contents**.
  - Give `"scan.resume.require.saved.offset": "false"` in the file to go without this check.
- **A topic with the right offsets but other messages cannot be detected.** The clone reads them as if
  they were those of the parent.
- **Postgres CDC**: a slot that starts after the saved position is an error
  (`cdc.resume.cut.lsn` confirms a certified cut).
- **NATS, Pub/Sub, MQTT**: the position is on the server, not in the backup.
- **MySQL, MongoDB, SQL Server, Kinesis**: a missing position was not tested.

### After the first start

Moving a source to another system then means creating it again and reading it all again.
`ALTER SOURCE ... CONNECTOR WITH` does the same in a clone as in any cluster:

- Kafka: the address and the topic are refused; security, credentials and consumer settings can change.
- Postgres and MySQL CDC: `hostname`, `port`, credentials and the slot can change. The source keeps its
  saved position, so the new address must have the same history.

`ALTER SINK ... CONNECTOR WITH` changes the address of a **JDBC** sink only (`jdbc.url`). It can be done
while the sink is paused: what it held then goes to the new target. Any other sink that has to leave the
target of the parent must be dropped and created again: redirect it at the restore if you can. An object
created in the clone goes where its statement says.

## Schema registries

A source or a sink that reads its schemas from a registry (`schema.registry`), from a file
(`schema.location`, http or s3) or from AWS Glue (`aws.glue.schema_arn`) follows one rule:

- **The clone keeps the object as it is**: it keeps the registry of the parent. This is harmless:
  RisingWave only reads registries (every request of `schema_registry/client.rs` is a `GET`, the
  only call to Glue is `GetSchemaVersion`); it never registers a schema. The restore prints one
  line per such object, with the address of the registry.
- **The clone redirects the object** (the file changes one of its properties, `group.id.prefix`
  excepted): it must have a registry of its own, given in `format_encode`. Otherwise the restore is
  refused before anything is written, in the storage or in the meta store. The error lists every
  such object with the address of its present registry, never its credentials.

```json
{
  "sources": {"public.orders": {"properties.bootstrap.server": "clone-kafka:9092",
                                "format_encode": {"schema.registry": "http://clone-registry:8081",
                                                  "schema.registry.username": "u",
                                                  "schema.registry.password": "p"}}},
  "sinks": {"public.orders_out": {"properties": {"properties.bootstrap.server": "clone-kafka:9092"},
                                  "format_encode": {"schema.registry": "http://clone-registry:8081"}}}
}
```

- Giving the present address keeps the registry of the parent: a deliberate choice. An address held
  by a secret cannot be compared, it counts as another one.
- Another address drops the credentials and the endpoint of the parent (`schema.registry.username`,
  `aws.credentials.*`, ...) unless the file gives new ones; the region, the CA file and the retry
  settings stay. The restore names the dropped options.
- Only the options of the registry are accepted, and of the same kind: a source cannot go from a
  registry to a file, the messages are not encoded in the same way.
- A table with a connector is listed in `sources`, under its name.
- The registry of the clone must hold the same subjects before the clone starts. The ids may
  differ: they are those of the messages in the topics of the clone.

The options are rewritten in the definition, in the catalog and in every node of the running
fragments, the readers of the shared sources included: a recovery, a rescale, `REFRESH SCHEMA` or
another `ALTER` in the clone keeps its registry. A secret that is no longer used can be dropped.

When the registry comes from a `CONNECTION`, its options were copied into the object at creation. A
redirected object gets its own options and is detached from the connection, which stays as it is
for the other objects.

A source created before the `FORMAT ... ENCODE` options were stored apart (`ROW FORMAT ...`) can
keep its registry but not get another one: the restore says so.

## The tool

```bash
# Before the cut, once: the publication followed by the clones (pgoutput reads publications as of
# each change: a publication created after the slot `clone_feed` is not found).
scripts/fork/clone_env.py prepare-feed --state clone.json --prod-dsn "$PROD_DSN" \
    --exclude-tables public.read_counts,public.read_totals     # the targets of the read sinks

# The cut (production): see environment-clone-cut.md.
scripts/fork/clone_cut.py cut --state cut.json --sinks read_counts_sink --sources pg_src \
    --create-slot-dsn "$PROD_DSN" --slot-name clone_feed --risectl 'risingwave risectl'

# The branch at L and its slot rw_clone (NEON_API_KEY in the environment, never printed).
scripts/fork/clone_env.py branch --state clone.json --cut-state cut.json \
    --neon-project <project id> [--neon-parent-branch <id>] --neon-database app --neon-role app_owner
#   or an existing branch / any Postgres holding exactly the transactions before L:
#   --branch-dsn 'postgresql://user:password@host/app?sslmode=require'

# Restore into a new, empty meta store (risectl meta create-meta-store-schema, then empty it).
scripts/fork/clone_env.py restore --state clone.json --cut-state cut.json --neon-project <id> \
    --sink-policies sinks.json --risectl 'risingwave risectl' --restore-args '
      --meta-store-type postgres --sql-endpoint ... --sql-database clone_meta ...
      --backup-storage-url <prod backup url> --backup-storage-directory <prod backup dir>
      --hummock-storage-url <clone url> --hummock-storage-directory <clone dir>
      --overwrite-hummock-storage-endpoint
      --overwrite-backup-storage-url <clone backup url> --overwrite-backup-storage-directory <dir>
      --validate-integrity'

# Start the clone nodes on that meta store (their own data directory, other hosts or ports).

# Sinks, fences, follower mode.
scripts/fork/clone_env.py finish --state clone.json --cut-state cut.json --neon-project <id> \
    --sink-policies sinks.json --rw-host clone-frontend --follow --feed-dsn "$PROD_DSN_FROM_BRANCH"
```

`all` chains `branch`, `restore`, `--start-command` (waits for the frontend) and `finish`.
`--dry-run` (with `restore` or `all`) prints the overrides (passwords hidden) without restoring.
Each step records its progress in the state file and can be run again. Passwords and the API key
are never printed nor stored: the Neon connection string is fetched again at each step, `psql`
gets passwords through `PGPASSWORD` and the statements through stdin.

Steps and checks:

1. **branch**: Neon `POST /projects/{id}/branches` with `parent_lsn = L` and a `read_write`
   endpoint, waits for the operations, then `GET /connection_uri` (direct, not pooled: logical
   replication). A branch named `clone-<backup id>` that already exists is reused if it is at `L`.
   The tool refuses a "branch" that has the slot of the cut (that is production) or whose WAL is
   before `L`. Then, before any write, it creates the slot `rw_clone` (pgoutput) and records its
   LSN: the certification of the cut for the sources of the clone (`cdc.resume.cut.lsn`).
2. **restore**: the overrides of every CDC source of the cut: `hostname`, `port`, `username`,
   `password` of the branch, `slot.name = rw_clone`, `cdc.resume.cut.lsn` = the LSN of
   `rw_clone`, `cdc.fence.lsn = L` (the sources keep holding at the cut). Sinks per policy (below).
   `--as-clone --clone-base-object-id-floor <object_id_floor of the cut>`.
3. **finish**: waits until `rw_clone` is active on the branch (the holding readers keep their
   replication connection: proof that the sources read the branch), drops the `drop` sinks,
   resumes the `redirect` sinks at the rate limit they had before the cut, lifts the fences
   (`cdc.fence.lsn = ''`), and with `--follow` creates on the branch
   `CREATE SUBSCRIPTION clone_follow ... WITH (create_slot = false, slot_name = 'clone_feed',
   copy_data = false)`.

### Sources that are not in the cut

Each one [needs a decision](#a-decision-for-each-external-object). `restore --source-overrides <file>`
gives it: `{"public.orders": {"properties.bootstrap.server": "...", "format_encode": {...}}, "public.k":
"keep"}`, as in the `sources` of the overrides file. `--keep-unlisted-sources` keeps the others, if they
only read.

### Sink policies

```json
{"default": "disable",
 "sinks": {"public.read_counts_sink": {"policy": "redirect"},
           "public.read_jdbc": {"policy": "redirect",
                                "properties": {"jdbc.url": "jdbc:postgresql://{host}:{port}/{database}"}},
           "public.facts_sink": {"policy": "disable"},
           "public.debug_sink": {"policy": "drop"},
           "public.on_connection": {"policy": "redirect", "properties": {}}},
 "connections": {"public.pg_conn": {"host": "{host}", "port": "{port}", "user": "{user}", "password": "{password}"},
                 "public.registry": "keep"}}
```

- `redirect` (read sinks): the same tables in the branch. Without `properties`, the `postgres`
  sink properties `host`, `port`, `user`, `password` take the values of the branch; `{host}`,
  `{port}`, `{user}`, `{password}`, `{database}` are substituted in explicit properties. Paused
  until `finish`, then resumed. A read sink paused by the cut kept its pending output in its log
  store, which is in the backup: the clone writes it into the branch, production into production.
  A sink created on a `CONNECTION` that is redirected in `connections` follows it: give it
  `"properties": {}`. The restore refuses a `redirect` that leads to the target of production.
  A sink that uses a schema registry also needs `"format_encode": {"schema.registry": "..."}` next
  to `properties`.
- `disable` (fact sinks): kept paused (`SINK_RATE_LIMIT = 0`, set before the first start). Simple
  and reversible: the output accumulates in the log store until `ALTER SINK ... SET SINK_RATE_LIMIT =
  DEFAULT`, which **writes into the production target**. Only a JDBC sink can be pointed elsewhere first
  (see [After the first start](#after-the-first-start)). Decoupled sinks only. A long-lived clone should
  rather drop them (the log store grows).
- `keep`: writes into the production target, like production. If the cut had paused it, `finish` resumes
  it.
- `drop`: paused before the first start, dropped by `finish`.
- `default`: only `disable` (every unlisted sink is paused). A sink that writes into the production
  target is always named.
- `connections`: the new options of each `CONNECTION`, or `"keep"`.

### Follower mode

`clone_feed` is created by the cut on production; the branch subscribes to it after `rw_clone`
exists, so every change applied by the subscription is in the WAL of the branch after the
position of `rw_clone` and reaches the clone (cascading replication). The publication of the feed
excludes the targets of the read sinks (each environment writes its own), and must exist before
the cut (`prepare-feed`). Writes made directly on the branch must go to tables that do not follow
production, otherwise the subscription stops on a conflict.

## Failover and repatriation (documented operations)

Promote the clone to production (for example after testing a new version on it):

1. Stop the writers of the applications on the old production, or let them write and keep the
   clone following until it has caught up (`pg_stat_subscription` on the branch, the source lag
   of the clone).
2. Stop the old production RisingWave (its directory then only serves as base layer of the clone).
3. On the branch: `DROP SUBSCRIPTION clone_follow` (drops `clone_feed` on production too); point the
   applications to the branch (on Neon: make it the default branch or move the compute).
4. On the clone: `ALTER SINK ... SET SINK_RATE_LIMIT = DEFAULT` for the fact sinks that were paused on
   their production targets. Those that were redirected must be created again on these targets, except
   JDBC sinks (`ALTER SINK ... CONNECTOR WITH (jdbc.url = ...)`). The CDC sources already read the
   branch.
5. Repatriate the base layer and detach it (`src/meta/src/backup_restore/README.md`):
   `risectl hummock trigger-manual-compaction` (optional), `risectl hummock
   repatriate-clone-base` (or `--background`, followed with
   `rw_catalog.rw_clone_base_repatriation_status`, see
   [repatriation progress](environment-clone-repatriation-progress.md)), `risectl hummock
   detach-clone-base`, restart every node, then release the protection of the backup of the cut on
   the old production (`clone_cut.py release`, see
   [backup protection](environment-clone-backup-protection.md)), and delete the old production
   directory and that backup.

Destroying a clone instead: stop its nodes, `DROP SUBSCRIPTION clone_follow` on the branch (or
drop the slot `clone_feed` on production), delete the branch, the clone meta store and directory,
then release the protection of the backup of the cut on production (`clone_cut.py release`) and
delete it (`risectl meta delete-meta-snapshots`): production refuses to delete it while it is
protected ([backup protection](environment-clone-backup-protection.md)).

## Tests

- Unit tests: `backup_restore::clone_overrides::tests` (format, refusal of unknown keys, name
  resolution), `clone_decisions::tests`, `clone_prepared_epochs::tests`,
  `test_clone_decisions_and_connections` (every refusal, the template, every copy of the options of a
  connection), `test_check_saved_offset`, and the existing restore tests.
- `scripts/fork/clone_decisions_e2e.sh`, job `clone-env`: the addresses of the parent go through proxies
  that log each connection. Refusal and template (nothing written); redirected connections (Kafka,
  Postgres) with their source, table and sinks; a kept source; a paused JDBC sink. After the first start,
  `RECOVER`, `SET PARALLELISM`, a restart, new sinks on the connections, in-place alterations of a
  materialized view and of a plain view, and the resumption of the paused sinks: the parent receives
  nothing, and nothing connects to its redirected addresses. Kafka offsets before the beginning of a kept
  topic and after the end of a redirected one.
- `scripts/fork/clone_env_e2e.sh`, job `clone-env` of the validation workflow. Production: a
  Postgres in a container, WAL archived, and a RisingWave cluster with a native CDC source, an MV,
  a read sink and a fact sink into the production database; a writer commits one row per
  transaction during the whole test. The cut runs under writes. The branch at `L` is simulated by
  a point-in-time recovery of a base backup taken before the cut, up to `L` (not inclusive), then
  promoted: like a Neon branch, it replays exactly the WAL before `L`, keeps the publications, has
  no slot, and its WAL goes on after `L`. Neon is never called. Checks: a restore without
  a decision for a source and two sinks is refused; production given as branch is refused; at start the
  clone holds exactly the rows of the branch at `L` (no gap) and reads `rw_clone`; after `finish
  --follow` it receives every production write after `L` exactly once, through the branch, plus
  the writes made on the branch; its read sink writes into the branch, its fact sink stays paused;
  production keeps its slot `rw_prod`, ingests everything, its sinks are resumed, its read and
  fact tables and its publication only hold its own data; the branch password never appears in
  the outputs and the state of the tool. Production and clone run at the same time
  (`risingwave standalone` on distinct ports); `SEQUENTIAL=1` stops production while the clone
  runs, for a small machine.

- Unit tests of the schema registries: `backup_restore::clone_registry::tests` (each kind of
  registry, credentials in plaintext or in a secret, connection, refusals) and
  `test_clone_registry_reaches_every_copy` (definition, catalog, each node).
- `scripts/fork/clone_schema_registry_e2e.sh`, job `clone-env`: two Kafka brokers and two read-only
  registries that log their requests (`mock_schema_registry.py`: not a real Confluent registry).
  Checks: the refusal without a registry writes nothing; a redirected source, table (registry from
  a connection) and sink use the registry of the clone, also after `RECOVER`, `SET PARALLELISM`,
  `REFRESH SCHEMA` and a restart; the source kept as it is still works; the registry of the parent
  only receives reads for this source.

## Limits

- The Neon calls (`branch`) are not covered by CI (no credentials there); they follow the
  documented API (`POST /projects/{id}/branches` with `parent_lsn`, `GET /operations/{id}`,
  `GET /connection_uri`).
- The tool does not deploy the clone nodes: `restore` writes the meta store, the operator starts
  the nodes (or `all --start-command`).
- The decisions cover the objects of the catalog, not what a UDF calls.
- What each connector does when it is kept comes from reading the code, except for Kafka and Postgres
  CDC. The epochs prepared by a two-phase sink are checked by unit tests only.
- A restore is all-or-nothing and records a completion marker; the meta node of the clone can
  also restore the backup itself ([bootstrap](environment-clone-bootstrap.md)).
