# Clone of a Neon + RisingWave environment: the clone side

| | |
|---|---|
| Kind | operations |
| Branch | `work/env-clone-tool` |
| Status | candidate |
| Configuration | `risectl meta restore-meta --clone-overrides <file>`, `scripts/fork/clone_env.py` |

## Summary

The [cut](environment-clone-cut.md) leaves a backup of the production RisingWave whose state
matches the position `L` of the slot `clone_feed` of the production database. `clone_env.py`
turns it into a running clone: a branch of the database at `L` (Neon API), the slot `rw_clone` on
the branch, a RisingWave cluster restored from the backup with copy-on-write storage
(`restore-meta --as-clone`), its CDC sources reading the branch, its sinks redirected to the
branch or paused, and optionally the branch following production by logical replication. The
design (in French) is [clone-neon-risingwave](../clone-neon-risingwave.md).

## Isolation of the clone from production

The catalog of the backup points to production: the CDC sources to the production database and
its slot, the sinks to the production targets. The clone must not connect to them, not even once.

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
(`StreamCdcScan`, read during a backfill), which `ALTER SOURCE` does not touch. There is no
restriction to the properties alterable on the fly (offline, nothing is running). The whole
rewrite is one transaction, after the restore of the snapshot.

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
- `require_all_postgres_cdc_sources`: the restore fails if a `postgres-cdc` source has no
  override (it would connect to production).
- `pause_unlisted_sinks`: every other sink gets `SINK_RATE_LIMIT = 0` (sinks into tables
  excepted); the restore fails on a sink that is not decoupled (it cannot be paused).
- `format_encode` (of a source or of a sink): its [schema registry](#schema-registries).
- Unknown keys are refused, so a typo cannot silently keep production. The restore prints one
  `clone override:` line per object with the names of the properties, never their values.

The workers of the parent are removed from the restored meta store (`restore-meta --as-clone`):
otherwise the meta node of the clone contacts the parent's compute nodes at their recorded
addresses at its first start, takes over their control stream and sends the running parent into
recovery (found by the end-to-end check with both clusters running).

`database.name` is not overridden by the tool: a Neon branch keeps the database names. Network
isolation (Neon IP allow list of production without the clone hosts) remains the defence in depth
against a mistake in the overrides.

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

`restore --source-overrides <file>` adds the properties of other sources (Kafka, ...), with their
schema registry: `{"public.orders": {"properties.bootstrap.server": "...", "format_encode": {...}}}`,
as in the `sources` of the overrides file.

### Sink policies

```json
{"default": "disable",
 "sinks": {"public.read_counts_sink": {"policy": "redirect"},
           "public.read_jdbc": {"policy": "redirect",
                                "properties": {"jdbc.url": "jdbc:postgresql://{host}:{port}/{database}"}},
           "public.facts_sink": {"policy": "disable"},
           "public.debug_sink": {"policy": "drop"}}}
```

- `redirect` (read sinks): the same tables in the branch. Without `properties`, the `postgres`
  sink properties `host`, `port`, `user`, `password` take the values of the branch; `{host}`,
  `{port}`, `{user}`, `{password}`, `{database}` are substituted in explicit properties. Paused
  until `finish`, then resumed. A read sink paused by the cut kept its pending output in its log
  store, which is in the backup: the clone writes it into the branch, production into production.
  A sink that uses a schema registry also needs `"format_encode": {"schema.registry": "..."}` next
  to `properties`.
- `disable` (fact sinks): kept paused (`SINK_RATE_LIMIT = 0`, set before the first start). Simple
  and reversible: the output accumulates in the log store; `ALTER SINK ... SET SINK_RATE_LIMIT =
  DEFAULT` after pointing the sink somewhere harmless. Decoupled sinks only. A long-lived clone
  should rather drop them (the log store grows).
- `drop`: paused before the first start, dropped by `finish`.
- `default`: `disable` (every unlisted sink is paused) or `keep` (left as in the backup: it would
  write into the production targets).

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
4. On the clone: `ALTER SINK ... SET SINK_RATE_LIMIT = DEFAULT` for the fact sinks, after
   `ALTER SINK ... CONNECTOR WITH (...)` to their production targets if they were redirected;
   the CDC sources already read the branch.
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
  resolution), and the existing restore tests.
- `scripts/fork/clone_env_e2e.sh`, job `clone-env` of the validation workflow. Production: a
  Postgres in a container, WAL archived, and a RisingWave cluster with a native CDC source, an MV,
  a read sink and a fact sink into the production database; a writer commits one row per
  transaction during the whole test. The cut runs under writes. The branch at `L` is simulated by
  a point-in-time recovery of a base backup taken before the cut, up to `L` (not inclusive), then
  promoted: like a Neon branch, it replays exactly the WAL before `L`, keeps the publications, has
  no slot, and its WAL goes on after `L`. Neon is never called. Checks: a restore whose overrides
  leave a CDC source on production is refused; production given as branch is refused; at start the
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
- Sources of other connectors (Kafka, ...) are not overridden by default; list them in an
  `--source-overrides` if the clone must not read them.
- A restore is all-or-nothing and records a completion marker; the meta node of the clone can
  also restore the backup itself ([bootstrap](environment-clone-bootstrap.md)).
