<p align="center">
  <img src=".github/owlywave-logo.png" width="260px" alt="OwlyWave">
</p>

<h1 align="center">OwlyWave</h1>

<div align="center">

### 🦉 A fork of RisingWave, the event streaming database

</div>

OwlyWave is a fork of [RisingWave](https://github.com/risingwavelabs/risingwave), based on the upstream release **`v3.1.2`**. It keeps the RisingWave SQL interface, wire protocol and deployment model, and adds the evolutions listed below.

Each evolution lives on its own `fork/*` branch that starts from the upstream tag, so that it can be carried to a new RisingWave version on its own. The branch `integration/v3.1.2` merges all of them. Optimizer rules and most new behaviours are behind a session variable or a configuration option that is off by default.

The detailed documentation of every evolution (purpose, configuration, status) is in [`docs/fork/`](https://github.com/Lazare/owlywave/tree/fork/docs/docs/fork) on the `fork/docs` branch.

## Evolutions

### Streaming engine

- **Selective barriers**: periodic barriers only reach the fragments whose inputs may have produced data; idle fragments sleep.
- **Snapshot backfill**: fixes of deadlocks and of the stream key during backfill, and a warning when a backfill lags behind.
- **Warnings for stalls**: barrier stall and memory manager exhaustion are reported in the logs.

### Connectors

- **Native Postgres CDC engine**: Postgres CDC sources can read the replication stream in Rust instead of running Debezium in the JVM.
- **Postgres sink groups**: sinks to the same Postgres database share a connection pool, and one of them can be written last in each epoch.
- **`force_compaction` for `force_append_only` sinks**.

### SQL and user-defined functions

- **Purity of user-defined functions**: backport of the upstream `IMMUTABLE` mechanism, so that pure UDF calls need not be materialized.

### Batch engine

- **Resource governance of batch queries**: memory limits per query and per operator, admission control, a budget of spill files.
- **Memory safety**: spill when memory is short, memory accounting of exchange buffers.
- **Block cache read buffers**: cached blocks no longer keep their whole read buffer alive, so the block cache stays within its capacity.

### Query optimizer (plan reduction)

General rewrite rules, for streaming and batch plans, that remove redundant joins, aggregations, scans and exchanges:

- column facts and empty relations, unique-key simplifications;
- merge of repeated lookups, duplicates a consumer does not see;
- joins and scans common to the branches of a `UNION ALL`, status ladders picked with one `CASE`;
- unnesting of aggregating subqueries and of lateral table functions;
- stacked aggregations, sharing of identical sub-plans;
- joins on keys known to be `NULL`, narrow values of `first_value` / `last_value`;
- batch only: `lag` duplicates, window top-n, distributed `UNION ALL`, limit pushdown, cost-based join ordering, cardinality feedback.

### Operations

- **Resource journal**: each process raises its open file limit and logs its memory and file descriptor usage periodically.

### Correctness fixes

Fixes of upstream code, and backports of selected upstream fixes: snapshot backfill, spill of the batch hash aggregation, outer joins with `NULL` rows in batch, streaming `sum` and `internal_last_seen_value` with `NULL` inputs, locality backfill buffering, a deadlock on the system parameters lock, webhooks during recovery, and several sink and Postgres CDC fixes.

### Tooling

- A workflow that builds multi-architecture Docker images.
- Validation workflows that check each `fork/*` branch alone and the integration branch end to end.

---

## About RisingWave

The rest of this page is the upstream RisingWave introduction.

RisingWave is an event streaming platform for agentic AI. It continuously ingests data from databases, event streams, and webhooks, processes it incrementally, and serves fresh results at low latency, replacing the traditional event streaming stack (e.g., Debezium + Kafka + Flink + serving DB) with a single system.

![RisingWave](./docs/dev/src/images/architecture_20250609.jpg)

---

## The problem

Agents and real-time applications need data that is always fresh and queryable at low latency. The standard approach chains together Debezium for CDC, Kafka for transport, Flink for processing, and a database for serving. Each hop adds latency and each system adds operational overhead.

RisingWave replaces the whole stack: ingest, process, serve, store.

---

## How it works

### Ingest from any source

RisingWave ingests across the full data spectrum:

- **Webhooks**: HTTP-based event ingestion from SaaS applications and external systems
- **Database changes**: native CDC from PostgreSQL, MySQL, and others via transaction log reading
- **Event streams**: Kafka, Pulsar, Kinesis, and other message brokers
- **Historical data**: batch ingestion from S3, data warehouses, and other storage systems

All sources are unified under the same SQL interface. Streams and tables can be joined freely.

### Process continuously

RisingWave performs incremental computation over ingested data. When upstream data changes, only the affected results are recomputed. End-to-end freshness is under 100 ms.

This is the core mechanism behind everything RisingWave does: materialized views that are always up to date, without full recomputation on every query.

### Serve at low latency

Query results are maintained in RisingWave's internal row store and served at 10-20 ms p99 latency. Agents and applications query this layer directly using standard SQL. No polling, no cache warming, no TTL management.

### Store in Apache Iceberg™

For long-term retention and analytical access, RisingWave writes to Apache Iceberg™ tables. It hosts the Iceberg REST catalog directly and handles table maintenance — compaction, small-file optimization, snapshot cleanup — without external tooling. Iceberg queries are executed via [Apache DataFusion](https://datafusion.apache.org/), a vectorized query engine. Because Iceberg is an open format, data is also readable by Spark, Trino, DuckDB, and other engines.

The row store and Iceberg layer serve different purposes: the row store is for low-latency serving, Iceberg is for durable, open-format storage and analytical queries. RisingWave manages both.

---

## Use cases

- **Monitoring and alerting**: continuous evaluation of streaming metrics against thresholds
- **Feature store**s: batch and streaming features computed over the same pipeline, served from the same system
- **Live dashboards**: materialized views updated incrementally, no scheduled refreshes
- **Real-time enrichment**: live events joined with historical reference data in-flight, before delivery downstream
- **Streaming lakehouses**: continuous, exactly-once ingestion into open-format tables with automated compaction and snapshot management

---

## Design decisions

### Ultimate cost efficiency

Internal state, tables, and materialized views are stored in object storage (S3 or equivalent), which is roughly 100x cheaper than RAM. This enables elastic scaling without data rebalancing and failure recovery in seconds. For latency-sensitive workloads, [elastic disk cache](https://docs.risingwave.com/get-started/disk-cache) pins hot data on local SSD or EBS, keeping p99 query latency at 10-20 ms.

### Native experience for both humans and agents

RisingWave connects via the PostgreSQL wire protocol and works with psql, JDBC, and any Postgres-compatible tooling. For agents, RisingWave provides a MCP server, a CLI, and Skills, so agents can query and operate RisingWave without custom integration.

### Openness

RisingWave [natively integrates with Apache Iceberg™](https://docs.risingwave.com/iceberg/overview) for continuous stream ingestion, direct reads via DataFusion, and automated table maintenance. Data in Iceberg is in an open format and accessible to any compatible query engine.

---

## Deployment

[**RisingWave Cloud**](https://cloud.risingwave.com) is the managed option.

For self-hosted:
- [Docker Compose](https://docs.risingwave.com/deploy/risingwave-docker-compose/)
- [Kubernetes with Helm](https://docs.risingwave.com/deploy/risingwave-k8s-helm/)
- [Kubernetes with Operator](https://docs.risingwave.com/deploy/risingwave-kubernetes/)

---

## Community

Join us on [Slack](https://go.risingwave.com/slack) for questions, discussions, and contributions.

---

## Telemetry

RisingWave uses [Scarf](https://scarf.sh/) for anonymized installation analytics and collects anonymous usage statistics to improve the product. Both can be opted out. See the [telemetry documentation](https://docs.risingwave.com/operate/telemetry/) for details.

---

## License

Apache License 2.0. See [LICENSE](LICENSE).

## Contributing

See the [RisingWave Developer Guide](https://risingwavelabs.github.io/risingwave/).
