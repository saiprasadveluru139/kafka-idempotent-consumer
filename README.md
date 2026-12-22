# kafka-idempotent-consumer

An idempotent Kafka consumer kit for Java 21. It makes processing the same record more than once have the same effect as processing it once — which is what at-least-once delivery, replication between clusters, rebalances, and crash recovery all require.

The core rule is simple:

1. **The claim is a single `INSERT`.** Each record's idempotency key is inserted into a `processed_events` table with primary key `(consumer_id, event_id)`. There is no check-then-insert anywhere: a `SELECT` followed by an `INSERT` leaves a window in which two consumers both see "absent" and both apply the effect.
2. **Claim and business effect commit in one transaction.** If the effect throws, both roll back, no claim persists, and the redelivery is processed cleanly.
3. **The offset is committed only after that transaction commits.** A duplicate-key failure — and only that failure — means "already processed": skip the effect, still commit the offset.

## Quickstart

No Kafka broker is needed to see the pattern work:

```bash
export JAVA_HOME=/path/to/jdk21
mvn test          # runs the full suite, including the no-Kafka example end to end
```

The example (`NoKafkaExampleApplication`, also covered by a test) shows, against an embedded H2 database:

- **First poll** — event claimed, effect applied once, offset committed.
- **Second poll (duplicate)** — claim insert fails on the unique constraint, effect skipped, offset still committed.
- **Concurrent consumers** — two threads race the same event; exactly one claim wins and exactly one effect is applied.

## Usage

```java
JdbcProcessedEventClaimStore claimStore =
    new JdbcProcessedEventClaimStore(dataSource, "processed_events");
claimStore.createClaimTableIfMissing();

IdempotentRecordProcessor processor = new IdempotentRecordProcessor(
    dataSource,
    claimStore,
    "orders-handler",                                   // consumer_id: claims are per handler
    new ProducerEventIdHeaderKeyStrategy(),             // key from the "event-id" header
    (record, connection) -> applyOrderEffect(record, connection), // same transaction, same connection
    offsetCommitter);                                   // called only after the transaction commits

RecordProcessingOutcome outcome = processor.processRecord(consumedRecord);
// APPLIED, SKIPPED_AS_DUPLICATE, or SKIPPED_AS_WARM_STANDBY
```

### Idempotency key strategies

| Strategy | Key | Use when |
|---|---|---|
| `ProducerEventIdHeaderKeyStrategy` | Value of the `event-id` header (configurable header name) | The producer mints an event ID with the business action and carries it in a header — the default |
| `PayloadFieldKeyStrategy` | A field of the payload, e.g. `orderId` | The event ID lives in the payload |
| `AggregateIdAndVersionKeyStrategy` | `aggregateId:version`, e.g. `invoice-4127:6` | An event-sourced producer might emit the same logical change twice under fresh event IDs — a duplicate the event-ID key cannot see |

Changing the key definition orphans previously recorded claims: old records stop matching. Treat the definition as a contract.

### The claim table

Canonical schema (also shipped as per-vendor DDL in `src/main/resources/ddl/` for H2, PostgreSQL, and MySQL — the same logical table rendered with each vendor's native types):

```sql
CREATE TABLE processed_events (
    consumer_id   VARCHAR(255) NOT NULL,
    event_id      VARCHAR(255) NOT NULL,
    processed_at  TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (consumer_id, event_id)
);
```

`consumer_id` is part of the key because claims are per handler: two different handlers legitimately process the same event once each.

### Dual-profile consumption (two clusters)

The kit supports the two-cluster active-replication layout in which each region runs the consumer against its **local** cluster only:

- Two profiles (`ConsumerProfileConfiguration.profileA()` / `profileB()`), each bound to one local cluster's bootstrap servers and its own claim-store configuration. No deployment connects to both clusters.
- `TopicPatternSubscriptionBuilder` builds a pattern subscription over the local topics plus their MirrorMaker 2 remote copies, named `<source-cluster>.<topic>`: profile A on cluster A subscribes to `orders` and `cluster-b.orders`. New replicated streams are picked up by the same naming rule with no configuration change.
- Every record is therefore consumed twice — once per region — with no coordination between the deployments beyond Kafka group membership inside each one. Offsets are committed per cluster.
- `KafkaConsumerRunner` is the manual-commit Kafka implementation (`enable.auto.commit` is always `false`); `InMemoryRecordSource` provides identical processing semantics without a broker, for tests and examples.

### Per-stream apply mode

Consumption is doubled for every stream; application is a per-stream decision (`StreamApplyMode`):

- `APPLY_IN_BOTH_REGIONS` — for regional effects (a regional cache or read model) or effects that are idempotent against a shared store.
- `APPLY_IN_ONE_REGION` — for non-idempotent side effects (a payment, an email, an external call). The non-applying profile is a **warm standby**: it still consumes and claim-checks, so its position stays current and failover is fast, but it does not apply the effect. Its outcome is reported as `SKIPPED_AS_WARM_STANDBY`.

### Separate tables vs a shared table (multi-cluster)

Claim stores are configured per cluster (`PerClusterStrategyConfiguration`: key strategy, claim retention, table name, sharing mode):

- **`SEPARATE_TABLES`** — one claim table per cluster. Independent retention and failure domains; one store's outage stops only one cluster's consumption. The cost: a claim in table A says nothing to table B, so the same event arriving from both clusters can be claimed and applied **twice** — safe only where the effect is regional or itself idempotent.
- **`SHARED_TABLE`** — one claim table for all clusters. Idempotence spans the clusters: the second region's claim is refused and the effect applies once. The cost: the claim store becomes a cross-region dependency on every record's critical path.

Whichever mode you choose, the same logical event arriving from either cluster must produce the **same idempotency key**, or deduplication across clusters does not work at all.

At startup, run `StrategyMatrixSelfCheck` over the per-cluster configurations. It returns a structured `StrategyMatrixReport` and logs the effective per-cluster strategy matrix, warning on asymmetric configurations (different key strategies, mixed sharing modes, a shared mode with different table names, a separate mode sharing one table) — the configurations that pass smoke tests and fail during failover.

### Retention reaper

Claims must be kept at least as long as the slowest replay can reach back — at minimum the topic's retention. `ClaimRetentionReaper` deletes only claims older than the configured horizon, in bounded batches:

```java
new ClaimRetentionReaper(claimStore, Duration.ofDays(30), 500).deleteExpiredClaims();
```

Deleting a claim early lets an old replay walk in as a first delivery.

### Running as a service

The packaged jar is a self-contained executable whose main class is the consumer service, so the Zero Lost Events demo stack (and any plain `java -jar` launch) starts the service directly:

```bash
mvn package
KIC_BOOTSTRAP_SERVERS=localhost:9092 \
KIC_JDBC_URL=jdbc:postgresql://localhost:5432/event_store \
KIC_JDBC_USERNAME=... KIC_JDBC_PASSWORD=... \
java -jar target/kafka-idempotent-consumer-0.1.3.jar
```

The PostgreSQL JDBC driver ships inside the jar as a runtime dependency (H2 is on the classpath too, for local runs). The no-Kafka example is not the jar's entrypoint any more; run it in classpath form against the same jar:

```bash
java -cp target/kafka-idempotent-consumer-0.1.3.jar \
  io.kafka.idempotentconsumer.example.NoKafkaExampleApplication
```

`ConsumerApplicationMain` runs one profile's consumer and is configured entirely by environment variables (prefix `KIC_`): `KIC_BOOTSTRAP_SERVERS`, `KIC_JDBC_URL`, `KIC_JDBC_USERNAME`, `KIC_JDBC_PASSWORD`, plus optional `KIC_PROFILE_NAME`, `KIC_LOCAL_CLUSTER_ALIAS`, `KIC_REMOTE_CLUSTER_ALIAS`, `KIC_GROUP_ID`, `KIC_CONSUMER_ID`, `KIC_CLAIM_TABLE`, `KIC_TABLE_MODE`, `KIC_KEY_STRATEGY`, `KIC_RETENTION_DAYS`, and `KIC_STREAMS` (comma-separated). An umbrella deployment runs profile A and profile B as two services.

### Reconciliation outcome recording

The service main also records what it applied, so the [kafka-event-reconciliation](https://github.com/saiprasadveluru139/kafka-event-reconciliation) engine can prove downstream application instead of inferring it. With `KIC_RECONCILIATION_OUTCOME_ENABLED` (default `true`), every applied effect writes one row to the reconciliation inbox table (`KIC_RECONCILIATION_OUTCOME_TABLE`, default `reconciliation_event_outcomes`) — event ID, group key (the record's Kafka key), verdict `APPLIED`, processing count 1 — on the same connection as the claim and the effect, so the three commit or roll back together. A delivery the claim rejects as a duplicate writes nothing. If an event is ever applied again after its claim row has been reaped, the existing row's processing count is incremented instead, which the reconciliation engine reads as duplicated-in-effect. The table is created on startup if missing, with the reconciliation engine's reference DDL. Set `KIC_RECONCILIATION_OUTCOME_ENABLED=false` to run with the plain logging effect handler only. Library users get the same behaviour by wrapping any handler in `ReconciliationOutcomeEffectHandler`.

## Trade-offs, honestly

- **Manual commit is required.** Auto-commit fires on a timer, indifferent to durable work, and can commit past unprocessed records — plain loss.
- **Single-record granularity.** Claim and effect are one transaction per record. Batch processing must split into per-record transactions to claim and skip individually. Throughput comes from partitions in parallel, not batch commits.
- **The claim store is on the critical path.** If it is unavailable, consumption stops — processing without a claim is exactly the failure this pattern prevents. Its availability becomes the consumer's availability.
- **Steps can re-execute.** The claim makes the handler effectively-once, not each internal step. A step taken before the claim commits (an external call, an email) can run again on redelivery; such steps must be idempotent themselves, or forward the idempotency key so the callee deduplicates.
- **A relational store is needed for the transactional form.** The claim requires a unique constraint, atomic claim+effect commit, and arbitration of concurrent claims. In-memory maps and caches fail all three across restarts and instances; a cache is at most a fast filter in front of the durable store.
- **Per-vendor DDL differs.** Timestamp and string types are not portable, which is why the claim table ships as per-vendor scripts rendering the same logical table.

## Project layout

- `store/` — JDBC claim store, duplicate-key detection, retention reaper, per-vendor DDL resources
- `processing/` — idempotent record processor, key strategies, effect handler and offset committer interfaces
- `consumer/` — pattern subscription builder, manual-commit Kafka runner, in-memory record source
- `config/` — profile and per-cluster strategy configuration, strategy matrix self-check
- `example/` — runnable service main and the no-Kafka example

## License

MIT — see the repository for details.
