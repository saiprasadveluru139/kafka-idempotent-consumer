# Changelog

All notable changes to this project are documented here. The format follows Keep a Changelog, and this project uses semantic versioning.

## [0.1.3] - 2026-12-22

### Added

- Reconciliation outcome recording. A new `ReconciliationOutcomeEffectHandler` wraps any effect handler and, on the same connection — so in the same transaction — as the idempotency claim and the effect, writes one row per applied event into the reconciliation inbox table `reconciliation_event_outcomes`: the event ID (the idempotency key), the group key (the record's Kafka key), verdict `APPLIED` (the value kafka-event-reconciliation counts as a successful downstream application), and processing count 1. Previously no stack component wrote those rows, so reconciliation reported every consumed event as missing downstream. A duplicate-skipped delivery never reaches the handler and writes nothing; a genuine re-application after the claim row has been reaped increments the existing row's processing count, which the reconciliation engine reads as duplicated-in-effect. The service main enables the handler by default (`KIC_RECONCILIATION_OUTCOME_ENABLED`, table overridable via `KIC_RECONCILIATION_OUTCOME_TABLE`) and creates the table on startup if missing, using the reconciliation engine's reference DDL. The no-Kafka example keeps the plain counting/logging handler.
- Tests (6 new, 28 total) proving the outcome row is written exactly once per applied effect, is not written for a duplicate-skipped event, rolls back with the claim transaction when the effect or the outcome insert fails, and increments its count on a post-reaping re-application.

## [0.1.2] - 2026-12-22

### Added

- PostgreSQL JDBC driver as a runtime dependency. Previously only the H2 driver shipped, so the service main's `KIC_JDBC_URL` pointing at PostgreSQL failed with "no suitable driver"; the driver now travels with the packaged jar and registers with DriverManager automatically.
- GitHub Actions test workflow (JDK 21, with a retry for transient Maven Central rate limits).

### Changed

- The packaged jar is now a self-contained executable (Maven Shade) whose main class is `ConsumerApplicationMain`, so `java -jar` starts the consumer service — the entrypoint the Zero Lost Events demo stack's `java -jar` launcher uses. In 0.1.0 the jar's Main-Class was the no-Kafka example and the jar carried none of its dependencies, so the stack could not have started the service from it. The no-Kafka example remains runnable in classpath form against the packaged jar (`java -cp target/kafka-idempotent-consumer-0.1.2.jar io.kafka.idempotentconsumer.example.NoKafkaExampleApplication`).

## [0.1.0] - 2026-12-22

### Added

- JDBC claim store over the canonical `processed_events(consumer_id, event_id, processed_at)` table, with per-vendor DDL scripts for H2, PostgreSQL, and MySQL. The claim is a single INSERT; duplicate-key violations — and only those — are reported as already-claimed, while other SQL errors propagate.
- Idempotent record processor: claim and business effect in one transaction, offset committed only after the transaction commits; duplicates skip the effect and still commit the offset; a failed effect rolls back the claim so redelivery reprocesses.
- Three idempotency key strategies: producer event-ID header, payload field, and aggregate-ID-plus-version.
- Dual-profile consumer configuration (profile A / profile B, each bound to one local cluster), a pattern subscription builder covering local topics and MirrorMaker 2 remote topics (`<source-cluster>.<topic>`), a manual-commit Kafka consumer runner, and an in-memory record source with identical semantics for tests and examples.
- Per-cluster strategy configuration with `SEPARATE_TABLES` and `SHARED_TABLE` modes, per-stream apply modes (`APPLY_IN_BOTH_REGIONS`, `APPLY_IN_ONE_REGION` with warm-standby semantics), and a startup strategy-matrix self-check that reports the effective per-cluster configuration and warns on asymmetries.
- Retention reaper deleting claims older than a configured horizon in bounded batches.
- Runnable service main configured by environment variables, and a no-Kafka example demonstrating first poll, duplicate second poll, and the concurrent-consumers race.
- Test suite (JUnit 5, embedded H2, no live Kafka broker required) covering all of the above.
