# Contributing

Thanks for your interest. Contributions are welcome — bug reports, documentation, and pull requests.

## Development

- Java 21 and Maven 3.9+ are required: `export JAVA_HOME=/path/to/jdk21`, then `mvn test`.
- No test may require a live Kafka broker. Kafka stays behind interfaces, with in-memory fakes for tests; the claim store is tested against embedded H2.
- Keep names descriptive: class, field, and method names should be plain English a new reader understands without a glossary.
- Preserve the core invariants: the claim is a single INSERT (never check-then-insert), claim and effect share one transaction, and offsets are committed only after that transaction commits. Pull requests that weaken these will be asked to change.
- Run the full test suite before opening a pull request, and add tests for new behaviour.

## Reporting issues

Use the issue templates. For bugs, include the version, the database vendor, and a minimal reproduction — ideally a failing test.
