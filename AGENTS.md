# Repository guidance

Read [CONTRIBUTING.md](CONTRIBUTING.md), [ARCHITECTURE.md](ARCHITECTURE.md),
[BASELINE.md](BASELINE.md), and [ACCEPTANCE.md](ACCEPTANCE.md) before changing
runtime, deployment, migration, or release behavior.

- Keep PostgreSQL Ledger/Outbox authoritative for accepted usage. Kafka,
  ClickHouse, and telemetry dashboards are not billing authorities.
- Protect tenant/project boundaries and fail closed on missing or revoked
  authorization; keep preview and production-tag credential behavior separate.
- Do not rewrite historical migrations or point smoke tests at shared services.
  Use disposable fixtures, preserve existing fault tests, and redact evidence.
- Report the exact tested commit, test mode, and any skipped or missing cases.
  A successful build is not service acceptance or production deployment.
