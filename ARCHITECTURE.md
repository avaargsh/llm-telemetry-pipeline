# Architecture

| Boundary | Owner | Non-authoritative output |
| --- | --- | --- |
| Usage ingestion and replay | [PostgreSQL Ledger and transactional Outbox](docs/m2-ledger-outbox.md) | Kafka deliveries and ClickHouse raw rows can replay; offsets and raw sums do not replace the ledger. |
| Usage and historical cost | [Usage Query API](docs/m12-usage-summary.md) and [historical price versions](docs/m13-historical-prices.md) | Cost estimates are not invoices. Missing or revoked inputs are not zero usage; the published-cost endpoint remains opt-in. |
| GenAI observations | [Durable exporter and receiver](docs/m11-receiver-runtime.md) | Observation and queue metrics do not authorize billing, tool actions, or disclosure. Receiver tests use an independent database. |
| General traces | [Project-scoped authorization](docs/m15-dynamic-trace-authorization.md), application-layer controls and [Envoy/Collector/Tempo lab](docs/general-trace-query-lab.md) | Disposable lab evidence does not demonstrate live production privacy. |
| Monitoring | [Grafana provisioning](docs/m14-grafana-provisioning.md) and [Kafka dashboards](docs/m14-kafka-dashboard.md) | Dashboards and alerts describe observed conditions, not accounting or production SLOs. |

See the [reliability contract](docs/reliability-contract.md) for recovery
semantics and the [fault matrix](docs/fault-matrix.md) for fault-lab scope.
