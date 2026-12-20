# LLM Telemetry Pipeline

> **Status (2026-11-21):** M1–M6 correctness/recovery/monitoring baselines, M7 PostgreSQL synchronous standby manual-failover lab, M8 sustained P95/P99 scenario guardrails, and M9 controlled failover-under-load experiment are merged and CI verified. [M9 #36](https://github.com/avaargsh/llm-telemetry-pipeline/pull/36) processed 4,500 unique usage Event IDs during 25-RPS/180-second load with 23 uncertain ACKs recovered using the same IDs; [Kafka reconnect #37](https://github.com/avaargsh/llm-telemetry-pipeline/pull/37) passed 3 independent KRaft fault trials. **These are isolated reproducibility experiments, NOT production RPO/RTO, exactly-once Kafka, or a production SLO.** [KRaft quorum/ISR issue #28](https://github.com/avaargsh/llm-telemetry-pipeline/issues/28) is still open.

> **Distribution status:** This public repository does **not yet contain an explicit open-source `LICENSE`**. Do not assume unrestricted reuse, redistribution or community contribution rights. See [OSS readiness and provenance gates](docs/oss-readiness.md) and [Issue #26](https://github.com/avaargsh/llm-telemetry-pipeline/issues/26) for the required maintainer ownership review and license decision.

> **Grafana status (2026-11-25):** M14.1 Kafka and M14.2 GenAI dashboards, M14.4 authenticated local provisioning, and M14.5 live Kafka→Prometheus→Grafana acceptance are merged and CI verified (PRs #93–#96). M14.3 authoritative usage/FinOps visualization remains deferred until persisted tariff versions and a project-scoped reporting API exist.

Go + Kafka (KRaft) + ClickHouse + PostgreSQL for reliable multi-tenant LLM inference usage telemetry.

[Architecture](ARCHITECTURE.md) · [Convergence baseline](BASELINE.md) · [Merge acceptance](ACCEPTANCE.md)

## Architecture and authority

```text
                                 ┌─ usage_ledger (PostgreSQL; authoritative token usage)
LLM usage.finalized event ────┤
                                 └─ event_outbox (same PostgreSQL transaction)
                                      ↓ lease-fenced Outbox Relay
                                 Kafka usage.critical.v1
                                      ↓ Go Consumer (explicit offset commit)
                                 ClickHouse inference_events_raw (analysis only)
```

The ledger transaction is the **authoritative accepted token-usage record**, not an invoice. Kafka events and ClickHouse rows may be duplicated by replay; never calculate authoritative usage or cost from an unqualified sum over the ClickHouse raw table.

## Quick start (local demonstration)

To generate ten deterministic, synthetic usage events without starting any services, use Go 1.27.5 or later and run:

```bash
make sample > sample.ndjson
```

The output is newline-delimited JSON, one event per line. This checks event generation only; nothing is written to the ledger or published to Kafka.

Requirements: Go 1.27.5 or later, Docker Engine with Compose. CI and Docker build stages validate the selected Go patch version; this is not a deployed production upgrade.

```bash
go mod download
go mod verify
make infra-up
make kafka-topics

# Terminal A:
make consume
# Terminal B:
make relay
# Terminal C:
make ledger-ingest
```

`make ledger-ingest` generates a reproducible 100-event usage stream and stores it atomically in PostgreSQL + Outbox. Relay handles subsequent Kafka publication; the consumer persists it to ClickHouse.

To run the existing direct-to-Kafka M1 smoke path, use `make publish` in terminal C instead.

## Usage query quickstart (M12)

Run a self-contained demo using Go 1.27.5+, Docker Compose, Bash, curl,
Python 3, OpenSSL and Make. It uses local PostgreSQL port 15432 and HTTP
port 18086 by default.

```bash
make usage-query-demo

# If those ports are already occupied, choose two different free loopback ports:
TELEMETRY_POSTGRES_HOST_PORT=25432 USAGE_QUERY_DEMO_PORT=28086 make usage-query-demo
```

The demo builds the actual generator, ledger writer and query API, creates a
fresh isolated PostgreSQL Compose project, applies migrations, inserts and
replays 16 synthetic events, provisions a restricted project login, and
checks all three authenticated HTTP query endpoints. Expected scoped totals:
2 requests, 408 prompt tokens, 58 completion tokens, 466 total tokens.
The second hourly bucket is empty. It verifies rejection of unauthenticated
and scope-override requests, then revokes the database binding and requires
all three endpoints to return 503. The demo prints synthetic query results
and removes its own project/volumes on exit; it does not start Kafka or
ClickHouse. Never point it at production data. See
[M12 usage query contract and deployment](docs/m12-usage-summary.md) for
manual operation, migrations and credential configuration.

## Published historical cost (M13.10–M13.11 integration candidate)

The project-scoped query runtime supports a default-disabled cost endpoint
when launched with `--enable-published-cost`. It reuses the restricted
usage-reader identity and the immutable published tariff catalog. See
[M12 deployment and opt-in contract](docs/m12-usage-summary.md) and
[tariff catalog](docs/m13-tariff-catalog.md).

The governed consumer checks project scope, contiguous publication evidence,
bounded JSON and exact decimal totals; it has no independent billing authority.
An unavailable or revoked query is not a zero-cost result. ACP and Grafana
cost integration are not deployed. This candidate requires exact-head
consumer/runtime PostgreSQL acceptance, full combined CI and the
[master governance gate](https://github.com/avaargsh/llm-telemetry-pipeline/issues/133).
No production release or invoice guarantee is implied.

## Grafana dashboards quickstart (M14)

The Kafka operator and GenAI receiver/worker dashboards are provisioned by
the local Grafana profile. Export a unique password before starting:

```bash
export GRAFANA_ADMIN_USER=telemetry-admin
export GRAFANA_ADMIN_PASSWORD="$(openssl rand -hex 32)"
make grafana-up
```

Open Grafana at `http://127.0.0.1:13000`. The profile provisions a
Prometheus datasource with UID `prometheus` and both dashboards into the
`LLM Telemetry` folder. Verify provisioning and authentication with
`make grafana-smoke`; run the real Kafka → Prometheus → provisioned Grafana
acceptance with `make grafana-live-smoke`; stop the isolated profile with
`make grafana-down`. This is a loopback-only developer profile, not a
production HA/SLO deployment.
See [M14 Grafana provisioning](docs/m14-grafana-provisioning.md) for the
security boundary and scrape prerequisites. The GenAI worker panels need the
optional worker overlay; receiver panels need the Kubernetes receiver scrape
configuration.

## General Trace query quickstart (local demonstration)

With Go 1.26.11 (Runtime fixture pin), Docker Compose v2, Git, Bash,
OpenSSL, curl, Python 3 and Make:

```bash
make trace-query-demo
```

This starts two isolated Collector + Jaeger/Badger Compose projects with
generated one-time ingress tokens and distinct client CAs, runs the
source-pinned Runtime exporter and queries both stores over mTLS. It
checks cross-scope rejection, equal Trace IDs with distinct spans, and
spoofed tenant fields. Ports 14317/24317 (OTLP) and 17686/27686 (query)
must be free on loopback. It never starts the usage ledger, edits a local
Runtime checkout, or enables production query access. Its own projects
and temporary data are removed on exit. See
[the trace query lab](docs/general-trace-query-lab.md) for boundaries.

## Current capabilities

- Stable Event IDs, v1 schema, SHA-256 payload sealing and deterministic synthetic generator.
- **M1:** Kafka Go Publisher/Consumer, manual offset commits after synchronous confirmed ClickHouse inserts, Docker CI at 1,000 and 100,000 events.
- **M2a merged:** PostgreSQL Ledger + Outbox atomic insert; unique event/request idempotency and conflict detection; lease-fenced Outbox claiming, retry with persistent backoff, and mark-published only after Kafka ACK.
- Real PostgreSQL integration tests and Docker smoke for persisted records across Kafka outage.
- **M2b merged:** malformed or invalidly sealed events are Kafka-ACKed to `events.dlq.v1` before source offsets advance; unknown DLQ ACK is fail-closed.
- **M2c merged:** signed event hash now persisted in ClickHouse; a query-level dedup view excludes unsealed/contradictory Event IDs and an integrity view reports them. This protects analysis counts, not billing.
- **M3a merged:** real Kafka group restart after confirmed CH INSERT/failed source offset commit and lost ClickHouse ACK, with identical event replay verified against raw and trusted views.
- **M3b-P0 merged:** the production ingest-worker now consumes per Kafka coordinator Generation; revoked assignments cannot commit offsets, and real 2-worker/2-partition replay was verified in Kafka/ClickHouse CI ([PR #11](https://github.com/avaargsh/llm-telemetry-pipeline/pull/11)).
- **M3b-P1 merged:** isolated 3-broker KRaft RF=3/minISR=2; real leader failover, ISR rejection, combined-controller quorum loss and recovery of 35 Kafka-ACKed sealed Event IDs (PR #12).
- **M3d merged:** real ClickHouse stop during a Kafka batch; 24 ACKed events, safe committed prefix 8, recovery replays the remaining 16; broker-derived retention headroom and risk classification ([PR #13](https://github.com/avaargsh/llm-telemetry-pipeline/pull/13), all 10 CI gates PASS).
- **M3e merged:** read-only Kafka lag/retention exporter with Prometheus/JSON endpoints, broker OffsetFetch + effective Topic DescribeConfigs, fail-closed stale metrics, 4 promtool-verified alerts and real ClickHouse throttling/catch-up CI ([PR #17](https://github.com/avaargsh/llm-telemetry-pipeline/pull/17); 11/11 CI PASS).
- **M4a merged:** real Prometheus→Alertmanager→webhook firing AND resolved delivery for retention critical, Kafka data gap and collector-unavailable alerts; isolated synthetic metrics, not an external on-call pager ([PR #22](https://github.com/avaargsh/llm-telemetry-pipeline/pull/22); 12/12 CI PASS).
- **M4a+ merged:** actual Kafka group lag/retention and broker unavailability → Dockerized Lag Exporter → Prometheus → Alertmanager → webhook. Warning/Critical/CollectorUnavailable firing+resolved delivered in real CI ([PR #21](https://github.com/avaargsh/llm-telemetry-pipeline/pull/21); 13/13 combined CI PASS); complementary to the synthetic metric delivery tests in PR #22.
- **M3c merged:** read-only bounded PostgreSQL↔ClickHouse reconciliation, report statuses for replay, pending, grace, missing, orphan, hash conflict, mismatched tokens, and orphaned Outbox; machine-readable JSON with nonzero failure/incomplete exit codes.
- Explicitly incomplete: authenticated external on-call destinations and production Alertmanager HA/SLO (CI proves delivery only to an isolated webhook), DLQ redrive/retention governance, resilience beyond tested rebalance and single-partition broker-failure envelopes, independent production Kafka controllers, production rollout of scheduled reconciliation/alerting (M6 provides an implementation and CronJob template), production P95/P99 SLO, production authentication/secret management.

## M7–M9 verification scope

- **M7 merged (#32):** real PostgreSQL 17 synchronous physical standby, old-primary SIGKILL, manual promotion, and Ledger/Outbox idempotency and lease-fencing proof. Not automatic HA or guaranteed RPO/RTO.
- **M8 merged (#33/#34):** three repeatable 25-RPS open-loop trials with scenario-only P95/P99 thresholds and strict evidence. No production SLA.
- **M9 merged (#36):** real open-loop 25 RPS × 180 seconds, PostgreSQL primary SIGKILL with a held uncommitted Ledger/Outbox transaction, manually promoted physical standby, explicit API/Relay reconnection, and all 4,500 unique Event IDs fully reconciled across authoritative PostgreSQL and trusted ClickHouse. The exact-HEAD raw CSV validator, fault-window latency report and final 20/20 regression matrix passed; see [M9 experiment](docs/m9-pg-ha-sustained.md) and [CI evidence](https://github.com/avaargsh/llm-telemetry-pipeline/actions/runs/44868292150). **PASS_EXPERIMENT_ONLY**, never production RPO/RTO or a fault-mode SLO.
- **M3b reconnect hardening merged (#37):** failover clients rebootstrap using only verified live ISR nodes, retaining the exact event key and sealed payload. Three independent full KRaft fault trials passed (35/35 ACKed IDs in each); this does **not** resolve the intermittent voter-key/ISR root-cause investigation.
- [Kafka KRaft ISR recovery #28](https://github.com/avaargsh/llm-telemetry-pipeline/issues/28) and [OSS rights/license #26](https://github.com/avaargsh/llm-telemetry-pipeline/issues/26) remain open.

## Docs

- [M1 runbook](docs/m1-runbook.md)
- [M2 ledger + Outbox](docs/m2-ledger-outbox.md)
- [M2 durable DLQ](docs/m2-dlq.md)
- [M2c replay-safe analytics](docs/m2c-analytics.md)
- [M3a Kafka replay failure experiments](docs/m3a-replay.md)
- [M3b generation-fenced consumer and rebalance experiment](docs/m3b-rebalance.md)
- [M3b-P1 three-broker RF3/minISR2 fault matrix](docs/m3b-ha.md)
- [M3c Ledger/ClickHouse reconciliation](docs/m3c-reconciliation.md)
- [M6 scheduled reconciliation with redacted evidence and a Kubernetes CronJob template](docs/m6-scheduled-reconciliation.md)
- [M3d ClickHouse downtime and retention headroom](docs/m3d-outage.md)
- [M3e live Kafka Lag exporter, Prometheus alerts and slow ClickHouse recovery](docs/m3e-lag-monitor.md)
- [M4a synthetic metric delivery-layer tests](docs/m4a-alert-delivery.md)
- [M4a+ actual Kafka lag to Alertmanager delivery](docs/m4-live-alerts.md)
- [M5 performance baseline, reproducible SLO candidates, and profile comparator](docs/performance.md)
- [M8 sustained fixed-RPS P95/P99 trial reports and fail-closed SLO evaluator](docs/m8-sustained-slo.md)
- [M9 real PostgreSQL HA failover under sustained load](docs/m9-pg-ha-sustained.md)
- [M11.6 durable HTTP exporter, receiver idempotency and worker runtime](docs/m11-durable-http-exporter.md)
- [OSS readiness, rights provenance and release checklist](docs/oss-readiness.md)
- [Security reporting and limitations](SECURITY.md)
- [Contributor preparation and current license boundary](CONTRIBUTING.md)
- [Reliability contract](docs/reliability-contract.md)
- [Verification evidence](docs/verification-record.md)
- [Fault matrix](docs/fault-matrix.md)

**Warning:** The default Compose is single-node Kafka RF=1. The separate three-broker Compose is a disposable combined-mode CI fault lab, not a production deployment pattern. Do not expose local dev passwords or plaintext listeners.


## M11.7: Independent durable receiver runtime

The independent OTLP Receiver, PostgreSQL least-privilege roles, deployment template and verification contract are documented in [M11.7 Receiver Runtime](docs/m11-receiver-runtime.md). Apply migrations in lexical order through `005_genai_observation_receipt_expiry_atomic.sql` for the current M11.8 runtime. Migration 003 adds delivery receipts, 004 adds receiver/worker capabilities, and 005 makes receipt expiry and counters atomic. Existing PostgreSQL volumes require an explicit approved migration; initialization mounts do not upgrade them. See [the M11.8 migration and compatibility contract](docs/m11-durable-observation-queue.md).
