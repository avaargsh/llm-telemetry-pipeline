.PHONY: test test-race sample infra-up infra-down kafka-topics publish consume

test:
	go test ./...

test-race:
	go test -race ./...

sample:
	@go run ./cmd/event-generator --count 10 --seed sample --start 2026-11-16T11:00:00Z

infra-up:
	docker compose -f deployments/docker-compose.yml up -d

infra-down:
	docker compose -f deployments/docker-compose.yml down

kafka-topics:
	bash scripts/bootstrap-topics.sh

# M1 smoke path: run make infra-up && make kafka-topics first.
publish:
	go run ./cmd/event-generator --count 100000 --seed m1-smoke --start 2026-11-16T11:00:00Z | go run ./cmd/event-producer

consume:
	go run ./cmd/ingest-worker

.PHONY: ledger-ingest relay m2-smoke

ledger-ingest:
	go run ./cmd/event-generator --count 100 --seed local-m2 --start 2026-11-16T11:00:00Z | go run ./cmd/usage-ledger-ingest

relay:
	go run ./cmd/outbox-relay

m2-smoke:
	bash scripts/m2-smoke.sh

.PHONY: kafka-ha-smoke

# Dedicated three-broker fault lab; stops/removes its isolated volumes on exit.
kafka-ha-smoke:
	bash scripts/m3b-ha-smoke.sh

.PHONY: m3d-outage-smoke

# Stops/restarts ClickHouse in isolated disposable Docker volumes.
m3d-outage-smoke:
	bash scripts/m3d-ch-outage-smoke.sh

.PHONY: lag-exporter m3e-lag-smoke

# Read-only Kafka group observer; requires an established committed group
# and LogAppendTime topic (see docs/m3e-lag-monitor.md).
lag-exporter:
	go run ./cmd/lag-exporter

# Disposable Kafka/ClickHouse environment, built-in failure injection.
m3e-lag-smoke:
	bash scripts/m3e-lag-throttle-smoke.sh

.PHONY: m4a-alert-smoke

# Disposable Prometheus/Alertmanager webhook-delivery fault lab.
m4a-alert-smoke:
	bash scripts/m4a-alert-delivery-smoke.sh

.PHONY: m4-alert-e2e

# Live Kafka → exporter → Prometheus → Alertmanager → disposable webhook;
# separate from the synthetic metric M4a delivery-layer test above.
m4-alert-e2e:
	bash scripts/m4-alert-delivery-smoke.sh

.PHONY: m5a-http-recovery-smoke

# Disposable full-path test: HTTP-authenticated PG ingestion while Kafka is
# down, followed by Relay/ClickHouse recovery and strict reconciliation.
m5a-http-recovery-smoke:
	bash scripts/m5a-http-recovery-smoke.sh

.PHONY: m5b-outbox-crash-smoke

# Real Kafka ACK, simulated Relay crash before PG mark, fenced retry.
m5b-outbox-crash-smoke:
	bash scripts/m5b-relay-ack-crash-smoke.sh

.PHONY: m6-scheduled-reconcile-tests m6-scheduled-reconcile-smoke

# Deterministic UTC scheduler and redacted receipt contract unit tests.
m6-scheduled-reconcile-tests:
	python3 -m unittest discover -s scripts -p 'test_m6_scheduled_reconcile.py' -v

# Disposable PostgreSQL/ClickHouse reconciliation PASS and FAIL evidence lab.
m6-scheduled-reconcile-smoke:
	bash scripts/m6-reconcile-smoke.sh

.PHONY: m5-performance-smoke m5-performance-tests

# Disposable real stack throughput/latency/resource baseline (not a production SLO).
m5-performance-smoke:
	bash scripts/m5-performance-smoke.sh

m5-performance-tests:
	python3 -m unittest discover -s scripts -p 'test_m5_*.py' -v

.PHONY: m8-sustained-tests m8-sustained-smoke

# Strict open-loop pacing and per-window P95/P99 SLO contract tests.
m8-sustained-tests:
	python3 -m unittest discover -s scripts -p 'test_m8_sustained.py' -v

# Three independently isolated 45s, >=1000-event full-stack paced trials.
m8-sustained-smoke:
	bash scripts/m8-sustained-smoke.sh

.PHONY: m7-postgres-ha-smoke

# Disposable physical streaming standby and manual promotion fault proof.
m7-postgres-ha-smoke:
	bash scripts/m7-pgha-failover-smoke.sh

.PHONY: m9-pg-ha-sustained-smoke m9-pg-ha-sustained-tests

# M9: sustained open-loop requests across real PG SIGKILL + manual promotion.
m9-pg-ha-sustained-smoke:
	bash scripts/m9-pgha-sustained-smoke.sh

m9-pg-ha-sustained-tests:
	python3 -m unittest discover -s scripts -p 'test_m9_failover.py' -v

.PHONY: genai-observation-worker

# Durable non-authoritative GenAI observation delivery worker.
# Requires GENAI_OBSERVATION_DATABASE_URL, GENAI_OBSERVATION_RECEIVER_URL and
# GENAI_OBSERVATION_RECEIVER_TOKEN in the environment.
genai-observation-worker:
	go run ./cmd/genai-observation-worker

.PHONY: usage-query-demo

# Disposable PostgreSQL-only demonstration; uses localhost ports 15432/18086.
usage-query-demo:
	bash scripts/m12-usage-query-demo.sh


.PHONY: grafana-up grafana-down grafana-smoke

# Local-only Prometheus + Grafana profile. GRAFANA_ADMIN_PASSWORD is mandatory.
grafana-up:
	docker compose -f deployments/docker-compose.yml -f deployments/docker-compose-observability.yml -f deployments/docker-compose-grafana.yml up -d prometheus grafana

grafana-down:
	docker compose -f deployments/docker-compose.yml -f deployments/docker-compose-observability.yml -f deployments/docker-compose-grafana.yml down

# Disposable authenticated Grafana provisioning/API acceptance test.
grafana-smoke:
	bash scripts/m14-grafana-provisioning-smoke.sh

.PHONY: grafana-live-smoke

# Real disposable Kafka -> lag-exporter -> Prometheus -> Grafana dashboard acceptance.
grafana-live-smoke:
	bash scripts/m14-grafana-live-smoke.sh

.PHONY: trace-query-demo

# Disposable two-scope Compose demo, pinned Runtime source and mTLS readback.
trace-query-demo:
	bash scripts/trace-query-lab/tenant_lab.sh

.PHONY: m15-trace-authz-tests

# Unit tests run everywhere; PostgreSQL integration requires TEST_POSTGRES_DSN
# against a disposable database with migrations 001-011 applied.
m15-trace-authz-tests:
	go test -count=1 -v ./internal/traceauthz
