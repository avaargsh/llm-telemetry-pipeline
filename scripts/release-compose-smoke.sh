#!/usr/bin/env bash
# Exercise the actual release images on one disposable local Compose network.
set -Eeuo pipefail
cd "$(dirname "$0")/.."
if [[ -n "${DOCKER_HOST:-}" || -n "${DOCKER_CONTEXT:-}" ||
      "$(docker context inspect --format '{{.Endpoints.docker.Host}}')" != 'unix:///var/run/docker.sock' ]]; then
  echo 'Release smoke requires the default local Linux Docker socket' >&2
  exit 1
fi
tmp="$(mktemp -d)"
export COMPOSE_PROJECT_NAME="telemetry-release-$(basename "$tmp" | tr '[:upper:]' '[:lower:]' | tr -cd 'a-z0-9')"
export RELEASE_SMOKE_TLS_DIR="$tmp"
export RELEASE_SMOKE_HEAD
RELEASE_SMOKE_HEAD="$(git rev-parse HEAD)"
export RELEASE_SMOKE_DB_PASSWORD
RELEASE_SMOKE_DB_PASSWORD="$(openssl rand -hex 20)"
export GENAI_OBSERVATION_RECEIVER_TOKEN
GENAI_OBSERVATION_RECEIVER_TOKEN="$(openssl rand -hex 32)"
export GENAI_OBSERVATION_RECEIVER_URL=https://observation-sink:4318/v1/traces
dsn() { printf 'postgres://%s:%s@postgres:5432/%s?sslmode=disable' "$1" "$RELEASE_SMOKE_DB_PASSWORD" "$2"; }
export GENAI_OBSERVATION_DATABASE_URL RELEASE_SMOKE_INGRESS_DSN RELEASE_SMOKE_SINK_DSN RELEASE_SMOKE_RECONCILE_DSN
GENAI_OBSERVATION_DATABASE_URL="$(dsn release_worker telemetry)"
RELEASE_SMOKE_INGRESS_DSN="$(dsn release_ingress telemetry)"
RELEASE_SMOKE_SINK_DSN="$(dsn release_sink release_sink)"
RELEASE_SMOKE_RECONCILE_DSN="$(dsn release_read telemetry)"
compose=(docker compose -p "$COMPOSE_PROJECT_NAME" -f deployments/docker-compose.yml
  -f deployments/docker-compose-genai-observation-worker.yml -f deployments/docker-compose-release-smoke.yml)
cleanup() {
  rc=$?
  trap - EXIT
  if (( rc )); then
    "${compose[@]}" ps -a >&2 || true
    # No raw service logs or environment dumps: failure receipts are status only.
  fi
  "${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
  rm -rf "$tmp"
  exit "$rc"
}
trap cleanup EXIT
require_ready() {
  local title=$1 i
  shift
  for ((i=0; i<90; i++)); do "$@" && return; sleep 1; done
  echo "Timed out: $title" >&2
  return 1
}
pg() { "${compose[@]}" exec -T -e PGPASSWORD=localdev-only postgres psql -h 127.0.0.1 -X -v ON_ERROR_STOP=1 -U telemetry -d "$1" "${@:2}"; }
kafka() { "${compose[@]}" exec -T kafka "/opt/kafka/bin/$1" --bootstrap-server kafka:19092 "${@:2}"; }
ch() {
  "${compose[@]}" exec -T clickhouse clickhouse-client --user telemetry --password localdev-only \
    --database telemetry --query "$1"
}

# Local host endpoints bind loopback only. The worker trusts this one disposable CA.
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=observation-sink' \
  -addext 'subjectAltName=DNS:observation-ingress,DNS:observation-sink' \
  -addext 'basicConstraints=critical,CA:TRUE' -keyout "$tmp/tls.key" -out "$tmp/tls.crt" >/dev/null 2>&1
printf '[{"token":"%s","tenant_id":"release-smoke"}]\n' "$GENAI_OBSERVATION_RECEIVER_TOKEN" >"$tmp/credentials.json"
chmod 0444 "$tmp/tls.crt"
chmod 0400 "$tmp/tls.key" "$tmp/credentials.json"
sudo chown 10001:10001 "$tmp/tls.key" "$tmp/credentials.json"
"${compose[@]}" config --quiet
"${compose[@]}" up -d postgres clickhouse kafka
require_ready postgres pg telemetry -tAc 'SELECT delivery_receipt_items FROM genai_observation_queue_state' >/dev/null 2>&1
require_ready kafka kafka kafka-topics.sh --list >/dev/null 2>&1
require_ready clickhouse ch 'SELECT count() FROM inference_events_dedup_v1' >/dev/null 2>&1

pg telemetry -v fixture_password="$RELEASE_SMOKE_DB_PASSWORD" <<'SQL'
CREATE ROLE release_ingress LOGIN PASSWORD :'fixture_password';
CREATE ROLE release_sink LOGIN PASSWORD :'fixture_password';
CREATE ROLE release_worker LOGIN PASSWORD :'fixture_password';
CREATE ROLE release_read LOGIN PASSWORD :'fixture_password';
GRANT llm_telemetry_observation_receiver TO release_ingress, release_sink;
GRANT llm_telemetry_observation_worker TO release_worker;
GRANT SELECT ON usage_ledger,event_outbox TO release_read;
ALTER ROLE release_read SET default_transaction_read_only = on;
CREATE DATABASE release_sink;
SQL
for migration in migrations/postgres/*.sql; do pg release_sink <"$migration" >/dev/null; done
ch "CREATE USER release_read IDENTIFIED WITH sha256_password BY '$RELEASE_SMOKE_DB_PASSWORD'" >/dev/null
ch 'GRANT SELECT ON telemetry.* TO release_read' >/dev/null

kafka kafka-topics.sh --create --topic release.compose.smoke --partitions 1 --replication-factor 1 --config message.timestamp.type=LogAppendTime
printf 'synthetic-one\nsynthetic-two\n' | kafka kafka-console-producer.sh --topic release.compose.smoke
kafka kafka-consumer-groups.sh --group release-compose --topic release.compose.smoke --reset-offsets --to-earliest --execute

"${compose[@]}" build observation-ingress observation-sink genai-observation-worker lag-exporter reconcile-smoke
"${compose[@]}" up -d observation-ingress observation-sink genai-observation-worker lag-exporter
ingress=$("${compose[@]}" port observation-ingress 4318); ingress=${ingress##*:}
lag=$("${compose[@]}" port lag-exporter 9108); lag=${lag##*:}
curl_lab=(curl --noproxy '*' -fsS --max-time 3 --cacert "$tmp/tls.crt" --resolve "observation-ingress:$ingress:127.0.0.1")
require_ready receiver "${curl_lab[@]}" "https://observation-ingress:$ingress/readyz"
lag_ready() {
  local metrics
  metrics="$(curl --noproxy '*' -fsS --max-time 3 "http://127.0.0.1:$lag/metrics")" || return 1
  grep -Fxq 'llm_telemetry_lag_scrape_success 1' <<<"$metrics" &&
    grep -Fxq 'llm_telemetry_kafka_lag_offsets{group="release-compose",topic="release.compose.smoke",partition="0"} 2' <<<"$metrics"
}
require_ready 'live Kafka lag for two synthetic messages' lag_ready

# Fixed synthetic trace/span identity; no user data or model call.
"${curl_lab[@]}" -H "Authorization: Bearer $GENAI_OBSERVATION_RECEIVER_TOKEN" \
  -H 'Content-Type: application/json' --data-binary \
  '{"resourceSpans":[{"scopeSpans":[{"scope":{"name":"release-smoke"},"spans":[{"traceId":"0123456789abcdef0123456789abcdef","spanId":"0123456789abcdef","status":{"code":1},"attributes":[{"key":"gen_ai.provider.name","value":{"stringValue":"openai"}},{"key":"gen_ai.operation.name","value":{"stringValue":"chat"}}]}]}]}]}' \
  "https://observation-ingress:$ingress/v1/traces" >/dev/null
observation_delivered() {
  local source sink metrics
  source="$(pg telemetry -tAc 'SELECT count(*) FROM genai_observations')" || return 1
  sink="$(pg release_sink -tAc 'SELECT (SELECT count(*) FROM genai_observations)::text || chr(58) || (SELECT count(*) FROM genai_observation_delivery_receipts)::text')" || return 1
  metrics="$(curl --noproxy '*' -fsS --max-time 3 http://127.0.0.1:19109/metrics)" || return 1
  [[ "$source" == 0 && "$sink" == 1:1 ]] &&
    grep -Fxq 'llm_telemetry_genai_worker_acknowledged_total 1' <<<"$metrics"
}
require_ready 'durably ACKed worker delivery into independent database' observation_delivered
"${compose[@]}" run --rm --no-deps -T reconcile-smoke --window-minutes 1 --max-records 10 >"$tmp/reconcile.json"
python3 - "$tmp/reconcile.json" "$RELEASE_SMOKE_HEAD" <<'PY'
import json
import sys
with open(sys.argv[1]) as source:
    receipt = json.load(source)
assert receipt["head_sha"] == sys.argv[2] and receipt["status"] == "PASS", receipt
assert receipt["ledger_events"] == receipt["analytics_events"] == 0, receipt
assert receipt["findings_redacted"] and "findings" not in receipt, receipt
print("PASS release Compose: live Kafka lag=2; separate receiver durable rows=1/1; sender ACK=1; read-only reconciliation PASS")
PY
