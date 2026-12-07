#!/usr/bin/env bash
# Disposable developer/CI demo. Never targets an existing project or production.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
export GOTOOLCHAIN=local
test "$(go env GOVERSION)" = go1.26.11
docker compose version >/dev/null
sha="$(cat "$root/scripts/trace-query-lab/runtime-source.sha")"
[[ "$sha" =~ ^[0-9a-f]{40}$ ]]
umask 077
lab="$(mktemp -d "${TMPDIR:-/tmp}/trace-tenant-lab.XXXXXXXX")"
suffix="$(openssl rand -hex 6)"
compose_for() {
  local tenant="$1" ingest query
  shift
  if [ "$tenant" = a ]; then ingest=14317; query=17686; else ingest=24317; query=27686; fi
  LAB_SCOPE_DIR="$lab/$tenant" LAB_UID_GID="$(id -u):$(id -g)" \
    LAB_INGEST_PORT="$ingest" LAB_QUERY_PORT="$query" \
    LAB_INGEST_TOKEN="$(cat "$lab/$tenant/token")" \
    docker compose --project-name "trace-lab-$suffix-$tenant" \
    -f "$root/deployments/trace-query-lab/compose.yaml" "$@"
}
cleanup() {
  local status=$? failed=0 tenant
  trap - EXIT
  for tenant in a b; do
    if [ -f "$lab/$tenant/attempted" ]; then
      if ! compose_for "$tenant" down --remove-orphans >/dev/null 2>&1; then
        printf 'Cleanup failed: project trace-lab-%s-%s, state retained at %s\n' "$suffix" "$tenant" "$lab" >&2
        failed=1
      fi
    fi
  done
  if [ "$failed" = 0 ]; then
    rm -rf -- "$lab"
  else
    exit 1
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
# Use immutable source bytes in a private temporary checkout, never edit a user's
# existing Runtime checkout. CI can reuse the already fetched exact git object.
mkdir "$lab/runtime"
if [ -n "${TRACE_LAB_RUNTIME_SOURCE:-}" ]; then
  test "$(git -C "$TRACE_LAB_RUNTIME_SOURCE" rev-parse HEAD)" = "$sha"
  git -C "$TRACE_LAB_RUNTIME_SOURCE" archive "$sha" | tar -x -C "$lab/runtime"
else
  git -C "$lab/runtime" init -q
  git -C "$lab/runtime" fetch --depth=1 https://github.com/avaargsh/agent-runtime.git "$sha"
  git -C "$lab/runtime" checkout --detach FETCH_HEAD
  test "$(git -C "$lab/runtime" rev-parse HEAD)" = "$sha"
fi
# Shared server trust is confined to the fixture; each query client CA differs.
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=127.0.0.1 \
  -addext subjectAltName=IP:127.0.0.1 -keyout "$lab/server.key" -out "$lab/server.pem" 2>/dev/null
for tenant in a b; do
  dir="$lab/$tenant"
  mkdir -p "$dir/tls" "$dir/data/keys" "$dir/data/values"
  openssl rand -hex 32 > "$dir/token"
  cp "$lab/server.key" "$lab/server.pem" "$dir/tls/"
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=fixture-client-ca-$tenant" \
    -keyout "$dir/ca.key" -out "$dir/tls/client-ca.pem" 2>/dev/null
  openssl req -newkey rsa:2048 -nodes -subj "/CN=fixture-query-$tenant" \
    -keyout "$dir/client.key" -out "$dir/client.csr" 2>/dev/null
  printf 'extendedKeyUsage=clientAuth\n' > "$dir/client.ext"
  openssl x509 -req -in "$dir/client.csr" -CA "$dir/tls/client-ca.pem" -CAkey "$dir/ca.key" \
    -CAcreateserial -days 1 -extfile "$dir/client.ext" -out "$dir/client.pem" 2>/dev/null
  if [ "$tenant" = a ]; then ingest=14317; query=17686; else ingest=24317; query=27686; fi
  touch "$dir/attempted"
  compose_for "$tenant" config --quiet
  compose_for "$tenant" up -d
  for i in $(seq 1 60); do
    if curl -fsS --cacert "$lab/server.pem" --cert "$dir/client.pem" --key "$dir/client.key" "https://127.0.0.1:$query/api/v3/services" >/dev/null 2>&1; then break; fi
    sleep 1
  done
  curl -fsS --cacert "$lab/server.pem" --cert "$dir/client.pem" --key "$dir/client.key" "https://127.0.0.1:$query/api/v3/services" >/dev/null
  for i in $(seq 1 30); do
    if (echo >/dev/tcp/127.0.0.1/"$ingest") 2>/dev/null; then break; fi
    sleep 1
  done
  (echo >/dev/tcp/127.0.0.1/"$ingest") 2>/dev/null
done
cp "$root/scripts/trace-query-lab/runtime_tenant_test.go.txt" "$lab/runtime/internal/tracecontext/telemetry_tenant_lab_test.go"
# Keep the raw test log private and independently reject any leaked credentials.
if ! (
  cd "$lab/runtime"
  RUNTIME_TENANT_LAB_CA="$lab/server.pem" \
  RUNTIME_TENANT_LAB_TOKEN_A="$(cat "$lab/a/token")" \
  RUNTIME_TENANT_LAB_TOKEN_B="$(cat "$lab/b/token")" \
    go test -race -count=1 -v -run '^TestTelemetryTenantRoutingLab$' ./internal/tracecontext
) >"$lab/tenant.log" 2>&1; then
  sed -e "s/$(cat "$lab/a/token")/[REDACTED]/g" -e "s/$(cat "$lab/b/token")/[REDACTED]/g" "$lab/tenant.log" >&2
  exit 1
fi
python3 "$root/scripts/trace-query-lab/verify_tenants.py" "$lab"
grep -F -- '--- PASS: TestTelemetryTenantRoutingLab (' "$lab/tenant.log"
printf 'PASS Compose trace-query demo: exact Runtime source %s; ephemeral projects will be removed\n' "$sha"
