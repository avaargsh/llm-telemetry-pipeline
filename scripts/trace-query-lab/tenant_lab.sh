#!/usr/bin/env bash
# CI-only, two completely separate data-plane fixtures. No production resources.
set -euo pipefail
lab="$RUNNER_TEMP/trace-tenant-lab"
root="$PWD"
jaeger_image="cr.jaegertracing.io/jaegertracing/jaeger@sha256:3823829974ccfc2485d2e48b165579091f32295022ae80ca49704e2f4834116e"
collector_image="otel/opentelemetry-collector-contrib@sha256:85ac41c2db88d0df9bd6145e608a3cb023f5d8443868adbfbbf66efb51087917"
cleanup() {
  docker rm -f trace-tenant-a-collector trace-tenant-b-collector trace-tenant-a-jaeger trace-tenant-b-jaeger >/dev/null 2>&1 || true
  docker network rm trace-tenant-a-net trace-tenant-b-net >/dev/null 2>&1 || true
  rm -rf "$lab"
}
trap cleanup EXIT
umask 077
mkdir -p "$lab"
# Shared server trust is only a lab certificate; each query client CA differs.
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=127.0.0.1 \
  -addext subjectAltName=IP:127.0.0.1 -keyout "$lab/server.key" -out "$lab/server.pem" 2>/dev/null
for tenant in a b; do
  dir="$lab/$tenant"
  mkdir -p "$dir/tls" "$dir/data/keys" "$dir/data/values"
  cp "$lab/server.key" "$lab/server.pem" "$dir/tls/"
  openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj "/CN=fixture-client-ca-$tenant" \
    -keyout "$dir/ca.key" -out "$dir/tls/client-ca.pem" 2>/dev/null
  openssl req -newkey rsa:2048 -nodes -subj "/CN=fixture-query-$tenant" \
    -keyout "$dir/client.key" -out "$dir/client.csr" 2>/dev/null
  printf 'extendedKeyUsage=clientAuth\n' > "$dir/client.ext"
  openssl x509 -req -in "$dir/client.csr" -CA "$dir/tls/client-ca.pem" -CAkey "$dir/ca.key" \
    -CAcreateserial -days 1 -extfile "$dir/client.ext" -out "$dir/client.pem" 2>/dev/null
  if [ "$tenant" = a ]; then ingest=14317; query=17686; else ingest=24317; query=27686; fi
  docker network create "trace-tenant-$tenant-net" >/dev/null
  docker run -d --name "trace-tenant-$tenant-jaeger" --network "trace-tenant-$tenant-net" --network-alias jaeger \
    --user "$(id -u):$(id -g)" -p "127.0.0.1:$query:16686" --cap-drop ALL --security-opt no-new-privileges \
    -v "$root/deployments/trace-query-lab/jaeger-tenant.yaml:/lab/jaeger.yaml:ro" \
    -v "$dir/tls:/lab/tls:ro" -v "$dir/data:/lab/data:rw" "$jaeger_image" --config=/lab/jaeger.yaml >/dev/null
  docker run -d --name "trace-tenant-$tenant-collector" --network "trace-tenant-$tenant-net" \
    -p "127.0.0.1:$ingest:4317" --user "$(id -u):$(id -g)" --cap-drop ALL --security-opt no-new-privileges --read-only \
    -e "LAB_INGEST_TOKEN=fixture-tenant-$tenant-0123456789abcdef0123456789" \
    -v "$root/deployments/trace-query-lab/collector-tenant.yaml:/etc/otelcol-contrib/config.yaml:ro" \
    -v "$dir/tls:/lab/tls:ro" "$collector_image" --config=/etc/otelcol-contrib/config.yaml >/dev/null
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
cp "$root/scripts/trace-query-lab/runtime_tenant_test.go.txt" "$root/runtime-source/internal/tracecontext/telemetry_tenant_lab_test.go"
(
  cd "$root/runtime-source"
  RUNTIME_TENANT_LAB_CA="$lab/server.pem" go test -race -count=1 -v -run '^TestTelemetryTenantRoutingLab$' ./internal/tracecontext | tee "$lab/tenant.log"
)
python3 "$root/scripts/trace-query-lab/verify_tenants.py" "$lab"
