# M15 Gate C — authenticated OTLP ingress and Collector metadata partition pilot

Companion to [Gate A](m15-gate-a-resolver.md) and [Gate B](m15-gate-b-edge-pilot.md). This is a disposable integration fixture, not a production Collector deployment or a multi-tenant backend acceptance.

## Purpose

Gate B proves that a JWT-authenticated workload receives catalog-derived scope from PostgreSQL through a private Envoy ext_authz check. Gate C extends the test through an actual OTLP/HTTP ingress and a real OpenTelemetry Collector Contrib process.

The test exercises this path:

```
Workload OTLP/HTTP JSON over HTTP/2 + Bearer JWT
  -> Envoy JWT authn (signature, issuer, audience, exp/nbf)
  -> private ext_authz over Envoy-to-check mTLS
  -> current PostgreSQL workload binding
  -> Envoy adds catalog-derived tenant/project/revision
  -> mTLS Collector OTLP/HTTP receiver
  -> include_metadata: true
  -> batch processor partitions by tenant/project/revision metadata
  -> headers_setter from_context
  -> OTLP/HTTP exporter
  -> disposable echo backend verifies authoritative headers
```

## Collector contract

The pilot uses the existing immutable Collector Contrib v0.120.0 image digest from the trace-query lab. It uses the v0.120.0 `headers_setter` extension, which is **alpha**.

The receiver is configured with:

- HTTP OTLP receiver `include_metadata: true`.
- TLS 1.3 and a client CA that trusts only the Envoy proxy certificate authority.
- No direct public or host-published Collector port.

The batch processor preserves the exact authorization metadata keys:

- `x-ltp-tenant-id`
- `x-ltp-project-id`
- `x-ltp-authz-revision`

It uses `metadata_cardinality_limit: 2` for this two-tenant fixture. This is important: Collector batch metadata creates a separate batcher per distinct metadata combination. In production, cardinality must be bounded deliberately because each distinct combination creates a long-lived batcher and pending buffer.

The v0.120.0 headers setter reads values using `from_context` from the authenticated receiver metadata. In this version it supports the context/static value sources used by this pilot; it does not derive authority from span/resource attributes or offer the later `from_attribute` source. It adds:

- `X-Scope-OrgID` from `x-ltp-tenant-id`
- `X-Ltp-Project-Id` from `x-ltp-project-id`
- `X-Ltp-Authz-Revision` from `x-ltp-authz-revision`

References: [headers_setter v0.120.0](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.120.0/extension/headerssetterextension), [OTLP receiver v0.120.0](https://github.com/open-telemetry/opentelemetry-collector/tree/v0.120.0/receiver/otlpreceiver), [batch processor v0.120.0](https://github.com/open-telemetry/opentelemetry-collector/tree/v0.120.0/processor/batchprocessor), [TLS configuration v0.120.0](https://github.com/open-telemetry/opentelemetry-collector/tree/v0.120.0/config/configtls).

## Acceptance cases

The exact-head M15 workflow runs a real containerized Collector and Envoy, not a mocked Collector config parser.

- Two distinct workload JWTs resolve to two current PostgreSQL tenant/project bindings.
- Both requests use the same Trace ID and contain the same deliberately forged `tenant.id` resource attribute. The resource attribute is not used as an authority source.
- Both requests enter Envoy over HTTP/2; JWT authentication and ext_authz run before forwarding.
- Envoy-to-Collector traffic is TLS 1.3 mTLS. The Collector requires the Envoy client certificate. The pilot tests HTTP/2 on the workload-to-Envoy leg; the Envoy-to-Collector OTLP/HTTP upstream is allowed to negotiate HTTP/1.1.
- The Collector receives the authorization headers as request metadata and the batch processor partitions by all three scope keys.
- The exporter emits two distinct requests. The echo backend must receive exactly one authoritative tenant/project/revision tuple per export.
- The backend rejects missing/duplicate scope headers, empty payloads, wrong paths and any forwarded bearer token or verified identity header.
- A client-supplied tenant scope header is denied by ext_authz before the Collector.
- A direct request to the Collector without the Envoy client certificate fails at the TLS handshake.

The test does not query a real multi-tenant trace store. The echo backend proves metadata propagation and export partitioning only.

## Limitations and HOLD

- The v0.120.0 headers setter extension is alpha; evaluate its stability and support before production adoption.
- The test uses OTLP/HTTP JSON from the workload to exercise the actual HTTP/2 edge path. It does not claim gRPC ingress acceptance.
- Envoy-to-Collector uses a dedicated mTLS cluster, but the exporter-to-echo hop is plaintext on the disposable host network.
- The echo backend is not Tempo, Mimir or another tenant-aware storage system. No query authorization, cross-tenant readback, retention, deletion or persistence is proven.
- No remote enterprise IdP/JWKS rotation, production certificate custody, revocation propagation SLO, rate limiting, resource quotas, audit of every trace decision, production Collector deployment or independent security review is included.
- The fixture is not a production approval and must not be used with customer data or production credentials.

Production Gate C still requires a selected tenant-aware backend, backend network-bypass prevention, independent read-path authorization, real cross-tenant write/read tests, retention and deletion semantics, and a separate review of the alpha extension or an alternative supported implementation.
