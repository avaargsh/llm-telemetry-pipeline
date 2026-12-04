# M15 Gate C — authenticated Collector-to-Tempo tenant propagation

**Status: Gate C design plus a disposable Collector config candidate. Pinned-image config validation passed; live Collector→Tempo data-plane and query acceptance remain outstanding.**
**Owner:** LLM Telemetry Pipeline (LTP). **Consumer:** ACP remains read-only.
**Date:** 2026-12-04.

This document defines the next integration gate after the disposable Envoy JWT → mTLS ext_authz → PostgreSQL resolver pilot. It does not approve a production Collector, Tempo deployment, identity provider, retention policy, or customer-data capture.

## 1. Current evidence and exact boundary

- LTP PR #120 Gate B tested source `e3ba4165f8390339da3db8aa56457790552cbd53`: official Envoy v1.40.1, mandatory JWT, TLS 1.3 mTLS ext_authz, real PostgreSQL binding lookup, positive scope delivery and deny-before-upstream checks (20/20 Envoy subtests).
- The current PR head `9938aefb2428daa41b21a81fa1c010b5d27fad9e` is a documentation/workflow-trigger follow-up. Its M15 workflow passed; the complete repository matrix was 22/23 successful with the sustained PostgreSQL HA workflow still running at the time of this note.
- The tested upstream is a loopback echo. It does not prove OTLP payload forwarding, Collector metadata propagation, Tempo storage isolation, query-time authorization, or response minimization.
- The existing `deployments/trace-query-lab` is a separate static two-scope Jaeger fixture. It uses separate Collector/Jaeger projects, static bearer tokens, separate stores and query client CAs. Preserve it as a static regression; do not describe it as dynamic tenant authorization.
- Commit `b51f7c42a660714fd243ded0ac0a379dab6ce3a3` adds `deployments/trace-query-lab/collector-dynamic-tempo.yaml` and a hosted config-validation step. The exact pinned Collector image reports build version `0.120.1`; its component inventory contains `headers_setter` and `otlphttp`, and `otelcol-contrib validate` accepts the candidate configuration. This validates configuration/component availability only, not a live exporter request or Tempo storage.

## 2. Proposed trust flow

### 2.1 Ingest

1. Client sends OTLP through the only exposed Envoy listener. Envoy requires a signed JWT with the ingest audience and validates issuer, signature, expiry and time bounds.
2. Envoy removes all client-supplied scope/identity selectors, including `x-ltp-tenant-id`, `x-ltp-project-id`, `x-ltp-authz-revision`, `x-scope-orgid`, `x-tenant`, baggage and resource-derived tenant hints.
3. Envoy calls the private ext_authz check over TLS 1.3 mTLS. LTP resolves the workload subject against the current PostgreSQL catalog and returns exactly one tenant, project and revision. No client claim or payload attribute supplies scope.
4. Envoy forwards the original OTLP body to the private Collector and adds only the authorization response's `x-ltp-tenant-id` (and, if required for audit, project/revision) to the upstream request. The Collector accepts traffic only from the dedicated Envoy client identity; direct ingress is blocked.
5. Collector preserves the trusted request metadata through processing and sets exactly one `X-Scope-OrgID` on the Tempo exporter. It must not derive tenant identity from resource/span attributes.
6. Tempo has multi-tenancy enabled and accepts OTLP only on private network paths. Missing tenant headers are rejected; no anonymous/default tenant is configured.

### 2.2 Collector metadata propagation candidate

The candidate configuration uses existing OpenTelemetry Collector mechanisms:

- OTLP receiver: enable `include_metadata: true` for both HTTP and gRPC.
- Batch processor: set `metadata_keys: [x-ltp-tenant-id]` and a deliberately bounded `metadata_cardinality_limit`. A tenant-specific batch must never combine records from different request metadata values.
- `headers_setter` client-authenticator: use `from_context: x-ltp-tenant-id` with `action: upsert` to set `X-Scope-OrgID` on the OTLP exporter to Tempo.
- Do not configure `default_value`. Missing metadata must not silently become a shared or anonymous tenant; Tempo's multi-tenancy requirement must reject the export.
- Pin the exact Collector image digest and verify its build-info and component inventory before relying on the extension. The digest already used by the static Jaeger fixture is a test starting point, not a production approval.

Important limitations:

- The upstream `headers_setter` extension is currently **Alpha**. It is acceptable only as a disposable integration candidate. It is not approved as a production dependency without version-pinned tests, stability review and an alternative/rollback plan.
- The extension reads request metadata/context, not telemetry resource attributes. This is the required boundary: never copy `tenant.id`, baggage or a span attribute into the backend tenant header.
- The batch processor creates per-metadata batchers and consumes memory per distinct value. Set and test a small cardinality bound, expose the cardinality metric, and define behavior when the limit is exceeded.
- Persistent queues and retry behavior must be tested on the exact Collector version. Confirm that client metadata survives batching, queue persistence/restart and retry; an auth-extension context is not interchangeable with client metadata.

Candidate file: [collector-dynamic-tempo.yaml](../deployments/trace-query-lab/collector-dynamic-tempo.yaml). It configures both OTLP/gRPC and OTLP/HTTP receivers with metadata capture, bounded per-tenant batching, and an OTLP/HTTP Tempo exporter. The current fixture uses an internal plaintext Tempo endpoint only as a placeholder; it must be replaced with authenticated TLS/mTLS before any production consideration.

References:
- [Headers Setter Extension](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/extension/headerssetterextension) — currently Alpha; `from_context` requires receiver `include_metadata` and batch `metadata_keys`.
- [Batch processor metadata batching](https://go.opentelemetry.io/collector/processor/batchprocessor) — metadata cardinality creates per-value batchers and is bounded.
- [Collector security best practices](https://opentelemetry.io/docs/security/config-best-practices/).

### 2.3 Tempo backend and query boundary

Tempo is a candidate backend, not yet selected for production.

- Set `multitenancy_enabled: true` on all relevant Tempo components. This requires `X-Scope-OrgID` on every ingest and query request.
- Explicitly set `query_frontend.multi_tenant_queries_enabled: false`. Tempo documents cross-tenant federation using pipe-separated tenant IDs in `X-Scope-OrgID`; relying on the default is not acceptable for this boundary.
- Enforce one bounded, valid tenant ID per request. Reject duplicate, comma-coalesced and pipe-delimited values. Never accept a caller-provided `X-Scope-OrgID`.
- Tempo does not include an authentication layer. Keep all Tempo APIs private; the only query path is an authenticated LTP query gateway.
- The LTP query gateway must revalidate the human identity and current project membership on every request, resolve the tenant from the catalog, query Tempo with that one tenant, and return only the ACP metadata allowlist. It must not return raw prompts, completions, tool arguments/results, arbitrary span attributes or unredacted exception text.
- ACP must not query Tempo directly, reuse a workload credential for a human query, or treat a trace attribute as an authorization grant.

References:
- [Tempo multi-tenancy](https://grafana.com/docs/tempo/latest/operations/manage-advanced-systems/multitenancy/) — scoped OTLP writes/reads use `X-Scope-OrgID`.
- [Tempo authentication](https://grafana.com/docs/tempo/latest/operations/authentication/) — no built-in auth layer; use an authenticating reverse proxy.
- [Tempo cross-tenant query federation](https://grafana.com/docs/tempo/latest/operations/manage-advanced-systems/cross_tenant_query/) — pipe-separated tenant IDs enable federation; clients must not set this header.
- [Tempo tenant ID constraints](https://grafana.com/docs/tempo/latest/configuration/tenant-ids/).

## 2.4 Gate C1 live data-plane candidate

The current C0 config validation is not live ingest evidence. A separate candidate now adds
`internal/traceauthz/collector_pilot_test.go` and
[the Gate C1 acceptance notes](m15-gate-c-collector-metadata.md).

The candidate starts the pinned Envoy and Collector containers, sends HTTP/2 OTLP/JSON
requests and OTLP/gRPC Export RPCs with distinct JWT workload identities through Envoy,
resolves both scopes from PostgreSQL, and forwards them over mTLS to the corresponding
Collector receivers. The Collector receivers capture request metadata, the batch processor
partitions by tenant/project/revision, and the v0.120.1 alpha headers setter adds the
catalog-derived scope to an OTLP/HTTP exporter.
A disposable echo backend verifies separate tenant-scoped export requests, rejects
credential leakage and missing/duplicate scope headers, and a direct Collector request
without the Envoy client certificate must fail at TLS.

This is still a candidate until exact-head CI passes. The echo backend is not Tempo and
does not prove persistent storage, query authorization or cross-tenant readback.

## 3. Required implementation sequence

### Gate C0 — pin and validate components

- Resolve immutable Collector and Tempo image digests; record version, build-info, component inventory and license/provenance. The current Collector fixture image is pinned to `otel/opentelemetry-collector-contrib@sha256:85ac41c2db88d0df9bd6145e608a3cb023f5d8443868adbfbbf66efb51087917` and reports build version `0.120.1`; this is not a production image approval.
- Validate a minimal Collector config containing both OTLP/HTTP and OTLP/gRPC receivers, `include_metadata`, bounded batch metadata and the candidate headers-setter exporter. The candidate config passed `otelcol-contrib validate` and component checks on exact CI head `b51f7c42a660714fd243ded0ac0a379dab6ce3a3` (M15 run [47270313393](https://github.com/avaargsh/llm-telemetry-pipeline/actions/runs/47270313393)). No live data was exported to Tempo.
- Validate Tempo multi-tenancy and explicitly disabled cross-tenant federation.
- Confirm all listener, health, query and storage ports are private; only Envoy ingress is reachable by clients.

### Gate C1 — real OTLP ingest and scope propagation

- Extend the edge route contract to accept only the exact OTLP/HTTP `POST /v1/traces` path and exact OTLP/gRPC `POST /opentelemetry.proto.collector.trace.v1.TraceService/Export` method path. Keep all other methods and paths denied.
- Configure Envoy HTTP/2 ALPN and upstream HTTP/2 where gRPC is used. Do not infer gRPC support from the existing HTTP/1.1 pilot.
- Send both HTTP/2 OTLP/HTTP and OTLP/gRPC through Envoy to the actual Collector.
- Create two real workload bindings, A and B. Ingest the same Trace ID for both tenants with different span names and distinct synthetic canaries.
- Read the backend's scoped results and prove A contains only A's canary and B contains only B's canary.

### Gate C2 — query-time authorization and response minimization

- Implement an LTP-owned query API; do not expose Tempo directly.
- Each query must validate a human JWT with the query audience and resolve current project membership in PostgreSQL. No stale authorization cache.
- Query the exact trace ID with one catalog-derived tenant. Test current membership revocation and reassignment.
- Return a strict, versioned allowlist for agent/model, generation, proposal/execution distinction, source timestamps, categorical errors and usage presence. Missing usage stays absent; explicit zero remains zero.
- Verify the same Trace ID in A and B returns tenant-specific content only. An A query must never contain B's canary.

### Gate C3 — failure, privacy and security acceptance

- Reject forged/duplicate/missing tenant headers, forged `X-Scope-OrgID`, pipe federation, payload `tenant.id`, baggage and resource-attribute spoofing.
- Reject missing/expired/wrong-issuer/wrong-audience JWT, wrong project, revoked binding, stale membership, duplicate identity claims and database outage. Denied requests must not reach Collector or Tempo.
- Test Collector restart, Tempo outage, queue persistence, retry, duplicate delivery, uncertain ACK, oversized payload/span/attribute, cardinality overflow and backpressure. Document at-least-once behavior; do not claim exactly-once.
- Test direct network access to Collector and Tempo from the client/ACP network is impossible.
- Run Go Race, exact-head integration workflow, image/config validation, teardown and secret-canary scans. Preserve actual logs without tokens, raw telemetry or private claim values.

## 4. Acceptance matrix

| Boundary | Positive evidence | Negative evidence |
|---|---|---|
| Identity → catalog | A/B workload map to current distinct bindings | wrong issuer/audience, revoked or missing binding |
| Envoy → Collector | only one resolver-derived tenant header reaches Collector | forged/duplicate headers, direct Collector access |
| Collector → Tempo | HTTP/2 OTLP/HTTP and gRPC preserve metadata; exporter sets one tenant | missing metadata, mixed batch, cardinality overflow, no default |
| Tempo storage | same Trace ID stored independently for A and B | wrong tenant header, multi-tenant federation |
| Human query | current human membership returns only own tenant | cross-project, revoked membership, direct Tempo access |
| ACP projection | strict allowlisted metadata response | prompt/tool content, arbitrary attributes, secret canaries |

## 5. Explicit non-claims

Until Gates C0–C3 pass, do not claim:

- production Collector/Tempo integration or dynamic tenant-bound OTLP delivery;
- query-time authorization or prevention of direct backend bypass;
- production-grade support for an Alpha headers-setter extension;
- real AgentO11y session ingestion, production key custody, retention, HA/SLO or billing;
- independent security approval, main merge or deployment.

**Disposition:** keep LTP PR #120 and ACP PR #232 Draft/HOLD. LTP owns the Collector, trace backend and query authorization. ACP remains a read-only consumer and may proceed with its UI only after the authenticated LTP query contract is implemented and accepted.
