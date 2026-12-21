# M15: Dynamic tenant-bound trace authorization design

**Status:** proposed architecture / design gate for [#119](https://github.com/avaargsh/llm-telemetry-pipeline/issues/119)  
**Date:** 2026-12-04  
**Disposition:** no production endpoint, backend, retention or SLA is approved by this document.

## 1. Decision summary

The current trace-query lab is a useful regression fixture, but it is not a dynamic multi-tenant authorization system. It starts two physically separate Collector + Jaeger/Badger trust domains with static bearer tokens and separate query client CAs. Keep that lab unchanged as a regression test.

For the next implementation slice, use an **identity-aware edge plus a current-membership authorization service**:

1. Envoy terminates TLS and validates a short-lived JWT with its jwt_authn filter. Validate an explicit issuer, endpoint-specific audience, signature via JWKS, exp and nbf.
2. Envoy's ext_authz filter calls an LTP authorization service on every protected request. The service receives only the verified issuer/subject headers emitted by the JWT filter (not client-supplied claims), the method/path, and the route's fixed principal class.
3. The authorization service resolves (issuer, subject, principal_class, requested_project) against an administrator-managed LTP binding catalog in PostgreSQL. It derives the tenant from the catalog. It does not accept tenant claims, baggage, x-tenant, resource attributes or client-supplied tenant/project headers as authority.
4. On success, the authorization service returns a minimal internal scope header. Envoy overwrites any client value and forwards only the allowlisted internal headers. On denial, timeout, malformed identity, or catalog failure, Envoy denies the request (no fail-open).
5. Keep Collector and trace query/storage ports private. ACP is a read-only caller and sends a human identity token with the query audience; it never gets a static workload credential or direct backend access.

This separates cryptographic identity verification (Envoy) from current authorization (LTP catalog), and reuses the established Collector/Jaeger ecosystem instead of implementing another OTLP decoder or trace database.

**Important:** this is an architecture choice for a disposable implementation pilot, not a claim that the current Collector/Jaeger fixture already supports this flow. The exact Envoy, Collector, exporter and backend versions/configuration must be pinned and tested before implementation is accepted.

## 2. Verified repository baseline

At LTP master 459be12ea252f80fa62c9d34b346be6c8bb2e936:

- docs/general-trace-query-lab.md documents the static two-scope test with separate Collector bearer tokens, Docker networks, Jaeger/Badger stores and query client CAs.
- deployments/trace-query-lab/collector-tenant.yaml uses a static bearertokenauth token.
- deployments/trace-query-lab/jaeger-tenant.yaml protects the query HTTP listener with a tenant-specific client CA.
- The lab uses disposable pinned images and explicitly disclaims dynamic authorization, production retention and deployment.
- M12's usage-query-api authenticates opaque static bearer credentials bound to a single tenant/project and reads the authoritative PostgreSQL usage ledger through a dedicated DB login. This is a different authority and API. Do not reuse it for trace access, expose trace content through it, or write external observation counts into the usage ledger.
- The repository has no root LICENSE; #26 remains a distribution-rights gate. This design does not grant or assume redistribution rights for the repository or third-party components.

## 3. Trust model and request flows

### 3.1 Ingest: workload principal

Expected audience: ltp-trace-ingest.

1. Agent/exporter sends OTLP over TLS to the public/edge listener with a short-lived workload JWT.
2. Envoy validates issuer, audience, signature, expiry and not-before. Issuer configuration is an explicit allowlist; remote JWKS uses authenticated TLS and bounded refresh/stale-key behavior.
3. The JWT filter exports only verified iss and sub into reserved headers. It must strip client-supplied values for those header names even on bypass/error paths. The route must require JWT verification; no optional-JWT route is allowed to reach ext_authz or the upstream.
4. ext_authz passes the verified principal and fixed workload route class to LTP. The client cannot select a tenant or project. LTP requires exactly one active workload binding for that principal; zero or ambiguous bindings are denied.
5. LTP resolves the active binding from PostgreSQL and returns x-ltp-tenant-id and x-ltp-project-id only on allow. Envoy overwrites these reserved headers and forwards them to the private Collector endpoint over mTLS.
6. Collector must not derive authorization from span/resource attributes. The trusted request metadata is propagated separately from the OTLP payload. If using the Collector headers_setter extension to set a downstream backend tenant header, configure receiver metadata capture and batch metadata preservation, then prove that an authenticated request's metadata—not a span attribute—sets the outbound header. The extension is currently documented as alpha; pin and evaluate it, and do not treat it as production-approved by default.
7. The Collector exports to a private tenant-aware backend adapter. Backend tenancy is not selected by this document; it must be proven by the backend-specific tests in section 7.

### 3.2 Query: human principal

Expected audience: ltp-trace-query.

1. ACP forwards the end-user's short-lived identity token to the LTP query edge. It must not use a workload ingest token, service-wide static token, or caller-minted tenant claim.
2. Envoy validates JWT signature, exact issuer, query audience, expiry and not-before.
3. The initial public query contract is deliberately narrow: GET /v1/projects/{project_id}/traces/{trace_id}. The project identifier in the path is an untrusted resource selector, not an authorization decision.
4. ext_authz asks LTP to resolve the verified human (issuer, subject) and requested project. LTP checks the current active membership and derives the tenant ID. No membership cache is used in the first slice.
5. Envoy overwrites reserved scope headers and forwards only the exact trace query to the private query backend. The response is bounded, schema-validated and metadata-redacted before ACP receives it.
6. Broad service search, tag search, archive/download, MCP, UI and gRPC query surfaces remain disabled or private until separately authorized. Direct Jaeger query HTTP and gRPC access must not bypass the edge.

### 3.3 Ownership

| Component | Owner | Responsibility |
|---|---|---|
| AgentO11y / SDK | source runtime | Local capture; no tenant authority |
| Envoy edge | deployment | TLS, JWT signature/issuer/audience/time validation, route enforcement, ext_authz call, reserved-header mutation |
| LTP authorization service | LTP | Current principal-to-project membership resolution, tenant derivation, audit decision |
| Binding catalog | LTP / administrator | Explicit workload registration, user project membership, revocation and history |
| OTel Collector | LTP | OTLP receiver, resource limits, metadata-only policy, export; no authorization inference from payload attributes |
| Trace backend | LTP | Trace persistence and exact-ID reads under a verified tenant isolation model |
| ACP | consumer | User identity forwarding, read-only API client, response validation and UI |
| Usage ledger / Outbox | existing LTP billing authority | Unchanged; external observation data is not billing input |
| EngageGuard / Runtime | existing control plane | Unchanged; traces are not permits, receipts or action authorization |

## 4. Principal and binding catalog

Do not reuse usage_query_scope_bindings: that table binds a dedicated PostgreSQL login to an authoritative usage-ledger reader. Human identity membership and workload identity registration are separate authorities.

Proposed logical model (migration details and DDL are a separate reviewed change):

trace_principal_bindings
- issuer: exact configured OIDC issuer URI.
- subject: exact verified JWT sub.
- principal_class: workload or human, selected by the protected route and distinct token audience—not a caller header.
- tenant_id, project_id: canonical internal scope.
- state: active/revoked; reassignments revoke the old binding and create a new revision.
- revision, created_at, updated_at, revoked_at.

Rules:
- One active workload binding per (issuer, subject, principal_class); multiple active human project memberships are allowed.
- The query resolver requires an exact requested project match for a human membership. The ingest resolver requires exactly one active workload binding and rejects client scope selectors.
- Binding writes are administrator-only. The runtime authorization identity is read-only and cannot insert/update/delete bindings, alter grants, or read billing/Outbox tables.
- Migration 012's SECURITY DEFINER function-owner transfer is explicitly DBA-only: the migration preflight requires `session_user` to be a PostgreSQL superuser. Execute it only in the controlled, audited migration pipeline. Runtime Admin/Mutator/Reader/Auditor logins never receive superuser, CREATEROLE, role-admin or schema-owner privileges.
- Record append-only binding change events with actor, reason, old/new revision and timestamp. No JWT, bearer token, prompt, completion or tool payload is stored.
- Query the current binding on every request in the first release. Database/catalog outage is a denial, not a stale-cache allow. An already-authorized in-flight request may finish; document that as the revocation boundary.
- Do not log raw sub values if they are PII. Audit records may use a keyed principal digest plus issuer ID, project, action, result, reason code and binding revision.

## 5. Header and network boundary

Reserve the following names for edge-to-upstream traffic only:
- x-ltp-tenant-id
- x-ltp-project-id
- x-ltp-authz-revision

Requirements:
- Strip or overwrite every inbound occurrence, including duplicate header values and mixed-case variants.
- Only ext_authz success may create the reserved headers; Envoy's upstream allowlist contains only these names.
- Reject missing, duplicate, oversized or malformed scope values. Never append a second value.
- Collector and query backend listeners accept traffic only from the authenticated edge on private network/mTLS identities.
- Jaeger x-tenant or a Tempo X-Scope-OrgID value is a backend routing selector, not a credential. It must be derived from the verified internal scope after authorization. If Tempo is selected, emit exactly one backend tenant ID, reject pipe-delimited or duplicate tenant values, and disable/block cross-tenant query federation for the ACP path; Tempo supports federated queries when multiple tenant IDs are supplied in X-Scope-OrgID.
- Disable or privately bind alternate query paths, including Jaeger gRPC. A protected HTTP reverse proxy does not protect a directly reachable gRPC listener.
- The edge and authz service fail closed on missing JWT, unknown issuer, wrong audience, invalid signature, expired token, stale/revoked binding, authz timeout, DB outage or unexpected response.

## 6. Privacy, delivery and resource bounds

- Accept only the metadata allowlist required for ACP timeline: agent/model/operation labels, source generation and tool-execution timestamps, tool proposal/execution distinction, token usage presence, bounded error categories and external trace references.
- Never export or persist prompts, completions, tool arguments/results, arbitrary baggage, environment values, raw local JSONL or raw exception messages.
- Remove or ignore untrusted payload tenant/project attributes. The authenticated scope travels in request metadata, not in resource attributes.
- Preserve missing token usage as unknown/absent; explicit zero remains zero. Do not infer price, billing, authoritative usage, Runtime Run/Attempt identity, Permit or Receipt.
- Set and test maximum request bytes, spans per request, resource/scope/span attribute counts, individual key/value bytes, total metadata bytes, request rate, concurrency, queue depth and backend retry budget.
- State delivery as bounded at-least-once/best-effort unless the chosen receiver/backend proves stronger semantics. Do not claim lossless or exactly-once. Retry the same Trace ID + Span ID; document duplicate handling and ambiguous acknowledgements.
- Set explicit retention, deletion, export and audit retention only after privacy and backend review. No production retention promise is implied here.

## 7. Implementation sequence and acceptance gates

### Gate A — identity resolver (no trace backend access)

- Implement principal parsing from Envoy-verified claims and route class.
- Implement a read-only PostgreSQL binding resolver and administrator-only fixture provisioning.
- Unit and PostgreSQL integration tests: valid workload, valid human membership, no binding, ambiguous workload, wrong project, revoked binding, reassignment, duplicate identity headers, SQL failure and concurrent revocation.
- Prove the application DB identity cannot mutate binding rows or read usage ledger/Outbox.

### Gate B — Envoy edge

- Pin Envoy image by digest; validate JWT issuer, audience, signature, exp, nbf, JWKS rotation, TLS and HTTP/2 OTLP behavior.
- Configure JWT filter before ext_authz. Pass verified claims to ext_authz; never pass the raw bearer token to application logs.
- Configure ext_authz failure_mode_allow=false, bounded timeout, strict request/response header allowlists, mutation validation, route cache clearing where required, and reserved-header overwrite.
- Negative tests: spoofed JWT claim headers, spoofed tenant/project headers, duplicate headers, missing JWT, wrong issuer/audience, invalid signature, expiry, not-before, JWKS outage, ext_authz outage and catalog outage.

### Gate C — authenticated Collector ingress

- Reuse the pinned OpenTelemetry Collector; do not implement another OTLP decoder.
- Verify the gateway is the only network path to the receiver; verify mTLS identity.
- Verify trusted request metadata survives receiver → batch → exporter and maps to the backend tenant selector. A span attribute or baggage spoof must not affect it.
- Test per-tenant positive writes, identical Trace IDs with different Span IDs, wrong-scope denial, oversized payload, replay/retry, Collector restart and backend outage.
- If the selected Collector component is alpha or requires custom code, record that stability and maintenance risk; do not silently elevate it to a production dependency.

### Gate D — authenticated query gateway

- Query API initially permits exact Trace ID only, scoped to a project path segment.
- Each request resolves current human membership; cross-project and revoked membership fail immediately on the next request.
- The backend is private; direct HTTP and gRPC access attempts from a non-edge network are denied.
- Same Trace ID in two tenants must never produce a cross-tenant result.
- Bound response bytes, spans, attributes and latency; strip content fields before ACP returns data.
- Record auditable decisions without logging bearer tokens, full JWTs or trace payloads.

### Gate E — production-readiness review (separate approval)

- Backend choice and tenant isolation mode (verified native multi-tenancy vs physically isolated stores).
- Key/JWKS and certificate custody, rotation, revocation and incident response.
- Retention/deletion, quotas, rate limits, capacity, outage behavior, backups and restore.
- Data protection, threat model, privacy review, independent security review, operational ownership and measured SLO.
- Repository licensing and third-party provenance gate #26.
- No public listener, HA/SLO, production deployment or user-data migration before this review.

## 8. Open design questions (must be closed before Gate B/C)

1. **Trace backend:** keep Jaeger/Badger for static regression only, or select Tempo as a production candidate? Tempo natively uses X-Scope-OrgID for OTLP gRPC/HTTP writes and scoped reads, but does not include an authentication layer; it assumes a trusted authenticating reverse proxy sets the tenant header. Tempo also supports cross-tenant query federation when multiple tenant IDs are sent in that header. Therefore the edge must overwrite the header with exactly one catalog-derived tenant ID, reject pipe-delimited/multiple values, and block federation on the ACP route. A shared backend is allowed only after these controls and its query API are independently verified. Physical per-tenant isolation remains a valid fallback.
2. **Edge deployment:** standalone Envoy or the organization's existing ingress/service-mesh gateway? The selected deployment must support the required JWT + ext_authz filter chain and HTTP/2 OTLP.
3. **Principal issuer model:** which trusted issuer(s) mint workload and human tokens, how are audiences assigned, and how are workload subjects rotated when installations are replaced?
4. **Project selection:** define the canonical opaque project ID format and whether human query uses project path selection or an ACP-issued resource handle. It is a selector only; membership lookup remains authoritative.
5. **Collector metadata bridge:** prove the exact pinned Collector's metadata propagation and headers-setter stability, or use a reviewed alternative. Do not rely on resource attributes or baggage.

## 9. References

- [OpenTelemetry Collector authentication configuration](https://opentelemetry.io/docs/collector/configuration/): server authenticators are attached to receivers; client authenticators to exporters.
- [OpenTelemetry Collector authenticator extension model](https://opentelemetry.io/docs/collector/extend/custom-component/extension/authenticator/).
- [OpenTelemetry Collector OIDC authenticator](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/extension/oidcauthextension): currently documented as beta; validates issuer and audience and can expose verified claims to pipeline context.
- [OpenTelemetry Collector headers setter](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/extension/headerssetterextension): currently documented as alpha; can derive outbound headers from authenticated request metadata/attributes. Verify version-specific behavior before use.
- [Envoy JWT authentication filter](https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_filters/jwt_authn_filter): validates JWT signature, issuer, audience and time restrictions; claim headers are replaced from verified JWT content.
- [Envoy external authorization filter](https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_filters/ext_authz_filter): calls an authorization service and can apply upstream header mutations.
- [Jaeger 2.23 security guidance](https://www.jaegertracing.io/docs/2.23/deployment/security/): query listeners require authentication/TLS or a protected reverse proxy; the query gRPC listener must also be private/protected; tenant headers are not authentication.
- [Jaeger threat model](https://github.com/jaegertracing/jaeger/blob/main/docs/security/threat-model.md): query authentication and tenant-header limitations.
- [Grafana Tempo multi-tenancy](https://grafana.com/docs/tempo/latest/operations/manage-advanced-systems/multitenancy/): X-Scope-OrgID is used for scoped writes and reads.
- [Grafana Tempo authentication](https://grafana.com/docs/tempo/latest/operations/authentication/): Tempo has no built-in authentication layer and expects a trusted authenticating reverse proxy to populate X-Scope-OrgID.
- [Grafana Tempo cross-tenant query federation](https://grafana.com/docs/tempo/latest/operations/manage-advanced-systems/cross_tenant_query/): multiple tenant IDs in X-Scope-OrgID can request cross-tenant results; do not expose this on the ACP query route.

## 10. Explicit non-claims

This document is a design candidate only. It does not implement JWT verification, identity mapping, ext_authz, a dynamic Collector pipeline, backend tenant routing, query proxy, real AgentO11y capture, production key management, billing reconciliation, or production deployment. The current static #115 lab remains unchanged and does not satisfy dynamic tenant authorization.
