# M15 Gate B — private Envoy authorization check pilot

Companion to [Gate A](m15-gate-a-resolver.md) and [issue #119](https://github.com/avaargsh/llm-telemetry-pipeline/issues/119). This slice is a disposable transport acceptance fixture, not an approved service deployment.

## Security boundary

The private Go HTTP check handler accepts only a TLS 1.3 connection where the immediate peer certificate passes a dedicated client CA, client-auth key usage and a single exact DNS SAN verification. Both Envoy listener and Envoy-to-check upstream explicitly set TLS minimum and maximum to TLS 1.3; the pilot does not silently negotiate TLS 1.2. The listener must require verified client certificates; the handler independently checks the peer chain and exact SAN before reading proxy-only identity metadata. It has no insecure mode. Caller input never supplies tenant scope. A valid certificate alone is not proof of an end-user JWT: the trusted Envoy instance must enforce the mandatory JWT filter before the check.

The fixture config uses Envoy v1.40.1 official jwt_authn and HTTP ext_authz filters. It verifies signatures against a locally generated ephemeral RSA JWKS, exact issuer, endpoint-specific audience and expiration/time constraints. Only verified issuer and subject headers are sent to the authorization handler; no bearer token or body is sent. Direct, duplicated, missing, malformed or comma-coalesced claim headers at the check are denied, and preexisting reserved scope/backend selector headers cause denial. The JWT filter must overwrite inbound copies of its claim headers; actual spoof tests are required. The route never falls back to anonymous or optional JWT verification. ext_authz is fail-closed and returns only catalog-derived tenant/project/revision headers; query target and routes are exact, without query parameters, decoding fallback, zero trace ID or federation.

- Workload: POST /v1/traces, audience ltp-trace-ingest, no external project selector.
- Workload OTLP/gRPC: POST /opentelemetry.proto.collector.trace.v1.TraceService/Export, the same ltp-trace-ingest audience and no external project selector. No other gRPC service/method path is accepted.
- Human: GET /v1/projects/{project}/traces/{trace_id}, audience ltp-trace-query, membership checked for this exact project.
- All other targets are denied by the private check. Envoy normalizes neither paths nor consecutive slashes and rejects encoded slashes.
- No user bearer token, verified identity headers or arbitrary baggage is delivered to the echo fixture.
- Scope is minted exclusively after the current PostgreSQL binding lookup. Every failure responds without scope headers. Resolver outage is denied by Envoy; no stale decision is cached.

The fixture uses loopback TLS ingress, mutually authenticated Envoy-to-authz TLS, and a disposable loopback echo instead of a Collector or trace backend. The HTTP ext_authz filter is fail-closed; an authorization transport/service error maps to HTTP 503, while an explicit policy denial remains HTTP 403. No actual trace data or user tokens are used; tests generate all certificates and keys at runtime. The echo only checks the delivered scope and absence of sensitive headers. It is **not** a complete tenant-aware trace backend, nor an externally reachable production service.

## Validation

The existing M15 workflow runs the private HTTP mTLS check suite under Go race detector (real certificates, including wrong CA and wrong SAN, exact routes, duplicate identities and failure cases). A separate step pulls official Envoy v1.40.1 by the digest observed from the initial real CI pull: sha256:713bb146f1a7c97ebc70e13d259f77ff36f2c5d00f3145677816af5af9bd1530. Configuration validation and the actual proxy use only that image with no additional pull. This is pinned fixture provenance, not production security approval. Fixture diagnostics record status, response flags and bounded structural metadata only, never token or claim values.

The actual Envoy test generates a disposable issuer/JWKS, creates two distinct real PostgreSQL catalog bindings through the restricted operator command surface, and performs real HTTPS requests to the proxy. It checks that valid workload/human requests deliver exactly their catalog-derived scopes, that no denied request reaches the echo, that spoofing/missing/invalid token, wrong class/audience/project/issuer, invalid signature, expiration, future not-before, non-string subject, malformed path and backend scope/federation attempts are denied, and that revocation and catalog loss take effect on subsequent requests. Exactly one scope is delivered on success. Both required test markers must be present in CI; no skipped test can satisfy the gate.

References: [Envoy JWT proto v1.40.1](https://www.envoyproxy.io/docs/envoy/v1.40.1/api-v3/extensions/filters/http/jwt_authn/v3/config.proto.html), [Envoy ext_authz proto v1.40.1](https://www.envoyproxy.io/docs/envoy/v1.40.1/api-v3/extensions/filters/http/ext_authz/v3/ext_authz.proto.html).

## HOLD

The exact-head real CI result and independently reviewed digest are required before accepting this slice. The actual enterprise IdP, issuer/audience issuance policy (including cross-audience and duplicate JSON-claim policy), remote authenticated JWKS rotation/outage, certificate custody/rotation, production HTTP/2 OTLP forwarding, protected Collector/backend network and mTLS, scope isolation and query readback, resource limits, retention, audit of request decisions, and independent security review are still outstanding. The administrator audit currently identifies the database login, not the ultimate human. This fixture does not approve Gate B as a whole or deployment.
