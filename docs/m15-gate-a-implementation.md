# M15 Gate A — trace principal binding catalog and resolver

**Status:** isolated implementation candidate; Draft/HOLD  
**Dependency:** stacked on the architecture proposal in PR #120  
**Scope:** PostgreSQL binding catalog + read-only Go resolver only  
**Not production authorization:** JWT verification, Envoy/ext_authz, Collector ingress and trace query remain unimplemented.

## 1. What this slice implements

Migration `011_trace_principal_bindings.sql` adds a separate trace-authorization catalog. It does not reuse M12's `usage_query_scope_bindings`, which binds PostgreSQL LOGIN roles to the authoritative usage-ledger reader.

The catalog has two relations:

- `trace_principal_bindings`: administrator-managed current binding rows.
- `trace_principal_binding_audit`: append-only bind/revoke history populated by a trigger.

The runtime role `llm_telemetry_trace_authz_reader` is NOLOGIN and receives SELECT only on the active-binding view. It receives no direct privileges on the binding table, audit history, usage ledger or Outbox.

## 2. Database invariants

- Issuer is an exact HTTPS issuer URI (bounded to 512 bytes; no userinfo, query or fragment).
- Subject is exact and case-sensitive (bounded to 512 bytes).
- Tenant and project identifiers are opaque, non-empty and bounded to 256 bytes.
- Principal class is `workload` or `human`; it is selected by the protected route in the future, never by a caller header.
- A workload identity has at most one active binding across tenant/project.
- A human identity has at most one active tenant binding for a given project selector; multiple different project memberships are allowed.
- Scope and identity columns are immutable. Reassignment requires revoking the old row and inserting a new binding.
- The only current-row update is active → revoked with an incremented revision.
- Every insert and revocation creates an audit event with the authenticated PostgreSQL `session_user`, reason and timestamp.
- Audit history and binding rows cannot be deleted or truncated through ordinary DML. Audit rows cannot be updated.
- The reader role can query the active view only; it cannot read base bindings or audit rows, and it cannot mutate any of them.

This is database-level protection against ordinary runtime/application roles. It is not tamper-proof against a trusted database owner/superuser, trigger disabling, or out-of-band restore.

## 3. Go resolver contract

Package: `internal/traceauthz`.

- `NewPostgresResolver(db)`: requires a non-nil dedicated read-only DB handle.
- `ResolveWorkload(ctx, issuer, subject)`: requires exactly one current workload binding. The caller cannot choose tenant/project.
- `ResolveHumanProject(ctx, issuer, subject, projectID)`: checks a current human membership for the exact project selector. The selector is untrusted input; the tenant is returned only from the catalog.
- Every method performs a fresh PostgreSQL query; there is no positive membership cache.
- Missing or ambiguous bindings return `ErrDenied`.
- Malformed principal/selector returns `ErrInvalidPrincipal`.
- DB failure returns `ErrResolverUnavailable`.
- Invalid active catalog data returns `ErrCatalogCorrupt`.

The package does **not** verify JWTs or prove that its issuer/subject arguments came from a verified token. Only a future trusted ingress adapter may call it with claims emitted by the JWT verification filter. Never call it with raw request headers or OTLP attributes.

## 4. Tests and execution

Unit tests:

```bash
go test -count=1 ./internal/traceauthz
```

PostgreSQL integration requires a disposable database with migrations 001–011 applied:

```bash
TEST_POSTGRES_DSN='postgres://telemetry:localdev-only@127.0.0.1:15432/telemetry?sslmode=disable' \
  go test -p 1 -count=1 -v ./internal/traceauthz
```

Or run the isolated Compose schema and test target:

```bash
docker compose -f deployments/docker-compose.yml up -d postgres
TEST_POSTGRES_DSN='postgres://telemetry:localdev-only@127.0.0.1:15432/telemetry?sslmode=disable' \
  make m15-trace-authz-tests
docker compose -f deployments/docker-compose.yml down -v
```

The integration test uses a separately authenticated PostgreSQL LOGIN, not `SET ROLE`. It checks active workload/human resolution, uniqueness, wrong-project denial, revocation, reassignment, audit actor identity, append-only protections, read-only privileges and DB failure behavior. It creates a unique issuer namespace per run because binding/audit history is intentionally not deleted.

The M2 PostgreSQL CI job loads the complete migration directory and runs this integration package before tearing down the disposable database.

## 5. Acceptance still outstanding

This Gate A candidate does not yet prove:

1. OIDC/JWKS signature, issuer, audience, expiry or not-before validation.
2. Envoy JWT → ext_authz filter ordering, spoofed-claim stripping, fail-closed timeout or internal-header overwrite.
3. A workload registration/provisioning API with authenticated administrator authorization.
4. Dynamic Collector request-metadata propagation or trusted backend tenant routing.
5. Authenticated exact-Trace-ID query gateway or backend-bypass prevention.
6. Cross-tenant trace isolation against a selected backend.
7. Real AgentO11y capture, retention/deletion, quotas, rate limiting or production SLO.
8. Independent security review, license/provenance gate #26, production key custody or deployment approval.

The current static dual-tenant lab remains a regression fixture and is not upgraded to dynamic authorization by this change. Keep PRs Draft/HOLD until the parent architecture review and exact-head CI evidence are complete.
