# M15 Gate A: internal binding resolver (pilot)

Companion to [the M15 design](m15-dynamic-trace-authorization.md) and
[#119](https://github.com/avaargsh/llm-telemetry-pipeline/issues/119).
This is a first implementation slice, not Gate A acceptance or a public service.

## Boundary and behavior

- Migration 011 adds an **independent trace catalog**, an active-only view and a
  dedicated NOLOGIN capability role. It creates no login or credentials. A
  reviewed administrator applies the migration after 010 and provisions a
  separate login with inherited reader privileges. Never reuse the ledger,
  outbox, observation worker, database owner or superuser identity.
- The internal Go resolver accepts only a principal already verified by a
  trusted edge. It does not verify JWTs. Two explicit methods distinguish the
  workload route (no scope selector) from the human route (exact project selector).
- The pilot identifier format is case-sensitive ASCII, from one to 128 characters,
  starting alphanumeric and subsequently allowing alphanumeric, dot, underscore
  and hyphen. In particular, a tenant ID cannot contain a pipe or a comma;
  no backend federation selector is produced by the resolver.
- Issuer and subject are compared exactly, without normalization. The issuer
  must be a bounded HTTPS URI without user info, query or fragment. The subject
  is bounded visible ASCII. Issuer allowlisting and token verification still
  belong at the edge; these syntactic checks are not authentication.
- Each call has a five-second maximum deadline and checks the effective
  PostgreSQL role and table/column privileges. It then reads the current active
  binding in a read-only transaction, using parameterized SQL. Every non-success
  returns an empty scope; malformed, missing and ambiguous bindings are denied;
  database or privilege failures are unavailable (future edge must deny both).
- Unique partial indexes prevent two active workload bindings for one identity
  or two active memberships for one human/project. A reassigning administrator
  must revoke and insert a new revision in a single transaction.
- A committed revocation applies to subsequent reads; an in-flight authorized
  request may finish. No membership cache or raw driver error is returned.
- The active view exposes active principal/scope bindings to the resolver login.
  Protect this sensitive catalog, restrict network reachability and use an
  independently reviewed login/role ownership graph. The effective privilege
  check helps catch direct and inherited grants, not all administrator mistakes.

## Evidence

The m15-trace-authz-postgres workflow uses the existing disposable Compose
PostgreSQL 17 fixture, applies the full migration chain and creates a dedicated
fixture login. It runs both input validation and live database regressions under
the Go race detector. The explicit PASS marker is required; a skipped integration
test cannot satisfy the workflow. Fixture credentials are local to the ephemeral
database and must never be reused in deployments.

The real database tests cover workload and human membership, distinct scopes,
exact-case identity/project matching, wrong class/project, ambiguity prevention
and multi-row rejection, direct read/write privilege denials, overprivileged
connection denial, unexpected column-grant denial, concurrent reads after
committed revocation, reassignment, cancellation and query/pool failure.

## Remaining before Gate A acceptance

- Implement and review administrator-only binding changes with append-only actor,
  reason, old/new revision audit events (the migration stores binding history,
  not a complete administration/audit workflow).
- Define global project identity semantics and issuer allowlist configuration
  against the product's actual identity provider.
- Bind principal parsing and route class to a verified Envoy-only transport;
  reject missing/duplicate/oversized claim headers. No public HTTP endpoint or
  caller-supplied trusted-claims interface exists in this slice.
- Obtain exact-head PostgreSQL CI evidence and review migration compatibility,
  permission/role graph and concurrency. Then proceed to Gate B with a pinned
  Envoy version and real JWT/negative tests.

No Collector, trace backend, public listener, ACP customer data, billing ledger,
Runtime permissions, or production deployment is changed.
