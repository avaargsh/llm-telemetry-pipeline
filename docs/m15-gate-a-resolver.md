# M15 Gate A: internal binding resolver (pilot)

Companion to [the M15 design](m15-dynamic-trace-authorization.md) and
[#119](https://github.com/avaargsh/llm-telemetry-pipeline/issues/119).
These are internal implementation slices, not Gate A acceptance or a public service.

## Boundary and behavior

- Migrations 011–012 add an **independent trace catalog**, an active-only view and
  dedicated NOLOGIN capability roles. The migrations create no application login
  credentials. Migration 012 has an explicit preflight and must be executed by a
  controlled PostgreSQL **session superuser**: its SECURITY DEFINER function-owner
  transfer is a DBA/schema-ownership operation, not an application permission.
  Run it through the reviewed migration pipeline; do not give the Mutator, Admin,
  Reader or Auditor runtime logins superuser, CREATEROLE, role-admin or schema
  ownership privileges. Provision separate runtime logins with only their intended
  inherited capabilities. Never reuse the ledger, Outbox, observation worker,
  application login or an interactive human operator identity for runtime access.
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
  or two active memberships for one human/project. Administrative reassignment revokes and inserts
  a new revision atomically through the migration 012 command surface.
- A committed revocation applies to subsequent reads; an in-flight authorized
  request may finish. No membership cache or raw driver error is returned.
- The active view exposes active principal/scope bindings to the resolver login.
  Protect this sensitive catalog, restrict network reachability and use an
  independently reviewed login/role ownership graph. The effective privilege
  check helps catch direct and inherited grants, not all administrator mistakes.

## Administrative command and audit surface (migration 012)

- Three parameterized database commands: `public.trace_admin_create_binding(issuer, subject, class, tenant, project, reason)` returns the new revision; `public.trace_admin_revoke_binding(expected_revision, reason)` returns void; `public.trace_admin_reassign_binding(expected_revision, tenant, project, reason)` returns the new revision.
- The dedicated operator capability can execute these commands for any trace binding (a trusted global catalog operator, not a tenant-scoped user). A separate NOLOGIN, ungranted-to-logins function owner has only the narrow table/column permissions required for those operations. Functions require the authenticated session login to inherit the operator capability and use a fixed search path. The auditor can read audit rows but cannot execute or modify them. The resolver explicitly refuses operator, auditor, or function-owner membership, direct command grants, or audit privileges.
- Successful commands write an append-only `trace_binding_audit` event in the same PostgreSQL transaction as the binding change. Existing pilot bindings have no retroactive audit event. Events carry the database session login (not caller-supplied actor), action, finite reason code, old/new revision, database time and identity event ID. They contain no JWT, secret, prompt or free-text reason. IDs may have gaps and do not assert global commit order. The reason code is one of `registration`, `membership_change`, `rotation`, `incident_response`, `decommission`, `correction`.
- Revoke/reassign use an expected active revision. Concurrent commands for the same revision serialize; only one can succeed. A stale command returns SQLSTATE 40001 (re-read and obtain a new explicit decision; do not blindly replay). A conflicting active binding returns 23505; invalid input/reason returns 22023. Invalid, conflicting, or rolled-back changes publish neither scope nor audit. The privileged administrator must explicitly reconcile an ambiguous commit; this is not an idempotency protocol.
- The privileged migration owner remains able to administer the database and is outside the application-role fence. This is append-only for the application roles, not a tamper-proof external audit log. Deployments must provision independent logins without role admin options, review the role graph and object ownership, limit access to the database, and disable sensitive SQL argument/statement logging. A shared login does not identify the human who used it; end-user identity and change authorization must be bound at a future trusted administrative boundary.

## Evidence

The m15-trace-authz-postgres workflow uses the existing disposable Compose
PostgreSQL 17 fixture and applies the full migration chain as its controlled
bootstrap superuser. It also creates a non-superuser CREATEROLE-only migration
login and verifies migration 012 rejects that login before any DDL. It then
creates separate reader, operator and auditor fixture logins. It runs both input validation and
live database regressions under
the Go race detector. Both explicit PASS markers are required; a skipped integration
test cannot satisfy the workflow. Fixture credentials are local to the ephemeral
database and must never be reused in deployments.

The real database tests cover workload and human membership, distinct scopes,
exact-case identity/project matching, wrong class/project, ambiguity prevention
and multi-row rejection, direct read/write privilege denials, overprivileged
connection denial, unexpected column-grant denial, concurrent reads after
committed revocation, reassignment, cancellation and query/pool failure. The administration fixture additionally proves actual SQLSTATE denials, atomic audit with PostgreSQL session identity, transaction rollback visibility, concurrent revision CAS, conflicting human reassign rollback and accidental admin/auditor/function grants.

## Remaining before Gate A acceptance

- Review the database-only administrator command and audit surface described
  above. An authenticated admin API, administrator identity delegation, request
  audit, external export and retention policy remain unimplemented.
- Define global project identity semantics and issuer allowlist configuration
  against the product's actual identity provider.
- Bind principal parsing and route class to a verified Envoy-only transport;
  reject missing/duplicate/oversized claim headers. No public HTTP endpoint or
  caller-supplied trusted-claims interface exists in this slice.
- Retain the superuser-only migration precondition as an explicit deployment
  control; migration execution must be isolated to the DBA pipeline and audited.
- Obtain exact-head PostgreSQL CI evidence and independent review of migration
  compatibility, permission/role graph and concurrency. Then proceed to Gate B
  with a pinned Envoy version and real JWT/negative tests.

No Collector, trace backend, public listener, ACP customer data, billing ledger,
Runtime permissions, or production deployment is changed.
