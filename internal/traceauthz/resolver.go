// Package traceauthz resolves current trace scope for an already verified principal.
// It is not a JWT verifier, public handler, or trace backend client.
package traceauthz

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"regexp"
	"strings"
	"time"
)

var (
	// ErrDenied is returned for invalid, missing, or ambiguous bindings.
	ErrDenied = errors.New("trace authorization denied")
	// ErrUnavailable is returned for catalog, permission, and deadline failures.
	// Neither sentinel exposes driver errors or principal data to callers.
	ErrUnavailable = errors.New("trace authorization unavailable")
	scopeID        = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
)

// VerifiedPrincipal is supplied only by an independently authenticated edge.
// Constructing this value does not verify a JWT or authenticate the caller.
type VerifiedPrincipal struct {
	Issuer  string
	Subject string
}

// Scope is valid only on a nil error; revision identifies the active binding.
type Scope struct {
	TenantID  string
	ProjectID string
	Revision  int64
}

// Resolver uses a dedicated, unprivileged PostgreSQL login and never caches a
// decision. It does not own the caller's connection pool.
type Resolver struct {
	db *sql.DB
}

func NewResolver(db *sql.DB) *Resolver {
	return &Resolver{db: db}
}

// ResolveWorkload has no client-selected tenant or project argument.
func (r *Resolver) ResolveWorkload(ctx context.Context, p VerifiedPrincipal) (Scope, error) {
	if !validPrincipal(p) {
		return Scope{}, ErrDenied
	}
	return r.resolve(ctx, workloadQuery, p.Issuer, p.Subject)
}

// ResolveHuman treats the project as an untrusted resource selector, never as
// proof of membership. The tenant is always derived from the catalog.
func (r *Resolver) ResolveHuman(ctx context.Context, p VerifiedPrincipal, project string) (Scope, error) {
	if !validPrincipal(p) || !scopeID.MatchString(project) {
		return Scope{}, ErrDenied
	}
	return r.resolve(ctx, humanQuery, p.Issuer, p.Subject, project)
}

func validPrincipal(p VerifiedPrincipal) bool {
	if !visibleASCII(p.Issuer, 2048) || !visibleASCII(p.Subject, 255) || strings.ContainsAny(p.Issuer, "?#\\") {
		return false
	}
	u, err := url.Parse(p.Issuer)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" &&
		u.User == nil && u.Opaque == "" && u.RawQuery == "" && !u.ForceQuery && u.Fragment == ""
}

func visibleASCII(s string, max int) bool {
	if len(s) == 0 || len(s) > max {
		return false
	}
	for i := range len(s) {
		if s[i] < '!' || s[i] > '~' {
			return false
		}
	}
	return true
}

const workloadQuery = `
SELECT tenant_id, project_id, revision
FROM public.trace_active_bindings
WHERE issuer = $1 AND subject = $2 AND principal_class = 'workload'
LIMIT 2`

const humanQuery = `
SELECT tenant_id, project_id, revision
FROM public.trace_active_bindings
WHERE issuer = $1 AND subject = $2 AND principal_class = 'human' AND project_id = $3
LIMIT 2`

// Check effective privileges, including column-level grants. This is a defense
// against a misconfigured pool, not a replacement for administrator-reviewed
// role membership, schema ownership, and PostgreSQL network isolation.
const checkReader = `
SELECT current_user = session_user
   AND pg_catalog.pg_has_role(current_user, 'llm_telemetry_trace_authz_reader', 'USAGE')
   AND NOT pg_catalog.pg_has_role(current_user, 'llm_telemetry_trace_authz_admin', 'MEMBER')
   AND NOT pg_catalog.pg_has_role(current_user, 'llm_telemetry_trace_authz_mutator', 'MEMBER')
   AND NOT pg_catalog.pg_has_role(current_user, 'llm_telemetry_trace_authz_auditor', 'MEMBER')
   AND NOT EXISTS (
       SELECT 1 FROM (VALUES
           ('public.trace_admin_create_binding(text,text,text,text,text,text)'),
           ('public.trace_admin_revoke_binding(bigint,text)'),
           ('public.trace_admin_reassign_binding(bigint,text,text,text)')
       ) AS forbidden_function(signature)
       WHERE pg_catalog.has_function_privilege(current_user, signature, 'EXECUTE')
   )
   AND EXISTS (
       SELECT 1 FROM pg_catalog.pg_roles
       WHERE rolname = current_user AND NOT
         (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls)
   )
   AND NOT pg_catalog.has_schema_privilege(current_user, 'public', 'CREATE')
   AND NOT EXISTS (
       SELECT 1 FROM (VALUES
           ('public.trace_principal_bindings'),
           ('public.trace_binding_audit'),
           ('public.usage_ledger'),
           ('public.event_outbox')
       ) AS forbidden(rel)
       WHERE pg_catalog.has_table_privilege(current_user, rel,
           'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
          OR pg_catalog.has_any_column_privilege(current_user, rel, 'SELECT,INSERT,UPDATE,REFERENCES')
   )
   AND pg_catalog.has_table_privilege(current_user, 'public.trace_active_bindings', 'SELECT')
   AND NOT pg_catalog.has_table_privilege(current_user, 'public.trace_active_bindings',
       'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
   AND NOT pg_catalog.has_any_column_privilege(current_user, 'public.trace_active_bindings',
       'INSERT,UPDATE,REFERENCES')
   AND NOT pg_catalog.has_sequence_privilege(current_user,
       'public.trace_principal_bindings_revision_seq', 'USAGE,SELECT,UPDATE')
   AND NOT pg_catalog.has_sequence_privilege(current_user,
       'public.trace_binding_audit_event_id_seq', 'USAGE,SELECT,UPDATE')
`

func (r *Resolver) resolve(ctx context.Context, query string, args ...any) (Scope, error) {
	if r == nil || r.db == nil {
		return Scope{}, ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted, ReadOnly: true})
	if err != nil {
		return Scope{}, ErrUnavailable
	}
	defer tx.Rollback()

	var allowed bool
	if err := tx.QueryRowContext(ctx, checkReader).Scan(&allowed); err != nil || !allowed {
		return Scope{}, ErrUnavailable
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return Scope{}, ErrUnavailable
	}
	defer rows.Close()

	var scope Scope
	count := 0
	for rows.Next() {
		if err := rows.Scan(&scope.TenantID, &scope.ProjectID, &scope.Revision); err != nil {
			return Scope{}, ErrUnavailable
		}
		count++
	}
	if rows.Err() != nil || rows.Close() != nil {
		return Scope{}, ErrUnavailable
	}
	if count != 1 || scope.Revision <= 0 || !scopeID.MatchString(scope.TenantID) || !scopeID.MatchString(scope.ProjectID) {
		return Scope{}, ErrDenied
	}
	if err := tx.Commit(); err != nil {
		return Scope{}, ErrUnavailable
	}
	return scope, nil
}
