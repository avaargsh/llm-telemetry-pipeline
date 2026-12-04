// Package traceauthz resolves edge-verified OIDC principals to current
// tenant/project bindings. It does not parse or verify JWTs; callers must pass
// only issuer/subject claims authenticated by the trusted ingress.
package traceauthz

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"unicode"
)

var (
	// ErrInvalidPrincipal means the verified identity or project selector is
	// malformed. It must never be converted into an authorization allow.
	ErrInvalidPrincipal = errors.New("invalid trace authorization principal")
	// ErrDenied covers missing, revoked, or ambiguous active bindings.
	ErrDenied = errors.New("trace authorization denied")
	// ErrResolverUnavailable covers database and catalog read failures.
	ErrResolverUnavailable = errors.New("trace authorization resolver unavailable")
	// ErrCatalogCorrupt means an active catalog row violates the resolver's
	// expected invariants. Treat it as a denial and alert operators.
	ErrCatalogCorrupt = errors.New("trace authorization catalog is corrupt")
)

// Scope is derived exclusively from the administrator-managed binding catalog.
// TenantID and ProjectID are never copied from request headers or trace payloads.
type Scope struct {
	TenantID  string
	ProjectID string
	Revision  int64
}

// PostgresResolver performs a fresh catalog read for every authorization
// decision. Do not add a positive membership cache without a separately
// reviewed revocation bound and invalidation protocol.
type PostgresResolver struct {
	db *sql.DB
}

// NewPostgresResolver constructs a resolver over a dedicated read-only database
// login. The login should inherit only llm_telemetry_trace_authz_reader and
// must not own catalog tables or have usage-ledger/Outbox privileges.
func NewPostgresResolver(db *sql.DB) (*PostgresResolver, error) {
	if db == nil {
		return nil, ErrResolverUnavailable
	}
	return &PostgresResolver{db: db}, nil
}

// ResolveWorkload requires exactly one active workload binding for the
// authenticated (issuer, subject). The route, not the caller, selects this
// method; workload requests cannot choose tenant or project.
func (r *PostgresResolver) ResolveWorkload(ctx context.Context, issuer, subject string) (Scope, error) {
	return r.resolve(ctx, issuer, subject, "")
}

// ResolveHumanProject requires a current active human membership for the exact
// project selector. ProjectID is untrusted input and is only a lookup key;
// tenant scope is always returned by the binding catalog.
func (r *PostgresResolver) ResolveHumanProject(ctx context.Context, issuer, subject, projectID string) (Scope, error) {
	if !validOpaque(projectID, 256) {
		return Scope{}, ErrInvalidPrincipal
	}
	return r.resolve(ctx, issuer, subject, projectID)
}

const workloadBindingQuery = `
SELECT tenant_id, project_id, revision
FROM public.trace_principal_bindings_active
WHERE issuer = $1 AND subject = $2 AND principal_class = 'workload'
ORDER BY tenant_id, project_id
LIMIT 2
`

const humanProjectBindingQuery = `
SELECT tenant_id, project_id, revision
FROM public.trace_principal_bindings_active
WHERE issuer = $1 AND subject = $2
  AND principal_class = 'human' AND project_id = $3
ORDER BY tenant_id, project_id
LIMIT 2
`

func (r *PostgresResolver) resolve(ctx context.Context, issuer, subject, projectID string) (Scope, error) {
	if r == nil || r.db == nil {
		return Scope{}, ErrResolverUnavailable
	}
	if !validIssuer(issuer) || !validOpaque(subject, 512) {
		return Scope{}, ErrInvalidPrincipal
	}

	var (
		rows *sql.Rows
		err  error
	)
	if projectID == "" {
		rows, err = r.db.QueryContext(ctx, workloadBindingQuery, issuer, subject)
	} else {
		rows, err = r.db.QueryContext(ctx, humanProjectBindingQuery, issuer, subject, projectID)
	}
	if err != nil {
		return Scope{}, fmt.Errorf("%w: binding lookup failed: %v", ErrResolverUnavailable, err)
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return Scope{}, fmt.Errorf("%w: binding iteration failed: %v", ErrResolverUnavailable, err)
		}
		return Scope{}, ErrDenied
	}

	var scope Scope
	if err := rows.Scan(&scope.TenantID, &scope.ProjectID, &scope.Revision); err != nil {
		return Scope{}, fmt.Errorf("%w: binding row decode failed: %v", ErrResolverUnavailable, err)
	}
	// A second row is never resolved by "first match wins". It indicates a
	// broken uniqueness invariant or an unexpected catalog/view change.
	if rows.Next() {
		return Scope{}, ErrDenied
	}
	if err := rows.Err(); err != nil {
		return Scope{}, fmt.Errorf("%w: binding iteration failed: %v", ErrResolverUnavailable, err)
	}
	if !validOpaque(scope.TenantID, 256) ||
		!validOpaque(scope.ProjectID, 256) || scope.Revision < 1 {
		return Scope{}, ErrCatalogCorrupt
	}
	if projectID != "" && scope.ProjectID != projectID {
		return Scope{}, ErrCatalogCorrupt
	}
	return scope, nil
}

func validIssuer(value string) bool {
	if len(value) < 9 || len(value) > 512 || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) || unicode.IsSpace(r) {
			return false
		}
	}
	u, err := url.Parse(value)
	if err != nil {
		return false
	}
	return u.Scheme == "https" && u.Host != "" && u.Hostname() != "" &&
		u.User == nil && u.RawQuery == "" && !u.ForceQuery &&
		u.Fragment == "" && u.RawFragment == "" &&
		!strings.ContainsAny(value, "?#")
}

func validOpaque(value string, maxBytes int) bool {
	if len(value) == 0 || len(value) > maxBytes || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}
