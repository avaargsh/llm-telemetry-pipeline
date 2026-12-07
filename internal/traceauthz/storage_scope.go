package traceauthz

import (
	"context"
	"database/sql"
	"regexp"
	"time"
)

// StorageScope is a project-scoped backend identity. Scope is the current
// membership; StorageID is immutable across membership revisions.
type StorageScope struct {
	Scope
	StorageID string
}

var storageScopeID = regexp.MustCompile(`^s_[0-9a-f]{32}$`)

const storageWorkloadQuery = `
SELECT tenant_id, project_id, revision, storage_scope_id
FROM public.trace_active_storage_bindings
WHERE issuer = $1 AND subject = $2 AND principal_class = 'workload'
LIMIT 2`

const storageHumanQuery = `
SELECT tenant_id, project_id, revision, storage_scope_id
FROM public.trace_active_storage_bindings
WHERE issuer = $1 AND subject = $2 AND principal_class = 'human' AND project_id = $3
LIMIT 2`

const checkStorageReader = `
SELECT pg_catalog.has_table_privilege(current_user, 'public.trace_active_storage_bindings', 'SELECT')
   AND NOT pg_catalog.has_table_privilege(current_user, 'public.trace_active_storage_bindings',
       'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
   AND NOT pg_catalog.has_any_column_privilege(current_user, 'public.trace_active_storage_bindings',
       'INSERT,UPDATE,REFERENCES')
   AND NOT pg_catalog.has_table_privilege(current_user, 'public.trace_storage_scopes',
       'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
   AND NOT pg_catalog.has_any_column_privilege(current_user, 'public.trace_storage_scopes',
       'SELECT,INSERT,UPDATE,REFERENCES')`

// ResolveStorageWorkload denies unprovisioned project mappings. It does not
// alter the existing tenant-only pilot and must be used symmetrically with
// ResolveStorageHuman before enabling project-scoped ingest or query.
func (r *Resolver) ResolveStorageWorkload(ctx context.Context, p VerifiedPrincipal) (StorageScope, error) {
	if !validPrincipal(p) {
		return StorageScope{}, ErrDenied
	}
	return r.resolveStorage(ctx, storageWorkloadQuery, p.Issuer, p.Subject)
}

func (r *Resolver) ResolveStorageHuman(ctx context.Context, p VerifiedPrincipal, project string) (StorageScope, error) {
	if !validPrincipal(p) || !scopeID.MatchString(project) {
		return StorageScope{}, ErrDenied
	}
	return r.resolveStorage(ctx, storageHumanQuery, p.Issuer, p.Subject, project)
}

func (r *Resolver) resolveStorage(ctx context.Context, query string, args ...any) (StorageScope, error) {
	if r == nil || r.db == nil {
		return StorageScope{}, ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelReadCommitted})
	if err != nil {
		return StorageScope{}, ErrUnavailable
	}
	defer tx.Rollback()
	// Reuse the original membership/catalog privilege fence and require the
	// new storage-specific fence in the same read-only transaction.
	for _, check := range []string{checkReader, checkStorageReader} {
		var allowed bool
		if err := tx.QueryRowContext(ctx, check).Scan(&allowed); err != nil || !allowed {
			return StorageScope{}, ErrUnavailable
		}
	}
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return StorageScope{}, ErrUnavailable
	}
	defer rows.Close()
	var result StorageScope
	count := 0
	for rows.Next() {
		if err := rows.Scan(&result.TenantID, &result.ProjectID, &result.Revision, &result.StorageID); err != nil {
			return StorageScope{}, ErrUnavailable
		}
		count++
	}
	if rows.Err() != nil || rows.Close() != nil {
		return StorageScope{}, ErrUnavailable
	}
	if count != 1 || result.Revision <= 0 || !scopeID.MatchString(result.TenantID) ||
		!scopeID.MatchString(result.ProjectID) || !storageScopeID.MatchString(result.StorageID) {
		return StorageScope{}, ErrDenied
	}
	if err := tx.Commit(); err != nil {
		return StorageScope{}, ErrUnavailable
	}
	return result, nil
}
