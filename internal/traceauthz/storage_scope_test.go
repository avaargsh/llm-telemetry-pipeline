package traceauthz

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestPostgresProjectStorageScopes(t *testing.T) {
	keys := []string{"TRACE_AUTHZ_TEST_ADMIN_DSN", "TRACE_AUTHZ_TEST_READER_DSN", "TRACE_AUTHZ_TEST_OPERATOR_DSN", "TRACE_AUTHZ_TEST_AUDITOR_DSN"}
	present := 0
	for _, key := range keys {
		if os.Getenv(key) != "" {
			present++
		}
	}
	if present == 0 {
		t.Skip("requires disposable PostgreSQL project scope fixture")
	}
	if present != len(keys) {
		t.Fatal("all four project scope fixture DSNs required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	open := func(key, login string) *sql.DB {
		t.Helper()
		db, err := sql.Open("pgx", os.Getenv(key))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		var got string
		if err := db.QueryRowContext(ctx, "SELECT session_user").Scan(&got); err != nil || got != login {
			t.Fatal("wrong disposable database identity")
		}
		return db
	}
	owner, reader := open(keys[0], "telemetry"), open(keys[1], "trace_authz_ci_reader")
	operator, auditor := open(keys[2], "trace_authz_ci_operator"), open(keys[3], "trace_authz_ci_auditor")
	code := func(err error, want string) {
		t.Helper()
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != want {
			t.Fatalf("expected SQLSTATE %s, got %v", want, err)
		}
	}
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	tenantA, tenantB := "scope-a-"+suffix, "scope-b-"+suffix
	project1, project2, missing := "p1-"+suffix, "p2-"+suffix, "missing-"+suffix
	provision := func(tenant, project string) string {
		t.Helper()
		var id string
		if err := owner.QueryRowContext(ctx, "INSERT INTO public.trace_storage_scopes(tenant_id,project_id) VALUES($1,$2) RETURNING storage_scope_id", tenant, project).Scan(&id); err != nil || !storageScopeID.MatchString(id) {
			t.Fatalf("provisioning failed: %v", err)
		}
		return id
	}
	a1, a2, b1 := provision(tenantA, project1), provision(tenantA, project2), provision(tenantB, project1)
	if a1 == a2 || a1 == b1 || a2 == b1 {
		t.Fatal("distinct project pairs share backend identity")
	}
	_, err := owner.ExecContext(ctx, "INSERT INTO public.trace_storage_scopes(tenant_id,project_id) VALUES($1,$2)", tenantA, project1)
	code(err, "23505")
	_, err = owner.ExecContext(ctx, "INSERT INTO public.trace_storage_scopes(tenant_id,project_id,storage_scope_id) VALUES($1,$2,$3)", tenantA, missing, a1)
	code(err, "23505")
	_, err = owner.ExecContext(ctx, "UPDATE public.trace_storage_scopes SET storage_scope_id=$1 WHERE tenant_id=$2", b1, tenantA)
	code(err, "55000")
	_, err = owner.ExecContext(ctx, "DELETE FROM public.trace_storage_scopes WHERE tenant_id=$1", tenantA)
	code(err, "55000")
	_, err = owner.ExecContext(ctx, "TRUNCATE public.trace_storage_scopes")
	code(err, "55000")
	for _, db := range []*sql.DB{reader, operator, auditor} {
		for _, statement := range []string{
			"SELECT * FROM public.trace_storage_scopes LIMIT 1",
			"INSERT INTO public.trace_storage_scopes(tenant_id,project_id) SELECT 'a','b' WHERE false",
			"UPDATE public.trace_storage_scopes SET storage_scope_id='x' WHERE false",
			"DELETE FROM public.trace_storage_scopes WHERE false",
			"TRUNCATE public.trace_storage_scopes",
		} {
			_, err := db.ExecContext(ctx, statement)
			code(err, "42501")
		}
	}
	for _, db := range []*sql.DB{operator, auditor} {
		_, err := db.ExecContext(ctx, "SELECT * FROM public.trace_active_storage_bindings LIMIT 1")
		code(err, "42501")
	}
	r := NewResolver(reader)
	issuer := "https://storage-scope.example.test"
	add := func(subject, class, tenant, project string) (VerifiedPrincipal, int64) {
		t.Helper()
		p := VerifiedPrincipal{Issuer: issuer, Subject: subject + "-" + suffix}
		var rev int64
		if err := operator.QueryRowContext(ctx, "SELECT public.trace_admin_create_binding($1,$2,$3,$4,$5,$6)", p.Issuer, p.Subject, class, tenant, project, "registration").Scan(&rev); err != nil {
			t.Fatal(err)
		}
		return p, rev
	}
	w, rev := add("work", "workload", tenantA, project1)
	h, hrev := add("human", "human", tenantA, project1)
	h2, h2rev := add("human2", "human", tenantA, project2)
	h3, h3rev := add("human3", "human", tenantB, project1)
	u, _ := add("unmapped", "workload", tenantA, missing)
	check := func(got StorageScope, err error, tenant, project, storage string, revision int64) {
		t.Helper()
		if err != nil || got != (StorageScope{Scope: Scope{TenantID: tenant, ProjectID: project, Revision: revision}, StorageID: storage}) {
			t.Fatalf("incorrect storage resolution: %+v / %v", got, err)
		}
	}
	deny := func(got StorageScope, err, want error) {
		t.Helper()
		if got != (StorageScope{}) || !errors.Is(err, want) {
			t.Fatalf("expected fail-closed resolution: %+v / %v", got, err)
		}
	}
	got, err := r.ResolveStorageWorkload(ctx, w)
	check(got, err, tenantA, project1, a1, rev)
	got, err = r.ResolveStorageHuman(ctx, h, project1)
	check(got, err, tenantA, project1, a1, hrev)
	got, err = r.ResolveStorageHuman(ctx, h2, project2)
	check(got, err, tenantA, project2, a2, h2rev)
	got, err = r.ResolveStorageHuman(ctx, h3, project1)
	check(got, err, tenantB, project1, b1, h3rev)
	got, err = r.ResolveStorageHuman(ctx, h, project2)
	deny(got, err, ErrDenied)
	got, err = r.ResolveStorageWorkload(ctx, u)
	deny(got, err, ErrDenied)
	got, err = r.ResolveStorageHuman(ctx, w, project1)
	deny(got, err, ErrDenied)
	got, err = r.ResolveStorageWorkload(ctx, h)
	deny(got, err, ErrDenied)
	got, err = NewResolver(owner).ResolveStorageWorkload(ctx, w)
	deny(got, err, ErrUnavailable)
	// A mistaken column grant is detected, even though the SQL still joins the view.
	if _, err := owner.ExecContext(ctx, "GRANT SELECT (tenant_id) ON public.trace_storage_scopes TO trace_authz_ci_reader"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_, _ = owner.ExecContext(c, "REVOKE SELECT (tenant_id) ON public.trace_storage_scopes FROM trace_authz_ci_reader")
	})
	got, err = r.ResolveStorageWorkload(ctx, w)
	deny(got, err, ErrUnavailable)
	if _, err := owner.ExecContext(ctx, "REVOKE SELECT (tenant_id) ON public.trace_storage_scopes FROM trace_authz_ci_reader"); err != nil {
		t.Fatal(err)
	}
	var newRev int64
	if err := operator.QueryRowContext(ctx, "SELECT public.trace_admin_reassign_binding($1,$2,$3,$4)", rev, tenantA, project2, "rotation").Scan(&newRev); err != nil {
		t.Fatal(err)
	}
	got, err = r.ResolveStorageWorkload(ctx, w)
	check(got, err, tenantA, project2, a2, newRev)
	got, err = r.ResolveStorageHuman(ctx, h, project1)
	check(got, err, tenantA, project1, a1, hrev)
	if _, err := operator.ExecContext(ctx, "SELECT public.trace_admin_revoke_binding($1,$2)", hrev, "decommission"); err != nil {
		t.Fatal(err)
	}
	got, err = r.ResolveStorageHuman(ctx, h, project1)
	deny(got, err, ErrDenied)
	var retained string
	if err := owner.QueryRowContext(ctx, "SELECT storage_scope_id FROM public.trace_storage_scopes WHERE tenant_id=$1 AND project_id=$2", tenantA, project1).Scan(&retained); err != nil || retained != a1 {
		t.Fatal("revocation or reassignment changed historical storage ownership")
	}
	t.Log("PASS PostgreSQL project storage scope: immutable mapping, shared ingest/read identity, least privilege and historical ownership")
}
