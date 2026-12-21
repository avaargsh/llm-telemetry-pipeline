package traceauthz

import (
	"context"
	"database/sql"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

func TestPostgresResolver(t *testing.T) {
	adminDSN := os.Getenv("TRACE_AUTHZ_TEST_ADMIN_DSN")
	readerDSN := os.Getenv("TRACE_AUTHZ_TEST_READER_DSN")
	if adminDSN == "" && readerDSN == "" {
		t.Skip("requires disposable PostgreSQL authz fixture")
	}
	if adminDSN == "" || readerDSN == "" {
		t.Fatal("both disposable fixture DSNs are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	open := func(dsn string) *sql.DB {
		t.Helper()
		db, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatal("open PostgreSQL fixture failed")
		}
		t.Cleanup(func() { db.Close() })
		if db.PingContext(ctx) != nil {
			t.Fatal("cannot connect to PostgreSQL fixture")
		}
		return db
	}
	admin, reader := open(adminDSN), open(readerDSN)
	var login string
	if err := reader.QueryRowContext(ctx, "SELECT current_user").Scan(&login); err != nil || login != "trace_authz_ci_reader" {
		t.Fatal("expected dedicated disposable trace_authz_ci_reader fixture")
	}
	r := NewResolver(reader)
	const issuer = "https://m15-fixture.example.test/oidc"
	work := VerifiedPrincipal{Issuer: issuer, Subject: "workload"}
	human := VerifiedPrincipal{Issuer: issuer, Subject: "human"}
	other := VerifiedPrincipal{Issuer: issuer, Subject: "other"}
	add := func(p VerifiedPrincipal, class, tenant, project string) int64 {
		t.Helper()
		var revision int64
		err := admin.QueryRowContext(ctx, `INSERT INTO public.trace_principal_bindings
			(issuer, subject, principal_class, tenant_id, project_id)
			VALUES ($1,$2,$3,$4,$5) RETURNING revision`, p.Issuer, p.Subject, class, tenant, project).Scan(&revision)
		if err != nil || revision <= 0 {
			t.Fatal("fixture binding insert failed")
		}
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
			defer done()
			if _, err := admin.ExecContext(cleanup, "DELETE FROM public.trace_principal_bindings WHERE revision=$1", revision); err != nil {
				t.Error("fixture cleanup failed")
			}
		})
		return revision
	}
	wantScope := func(got Scope, err error, tenant, project string, revision int64) {
		t.Helper()
		if err != nil || got != (Scope{TenantID: tenant, ProjectID: project, Revision: revision}) {
			t.Fatalf("wrong resolved scope: %+v / %v", got, err)
		}
	}
	workRev := add(work, "workload", "Tenant-A", "Project-A")
	humanRev := add(human, "human", "Tenant-A", "Project-A")
	humanOtherRev := add(human, "human", "Tenant-B", "Project-B")
	otherRev := add(other, "workload", "Tenant-B", "Project-B")
	got, err := r.ResolveWorkload(ctx, work)
	wantScope(got, err, "Tenant-A", "Project-A", workRev)
	got, err = r.ResolveWorkload(ctx, other)
	wantScope(got, err, "Tenant-B", "Project-B", otherRev)
	got, err = r.ResolveHuman(ctx, human, "Project-A")
	wantScope(got, err, "Tenant-A", "Project-A", humanRev)
	got, err = r.ResolveHuman(ctx, human, "Project-B")
	wantScope(got, err, "Tenant-B", "Project-B", humanOtherRev)

	for _, tc := range []struct {
		p       VerifiedPrincipal
		project string
	}{
		{human, "Project-C"},
		{human, "project-a"},
		{work, "Project-A"},
		{VerifiedPrincipal{Issuer: issuer + "/other", Subject: human.Subject}, "Project-A"},
		{VerifiedPrincipal{Issuer: issuer, Subject: "Human"}, "Project-A"},
		{VerifiedPrincipal{Issuer: issuer, Subject: "'OR'1'='1"}, "Project-A"},
	} {
		got, err := r.ResolveHuman(ctx, tc.p, tc.project)
		requireFailure(t, got, err, ErrDenied)
	}
	got, err = r.ResolveWorkload(ctx, human)
	requireFailure(t, got, err, ErrDenied)

	// An ambiguous active workload or human-project insert must fail at the
	// catalog. The resolver also independently refuses a multi-row result.
	for _, item := range []struct {
		p       VerifiedPrincipal
		class   string
		project string
	}{
		{work, "workload", "Different-Project"},
		{human, "human", "Project-A"},
	} {
		if _, err := admin.ExecContext(ctx, `INSERT INTO public.trace_principal_bindings
			(issuer, subject, principal_class, tenant_id, project_id)
			VALUES ($1,$2,$3,'Tenant-B',$4)`, item.p.Issuer, item.p.Subject, item.class, item.project); err == nil {
			t.Fatal("ambiguous active binding accepted")
		}
	}
	got, err = r.resolve(ctx, `SELECT tenant_id, project_id, revision FROM public.trace_active_bindings
		WHERE issuer=$1 AND subject=$2 AND principal_class='human' LIMIT 2`, issuer, human.Subject)
	requireFailure(t, got, err, ErrDenied)

	// Observe real PostgreSQL permissions, outside the resolver's own read-only
	// transaction. No mutation can succeed even through a writable view.
	for _, statement := range []string{
		"SELECT * FROM public.trace_principal_bindings LIMIT 1",
		"SELECT * FROM public.usage_ledger LIMIT 1",
		"SELECT * FROM public.event_outbox LIMIT 1",
		"UPDATE public.trace_principal_bindings SET revoked_at=now() WHERE false",
		"DELETE FROM public.trace_principal_bindings WHERE false",
		"INSERT INTO public.trace_principal_bindings (issuer,subject,principal_class,tenant_id,project_id) SELECT 'https://fixture.example','deny','human','A','B' WHERE false",
		"UPDATE public.trace_active_bindings SET tenant_id='Tenant-B' WHERE false",
		"DELETE FROM public.trace_active_bindings WHERE false",
		"INSERT INTO public.trace_active_bindings (issuer,subject,principal_class,tenant_id,project_id) SELECT 'https://fixture.example','deny','human','A','B' WHERE false",
	} {
		if _, err := reader.ExecContext(ctx, statement); err == nil {
			t.Fatalf("reader unexpectedly has direct privilege: %s", statement)
		}
	}
	got, err = NewResolver(admin).ResolveWorkload(ctx, work)
	requireFailure(t, got, err, ErrUnavailable)

	// An unexpected column-level grant must fail the effective privilege fence.
	// Use only the CI fixture login; never modify a deployment login.
	const grant = "GRANT SELECT (tenant_id) ON public.usage_ledger TO trace_authz_ci_reader"
	const ungrant = "REVOKE SELECT (tenant_id) ON public.usage_ledger FROM trace_authz_ci_reader"
	if _, err := admin.ExecContext(ctx, grant); err != nil {
		t.Fatal("fixture grant failed")
	}
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		if _, err := admin.ExecContext(cleanup, ungrant); err != nil {
			t.Error("fixture grant cleanup failed")
		}
	})
	got, err = r.ResolveWorkload(ctx, work)
	requireFailure(t, got, err, ErrUnavailable)
	if _, err := admin.ExecContext(ctx, ungrant); err != nil {
		t.Fatal("fixture grant rollback failed")
	}
	got, err = r.ResolveWorkload(ctx, work)
	wantScope(got, err, "Tenant-A", "Project-A", workRev)

	// An uncommitted revocation is not visible; after the commit, every fresh
	// concurrent resolution must deny. No cached scope or stale allow survives.
	revoke, err := admin.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal("begin fixture revocation failed")
	}
	defer revoke.Rollback()
	if _, err := revoke.ExecContext(ctx, "UPDATE public.trace_principal_bindings SET revoked_at=now() WHERE revision=$1", workRev); err != nil {
		t.Fatal("fixture revocation failed")
	}
	got, err = r.ResolveWorkload(ctx, work)
	wantScope(got, err, "Tenant-A", "Project-A", workRev)
	if err := revoke.Commit(); err != nil {
		t.Fatal("fixture revocation commit failed")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			scope, err := r.ResolveWorkload(ctx, work)
			if scope != (Scope{}) || err != ErrDenied {
				t.Errorf("revoked workload resolved: %+v / %v", scope, err)
			}
		}()
	}
	wg.Wait()
	newRev := add(work, "workload", "Tenant-B", "Project-B")
	if newRev <= workRev {
		t.Fatal("reassignment did not receive a new revision")
	}
	got, err = r.ResolveWorkload(ctx, work)
	wantScope(got, err, "Tenant-B", "Project-B", newRev)
	if _, err := admin.ExecContext(ctx, "UPDATE public.trace_principal_bindings SET revoked_at=now() WHERE revision=$1", humanRev); err != nil {
		t.Fatal("fixture human revocation failed")
	}
	got, err = r.ResolveHuman(ctx, human, "Project-A")
	requireFailure(t, got, err, ErrDenied)
	got, err = r.ResolveHuman(ctx, human, "Project-B")
	wantScope(got, err, "Tenant-B", "Project-B", humanOtherRev)

	// A query error, cancellation, and a closed pool all fail without exposing
	// driver errors or a previously resolved scope.
	got, err = r.resolve(ctx, "SELECT nonexistent_column FROM public.trace_active_bindings")
	requireFailure(t, got, err, ErrUnavailable)
	cancelled, stop := context.WithCancel(ctx)
	stop()
	got, err = r.ResolveWorkload(cancelled, work)
	requireFailure(t, got, err, ErrUnavailable)
	if err := reader.Close(); err != nil {
		t.Fatal("close fixture reader failed")
	}
	got, err = r.ResolveWorkload(ctx, work)
	requireFailure(t, got, err, ErrUnavailable)
	t.Log("PASS real PostgreSQL trace authorization: scope, revocation, permissions and fail-closed")
}
