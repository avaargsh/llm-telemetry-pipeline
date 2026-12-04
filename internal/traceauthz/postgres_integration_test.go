package traceauthz

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	_ "github.com/jackc/pgx/v5/stdlib"
)

func traceAuthzTestDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN not set; PostgreSQL integration test")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal("open PostgreSQL test database:", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		t.Fatal("ping PostgreSQL test database:", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func insertTraceBinding(t *testing.T, ctx context.Context, db *sql.DB,
	issuer, subject, principalClass, tenant, project, reason string) string {
	t.Helper()
	var id string
	err := db.QueryRowContext(ctx, `
INSERT INTO public.trace_principal_bindings
    (issuer, subject, principal_class, tenant_id, project_id, change_reason)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING binding_id::text
`, issuer, subject, principalClass, tenant, project, reason).Scan(&id)
	if err != nil {
		t.Fatal("insert trace principal binding:", err)
	}
	return id
}

func requireSQLState(t *testing.T, err error, want string) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != want {
		t.Fatalf("SQLSTATE = %v, want %s (error %v)", pgErr, want, err)
	}
}

// This integration test uses a separately authenticated PostgreSQL LOGIN,
// not SET ROLE or a caller-controlled tenant/session variable. It requires
// migrations 001-011 in a disposable database and never deletes append-only
// principal/audit fixtures; every run uses a fresh issuer namespace.
func TestPostgresResolverRealLoginRevocationAndAudit(t *testing.T) {
	admin := traceAuthzTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	suffix := strings.ToLower(rand.Text())
	role := "m15_trace_reader_" + suffix
	password := strings.ToLower(rand.Text())
	roleIdent := pgx.Identifier{role}.Sanitize()
	if _, err := admin.ExecContext(ctx, "CREATE ROLE "+roleIdent+
		" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '"+password+"'"); err != nil {
		t.Fatal("create disposable trace resolver login:", err)
	}
	t.Cleanup(func() {
		cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := admin.ExecContext(cleanupCtx, "DROP ROLE "+roleIdent); err != nil {
			t.Errorf("drop disposable trace resolver login: %v", err)
		}
	})
	if _, err := admin.ExecContext(ctx, "GRANT llm_telemetry_trace_authz_reader TO "+roleIdent); err != nil {
		t.Fatal("grant read-only resolver role:", err)
	}

	issuer := "https://issuer.example/m15/" + suffix
	workloadSubject := "workload:" + suffix
	humanSubject := "human:" + suffix
	workloadID := insertTraceBinding(t, ctx, admin, issuer, workloadSubject,
		"workload", "tenant-workload-a", "project-workload-a", "register disposable workload")
	humanID := insertTraceBinding(t, ctx, admin, issuer, humanSubject,
		"human", "tenant-human-a", "project-shared-" + suffix, "grant disposable project membership")

	// Database constraints enforce exactly one active workload scope and one
	// active human binding for a project selector.
	_, err := admin.ExecContext(ctx, `
INSERT INTO public.trace_principal_bindings
    (issuer, subject, principal_class, tenant_id, project_id, change_reason)
VALUES ($1, $2, 'workload', 'tenant-other', 'project-other', 'duplicate workload')
`, issuer, workloadSubject)
	requireSQLState(t, err, "23505")
	_, err = admin.ExecContext(ctx, `
INSERT INTO public.trace_principal_bindings
    (issuer, subject, principal_class, tenant_id, project_id, change_reason)
VALUES ($1, $2, 'human', 'tenant-other', $3, 'duplicate human project')
`, issuer, humanSubject, "project-shared-"+suffix)
	requireSQLState(t, err, "23505")

	config, err := pgx.ParseConfig(os.Getenv("TEST_POSTGRES_DSN"))
	if err != nil {
		t.Fatal("parse PostgreSQL test DSN:", err)
	}
	config.User, config.Password = role, password
	readerDB := stdlib.OpenDB(*config)
	readerDB.SetMaxOpenConns(2)
	if err := readerDB.PingContext(ctx); err != nil {
		readerDB.Close()
		t.Fatal("ping separately authenticated resolver login:", err)
	}
	resolver, err := NewPostgresResolver(readerDB)
	if err != nil {
		t.Fatal(err)
	}

	// The runtime role can read only the active projection. It cannot read or
	// mutate base bindings, audit history, usage ledger, or the Outbox.
	for _, relation := range []string{
		"public.trace_principal_bindings",
		"public.trace_principal_binding_audit",
		"public.usage_ledger",
		"public.event_outbox",
	} {
		var allowed bool
		if err := readerDB.QueryRowContext(ctx,
			"SELECT has_table_privilege(current_user, $1, 'SELECT')", relation).Scan(&allowed); err != nil {
			t.Fatal(err)
		}
		if allowed {
			t.Fatalf("resolver login unexpectedly has SELECT on %s", relation)
		}
	}
	var viewRead, viewInsert bool
	if err := readerDB.QueryRowContext(ctx, `
SELECT has_table_privilege(current_user, 'public.trace_principal_bindings_active', 'SELECT'),
       has_table_privilege(current_user, 'public.trace_principal_bindings_active', 'INSERT')
`).Scan(&viewRead, &viewInsert); err != nil {
		t.Fatal(err)
	}
	if !viewRead || viewInsert {
		t.Fatalf("unexpected active-view privileges: SELECT=%v INSERT=%v", viewRead, viewInsert)
	}
	if _, err := readerDB.ExecContext(ctx, "SELECT * FROM public.trace_principal_bindings"); err == nil {
		t.Fatal("resolver login read the private base binding table")
	}
	if _, err := readerDB.ExecContext(ctx, "SELECT * FROM public.trace_principal_binding_audit"); err == nil {
		t.Fatal("resolver login read private audit history")
	}
	if _, err := readerDB.ExecContext(ctx, "INSERT INTO public.trace_principal_bindings(issuer,subject,principal_class,tenant_id,project_id,change_reason) VALUES ('https://issuer.example/x','x','human','t','p','x')"); err == nil {
		t.Fatal("resolver login inserted a binding")
	}

	workloadScope, err := resolver.ResolveWorkload(ctx, issuer, workloadSubject)
	if err != nil || workloadScope != (Scope{TenantID: "tenant-workload-a", ProjectID: "project-workload-a", Revision: 1}) {
		t.Fatalf("workload scope = %+v, err = %v", workloadScope, err)
	}
	projectID := "project-shared-" + suffix
	humanScope, err := resolver.ResolveHumanProject(ctx, issuer, humanSubject, projectID)
	if err != nil || humanScope != (Scope{TenantID: "tenant-human-a", ProjectID: projectID, Revision: 1}) {
		t.Fatalf("human scope = %+v, err = %v", humanScope, err)
	}
	if _, err := resolver.ResolveHumanProject(ctx, issuer, humanSubject, "another-project"); !errors.Is(err, ErrDenied) {
		t.Fatalf("wrong project = %v, want ErrDenied", err)
	}
	if _, err := resolver.ResolveHumanProject(ctx, issuer, "unknown:"+suffix, projectID); !errors.Is(err, ErrDenied) {
		t.Fatalf("unknown human = %v, want ErrDenied", err)
	}

	// Revocation is a current catalog transition and is visible on the next
	// authorization query. Reassignment uses a new binding row and audit event.
	if _, err := admin.ExecContext(ctx, `
UPDATE public.trace_principal_bindings
SET state='revoked', revision=revision+1, change_reason='revoke old project membership'
WHERE binding_id=$1::uuid
`, humanID); err != nil {
		t.Fatal("revoke human membership:", err)
	}
	if _, err := resolver.ResolveHumanProject(ctx, issuer, humanSubject, projectID); !errors.Is(err, ErrDenied) {
		t.Fatalf("revoked human membership = %v, want ErrDenied", err)
	}
	insertTraceBinding(t, ctx, admin, issuer, humanSubject, "human",
		"tenant-human-b", projectID, "reassign project membership")
	reassigned, err := resolver.ResolveHumanProject(ctx, issuer, humanSubject, projectID)
	if err != nil || reassigned.TenantID != "tenant-human-b" || reassigned.ProjectID != projectID || reassigned.Revision != 1 {
		t.Fatalf("reassigned human scope = %+v, err = %v", reassigned, err)
	}

	if _, err := admin.ExecContext(ctx, `
UPDATE public.trace_principal_bindings
SET state='revoked', revision=revision+1, change_reason='revoke old workload'
WHERE binding_id=$1::uuid
`, workloadID); err != nil {
		t.Fatal("revoke workload binding:", err)
	}
	if _, err := resolver.ResolveWorkload(ctx, issuer, workloadSubject); !errors.Is(err, ErrDenied) {
		t.Fatalf("revoked workload = %v, want ErrDenied", err)
	}
	insertTraceBinding(t, ctx, admin, issuer, workloadSubject, "workload",
		"tenant-workload-b", "project-workload-b", "rotate workload scope")
	rotated, err := resolver.ResolveWorkload(ctx, issuer, workloadSubject)
	if err != nil || rotated.TenantID != "tenant-workload-b" || rotated.ProjectID != "project-workload-b" {
		t.Fatalf("rotated workload scope = %+v, err = %v", rotated, err)
	}

	// Audit rows are append-only even for ordinary owner-side DML. The
	// authenticated database login is recorded as actor, not a caller header.
	var auditCount, actorCount int
	if err := admin.QueryRowContext(ctx, `
SELECT count(*), count(*) FILTER (WHERE actor_role = session_user)
FROM public.trace_principal_binding_audit WHERE issuer=$1
`, issuer).Scan(&auditCount, &actorCount); err != nil {
		t.Fatal(err)
	}
	if auditCount != 6 || actorCount != auditCount {
		t.Fatalf("audit count=%d actor-matched=%d; want 6 authenticated events", auditCount, actorCount)
	}
	for _, statement := range []string{
		"UPDATE public.trace_principal_binding_audit SET reason='rewritten' WHERE issuer='" + issuer + "'",
		"DELETE FROM public.trace_principal_binding_audit WHERE issuer='" + issuer + "'",
		"TRUNCATE public.trace_principal_binding_audit",
		"DELETE FROM public.trace_principal_bindings WHERE issuer='" + issuer + "'",
		"UPDATE public.trace_principal_bindings SET tenant_id='forged' WHERE binding_id='" + workloadID + "'::uuid",
	} {
		_, err := admin.ExecContext(ctx, statement)
		requireSQLState(t, err, "55000")
	}

	// The same resolver fails closed if its database handle becomes unusable.
	if err := readerDB.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := resolver.ResolveWorkload(ctx, issuer, workloadSubject); !errors.Is(err, ErrResolverUnavailable) {
		t.Fatalf("closed database resolver = %v, want ErrResolverUnavailable", err)
	}
}
