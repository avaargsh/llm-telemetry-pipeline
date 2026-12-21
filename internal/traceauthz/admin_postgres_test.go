package traceauthz

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestPostgresTraceAdministration(t *testing.T) {
	env := []string{"TRACE_AUTHZ_TEST_ADMIN_DSN", "TRACE_AUTHZ_TEST_READER_DSN", "TRACE_AUTHZ_TEST_OPERATOR_DSN", "TRACE_AUTHZ_TEST_AUDITOR_DSN"}
	present := 0
	for _, key := range env {
		if os.Getenv(key) != "" {
			present++
		}
	}
	if present == 0 {
		t.Skip("requires disposable PostgreSQL administration fixture")
	}
	if present != len(env) {
		t.Fatal("all four disposable fixture DSNs are required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	open := func(key, expectedLogin string) *sql.DB {
		t.Helper()
		db, err := sql.Open("pgx", os.Getenv(key))
		if err != nil {
			t.Fatal("open fixture failed")
		}
		t.Cleanup(func() { db.Close() })
		var login string
		if err := db.QueryRowContext(ctx, "SELECT session_user").Scan(&login); err != nil || login != expectedLogin {
			t.Fatal("unexpected fixture login")
		}
		return db
	}

	owner := open(env[0], "telemetry")
	reader := open(env[1], "trace_authz_ci_reader")
	operator := open(env[2], "trace_authz_ci_operator")
	auditor := open(env[3], "trace_authz_ci_auditor")
	r := NewResolver(reader)
	p := VerifiedPrincipal{Issuer: "https://m15-administration.example.test", Subject: fmt.Sprintf("fixture-%d", time.Now().UnixNano())}

	const create = "SELECT public.trace_admin_create_binding($1,$2,$3,$4,$5,$6)"
	const revoke = "SELECT public.trace_admin_revoke_binding($1,$2)"
	const reassign = "SELECT public.trace_admin_reassign_binding($1,$2,$3,$4)"
	code := func(t *testing.T, err error, want string) {
		t.Helper()
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != want {
			t.Fatalf("expected SQLSTATE %s, got %v", want, err)
		}
	}
	createBinding := func(subject, class, tenant, project, reason string) (int64, error) {
		var revision int64
		err := operator.QueryRowContext(ctx, create, p.Issuer, subject, class, tenant, project, reason).Scan(&revision)
		return revision, err
	}
	move := func(revision int64, tenant, project, reason string) (int64, error) {
		var newRev int64
		err := operator.QueryRowContext(ctx, reassign, revision, tenant, project, reason).Scan(&newRev)
		return newRev, err
	}
	scopeIs := func(tenant, project string, rev int64) {
		t.Helper()
		got, err := r.ResolveWorkload(ctx, p)
		if err != nil || got != (Scope{TenantID: tenant, ProjectID: project, Revision: rev}) {
			t.Fatalf("wrong current scope: %+v / %v", got, err)
		}
	}
	audited := func(action, reason string, old, new sql.NullInt64) {
		t.Helper()
		var count int
		err := auditor.QueryRowContext(ctx, `SELECT count(*) FROM public.trace_binding_audit
			WHERE actor_login = 'trace_authz_ci_operator' AND action=$1 AND reason_code=$2
			AND old_revision IS NOT DISTINCT FROM $3 AND new_revision IS NOT DISTINCT FROM $4
			AND occurred_at IS NOT NULL`, action, reason, old, new).Scan(&count)
		if err != nil || count != 1 {
			t.Fatalf("expected one audited %s, got %d / %v", action, count, err)
		}
	}
	auditCount := func(old int64) int {
		t.Helper()
		var count int
		if err := auditor.QueryRowContext(ctx, "SELECT count(*) FROM public.trace_binding_audit WHERE old_revision=$1", old).Scan(&count); err != nil {
			t.Fatal("audit count failed")
		}
		return count
	}
	asRevision := func(n int64) sql.NullInt64 {
		return sql.NullInt64{Int64: n, Valid: true}
	}

	// Operator cannot write or read the catalog directly; auditor and resolver
	// cannot invoke the admin surface. Check PostgreSQL's actual SQLSTATE.
	for _, db := range []*sql.DB{reader, auditor, operator} {
		for _, statement := range []string{
			"SELECT * FROM public.trace_principal_bindings LIMIT 1",
			"UPDATE public.trace_principal_bindings SET revoked_at=now() WHERE false",
			"DELETE FROM public.trace_principal_bindings WHERE false",
			"UPDATE public.trace_binding_audit SET reason_code='correction' WHERE false",
			"DELETE FROM public.trace_binding_audit WHERE false",
			"TRUNCATE public.trace_binding_audit",
			"INSERT INTO public.trace_binding_audit (actor_login,action,reason_code) SELECT session_user,'create','registration' WHERE false",
			"SELECT * FROM public.usage_ledger LIMIT 1",
			"SELECT * FROM public.event_outbox LIMIT 1",
		} {
			_, err := db.ExecContext(ctx, statement)
			code(t, err, "42501")
		}
	}
	for _, db := range []*sql.DB{reader, auditor} {
		_, err := db.ExecContext(ctx, create, p.Issuer, p.Subject, "workload", "A", "P", "registration")
		code(t, err, "42501")
		_, err = db.ExecContext(ctx, revoke, int64(1), "decommission")
		code(t, err, "42501")
		_, err = db.ExecContext(ctx, reassign, int64(1), "B", "Q", "rotation")
		code(t, err, "42501")
	}
	for _, db := range []*sql.DB{reader, operator} {
		_, err := db.ExecContext(ctx, "SELECT * FROM public.trace_binding_audit LIMIT 1")
		code(t, err, "42501")
	}
	_, err := operator.ExecContext(ctx, create, "http://wrong.example", p.Subject, "workload", "A", "P", "registration")
	code(t, err, "22023")
	_, err = createBinding(p.Subject, "workload", "A", "P", "raw-secret-not-a-reason")
	code(t, err, "22023")
	got, err := r.ResolveWorkload(ctx, p)
	requireFailure(t, got, err, ErrDenied)

	rev, err := createBinding(p.Subject, "workload", "A", "P", "registration")
	if err != nil || rev <= 0 {
		t.Fatalf("administrative create failed: %v", err)
	}
	scopeIs("A", "P", rev)
	audited("create", "registration", sql.NullInt64{}, asRevision(rev))

	_, err = createBinding(p.Subject, "workload", "B", "Q", "registration")
	code(t, err, "23505")
	_, err = move(rev, "B", "Q", "not-a-reason")
	code(t, err, "22023")
	_, err = operator.ExecContext(ctx, revoke, rev, "not-a-reason")
	code(t, err, "22023")
	_, err = move(rev, "A", "P", "correction")
	code(t, err, "22023")
	scopeIs("A", "P", rev)
	if auditCount(rev) != 0 {
		t.Fatal("failed changes unexpectedly produced audit events")
	}

	// A caller that abandons its transaction must not publish either the
	// provisional scope or its audit event to any other connection.
	tx, err := operator.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal("begin fixture command transaction failed")
	}
	defer tx.Rollback()
	var provisional int64
	if err := tx.QueryRowContext(ctx, reassign, rev, "B", "Q", "rotation").Scan(&provisional); err != nil {
		t.Fatal("transactional reassign failed")
	}
	scopeIs("A", "P", rev)
	if auditCount(rev) != 0 {
		t.Fatal("uncommitted audit became visible")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal("fixture rollback failed")
	}
	scopeIs("A", "P", rev)
	if auditCount(rev) != 0 {
		t.Fatal("rolled-back audit became durable")
	}

	// Concurrent commands using the same expected revision: exactly one wins,
	// the loser must report stale. Winning scope and audit correlate by revision.
	type outcome struct {
		tenant string
		rev    int64
		err    error
	}
	results := make(chan outcome, 2)
	var wg sync.WaitGroup
	for _, tenant := range []string{"B", "C"} {
		wg.Add(1)
		go func(tenant string) {
			defer wg.Done()
			id, err := move(rev, tenant, "Q", "rotation")
			results <- outcome{tenant: tenant, rev: id, err: err}
		}(tenant)
	}
	wg.Wait()
	close(results)
	var winner outcome
	wins := 0
	for result := range results {
		if result.err == nil {
			winner = result
			wins++
		} else {
			code(t, result.err, "40001")
		}
	}
	if wins != 1 || winner.rev <= rev || auditCount(rev) != 1 {
		t.Fatalf("expected one winner and one audit, got %d", wins)
	}
	scopeIs(winner.tenant, "Q", winner.rev)
	audited("reassign", "rotation", asRevision(rev), asRevision(winner.rev))
	_, err = operator.ExecContext(ctx, revoke, rev, "decommission")
	code(t, err, "40001")
	_, err = operator.ExecContext(ctx, revoke, winner.rev, "decommission")
	if err != nil {
		t.Fatalf("revoke failed: %v", err)
	}
	got, err = r.ResolveWorkload(ctx, p)
	requireFailure(t, got, err, ErrDenied)
	audited("revoke", "decommission", asRevision(winner.rev), sql.NullInt64{})

	// Conflicting human membership reassignment must leave both memberships
	// active and add no audit event, even after the original row was updated.
	human := p
	human.Subject += "-human"
	humanA, err := createBinding(human.Subject, "human", "A", "P", "membership_change")
	if err != nil {
		t.Fatal("human A creation failed")
	}
	humanB, err := createBinding(human.Subject, "human", "B", "Q", "membership_change")
	if err != nil {
		t.Fatal("human B creation failed")
	}
	_, err = move(humanA, "B", "Q", "membership_change")
	code(t, err, "23505")
	for _, want := range []Scope{{"A", "P", humanA}, {"B", "Q", humanB}} {
		scope, err := r.ResolveHuman(ctx, human, want.ProjectID)
		if err != nil || scope != want {
			t.Fatalf("conflict changed membership: %+v / %v", scope, err)
		}
	}
	if auditCount(humanA) != 0 {
		t.Fatal("conflicting reassign produced audit")
	}

	// A mistaken administrative grant to the reader must immediately make
	// its authorization pool unusable. A direct function grant alone is also
	// caught by the resolver, and the function itself rejects the login.
	for _, grants := range [][2]string{
		{"GRANT llm_telemetry_trace_authz_admin TO trace_authz_ci_reader", "REVOKE llm_telemetry_trace_authz_admin FROM trace_authz_ci_reader"},
		{"GRANT EXECUTE ON FUNCTION public.trace_admin_create_binding(text,text,text,text,text,text) TO trace_authz_ci_reader", "REVOKE EXECUTE ON FUNCTION public.trace_admin_create_binding(text,text,text,text,text,text) FROM trace_authz_ci_reader"},
		{"GRANT llm_telemetry_trace_authz_auditor TO trace_authz_ci_reader", "REVOKE llm_telemetry_trace_authz_auditor FROM trace_authz_ci_reader"},
	} {
		if _, err := owner.ExecContext(ctx, grants[0]); err != nil {
			t.Fatal("fixture role grant failed")
		}
		undo := grants[1]
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
			defer done()
			if _, err := owner.ExecContext(cleanup, undo); err != nil {
				t.Error("fixture role grant cleanup failed")
			}
		})
		scope, err := r.ResolveHuman(ctx, human, "P")
		requireFailure(t, scope, err, ErrUnavailable)
		if strings.HasPrefix(grants[0], "GRANT EXECUTE") {
			_, err := reader.ExecContext(ctx, create, p.Issuer, p.Subject, "workload", "A", "P", "registration")
			code(t, err, "42501")
		}
		if _, err := owner.ExecContext(ctx, undo); err != nil {
			t.Fatal("fixture role grant restore failed")
		}
	}
	scope, err := r.ResolveHuman(ctx, human, "P")
	if err != nil || scope.Revision != humanA {
		t.Fatal("restored resolver failed")
	}
	t.Log("PASS PostgreSQL trace administration: atomic audit, revision CAS, privilege boundaries")
}
