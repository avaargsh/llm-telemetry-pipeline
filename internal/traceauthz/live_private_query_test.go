package traceauthz

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"
)

const projectExclusiveTraceID = "11111111111111111111111111111111"
const projectMissingTraceID = "22222222222222222222222222222222"

// No fake Tempo or database: all queries go through the actual service core
// to the running Tempo container and use the dedicated PostgreSQL reader.
// The test-only resolver wrapper deterministically commits a membership
// mutation immediately before the second real catalog read.
func verifyLivePrivateQuery(t *testing.T, tempo *tempoStoragePilot, project *projectRoutingPilot, stage string) {
	t.Helper()
	t.Run(stage, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		defer cancel()
		open := func(key, login string) *sql.DB {
			t.Helper()
			dsn := os.Getenv(key)
			if dsn == "" {
				t.Fatal("missing disposable query fixture DSN")
			}
			db, err := sql.Open("pgx", dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			var actual string
			if err := db.QueryRowContext(ctx, "SELECT session_user").Scan(&actual); err != nil || actual != login {
				t.Fatal("wrong disposable query database identity")
			}
			return db
		}
		operator := open("TRACE_AUTHZ_TEST_OPERATOR_DSN", "trace_authz_ci_operator")
		reader := open("TRACE_AUTHZ_TEST_READER_DSN", "trace_authz_ci_reader")
		resolver := NewResolver(reader)
		suffix := fmt.Sprintf("%s-%d", stage, time.Now().UnixNano())
		bind := func(subject, class, selected string) (VerifiedPrincipal, int64) {
			t.Helper()
			principal := VerifiedPrincipal{Issuer: edgeIssuer, Subject: subject+"-"+suffix}
			var revision int64
			if err := operator.QueryRowContext(ctx,
				"SELECT public.trace_admin_create_binding($1,$2,$3,$4,$5,'registration')",
				principal.Issuer, principal.Subject, class, project.tenant, selected).Scan(&revision); err != nil || revision <= 0 {
				t.Fatalf("query membership setup failed: %v", err)
			}
			return principal, revision
		}
		a, revA := bind("query-a", "human", "Project-A")
		b, _ := bind("query-b", "human", "Project-B")
		work, _ := bind("query-workload", "workload", "Project-A")
		q, err := NewPrivateTraceQuery(resolver, tempo.queryURL)
		if err != nil {
			t.Fatal(err)
		}
		defer q.CloseIdleConnections()
		check := func(name string, service *PrivateTraceQuery, p VerifiedPrincipal, selected, trace string, count int, wantErr error) {
			t.Helper()
			t.Run(name, func(t *testing.T) {
				got, err := service.Lookup(ctx, p, selected, trace)
				if !errors.Is(err, wantErr) {
					t.Fatalf("query outcome mismatch: got %v want %v", err, wantErr)
				}
				if wantErr != nil {
					if got != (TraceSummary{}) {
						t.Fatal("denied query released data")
					}
					return
				}
				want := TraceSummary{SchemaVersion: 1, TraceID: trace, SpanCount: count}
				if got != want {
					t.Fatalf("query summary mismatch: %+v", got)
				}
				raw, err := json.Marshal(got)
				expected := fmt.Sprintf(`{"schema_version":1,"trace_id":"%s","span_count":%d}`, trace, count)
				if err != nil || string(raw) != expected {
					t.Fatal("query output escaped metadata-only contract")
				}
			})
		}
		check("a-shared", q, a, "Project-A", tempoPilotTraceID, 2, nil)
		check("b-shared", q, b, "Project-B", tempoPilotTraceID, 2, nil)
		check("a-exclusive", q, a, "Project-A", projectExclusiveTraceID, 1, nil)
		check("b-exclusive-not-found", q, b, "Project-B", projectExclusiveTraceID, 0, ErrTraceNotFound)
		check("b-not-authorized-for-a", q, b, "Project-A", projectExclusiveTraceID, 0, ErrDenied)
		check("a-not-authorized-for-b", q, a, "Project-B", tempoPilotTraceID, 0, ErrDenied)
		check("workload-cannot-query", q, work, "Project-A", tempoPilotTraceID, 0, ErrDenied)
		check("missing-trace", q, a, "Project-A", projectMissingTraceID, 0, ErrTraceNotFound)

		// Two real catalog reads surround the real backend response. Reassign
		// only at the second read so stale successful data cannot be released.
		calls := 0
		var moved int64
		wrapped := queryResolverFunc(func(c context.Context, p VerifiedPrincipal, selected string) (StorageScope, error) {
			calls++
			if calls == 2 {
				if err := operator.QueryRowContext(c, "SELECT public.trace_admin_reassign_binding($1,$2,$3,$4)",
					revA, project.tenant, "Project-B", "membership_change").Scan(&moved); err != nil {
					t.Errorf("in-flight membership reassignment failed: %v", err)
					return StorageScope{}, ErrUnavailable
				}
			}
			return resolver.ResolveStorageHuman(c, p, selected)
		})
		raceQuery, err := NewPrivateTraceQuery(wrapped, tempo.queryURL)
		if err != nil {
			t.Fatal(err)
		}
		defer raceQuery.CloseIdleConnections()
		check("reassign-before-release", raceQuery, a, "Project-A", projectExclusiveTraceID, 0, ErrDenied)
		if calls != 2 || moved <= revA {
			t.Fatal("did not exercise final authorization after real backend access")
		}
		check("a-old-project-denied", q, a, "Project-A", projectExclusiveTraceID, 0, ErrDenied)
		check("a-new-project-shared", q, a, "Project-B", tempoPilotTraceID, 2, nil)
		check("a-new-project-no-old-history", q, a, "Project-B", projectExclusiveTraceID, 0, ErrTraceNotFound)
		// Revoke during a not-found query too: do not release existence information.
		calls = 0
		revokeQuery, err := NewPrivateTraceQuery(queryResolverFunc(func(c context.Context, p VerifiedPrincipal, selected string) (StorageScope, error) {
			calls++
			if calls == 2 {
				if _, err := operator.ExecContext(c, "SELECT public.trace_admin_revoke_binding($1,$2)", moved, "decommission"); err != nil {
					t.Errorf("in-flight revocation failed: %v", err)
					return StorageScope{}, ErrUnavailable
				}
			}
			return resolver.ResolveStorageHuman(c, p, selected)
		}), tempo.queryURL)
		if err != nil {
			t.Fatal(err)
		}
		defer revokeQuery.CloseIdleConnections()
		check("revoke-before-not-found-release", revokeQuery, a, "Project-B", projectExclusiveTraceID, 0, ErrDenied)
		if calls != 2 {
			t.Fatal("not-found skipped final authorization")
		}
		check("revoked-a-denied", q, a, "Project-B", tempoPilotTraceID, 0, ErrDenied)
		check("unrelated-b-retains-access", q, b, "Project-B", tempoPilotTraceID, 2, nil)
	})
}
