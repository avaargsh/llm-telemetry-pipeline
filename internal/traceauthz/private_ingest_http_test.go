package traceauthz

import (
	"context"
	"crypto/x509"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

type privateIngestResolverFunc func(context.Context, VerifiedPrincipal) (StorageScope, error)

func (f privateIngestResolverFunc) ResolveStorageWorkload(ctx context.Context, p VerifiedPrincipal) (StorageScope, error) {
	return f(ctx, p)
}

func TestPrivateTraceIngestMTLSProjection(t *testing.T) {
	const peerDNS = "trace-privacy-proxy.example.test"
	const serverDNS = "trace-privacy.example.test"
	const scope = "s_0123456789abcdef0123456789abcdef"
	const source = `{"resourceSpans":[{"resource":{"attributes":[{"key":"tenant.id","value":{"stringValue":"PRIVATE_CANARY"}}]},"scopeSpans":[{"scope":{"name":"PRIVATE_CANARY"},"spans":[{"traceId":"0123456789abcdef0123456789abcdef","spanId":"1111111111111111","name":"PRIVATE_CANARY","kind":1,"startTimeUnixNano":"100","endTimeUnixNano":"200","attributes":[{"key":"gen_ai.prompt","value":{"stringValue":"PRIVATE_CANARY"}}],"status":{"code":2,"message":"PRIVATE_CANARY"}}]}]}]}`
	const want = `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"0123456789abcdef0123456789abcdef","spanId":"1111111111111111","name":"trace.span","kind":1,"startTimeUnixNano":"100","endTimeUnixNano":"200","status":{"code":2}}]}]}]}`
	var resolves, writes atomic.Int64
	resolve := privateIngestResolverFunc(func(_ context.Context, p VerifiedPrincipal) (StorageScope, error) {
		resolves.Add(1)
		switch p.Subject {
		case "workload":
			return StorageScope{Scope: Scope{TenantID: "Tenant-A", ProjectID: "Project-A", Revision: 1}, StorageID: scope}, nil
		case "bad-mapping":
			return StorageScope{Scope: Scope{TenantID: "Tenant-A", ProjectID: "Project-A", Revision: 0}, StorageID: scope}, nil
		case "outage":
			return StorageScope{}, ErrUnavailable
		default:
			return StorageScope{}, ErrDenied
		}
	})
	ca, serverCA, foreign := newTestCA(t), newTestCA(t), newTestCA(t)
	serverCert, _, _ := serverCA.leaf(t, serverDNS, 2, x509.ExtKeyUsageServerAuth)
	peer, _, _ := ca.leaf(t, peerDNS, 3, x509.ExtKeyUsageClientAuth)
	wrongSAN, _, _ := ca.leaf(t, "query-proxy.example.test", 4, x509.ExtKeyUsageClientAuth)
	wrongCA, _, _ := foreign.leaf(t, peerDNS, 5, x509.ExtKeyUsageClientAuth)
	h, err := NewPrivateTraceIngestHandler(resolve, ca.pool, peerDNS, edgeIssuer, func(_ context.Context, id string, body []byte) error {
		writes.Add(1)
		if id != scope || string(body) != want {
			t.Error("sink did not receive exact authorized projection")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	server := startEdgeServer(t, h.peer, serverCert, h)
	good := edgeClient(t, serverCA.pool, serverDNS, peer)
	noCert := edgeClient(t, serverCA.pool, serverDNS)
	badSAN := edgeClient(t, serverCA.pool, serverDNS, wrongSAN)
	badCA := edgeClient(t, serverCA.pool, serverDNS, wrongCA)
	for _, tc := range []struct {
		name, subject, body string
		client *http.Client
		mutate func(*http.Request)
		status int
		resolves, writes int64
	}{
		{"valid", "workload", source, good, nil, 200, 1, 1},
		{"no-cert", "workload", source, noCert, nil, 0, 0, 0},
		{"wrong-ca", "workload", source, badCA, nil, 0, 0, 0},
		{"wrong-san", "workload", source, badSAN, nil, 403, 0, 0},
		{"human", "human", source, good, nil, 403, 1, 0},
		{"missing-subject", "", source, good, nil, 403, 0, 0},
		{"wrong-issuer", "workload", source, good, func(r *http.Request) { r.Header.Set(verifiedIssuerHeader, "https://other.example.test") }, 403, 0, 0},
		{"duplicate-subject", "workload", source, good, func(r *http.Request) { r.Header.Add(verifiedSubjectHeader, "other") }, 403, 0, 0},
		{"forged-storage", "workload", source, good, func(r *http.Request) { r.Header.Set(storageScopeHeader, scope) }, 403, 0, 0},
		{"forged-backend", "workload", source, good, func(r *http.Request) { r.Header.Set("X-Scope-OrgID", scope) }, 403, 0, 0},
		{"token", "workload", source, good, func(r *http.Request) { r.Header.Set("Authorization", "Bearer PRIVATE_CANARY") }, 403, 0, 0},
		{"baggage", "workload", source, good, func(r *http.Request) { r.Header.Set("Baggage", "tenant=other") }, 403, 0, 0},
		{"malformed", "workload", `{"resourceSpans":[]}`, good, nil, 400, 1, 0},
		{"invalid-mapping", "bad-mapping", source, good, nil, 503, 1, 0},
		{"outage", "outage", source, good, nil, 503, 1, 0},
	}{
		t.Run(tc.name, func(t *testing.T) {
			beforeR, beforeW := resolves.Load(), writes.Load()
			req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/traces", strings.NewReader(tc.body))
			if err != nil { t.Fatal(err) }
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(verifiedIssuerHeader, edgeIssuer)
			req.Header.Set(verifiedSubjectHeader, tc.subject)
			if tc.mutate != nil { tc.mutate(req) }
			resp, err := tc.client.Do(req)
			if tc.status == 0 {
				if err == nil { resp.Body.Close(); t.Fatal("unverified peer accepted") }
			} else {
				if err != nil { t.Fatal(err) }
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				if err != nil || resp.StatusCode != tc.status || strings.Contains(string(body), "PRIVATE_CANARY") || strings.Contains(string(body), scope) {
					t.Fatalf("unexpected response status=%d", resp.StatusCode)
				}
				if tc.status == 200 && string(body) != "{}\n" { t.Fatal("unexpected acceptance response") }
			}
			if resolves.Load()-beforeR != tc.resolves || writes.Load()-beforeW != tc.writes { t.Fatal("unexpected resolver or sink invocation") }
		})
	}
}
