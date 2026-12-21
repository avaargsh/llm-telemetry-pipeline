package traceauthz

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrivateQueryHTTPBoundary(t *testing.T) {
	const queryDNS = "query-proxy.example.test"
	const backendID = "s_0123456789abcdef0123456789abcdef"
	const traceID = "0123456789abcdef0123456789abcdef"
	const route = "/v1/projects/Project-A/traces/" + traceID
	const reply = `{"batches":[{"scopeSpans":[{"spans":[{"traceId":"0123456789abcdef0123456789abcdef","spanId":"aaaaaaaaaaaaaaaa","name":"PRIVATE_CANARY"}]}]}]}`
	var resolves, backendHits atomic.Int64
	resolver := queryResolverFunc(func(_ context.Context, p VerifiedPrincipal, selected string) (StorageScope, error) {
		resolves.Add(1)
		if p.Subject == "outage" {
			return StorageScope{}, ErrUnavailable
		}
		if p.Subject != "human" || selected != "Project-A" {
			return StorageScope{}, ErrDenied
		}
		return StorageScope{Scope: Scope{TenantID:"Tenant-A",ProjectID:"Project-A",Revision:1},StorageID:backendID}, nil
	})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request) {
		backendHits.Add(1)
		if r.Header.Get("X-Scope-OrgID") != backendID || r.Header.Get(verifiedSubjectHeader) != "" ||
			r.Header.Get("Authorization") != "" {
			t.Error("unexpected backend identity")
		}
		w.Header().Set("Content-Type","application/json")
		if r.URL.Path != "/api/traces/"+traceID {
			w.WriteHeader(404)
			_, _ = io.WriteString(w,"PRIVATE_BACKEND_ERROR")
			return
		}
		_, _ = io.WriteString(w,reply)
	}))
	defer backend.Close()
	q, err := NewPrivateTraceQuery(resolver, backend.URL)
	if err != nil { t.Fatal(err) }
	defer q.CloseIdleConnections()
	ca, serverCA, otherCA := newTestCA(t), newTestCA(t), newTestCA(t)
	serverCert, _, _ := serverCA.leaf(t,"query.example.test",2,x509.ExtKeyUsageServerAuth)
	peer, _, _ := ca.leaf(t,queryDNS,3,x509.ExtKeyUsageClientAuth)
	wrongSAN, _, _ := ca.leaf(t,"workload-proxy.example.test",4,x509.ExtKeyUsageClientAuth)
	wrongCA, _, _ := otherCA.leaf(t,queryDNS,5,x509.ExtKeyUsageClientAuth)
	h, err := NewPrivateQueryHandler(q,ca.pool,queryDNS,edgeIssuer)
	if err != nil { t.Fatal(err) }
	server := httptest.NewUnstartedServer(h)
	server.TLS = h.ClientTLSConfig()
	server.TLS.Certificates = []tls.Certificate{serverCert}
	server.Config.ReadHeaderTimeout = 3*time.Second
	server.Config.WriteTimeout = 15*time.Second
	server.StartTLS()
	defer server.Close()
	good := edgeClient(t,serverCA.pool,"query.example.test",peer)
	noCert := edgeClient(t,serverCA.pool,"query.example.test")
	badSAN := edgeClient(t,serverCA.pool,"query.example.test",wrongSAN)
	badCA := edgeClient(t,serverCA.pool,"query.example.test",wrongCA)
	for _, tc := range []struct{
		name, method, path, subject, body string
		client *http.Client
		mutate func(*http.Request)
		status int
		resolves, hits int64
	}{
		{"valid","GET",route,"human","",good,nil,200,2,1},
		{"no-cert","GET",route,"human","",noCert,nil,0,0,0},
		{"wrong-ca","GET",route,"human","",badCA,nil,0,0,0},
		{"wrong-san","GET",route,"human","",badSAN,nil,403,0,0},
		{"workload","GET",route,"workload","",good,nil,403,1,0},
		{"wrong-project","GET",strings.Replace(route,"Project-A","Project-B",1),"human","",good,nil,403,1,0},
		{"wrong-method","POST",route,"human","",good,nil,403,0,0},
		{"body","GET",route,"human","unexpected",good,nil,403,0,0},
		{"query-string","GET",route+"?tenant=Tenant-B","human","",good,nil,403,0,0},
		{"encoded-path","GET",strings.Replace(route,"Project-A","Project%2DA",1),"human","",good,nil,403,0,0},
		{"missing-claim","GET",route,"","",good,nil,403,0,0},
		{"duplicate-claim","GET",route,"human","",good,func(r *http.Request){r.Header.Add(verifiedSubjectHeader,"other")},403,0,0},
		{"wrong-issuer","GET",route,"human","",good,func(r *http.Request){r.Header.Set(verifiedIssuerHeader,"https://other.example.test")},403,0,0},
		{"forged-storage","GET",route,"human","",good,func(r *http.Request){r.Header.Set(storageScopeHeader,backendID)},403,0,0},
		{"forged-backend","GET",route,"human","",good,func(r *http.Request){r.Header.Set("X-Scope-OrgID",backendID)},403,0,0},
		{"forwarded-token","GET",route,"human","",good,func(r *http.Request){r.Header.Set("Authorization","Bearer forbidden")},403,0,0},
		{"not-found","GET",strings.Replace(route,traceID,strings.Repeat("1",32),1),"human","",good,nil,404,2,1},
		{"outage","GET",route,"outage","",good,nil,503,1,0},
	}{
		t.Run(tc.name,func(t *testing.T){
			beforeR,beforeB := resolves.Load(),backendHits.Load()
			req,err := http.NewRequest(tc.method,server.URL+tc.path,strings.NewReader(tc.body))
			if err!=nil {t.Fatal(err)}
			req.Header.Set(verifiedIssuerHeader,edgeIssuer)
			req.Header.Set(verifiedSubjectHeader,tc.subject)
			if tc.mutate!=nil {tc.mutate(req)}
			resp,err := tc.client.Do(req)
			if tc.status==0 {
				if err==nil {resp.Body.Close();t.Fatal("unauthenticated TLS client accepted")}
			} else {
				if err!=nil {t.Fatal(err)}
				defer resp.Body.Close()
				body,err := io.ReadAll(resp.Body)
				if err!=nil || resp.StatusCode!=tc.status || resp.Header.Get("Cache-Control")!="no-store" ||
					resp.Header.Get("Content-Type")!="application/json" || resp.Header.Get("X-Content-Type-Options")!="nosniff" {
					t.Fatalf("unexpected response status=%d",resp.StatusCode)
				}
				for _, header := range []string{tenantScopeHeader,projectScopeHeader,storageScopeHeader,revisionScopeHeader,verifiedIssuerHeader,verifiedSubjectHeader} {
					if len(resp.Header.Values(header))!=0 {t.Fatal("response leaked scope or identity")}
				}
				want := map[int]string{200:`{"schema_version":1,"trace_id":"0123456789abcdef0123456789abcdef","span_count":1}`,403:`{"error":"denied"}`,404:`{"error":"not_found"}`,503:`{"error":"unavailable"}`}[tc.status]+"\n"
				if string(body)!=want {t.Fatal("response escaped exact allowlist")}
			}
			if resolves.Load()-beforeR!=tc.resolves || backendHits.Load()-beforeB!=tc.hits {
				t.Fatal("unexpected authorization or backend call")
			}
		})
	}
	t.Log("PASS private trace HTTP boundary: dedicated mTLS peer, strict request and response, no client scope")
}
