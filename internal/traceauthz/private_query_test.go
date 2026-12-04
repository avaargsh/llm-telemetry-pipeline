package traceauthz

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

type queryResolverFunc func(context.Context, VerifiedPrincipal, string) (StorageScope, error)

func (f queryResolverFunc) ResolveStorageHuman(ctx context.Context, p VerifiedPrincipal, project string) (StorageScope, error) {
	return f(ctx, p, project)
}

func TestPrivateTraceQueryBoundary(t *testing.T) {
	const traceID = "0123456789abcdef0123456789abcdef"
	const sid = "s_0123456789abcdef0123456789abcdef"
	const body = `{"batches":[{"resource":{"attributes":[{"key":"secret","value":"DO_NOT_RELEASE"}]},"scopeSpans":[{"spans":[{"traceId":"0123456789abcdef0123456789abcdef","spanId":"aaaaaaaaaaaaaaaa","name":"DO_NOT_RELEASE","events":[{"name":"DO_NOT_RELEASE"}]}]}]}]}`
	allowed := StorageScope{Scope: Scope{TenantID:"Tenant-A", ProjectID:"Project-A", Revision:1}, StorageID:sid}
	p := VerifiedPrincipal{Issuer:"https://fixture.example.test",Subject:"human"}
	for _, tc := range []struct {
		name, project, trace, response string
		status int
		initial, final error
		change bool
		want error
		hits, calls int
	}{
		{"allow","Project-A",traceID,body,200,nil,nil,false,nil,1,2},
		{"wrong-project","Project-B",traceID,body,200,ErrDenied,nil,false,ErrDenied,0,1},
		{"malformed-id","Project-A","../other",body,200,nil,nil,false,ErrDenied,0,0},
		{"zero-id","Project-A",strings.Repeat("0",32),body,200,nil,nil,false,ErrDenied,0,0},
		{"unavailable","Project-A",traceID,body,200,ErrUnavailable,nil,false,ErrUnavailable,0,1},
		{"revoked-in-flight","Project-A",traceID,body,200,nil,ErrDenied,false,ErrDenied,1,2},
		{"revision-changed","Project-A",traceID,body,200,nil,nil,true,ErrDenied,1,2},
		{"recheck-outage","Project-A",traceID,body,200,nil,ErrUnavailable,false,ErrUnavailable,1,2},
		{"not-found","Project-A",traceID,"DO_NOT_RELEASE",404,nil,nil,false,ErrTraceNotFound,1,2},
		{"revoked-not-found","Project-A",traceID,"DO_NOT_RELEASE",404,nil,ErrDenied,false,ErrDenied,1,2},
		{"redirect","Project-A",traceID,"",302,nil,nil,false,ErrUnavailable,1,1},
		{"backend-error","Project-A",traceID,"DO_NOT_RELEASE",500,nil,nil,false,ErrUnavailable,1,1},
		{"wrong-trace","Project-A",traceID,strings.ReplaceAll(body,traceID,strings.Repeat("1",32)),200,nil,nil,false,ErrUnavailable,1,1},
		{"empty","Project-A",traceID,"{}",200,nil,nil,false,ErrUnavailable,1,1},
		{"malformed","Project-A",traceID,"{",200,nil,nil,false,ErrUnavailable,1,1},
		{"oversized","Project-A",traceID,strings.Repeat("x",maxQueryBytes+1),200,nil,nil,false,ErrUnavailable,1,1},
	} {
		t.Run(tc.name,func(t *testing.T) {
			calls := 0
			var hits atomic.Int64
			resolver := queryResolverFunc(func(_ context.Context, got VerifiedPrincipal, project string)(StorageScope,error){
				calls++
				if got != p || project != tc.project { t.Error("wrong resolver arguments") }
				if calls == 1 { return allowed,tc.initial }
				scope:=allowed
				if tc.change { scope.Revision++ }
				return scope,tc.final
			})
			server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
				hits.Add(1)
				if r.Method != http.MethodGet || r.URL.RequestURI() != "/api/traces/"+traceID ||
					r.Header.Get("X-Scope-OrgID") != sid || len(r.Header.Values("X-Scope-OrgID")) != 1 ||
					r.Header.Get("Authorization") != "" || r.Header.Get(verifiedSubjectHeader) != "" {
					t.Error("unexpected backend request identity")
				}
				w.Header().Set("Content-Type","application/json")
				if tc.status == 302 { w.Header().Set("Location","/must-not-follow") }
				w.WriteHeader(tc.status)
				_,_ = w.Write([]byte(tc.response))
			}))
			defer server.Close()
			q,err:=NewPrivateTraceQuery(resolver,server.URL)
			if err!=nil { t.Fatal(err) }
			defer q.CloseIdleConnections()
			result,err:=q.Lookup(context.Background(),p,tc.project,tc.trace)
			if !errors.Is(err,tc.want) || hits.Load()!=int64(tc.hits) || calls!=tc.calls {
				t.Fatalf("unexpected result: %+v err=%v hits=%d calls=%d",result,err,hits.Load(),calls)
			}
			if tc.want!=nil {
				if result!=(TraceSummary{}) { t.Fatal("denial released metadata") }
				return
			}
			b,err:=json.Marshal(result)
			if err!=nil || string(b)!=`{"schema_version":1,"trace_id":"0123456789abcdef0123456789abcdef","span_count":1}` {
				t.Fatalf("unexpected metadata projection: %s",b)
			}
		})
	}
	t.Log("PASS private human trace query: scoped backend, metadata projection and final authorization recheck")
}

func TestPrivateTraceQueryRejectsNonLoopbackOrigin(t *testing.T) {
	f:=queryResolverFunc(func(context.Context,VerifiedPrincipal,string)(StorageScope,error){return StorageScope{},ErrDenied})
	for _, origin:=range []string{"http://example.com:80","http://localhost:80","http://127.0.0.1:80/path","http://127.0.0.1:80?x=y","http://user@127.0.0.1:80","http://127.0.0.1","https://127.0.0.1:443"} {
		if q,err:=NewPrivateTraceQuery(f,origin);q!=nil||err==nil{t.Fatalf("accepted unsafe lab origin %q",origin)}
	}
}
