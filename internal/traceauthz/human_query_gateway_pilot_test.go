package traceauthz

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/tls"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Independent query-only listener: strip untrusted verified-claim headers
// before JWT verification. No ingest route and no tenant-only fallback.
const humanQueryGatewayConfig = `
static_resources:
  listeners:
  - name: human_query
    address: {socket_address: {address: 127.0.0.1, port_value: @EDGE@}}
    filter_chains:
    - transport_socket:
        name: envoy.transport_sockets.tls
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.DownstreamTlsContext
          common_tls_context:
            tls_params: {tls_minimum_protocol_version: TLSv1_3, tls_maximum_protocol_version: TLSv1_3}
            alpn_protocols: ["h2", "http/1.1"]
            tls_certificates:
            - certificate_chain: {filename: /fixture/ingress.crt}
              private_key: {filename: /fixture/ingress.key}
      filters:
      - name: envoy.filters.network.http_connection_manager
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager
          stat_prefix: human_query
          codec_type: AUTO
          normalize_path: false
          merge_slashes: false
          path_with_escaped_slashes_action: REJECT_REQUEST
          max_request_headers_kb: 16
          route_config:
            name: human_query_only
            virtual_hosts:
            - name: query
              domains: ["*"]
              request_headers_to_remove: [authorization]
              routes:
              - match:
                  prefix: "/v1/projects/"
                  headers: [{name: ":method", string_match: {exact: GET}}]
                route: {cluster: query, timeout: 15s}
              - match: {prefix: "/"}
                direct_response: {status: 403}
          http_filters:
          - name: envoy.filters.http.header_mutation
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.filters.http.header_mutation.v3.HeaderMutation
              mutations:
                request_mutations:
                - remove: x-ltp-verified-issuer
                - remove: x-ltp-verified-subject
          - name: envoy.filters.http.jwt_authn
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.filters.http.jwt_authn.v3.JwtAuthentication
              # Suppress JWT verification details in public denial bodies.
              strip_failure_response: true
              providers:
                human:
                  issuer: https://m15-edge.example.test
                  audiences: [ltp-trace-query]
                  require_expiration: true
                  max_lifetime: 900s
                  forward: false
                  from_headers: [{name: authorization, value_prefix: "Bearer "}]
                  local_jwks: {filename: /fixture/jwks.json}
                  claim_to_headers:
                  - {claim_name: iss, header_name: x-ltp-verified-issuer}
                  - {claim_name: sub, header_name: x-ltp-verified-subject}
              rules:
              - match: {prefix: "/"}
                requires: {provider_name: human}
          - name: envoy.filters.http.router
            typed_config: {"@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router}
  clusters:
  - name: query
    type: STATIC
    connect_timeout: 2s
    load_assignment:
      cluster_name: query
      endpoints:
      - lb_endpoints:
        - endpoint: {address: {socket_address: {address: 127.0.0.1, port_value: @QUERY@}}}
    transport_socket:
      name: envoy.transport_sockets.tls
      typed_config:
        "@type": type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext
        sni: query.example.test
        common_tls_context:
          tls_params: {tls_minimum_protocol_version: TLSv1_3, tls_maximum_protocol_version: TLSv1_3}
          tls_certificates:
          - certificate_chain: {filename: /fixture/proxy.crt}
            private_key: {filename: /fixture/proxy.key}
          validation_context:
            trusted_ca: {filename: /fixture/query-ca.crt}
            match_typed_subject_alt_names:
            - san_type: DNS
              matcher: {exact: query.example.test}
`

func verifyEnvoyHumanQueryGateway(t *testing.T, tempo *tempoStoragePilot, project *projectRoutingPilot) {
	t.Helper()
	image := os.Getenv("TRACE_AUTHZ_ENVOY_IMAGE")
	if !regexp.MustCompile(`^envoyproxy/envoy@sha256:[a-f0-9]{64}$`).MatchString(image) {
		t.Fatal("pinned Envoy image required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	open := func(key, login string) *sql.DB {
		t.Helper()
		db, err := sql.Open("pgx", os.Getenv(key))
		if err != nil { t.Fatal(err) }
		t.Cleanup(func(){ _ = db.Close() })
		var actual string
		if err := db.QueryRowContext(ctx,"SELECT session_user").Scan(&actual); err != nil || actual != login {
			t.Fatal("unexpected disposable database identity")
		}
		return db
	}
	operator := open("TRACE_AUTHZ_TEST_OPERATOR_DSN","trace_authz_ci_operator")
	reader := open("TRACE_AUTHZ_TEST_READER_DSN","trace_authz_ci_reader")
	suffix := strconv.FormatInt(time.Now().UnixNano(),10)
	a,b,work := "gateway-a-"+suffix,"gateway-b-"+suffix,"gateway-work-"+suffix
	bind := func(subject,class,selected string) int64 {
		t.Helper()
		var revision int64
		if err:=operator.QueryRowContext(ctx,"SELECT public.trace_admin_create_binding($1,$2,$3,$4,$5,'registration')",edgeIssuer,subject,class,project.tenant,selected).Scan(&revision);err!=nil {t.Fatal(err)}
		return revision
	}
	rev := bind(a,"human","Project-A")
	bind(b,"human","Project-B")
	bind(work,"workload","Project-A")
	var resolutions atomic.Int64
	resolver := NewResolver(reader)
	q,err:=NewPrivateTraceQuery(queryResolverFunc(func(c context.Context,p VerifiedPrincipal,selected string)(StorageScope,error){
		resolutions.Add(1)
		return resolver.ResolveStorageHuman(c,p,selected)
	}),tempo.queryURL)
	if err!=nil {t.Fatal(err)}
	defer q.CloseIdleConnections()
	proxyCA,queryCA,ingressCA:=newTestCA(t),newTestCA(t),newTestCA(t)
	const proxyDNS="query-proxy.example.test"
	_,proxyCert,proxyKey:=proxyCA.leaf(t,proxyDNS,2,x509.ExtKeyUsageClientAuth)
	queryCert,_,_:=queryCA.leaf(t,"query.example.test",3,x509.ExtKeyUsageServerAuth)
	_,ingressCert,ingressKey:=ingressCA.leaf(t,"ingress.example.test",4,x509.ExtKeyUsageServerAuth)
	handler,err:=NewPrivateQueryHandler(q,proxyCA.pool,proxyDNS,edgeIssuer)
	if err!=nil {t.Fatal(err)}
	var delivered atomic.Int64
	server:=httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
		delivered.Add(1)
		handler.ServeHTTP(w,r)
	}))
	server.TLS=handler.ClientTLSConfig()
	server.TLS.Certificates=[]tls.Certificate{queryCert}
	server.Config.ReadHeaderTimeout=3*time.Second
	server.Config.WriteTimeout=15*time.Second
	server.StartTLS()
	defer server.Close()
	key,err:=rsa.GenerateKey(rand.Reader,2048)
	if err!=nil {t.Fatal(err)}
	other,err:=rsa.GenerateKey(rand.Reader,2048)
	if err!=nil {t.Fatal(err)}
	encode:=base64.RawURLEncoding.EncodeToString
	jwks,err:=json.Marshal(map[string]any{"keys":[]map[string]string{{"kty":"RSA","kid":"pilot","alg":"RS256","use":"sig","n":encode(key.N.Bytes()),"e":encode(big.NewInt(int64(key.E)).Bytes())}}})
	if err!=nil {t.Fatal(err)}
	now:=time.Now().Unix()
	token:=func(k *rsa.PrivateKey,subject,audience,issuer string,exp int64)string{
		t.Helper()
		claims:=map[string]any{"iss":issuer,"aud":audience,"exp":exp,"nbf":now-300}
		if subject!="" {claims["sub"]=subject}
		payload,err:=json.Marshal(claims)
		if err!=nil {t.Fatal(err)}
		signed:=encode([]byte(`{"alg":"RS256","kid":"pilot","typ":"JWT"}`))+"."+encode(payload)
		hash:=sha256.Sum256([]byte(signed))
		sig,err:=rsa.SignPKCS1v15(rand.Reader,k,crypto.SHA256,hash[:])
		if err!=nil {t.Fatal(err)}
		return signed+"."+encode(sig)
	}
	valid:=func(subject string)string{return token(key,subject,"ltp-trace-query",edgeIssuer,now+300)}
	l,err:=net.Listen("tcp","127.0.0.1:0")
	if err!=nil {t.Fatal(err)}
	edgePort:=strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
	_ = l.Close()
	u,err:=url.Parse(server.URL)
	if err!=nil||u.Port()=="" {t.Fatal("bad query fixture port")}
	dir:=t.TempDir()
	write:=func(name string,data []byte){t.Helper();if err:=os.WriteFile(filepath.Join(dir,name),data,0600);err!=nil {t.Fatal(err)}}
	write("proxy.crt",proxyCert);write("proxy.key",proxyKey);write("query-ca.crt",queryCA.pem)
	write("ingress.crt",ingressCert);write("ingress.key",ingressKey);write("jwks.json",jwks)
	config:=strings.NewReplacer("@EDGE@",edgePort,"@QUERY@",u.Port()).Replace(humanQueryGatewayConfig)
	write("envoy.yaml",[]byte(config))
	name:="m15-human-query-"+suffix
	args:=[]string{"run","--rm","--pull","never","--network","host","--user",strconv.Itoa(os.Getuid())+":"+strconv.Itoa(os.Getgid()),"--cap-drop","ALL","--security-opt","no-new-privileges","--read-only","-v",dir+":/fixture:ro","--entrypoint","/usr/local/bin/envoy",image}
	if out,err:=exec.CommandContext(ctx,"docker",append(append([]string{},args...),"--mode","validate","-c","/fixture/envoy.yaml")...).CombinedOutput();err!=nil {t.Fatalf("query Envoy validation failed: %s",out)}
	run:=append([]string{"run","--name",name},args[1:]...)
	run=append(run,"-c","/fixture/envoy.yaml","--concurrency","1","--log-level","warn")
	cmd:=exec.CommandContext(ctx,"docker",run...)
	cmd.Stdout,cmd.Stderr=os.Stdout,os.Stderr
	if err:=cmd.Start();err!=nil {t.Fatal(err)}
	defer func(){
		c,stop:=context.WithTimeout(context.Background(),10*time.Second);defer stop()
		_ = exec.CommandContext(c,"docker","rm","-f",name).Run()
		_ = cmd.Wait()
	}()
	client:=edgeClient(t,ingressCA.pool,"ingress.example.test")
	base:="https://127.0.0.1:"+edgePort
	route:=func(p,id string)string{return "/v1/projects/"+p+"/traces/"+id}
	ra,rb:=route("Project-A",projectExclusiveTraceID),route("Project-B",projectExclusiveTraceID)
	ready:=false
	for i:=0;i<60;i++{
		resp,err:=client.Get(base+ra)
		if err==nil{resp.Body.Close();if resp.StatusCode==401{ready=true;break}}
		time.Sleep(200*time.Millisecond)
	}
	if !ready{t.Fatal("query Envoy not ready")}
	check:=func(label,method,path,jwt string,headers http.Header,want int,handlerCalls,resolveCalls int64,summary string){
		t.Helper()
		t.Run(label,func(t *testing.T){
			beforeH,beforeR:=delivered.Load(),resolutions.Load()
			req,err:=http.NewRequestWithContext(ctx,method,base+path,nil)
			if err!=nil {t.Fatal(err)}
			if jwt!=""{req.Header.Set("Authorization","Bearer "+jwt)}
			for k,vs:=range headers{for _,v:=range vs{req.Header.Add(k,v)}}
			resp,err:=client.Do(req)
			if err!=nil{t.Fatal(err)}
			defer resp.Body.Close()
			body,err:=io.ReadAll(io.LimitReader(resp.Body,4097))
			if err!=nil||len(body)>4096||resp.StatusCode!=want{t.Fatalf("expected status %d got %d",want,resp.StatusCode)}
			if delivered.Load()-beforeH!=handlerCalls||resolutions.Load()-beforeR!=resolveCalls{t.Fatal("unexpected downstream handler or resolver invocation")}
			for _,h:=range []string{storageScopeHeader,tenantScopeHeader,projectScopeHeader,revisionScopeHeader,verifiedIssuerHeader,verifiedSubjectHeader}{
				if len(resp.Header.Values(h))!=0{t.Fatal("scope or identity escaped query gateway")}
			}
			switch label {
			case "wrong-audience", "wrong-audience-with-spoof", "wrong-signature", "expired", "missing-token":
				if len(body) != 0 || resp.Header.Get("WWW-Authenticate") != "" {
					t.Fatal("JWT rejection exposed diagnostic response content")
				}
			}
			if summary!=""&&(string(body)!=summary+"\n"||resp.Header.Get("Cache-Control")!="no-store"){t.Fatal("unexpected exact metadata response")}
		})
	}
	ok:=fmt.Sprintf(`{"schema_version":1,"trace_id":"%s","span_count":1}`,projectExclusiveTraceID)
	deny:=`{"error":"denied"}`
	missing:=`{"error":"not_found"}`
	check("authorized-exclusive","GET",ra,valid(a),nil,200,1,2,ok)
	check("other-project-not-found","GET",rb,valid(b),nil,404,1,2,missing)
	check("cross-project","GET",ra,valid(b),nil,403,1,1,deny)
	// Envoy v1.40.1 jwt_authn/filter.cc maps JwtAudienceNotAllowed to 403;
	// all other verification failures below remain 401. Require zero downstream calls.
	check("wrong-audience","GET",ra,token(key,a,"ltp-trace-ingest",edgeIssuer,now+300),nil,http.StatusForbidden,0,0,"")
	check("wrong-audience-with-spoof","GET",ra,token(key,a,"ltp-trace-ingest",edgeIssuer,now+300),http.Header{verifiedIssuerHeader:{edgeIssuer},verifiedSubjectHeader:{a}},http.StatusForbidden,0,0,"")
	check("wrong-signature","GET",ra,token(other,a,"ltp-trace-query",edgeIssuer,now+300),nil,401,0,0,"")
	check("expired","GET",ra,token(key,a,"ltp-trace-query",edgeIssuer,now-120),nil,401,0,0,"")
	check("missing-token","GET",ra,"",nil,401,0,0,"")
	check("spoofed-verified-subject","GET",ra,valid(b),http.Header{verifiedSubjectHeader:{a}},403,1,1,deny)
	check("missing-sub-with-spoof","GET",ra,valid(""),http.Header{verifiedSubjectHeader:{a}},403,1,0,deny)
	check("forged-storage","GET",ra,valid(a),http.Header{storageScopeHeader:{project.scopeB}},403,1,0,deny)
	check("workload-class","GET",ra,valid(work),nil,403,1,1,deny)
	check("wrong-method","POST",ra,valid(a),nil,403,0,0,"")
	check("ingest-not-routed","POST","/v1/traces",valid(a),nil,403,0,0,"")
	check("query-injection","GET",ra+"?tenant=other",valid(a),nil,403,1,0,deny)
	if _,err:=operator.ExecContext(ctx,"SELECT public.trace_admin_revoke_binding($1,$2)",rev,"decommission");err!=nil{t.Fatal(err)}
	check("revoked-human","GET",ra,valid(a),nil,403,1,1,deny)
	check("unrelated-member","GET",rb,valid(b),nil,404,1,2,missing)
	t.Log("PASS real Envoy human JWT query gateway: dedicated mTLS, audience, project isolation and revocation")
}
