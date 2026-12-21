package traceauthz

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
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

const envoyPilotConfig = `
static_resources:
  listeners:
  - name: edge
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
          stat_prefix: trace_pilot
          codec_type: AUTO
          normalize_path: false
          merge_slashes: false
          path_with_escaped_slashes_action: REJECT_REQUEST
          max_request_headers_kb: 16
          access_log:
          - name: envoy.access_loggers.stdout
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.access_loggers.stream.v3.StdoutAccessLog
              log_format:
                text_format_source:
                  inline_string: "pilot code=%RESPONSE_CODE% details=%RESPONSE_CODE_DETAILS% flags=%RESPONSE_FLAGS%\n"
          route_config:
            name: private_fixture
            virtual_hosts:
            - name: fixture
              domains: ["*"]
              request_headers_to_remove: [authorization, x-ltp-verified-issuer, x-ltp-verified-subject, x-tenant, x-scope-orgid, baggage]
              routes:
              - match: {prefix: "/"}
                route: {cluster: fixture, timeout: 10s}
          http_filters:
          - name: envoy.filters.http.jwt_authn
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.filters.http.jwt_authn.v3.JwtAuthentication
              providers:
                pilot:
                  issuer: https://m15-edge.example.test
                  audiences: [ltp-trace-ingest, ltp-trace-query]
                  require_expiration: true
                  max_lifetime: 900s
                  forward: false
                  from_headers: [{name: authorization, value_prefix: "Bearer "}]
                  local_jwks: {filename: /fixture/jwks.json}
                  claim_to_headers:
                  - {claim_name: iss, header_name: x-ltp-verified-issuer}
                  - {claim_name: sub, header_name: x-ltp-verified-subject}
              rules:
              - match: {path: "/v1/traces"}
                requires:
                  provider_and_audiences: {provider_name: pilot, audiences: [ltp-trace-ingest]}
              - match: {path: "/opentelemetry.proto.collector.trace.v1.TraceService/Export"}
                requires:
                  provider_and_audiences: {provider_name: pilot, audiences: [ltp-trace-ingest]}
              - match: {prefix: "/v1/projects/"}
                requires:
                  provider_and_audiences: {provider_name: pilot, audiences: [ltp-trace-query]}
              - match: {prefix: "/"}
                requires: {provider_name: pilot}
          - name: envoy.filters.http.ext_authz
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.filters.http.ext_authz.v3.ExtAuthz
              failure_mode_allow: false
              status_on_error: {code: ServiceUnavailable}
              clear_route_cache: false
              validate_mutations: true
              encode_raw_headers: true
              allowed_headers:
                patterns:
                - {exact: x-ltp-verified-issuer}
                - {exact: x-ltp-verified-subject}
                - {exact: x-ltp-tenant-id}
                - {exact: x-ltp-project-id}
                - {exact: x-ltp-authz-revision}
                - {exact: x-scope-orgid}
                - {exact: x-tenant}
              disallowed_headers:
                patterns: [{exact: authorization}]
              http_service:
                server_uri: {uri: "https://authz.example.test:@AUTHZ@", cluster: authz, timeout: 7s}
                authorization_response:
                  allowed_upstream_headers:
                    patterns:
                    - {exact: x-ltp-tenant-id}
                    - {exact: x-ltp-project-id}
                    - {exact: x-ltp-authz-revision}
          - name: envoy.filters.http.router
            typed_config: {"@type": type.googleapis.com/envoy.extensions.filters.http.router.v3.Router}
  clusters:
  - name: authz
    type: STATIC
    connect_timeout: 2s
    load_assignment:
      cluster_name: authz
      endpoints:
      - lb_endpoints:
        - endpoint: {address: {socket_address: {address: 127.0.0.1, port_value: @AUTHZ@}}}
    transport_socket:
      name: envoy.transport_sockets.tls
      typed_config:
        "@type": type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext
        sni: authz.example.test
        common_tls_context:
          tls_params: {tls_minimum_protocol_version: TLSv1_3, tls_maximum_protocol_version: TLSv1_3}
          tls_certificates:
          - certificate_chain: {filename: /fixture/proxy.crt}
            private_key: {filename: /fixture/proxy.key}
          validation_context:
            trusted_ca: {filename: /fixture/authz-ca.crt}
            match_typed_subject_alt_names:
            - san_type: DNS
              matcher: {exact: authz.example.test}
  - name: fixture
    type: STATIC
    connect_timeout: 2s
    load_assignment:
      cluster_name: fixture
      endpoints:
      - lb_endpoints:
        - endpoint: {address: {socket_address: {address: 127.0.0.1, port_value: @BACKEND@}}}
`

func TestEnvoyTraceAuthorizationPilot(t *testing.T) {
	image := os.Getenv("TRACE_AUTHZ_ENVOY_IMAGE")
	if image == "" {
		t.Skip("requires disposable pinned-digest Envoy image")
	}
	if !regexp.MustCompile(`^envoyproxy/envoy@sha256:[a-f0-9]{64}$`).MatchString(image) {
		t.Fatal("expected resolved official Envoy image digest")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	open := func(env, login string) *sql.DB {
		t.Helper()
		dsn := os.Getenv(env)
		if dsn == "" {
			t.Fatal("missing PostgreSQL fixture configuration")
		}
		db, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatal("fixture database open failed")
		}
		t.Cleanup(func() { db.Close() })
		var got string
		if err := db.QueryRowContext(ctx, "SELECT session_user").Scan(&got); err != nil || got != login {
			t.Fatal("wrong fixture database login")
		}
		return db
	}
	operator := open("TRACE_AUTHZ_TEST_OPERATOR_DSN", "trace_authz_ci_operator")
	reader := open("TRACE_AUTHZ_TEST_READER_DSN", "trace_authz_ci_reader")
	unique := strconv.FormatInt(time.Now().UnixNano(), 10)
	workload, human := "work-"+unique, "human-"+unique
	bind := func(sub, class, tenant, project string) int64 {
		t.Helper()
		var rev int64
		if err := operator.QueryRowContext(ctx, "SELECT public.trace_admin_create_binding($1,$2,$3,$4,$5,$6)", edgeIssuer, sub, class, tenant, project, "registration").Scan(&rev); err != nil {
			t.Fatal("fixture registration failed")
		}
		return rev
	}
	workRev := bind(workload, "workload", "Tenant-A", "Project-A")
	humanRev := bind(human, "human", "Tenant-B", "Project-B")
	numericRev := bind("123", "workload", "Tenant-A", "Project-A")

	proxyCA, authzCA, ingressCA := newTestCA(t), newTestCA(t), newTestCA(t)
	_, proxyCert, proxyKey := proxyCA.leaf(t, edgeDNS, 2, x509.ExtKeyUsageClientAuth)
	authzCert, _, _ := authzCA.leaf(t, "authz.example.test", 3, x509.ExtKeyUsageServerAuth)
	_, ingressCert, ingressKey := ingressCA.leaf(t, "ingress.example.test", 4, x509.ExtKeyUsageServerAuth)
	handler, err := NewEdgeCheck(NewResolver(reader), proxyCA.pool, edgeDNS, edgeIssuer)
	if err != nil {
		t.Fatal(err)
	}
	var checks atomic.Int64
	// Fixture-only diagnostics: never print raw claims, tokens, paths or TLS material.
	probed := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checks.Add(1)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, r)
		fmt.Printf("pilot check status=%d peer=%t content_length=%d transfer=%d issuer_count=%d subject_count=%d auth_count=%d workload_path=%t grpc_path=%t query_path=%t method_get=%t method_post=%t\n",
			rec.Code, handler.authenticatedPeer(r), r.ContentLength, len(r.TransferEncoding),
			len(r.Header.Values(verifiedIssuerHeader)), len(r.Header.Values(verifiedSubjectHeader)),
			len(r.Header.Values("Authorization")), r.RequestURI == "/v1/traces", r.RequestURI == traceGRPCExportPath, traceQueryPath.MatchString(r.RequestURI),
			r.Method == http.MethodGet, r.Method == http.MethodPost)
		for name, values := range rec.Header() {
			for _, value := range values {
				w.Header().Add(name, value)
			}
		}
		w.WriteHeader(rec.Code)
	})
	authz := startEdgeServer(t, handler, authzCert, probed)

	var delivered atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delivered.Add(1)
		for _, name := range []string{verifiedIssuerHeader, verifiedSubjectHeader, "Authorization", "X-Scope-OrgID", "X-Tenant", "Baggage"} {
			if len(r.Header.Values(name)) != 0 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		for _, name := range []string{tenantScopeHeader, projectScopeHeader, revisionScopeHeader} {
			if len(r.Header.Values(name)) != 1 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		_, _ = io.WriteString(w, r.Header.Get(tenantScopeHeader)+"/"+r.Header.Get(projectScopeHeader)+"/"+r.Header.Get(revisionScopeHeader))
	}))
	defer backend.Close()
	port := func(raw string) string {
		t.Helper()
		u, err := url.Parse(raw)
		if err != nil || u.Port() == "" {
			t.Fatal("bad fixture port")
		}
		return u.Port()
	}

	signingKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	otherKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	encode := base64.RawURLEncoding.EncodeToString
	jwks, err := json.Marshal(map[string]any{"keys": []map[string]string{{
		"kty": "RSA", "kid": "pilot", "alg": "RS256", "use": "sig",
		"n": encode(signingKey.N.Bytes()), "e": encode(big.NewInt(int64(signingKey.E)).Bytes()),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	token := func(key *rsa.PrivateKey, sub any, audience, issuer string, exp, nbf int64) string {
		t.Helper()
		claims := map[string]any{"iss": issuer, "aud": audience, "nbf": nbf}
		if sub != nil {
			claims["sub"] = sub
		}
		if exp != 0 {
			claims["exp"] = exp
		}
		payload, err := json.Marshal(claims)
		if err != nil {
			t.Fatal(err)
		}
		signed := encode([]byte(`{"alg":"RS256","kid":"pilot","typ":"JWT"}`)) + "." + encode(payload)
		hash := sha256.Sum256([]byte(signed))
		sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, hash[:])
		if err != nil {
			t.Fatal(err)
		}
		return signed + "." + encode(sig)
	}
	now := time.Now().Unix()
	workToken := token(signingKey, workload, "ltp-trace-ingest", edgeIssuer, now+300, now-60)
	humanToken := token(signingKey, human, "ltp-trace-query", edgeIssuer, now+300, now-60)

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	edgePort := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
	l.Close()
	dir := t.TempDir()
	write := func(name string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal("fixture write failed")
		}
	}
	write("proxy.crt", proxyCert)
	write("proxy.key", proxyKey)
	write("authz-ca.crt", authzCA.pem)
	write("ingress.crt", ingressCert)
	write("ingress.key", ingressKey)
	write("jwks.json", jwks)
	config := strings.NewReplacer("@EDGE@", edgePort, "@AUTHZ@", port(authz.URL), "@BACKEND@", port(backend.URL)).Replace(envoyPilotConfig)
	write("envoy.yaml", []byte(config))

	name := "m15-envoy-" + unique
	dockerArgs := []string{"run", "--rm", "--pull", "never", "--network", "host", "--user", strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid()),
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--read-only",
		"-v", dir + ":/fixture:ro", "--entrypoint", "/usr/local/bin/envoy", image}
	validate := exec.CommandContext(ctx, "docker", append(dockerArgs, "--mode", "validate", "-c", "/fixture/envoy.yaml")...)
	if out, err := validate.CombinedOutput(); err != nil {
		t.Fatalf("Envoy config validation failed: %s", out)
	}
	runArgs := append([]string{}, dockerArgs[:1]...)
	runArgs = append(runArgs, "--name", name)
	runArgs = append(runArgs, dockerArgs[1:]...)
	runArgs = append(runArgs, "-c", "/fixture/envoy.yaml", "--concurrency", "1", "--log-level", "info")
	cmd := exec.CommandContext(ctx, "docker", runArgs...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal("Envoy launch failed")
	}
	defer func() {
		cleanup, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		exec.CommandContext(cleanup, "docker", "rm", "-f", name).Run()
		cmd.Wait()
	}()

	client := edgeClient(t, ingressCA.pool, "ingress.example.test")
	base := "https://127.0.0.1:" + edgePort
	for i := 0; i < 60; i++ {
		resp, err := client.Get(base + "/v1/traces")
		if err == nil {
			resp.Body.Close()
			break
		}
		if i == 59 {
			t.Fatal("Envoy TLS listener unavailable")
		}
		time.Sleep(200 * time.Millisecond)
	}
	queryB := strings.Replace(queryA, "Project-A", "Project-B", 1)
	check := func(name, method, path, jwt, want string, extra http.Header) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			before := delivered.Load()
			beforeChecks := checks.Load()
			req, err := http.NewRequestWithContext(ctx, method, base+path, nil)
			if err != nil {
				t.Fatal("invalid fixture request")
			}
			req.Header = extra.Clone()
			if req.Header == nil {
				req.Header = make(http.Header)
			}
			if jwt != "" {
				req.Header.Set("Authorization", "Bearer "+jwt)
			}
			if name == "grpc-workload" {
				req.Header.Set("Content-Type", "application/grpc")
				req.Header.Set("TE", "trailers")
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal("Envoy request failed")
			}
			defer resp.Body.Close()
			if name == "grpc-workload" && resp.ProtoMajor != 2 {
				t.Fatalf("expected HTTP/2 for OTLP/gRPC route, got HTTP/%d", resp.ProtoMajor)
			}
			body, err := io.ReadAll(io.LimitReader(resp.Body, 1024))
			if err != nil {
				t.Fatal("fixture response failed")
			}
			if want == "" {
				if resp.StatusCode < 400 || delivered.Load() != before {
					t.Fatalf("unauthorized request reached backend: status=%d", resp.StatusCode)
				}
				return
			}
			if resp.StatusCode != 200 || string(body) != want || delivered.Load() != before+1 {
				t.Fatalf("expected authoritative scope; status=%d body=%q authz_checks=%d upstream_calls=%d", resp.StatusCode, string(body), checks.Load()-beforeChecks, delivered.Load()-before)
			}
		})
	}
	scopeA := fmt.Sprintf("Tenant-A/Project-A/%d", workRev)
	scopeB := fmt.Sprintf("Tenant-B/Project-B/%d", humanRev)
	check("workload", "POST", "/v1/traces", workToken, scopeA, nil)
	// Route/authz smoke only; Gate C must send a real protobuf Export RPC to Collector.
	check("grpc-workload", "POST", traceGRPCExportPath, workToken, scopeA, nil)
	check("grpc-wrong-audience", "POST", traceGRPCExportPath, humanToken, "", nil)
	check("grpc-unknown-method", "POST", "/opentelemetry.proto.collector.trace.v1.TraceService/Other", workToken, "", nil)
	check("human", "GET", queryB, humanToken, scopeB, nil)
	check("missing-token", "POST", "/v1/traces", "", "", http.Header{verifiedIssuerHeader: {edgeIssuer}, verifiedSubjectHeader: {workload}})
	check("overwrite-spoof", "POST", "/v1/traces", workToken, scopeA, http.Header{verifiedIssuerHeader: {"https://forged.example.test"}, verifiedSubjectHeader: {human, workload}})
	check("forged-scope", "POST", "/v1/traces", workToken, "", http.Header{tenantScopeHeader: {"Tenant-B"}})
	check("federation", "POST", "/v1/traces", workToken, "", http.Header{"X-Scope-OrgID": {"Tenant-A|Tenant-B"}})
	check("wrong-audience", "GET", queryB, workToken, "", nil)
	check("cross-project", "GET", queryA, humanToken, "", nil)
	check("wrong-issuer", "POST", "/v1/traces", token(signingKey, workload, "ltp-trace-ingest", "https://wrong.example.test", now+300, now-60), "", nil)
	check("bad-signature", "POST", "/v1/traces", token(otherKey, workload, "ltp-trace-ingest", edgeIssuer, now+300, now-60), "", nil)
	check("expired", "POST", "/v1/traces", token(signingKey, workload, "ltp-trace-ingest", edgeIssuer, now-600, now-1200), "", nil)
	check("future", "POST", "/v1/traces", token(signingKey, workload, "ltp-trace-ingest", edgeIssuer, now+600, now+300), "", nil)
	check("missing-expiry", "POST", "/v1/traces", token(signingKey, workload, "ltp-trace-ingest", edgeIssuer, 0, now-60), "", nil)
	check("missing-sub", "POST", "/v1/traces", token(signingKey, nil, "ltp-trace-ingest", edgeIssuer, now+300, now-60), "", http.Header{verifiedSubjectHeader: {workload}})
	check("string-numeric-sub", "POST", "/v1/traces", token(signingKey, "123", "ltp-trace-ingest", edgeIssuer, now+300, now-60), fmt.Sprintf("Tenant-A/Project-A/%d", numericRev), nil)
	check("non-string-sub", "POST", "/v1/traces", token(signingKey, 123, "ltp-trace-ingest", edgeIssuer, now+300, now-60), "", nil)
	check("query-injection", "GET", queryB+"?tenant=Tenant-A", humanToken, "", nil)
	check("encoded-project", "GET", strings.Replace(queryB, "Project-B", "Project%2DB", 1), humanToken, "", nil)
	if _, err := operator.ExecContext(ctx, "SELECT public.trace_admin_revoke_binding($1,$2)", workRev, "decommission"); err != nil {
		t.Fatal("fixture revocation failed")
	}
	check("revoked", "POST", "/v1/traces", workToken, "", nil)
	if err := reader.Close(); err != nil {
		t.Fatal("fixture catalog shutdown failed")
	}
	check("catalog-outage", "GET", queryB, humanToken, "", nil)
	if !t.Failed() {
		t.Log("PASS real Envoy JWT + mTLS + PostgreSQL scope and fail-closed pilot")
	} else {
		// Allow the fixture access logger to flush before removing the container.
		time.Sleep(1500 * time.Millisecond)
	}
}
