package traceauthz

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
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

const collectorPilotConfig = `
extensions:
  health_check:
    endpoint: 127.0.0.1:@HEALTH@
  headers_setter:
    headers:
      - action: upsert
        key: X-Scope-OrgID
        from_context: x-ltp-tenant-id
      - action: upsert
        key: X-Ltp-Project-Id
        from_context: x-ltp-project-id
      - action: upsert
        key: X-Ltp-Authz-Revision
        from_context: x-ltp-authz-revision
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 127.0.0.1:@COLLECTOR_GRPC@
        include_metadata: true
        tls:
          cert_file: /fixture/collector.crt
          key_file: /fixture/collector.key
          client_ca_file: /fixture/proxy-ca.crt
          min_version: "1.3"
          max_version: "1.3"
      http:
        endpoint: 127.0.0.1:@COLLECTOR@
        include_metadata: true
        max_request_body_size: 1048576
        tls:
          cert_file: /fixture/collector.crt
          key_file: /fixture/collector.key
          client_ca_file: /fixture/proxy-ca.crt
          min_version: "1.3"
          max_version: "1.3"
processors:
  batch:
    timeout: 3s
    send_batch_size: 100
    metadata_keys:
      - x-ltp-tenant-id
      - x-ltp-project-id
      - x-ltp-authz-revision
    metadata_cardinality_limit: 2
exporters:
  otlphttp:
    endpoint: http://127.0.0.1:@BACKEND@
    auth:
      authenticator: headers_setter
    sending_queue:
      enabled: false
    retry_on_failure:
      enabled: false
service:
  extensions: [health_check, headers_setter]
  pipelines:
    traces:
      receivers: [otlp]
      processors: [batch]
      exporters: [otlphttp]
`

const envoyCollectorPilotConfig = `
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
            alpn_protocols: ["h2"]
            tls_certificates:
            - certificate_chain: {filename: /fixture/ingress.crt}
              private_key: {filename: /fixture/ingress.key}
      filters:
      - name: envoy.filters.network.http_connection_manager
        typed_config:
          "@type": type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager
          stat_prefix: trace_collector_pilot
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
                  inline_string: "collector-pilot code=%RESPONSE_CODE% details=%RESPONSE_CODE_DETAILS% flags=%RESPONSE_FLAGS%\\n"
          route_config:
            name: private_collector
            virtual_hosts:
            - name: fixture
              domains: ["*"]
              request_headers_to_remove: [authorization, x-ltp-verified-issuer, x-ltp-verified-subject, x-tenant, x-scope-orgid, baggage]
              routes:
              - match: {path: "/v1/traces"}
                route: {cluster: collector, timeout: 10s}
              - match: {path: "/opentelemetry.proto.collector.trace.v1.TraceService/Export"}
                route: {cluster: collector-grpc, timeout: 10s}
              - match: {prefix: "/"}
                direct_response: {status: 404}
          http_filters:
          - name: envoy.filters.http.jwt_authn
            typed_config:
              "@type": type.googleapis.com/envoy.extensions.filters.http.jwt_authn.v3.JwtAuthentication
              providers:
                pilot:
                  issuer: https://m15-edge.example.test
                  audiences: [ltp-trace-ingest]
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
  - name: collector
    type: STATIC
    connect_timeout: 2s
    load_assignment:
      cluster_name: collector
      endpoints:
      - lb_endpoints:
        - endpoint: {address: {socket_address: {address: 127.0.0.1, port_value: @COLLECTOR@}}}
    transport_socket:
      name: envoy.transport_sockets.tls
      typed_config:
        "@type": type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext
        sni: collector.example.test
        common_tls_context:
          tls_params: {tls_minimum_protocol_version: TLSv1_3, tls_maximum_protocol_version: TLSv1_3}
          tls_certificates:
          - certificate_chain: {filename: /fixture/proxy.crt}
            private_key: {filename: /fixture/proxy.key}
          validation_context:
            trusted_ca: {filename: /fixture/collector-ca.crt}
            match_typed_subject_alt_names:
            - san_type: DNS
              matcher: {exact: collector.example.test}
  - name: collector-grpc
    type: STATIC
    connect_timeout: 2s
    http2_protocol_options: {}
    load_assignment:
      cluster_name: collector-grpc
      endpoints:
      - lb_endpoints:
        - endpoint: {address: {socket_address: {address: 127.0.0.1, port_value: @COLLECTOR_GRPC@}}}
    transport_socket:
      name: envoy.transport_sockets.tls
      typed_config:
        "@type": type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext
        sni: collector.example.test
        common_tls_context:
          tls_params: {tls_minimum_protocol_version: TLSv1_3, tls_maximum_protocol_version: TLSv1_3}
          alpn_protocols: ["h2"]
          tls_certificates:
          - certificate_chain: {filename: /fixture/proxy.crt}
            private_key: {filename: /fixture/proxy.key}
          validation_context:
            trusted_ca: {filename: /fixture/collector-ca.crt}
            match_typed_subject_alt_names:
            - san_type: DNS
              matcher: {exact: collector.example.test}
`

type collectorPilotExport struct {
	tenant      string
	project     string
	revision    string
	contentType string
	bodyBytes   int
	err         string
}

func appendProtoVarint(dst []byte, value uint64) []byte {
	for value >= 0x80 {
		dst = append(dst, byte(value)|0x80)
		value >>= 7
	}
	return append(dst, byte(value))
}

func appendProtoBytes(dst []byte, field int, value []byte) []byte {
	dst = appendProtoVarint(dst, uint64(field<<3|2))
	dst = appendProtoVarint(dst, uint64(len(value)))
	return append(dst, value...)
}

func appendProtoString(dst []byte, field int, value string) []byte {
	return appendProtoBytes(dst, field, []byte(value))
}

func appendProtoUint(dst []byte, field int, value uint64) []byte {
	dst = appendProtoVarint(dst, uint64(field<<3))
	return appendProtoVarint(dst, value)
}

func appendProtoFixed64(dst []byte, field int, value uint64) []byte {
	dst = appendProtoVarint(dst, uint64(field<<3|1))
	var raw [8]byte
	binary.LittleEndian.PutUint64(raw[:], value)
	return append(dst, raw[:]...)
}

// collectorPilotGRPCRequest encodes the small OTLP ExportTraceServiceRequest
// fixture directly from the published protobuf wire schema. This keeps the
// integration test independent of an additional generated-client dependency.
func collectorPilotGRPCRequest(spanIDHex, spanName string) []byte {
	traceID, _ := hex.DecodeString("0123456789abcdef0123456789abcdef")
	spanID, _ := hex.DecodeString(spanIDHex)

	anyValue := appendProtoString(nil, 1, "Tenant-Forged")
	attribute := appendProtoString(nil, 1, "tenant.id")
	attribute = appendProtoBytes(attribute, 2, anyValue)
	resource := appendProtoBytes(nil, 1, attribute)

	scope := appendProtoString(nil, 1, "m15-gate-c")
	span := appendProtoBytes(nil, 1, traceID)
	span = appendProtoBytes(span, 2, spanID)
	span = appendProtoString(span, 5, spanName)
	span = appendProtoUint(span, 6, 1)
	start := uint64(time.Now().Add(-time.Second).UnixNano())
	span = appendProtoFixed64(span, 7, start)
	span = appendProtoFixed64(span, 8, start+1000)

	scopeSpans := appendProtoBytes(nil, 1, scope)
	scopeSpans = appendProtoBytes(scopeSpans, 2, span)
	resourceSpans := appendProtoBytes(nil, 1, resource)
	resourceSpans = appendProtoBytes(resourceSpans, 2, scopeSpans)
	return appendProtoBytes(nil, 1, resourceSpans)
}

func collectorPilotGRPCFrame(message []byte) []byte {
	frame := make([]byte, 5+len(message))
	frame[0] = 0 // uncompressed gRPC message
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(message)))
	copy(frame[5:], message)
	return frame
}

func TestEnvoyCollectorMetadataPilot(t *testing.T) {
	runEnvoyCollectorMetadataPilot(t, nil)
}

type projectRoutingPilot struct {
	tenant, scopeA, scopeB string
}

func runEnvoyCollectorMetadataPilot(t *testing.T, tempo *tempoStoragePilot, projectMode ...*projectRoutingPilot) {
	t.Helper()
	envoyImage := os.Getenv("TRACE_AUTHZ_ENVOY_IMAGE")
	collectorImage := os.Getenv("TRACE_AUTHZ_COLLECTOR_IMAGE")
	if envoyImage == "" || collectorImage == "" {
		t.Skip("requires pinned Envoy and Collector images")
	}
	if !regexp.MustCompile(`^envoyproxy/envoy@sha256:[a-f0-9]{64}$`).MatchString(envoyImage) ||
		!regexp.MustCompile(`^otel/opentelemetry-collector-contrib@sha256:[a-f0-9]{64}$`).MatchString(collectorImage) {
		t.Fatal("expected immutable official Envoy and Collector image digests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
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
		t.Cleanup(func() { _ = db.Close() })
		var got string
		if err := db.QueryRowContext(ctx, "SELECT session_user").Scan(&got); err != nil || got != login {
			t.Fatal("wrong fixture database login")
		}
		return db
	}
	operator := open("TRACE_AUTHZ_TEST_OPERATOR_DSN", "trace_authz_ci_operator")
	reader := open("TRACE_AUTHZ_TEST_READER_DSN", "trace_authz_ci_reader")
	unique := strconv.FormatInt(time.Now().UnixNano(), 10)
	workloadA, workloadB := "collector-a-"+unique, "collector-b-"+unique
	bind := func(subject, tenant, project, reason string) int64 {
		t.Helper()
		var revision int64
		if err := operator.QueryRowContext(ctx,
			"SELECT public.trace_admin_create_binding($1,$2,'workload',$3,$4,$5)",
			edgeIssuer, subject, tenant, project, reason).Scan(&revision); err != nil {
			t.Fatalf("fixture registration failed: %v", err)
		}
		return revision
	}
	var project *projectRoutingPilot
	tenantA, tenantB := "Tenant-A", "Tenant-B"
	backendA, backendB := tenantA, tenantB
	if len(projectMode) == 1 {
		project = projectMode[0]
		project.tenant = "project-pilot-" + unique
		tenantA, tenantB = project.tenant, project.tenant
		owner := open("TRACE_AUTHZ_TEST_ADMIN_DSN", "telemetry")
		provision := func(name string) string {
			t.Helper()
			var id string
			if err := owner.QueryRowContext(ctx, "INSERT INTO public.trace_storage_scopes(tenant_id,project_id) VALUES($1,$2) RETURNING storage_scope_id", project.tenant, name).Scan(&id); err != nil || !storageScopeID.MatchString(id) {
				t.Fatalf("storage scope provisioning failed: %v", err)
			}
			return id
		}
		project.scopeA, project.scopeB = provision("Project-A"), provision("Project-B")
		backendA, backendB = project.scopeA, project.scopeB
		if backendA == backendB {
			t.Fatal("distinct projects received the same storage scope")
		}
	}
	revisionA := bind(workloadA, tenantA, "Project-A", "registration")
	revisionB := bind(workloadB, tenantB, "Project-B", "registration")
	unmapped := "collector-unmapped-" + unique
	if project != nil {
		bind(unmapped, project.tenant, "Project-Unmapped", "registration")
	}

	proxyCA, authzCA, ingressCA, collectorCA := newTestCA(t), newTestCA(t), newTestCA(t), newTestCA(t)
	proxyIdentity, proxyCert, proxyKey := proxyCA.leaf(t, edgeDNS, 22, x509.ExtKeyUsageClientAuth)
	authzCert, _, _ := authzCA.leaf(t, "authz.example.test", 23, x509.ExtKeyUsageServerAuth)
	_, ingressCert, ingressKey := ingressCA.leaf(t, "ingress.example.test", 24, x509.ExtKeyUsageServerAuth)
	_, collectorCert, collectorKey := collectorCA.leaf(t, "collector.example.test", 25, x509.ExtKeyUsageServerAuth)

	var handler *EdgeCheck
	var err error
	if project != nil {
		handler, err = NewStorageEdgeCheck(NewResolver(reader), proxyCA.pool, edgeDNS, edgeIssuer)
	} else {
		handler, err = NewEdgeCheck(NewResolver(reader), proxyCA.pool, edgeDNS, edgeIssuer)
	}
	if err != nil {
		t.Fatal("edge check configuration failed")
	}
	authz := startEdgeServer(t, handler, authzCert)

	exports := make(chan collectorPilotExport, 8)
	var delivered atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delivered.Add(1)
		body, readErr := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		_ = r.Body.Close()
		record := collectorPilotExport{
			tenant: r.Header.Get("X-Scope-OrgID"),
			project: r.Header.Get("X-Ltp-Project-Id"),
			revision: r.Header.Get("X-Ltp-Authz-Revision"),
			contentType: r.Header.Get("Content-Type"),
			bodyBytes: len(body),
		}
		switch {
		case readErr != nil:
			record.err = "backend body read failed"
		case r.Method != http.MethodPost || r.URL.Path != "/v1/traces":
			record.err = "unexpected backend method or path"
		case len(r.Header.Values("X-Scope-OrgID")) != 1 ||
			len(r.Header.Values("X-Ltp-Project-Id")) != 1 ||
			len(r.Header.Values("X-Ltp-Authz-Revision")) != 1:
			record.err = "scope headers missing or duplicated"
		case len(body) == 0:
			record.err = "OTLP export body missing"
		case r.Header.Get("Authorization") != "" ||
			r.Header.Get(verifiedIssuerHeader) != "" ||
			r.Header.Get(verifiedSubjectHeader) != "":
			record.err = "caller credential or verified identity leaked to exporter"
		}
		if project != nil && record.err == "" {
			if (record.tenant != backendA || record.project != "Project-A" || record.revision != strconv.FormatInt(revisionA, 10)) &&
				(record.tenant != backendB || record.project != "Project-B" || record.revision != strconv.FormatInt(revisionB, 10)) {
				record.err = "project scope does not match the exact catalog binding"
			}
		}
		if record.err == "" && tempo != nil {
			// Keep the original scope/credential assertions, then forward the exact
			// export body and encoding to the real disposable Tempo distributor.
			if err := tempo.forward(r, body); err != nil {
				record.err = err.Error()
			}
		}
		exports <- record
		if record.err != "" {
			http.Error(w, "invalid exporter request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	port := func(raw string) string {
		t.Helper()
		u, err := url.Parse(raw)
		if err != nil || u.Port() == "" {
			t.Fatal("invalid fixture listener address")
		}
		return u.Port()
	}
	usedPorts := make(map[string]struct{})
	freePort := func() string {
		t.Helper()
		for {
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal("allocate fixture port")
			}
			p := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
			if err := l.Close(); err != nil {
				t.Fatal("release fixture port")
			}
			if _, exists := usedPorts[p]; !exists {
				usedPorts[p] = struct{}{}
				return p
			}
		}
	}
	collectorPort, collectorGRPCPort, healthPort, edgePort := freePort(), freePort(), freePort(), freePort()
	dir := t.TempDir()
	write := func(name string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal("fixture file write failed")
		}
	}
	write("proxy.crt", proxyCert)
	write("proxy.key", proxyKey)
	write("proxy-ca.crt", proxyCA.pem)
	write("authz-ca.crt", authzCA.pem)
	write("ingress.crt", ingressCert)
	write("ingress.key", ingressKey)
	write("collector.crt", collectorCert)
	write("collector.key", collectorKey)
	write("collector-ca.crt", collectorCA.pem)

	collectorConfig := strings.NewReplacer(
		"@COLLECTOR@", collectorPort,
		"@COLLECTOR_GRPC@", collectorGRPCPort,
		"@HEALTH@", healthPort,
		"@BACKEND@", port(backend.URL),
	).Replace(collectorPilotConfig)
	if project != nil {
		collectorConfig = strings.Replace(collectorConfig, "from_context: x-ltp-tenant-id", "from_context: x-ltp-storage-scope-id", 1)
		collectorConfig = strings.Replace(collectorConfig, "metadata_keys:\n", "metadata_keys:\n      - x-ltp-storage-scope-id\n", 1)
	}
	write("collector.yaml", []byte(collectorConfig))

	collectorName := "m15-collector-" + unique
	collectorArgs := []string{
		"run", "-d", "--name", collectorName, "--pull", "never",
		"--network", "host", "--user", strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid()),
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--read-only",
		"-v", dir + ":/fixture:ro", collectorImage, "--config=/fixture/collector.yaml",
	}
	if out, err := exec.CommandContext(ctx, "docker", collectorArgs...).CombinedOutput(); err != nil {
		t.Fatalf("Collector launch failed: %s", out)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_ = exec.CommandContext(cleanup, "docker", "rm", "-f", collectorName).Run()
	}()

	collectorReady := false
	for i := 0; i < 60; i++ {
		reqCtx, stop := context.WithTimeout(ctx, 500*time.Millisecond)
		req, _ := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://127.0.0.1:"+healthPort+"/", nil)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				collectorReady = true
				stop()
				break
			}
		}
		stop()
		time.Sleep(200 * time.Millisecond)
	}
	if !collectorReady {
		out, _ := exec.CommandContext(ctx, "docker", "logs", collectorName).CombinedOutput()
		t.Fatalf("Collector did not become ready: %s", out)
	}

	// The Collector receiver accepts only the Envoy client certificate. A
	// direct caller without that certificate cannot bypass the authorization edge.
	directTLS := &tls.Config{
		MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
		RootCAs: collectorCA.pool, ServerName: "collector.example.test",
	}
	directTransport := &http.Transport{TLSClientConfig: directTLS, ForceAttemptHTTP2: true}
	directClient := &http.Client{Transport: directTransport, Timeout: 4 * time.Second}
	defer directTransport.CloseIdleConnections()
	directReq, _ := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://127.0.0.1:"+collectorPort+"/v1/traces", bytes.NewReader([]byte("{}")))
	directReq.Header.Set("Content-Type", "application/json")
	if directResp, directErr := directClient.Do(directReq); directErr == nil {
		directResp.Body.Close()
		t.Fatal("direct Collector bypass without Envoy mTLS identity unexpectedly succeeded")
	}

	directGRPCReq, _ := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://127.0.0.1:"+collectorGRPCPort+"/opentelemetry.proto.collector.trace.v1.TraceService/Export",
		bytes.NewReader(collectorPilotGRPCFrame(collectorPilotGRPCRequest("eeeeeeeeeeeeeeee", "direct-bypass"))))
	directGRPCReq.Header.Set("Content-Type", "application/grpc")
	directGRPCReq.Header.Set("Te", "trailers")
	if directGRPCResp, directGRPCErr := directClient.Do(directGRPCReq); directGRPCErr == nil {
		directGRPCResp.Body.Close()
		t.Fatal("direct Collector gRPC bypass without Envoy mTLS identity unexpectedly succeeded")
	}

	signingKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal("generate disposable JWT key")
	}
	encode := base64.RawURLEncoding.EncodeToString
	jwks, err := json.Marshal(map[string]any{"keys": []map[string]string{{
		"kty": "RSA", "kid": "pilot", "alg": "RS256", "use": "sig",
		"n": encode(signingKey.N.Bytes()), "e": encode(big.NewInt(int64(signingKey.E)).Bytes()),
	}}})
	if err != nil {
		t.Fatal("encode disposable JWKS")
	}
	token := func(subject string) string {
		t.Helper()
		now := time.Now().Unix()
		payload, err := json.Marshal(map[string]any{
			"iss": edgeIssuer, "sub": subject, "aud": "ltp-trace-ingest",
			"exp": now + 300, "nbf": now - 30,
		})
		if err != nil {
			t.Fatal("encode disposable JWT claims")
		}
		header := encode([]byte(`{"alg":"RS256","kid":"pilot","typ":"JWT"}`))
		signed := header + "." + encode(payload)
		digest := sha256.Sum256([]byte(signed))
		sig, err := rsa.SignPKCS1v15(rand.Reader, signingKey, crypto.SHA256, digest[:])
		if err != nil {
			t.Fatal("sign disposable JWT")
		}
		return signed + "." + encode(sig)
	}

	envoyConfig := strings.NewReplacer(
		"@EDGE@", edgePort,
		"@AUTHZ@", port(authz.URL),
		"@COLLECTOR@", collectorPort,
		"@COLLECTOR_GRPC@", collectorGRPCPort,
	).Replace(envoyCollectorPilotConfig)
	// Both modes reject client-supplied storage headers; only the project
	// mode allows the private authorization service to mint that header.
	envoyConfig = strings.Replace(envoyConfig, "                - {exact: x-scope-orgid}", "                - {exact: x-ltp-storage-scope-id}\n                - {exact: x-scope-orgid}", 1)
	if project != nil {
		envoyConfig = strings.Replace(envoyConfig, "                    - {exact: x-ltp-authz-revision}", "                    - {exact: x-ltp-authz-revision}\n                    - {exact: x-ltp-storage-scope-id}", 1)
	}
	write("jwks.json", jwks)
	write("envoy.yaml", []byte(envoyConfig))

	envoyName := "m15-envoy-collector-" + unique
	envoyArgs := []string{
		"run", "--rm", "--pull", "never", "--network", "host",
		"--user", strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid()),
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--read-only",
		"-v", dir + ":/fixture:ro", "--entrypoint", "/usr/local/bin/envoy", envoyImage,
	}
	validate := exec.CommandContext(ctx, "docker", append(envoyArgs, "--mode", "validate", "-c", "/fixture/envoy.yaml")...)
	if out, err := validate.CombinedOutput(); err != nil {
		t.Fatalf("Envoy config validation failed: %s", out)
	}
	runArgs := append([]string{}, envoyArgs[:1]...)
	runArgs = append(runArgs, "--name", envoyName)
	runArgs = append(runArgs, envoyArgs[1:]...)
	runArgs = append(runArgs, "-c", "/fixture/envoy.yaml", "--concurrency", "1", "--log-level", "warn")
	cmd := exec.CommandContext(ctx, "docker", runArgs...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal("Envoy launch failed")
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_ = exec.CommandContext(cleanup, "docker", "rm", "-f", envoyName).Run()
		_ = cmd.Wait()
	}()

	ingressTLS := &tls.Config{
		MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
		RootCAs: ingressCA.pool, ServerName: "ingress.example.test",
	}
	ingressTransport := &http.Transport{TLSClientConfig: ingressTLS, ForceAttemptHTTP2: true}
	ingressClient := &http.Client{Transport: ingressTransport, Timeout: 10 * time.Second}
	defer ingressTransport.CloseIdleConnections()
	edgeURL := "https://127.0.0.1:" + edgePort
	listenerReady := false
	for i := 0; i < 60; i++ {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, edgeURL+"/v1/traces", nil)
		resp, err := ingressClient.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
				listenerReady = true
				break
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !listenerReady {
		t.Fatal("Envoy HTTP/2 ingress did not become ready")
	}

	otlpBody := func(spanID, spanName string) []byte {
		start := time.Now().Add(-time.Second).UnixNano()
		extra := ""
		if project != nil && spanName == "tenant-a-http-span" {
			// A project-exclusive trace distinguishes routing even when the
			// shared Trace ID has equal span counts in both projects.
			extra = fmt.Sprintf(`,{"traceId":"%s","spanId":"eeeeeeeeeeeeeeee","name":"private-project-canary","kind":1,"startTimeUnixNano":"%d","endTimeUnixNano":"%d"}`, projectExclusiveTraceID, start, start+1000)
		}
		return []byte(fmt.Sprintf(`{"resourceSpans":[{"resource":{"attributes":[{"key":"tenant.id","value":{"stringValue":"Tenant-Forged"}}]},"scopeSpans":[{"scope":{"name":"m15-gate-c"},"spans":[{"traceId":"0123456789abcdef0123456789abcdef","spanId":"%s","name":"%s","kind":1,"startTimeUnixNano":"%d","endTimeUnixNano":"%d"}%s]}]}]}`, spanID, spanName, start, start+1000, extra))
	}
	tokenA, tokenB := token(workloadA), token(workloadB)
	send := func(jwt, spanID, spanName string) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, edgeURL+"/v1/traces", bytes.NewReader(otlpBody(spanID, spanName)))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+jwt)
		req.Header.Set("Content-Type", "application/json")
		resp, err := ingressClient.Do(req)
		if err != nil {
			return fmt.Errorf("OTLP request failed: %w", err)
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		if resp.StatusCode != http.StatusOK || resp.ProtoMajor != 2 {
			return fmt.Errorf("expected HTTP/2 OTLP success, got status=%d proto=%s", resp.StatusCode, resp.Proto)
		}
		return nil
	}

	sendGRPC := func(jwt, spanID, spanName string) error {
		frame := collectorPilotGRPCFrame(collectorPilotGRPCRequest(spanID, spanName))
		req, err := http.NewRequestWithContext(ctx, http.MethodPost,
			edgeURL+"/opentelemetry.proto.collector.trace.v1.TraceService/Export",
			bytes.NewReader(frame))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+jwt)
		req.Header.Set("Content-Type", "application/grpc")
		req.Header.Set("Te", "trailers")
		req.Header.Set("Grpc-Timeout", "10S")
		resp, err := ingressClient.Do(req)
		if err != nil {
			return fmt.Errorf("OTLP/gRPC request failed: %w", err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			return fmt.Errorf("OTLP/gRPC response read failed: %w", err)
		}
		if resp.StatusCode != http.StatusOK || resp.ProtoMajor != 2 ||
			!strings.HasPrefix(resp.Header.Get("Content-Type"), "application/grpc") {
			return fmt.Errorf("expected HTTP/2 gRPC success, got status=%d proto=%s content-type=%q", resp.StatusCode, resp.Proto, resp.Header.Get("Content-Type"))
		}
		if len(body) < 5 || body[0] != 0 ||
			int(binary.BigEndian.Uint32(body[1:5])) != len(body)-5 ||
			(resp.Trailer.Get("Grpc-Status") != "0" && resp.Header.Get("Grpc-Status") != "0") {
			return fmt.Errorf("invalid OTLP/gRPC Export response frame or grpc-status trailer")
		}
		return nil
	}

	sendErrors := make(chan error, 4)
	go func() { sendErrors <- send(tokenA, "aaaaaaaaaaaaaaaa", "tenant-a-http-span") }()
	go func() { sendErrors <- send(tokenB, "bbbbbbbbbbbbbbbb", "tenant-b-http-span") }()
	go func() { sendErrors <- sendGRPC(tokenA, "cccccccccccccccc", "tenant-a-grpc-span") }()
	go func() { sendErrors <- sendGRPC(tokenB, "dddddddddddddddd", "tenant-b-grpc-span") }()
	for i := 0; i < 4; i++ {
		if err := <-sendErrors; err != nil {
			t.Fatal(err)
		}
	}

	seen := map[string]collectorPilotExport{}
	timer := time.NewTimer(12 * time.Second)
	defer timer.Stop()
	for len(seen) < 2 {
		select {
		case record := <-exports:
			if record.err != "" {
				t.Fatalf("invalid Collector exporter request: %s", record.err)
			}
			if !strings.HasPrefix(record.contentType, "application/x-protobuf") {
				t.Fatalf("unexpected OTLP exporter content type: %q", record.contentType)
			}
			if record.tenant != backendA && record.tenant != backendB {
				t.Fatalf("exporter used non-authoritative tenant scope: %q", record.tenant)
			}
			if _, exists := seen[record.tenant]; exists {
				t.Fatalf("duplicate export batch for tenant %s", record.tenant)
			}
			seen[record.tenant] = record
		case <-timer.C:
			t.Fatalf("timed out waiting for tenant-partitioned OTLP exports; received %d", len(seen))
		}
	}
	if seen[backendA].project != "Project-A" || seen[backendA].revision != strconv.FormatInt(revisionA, 10) ||
		seen[backendB].project != "Project-B" || seen[backendB].revision != strconv.FormatInt(revisionB, 10) {
		t.Fatal("Collector exporter headers did not preserve exact catalog scopes")
	}
	if delivered.Load() != 2 {
		t.Fatalf("expected exactly two authorized OTLP exports, got %d", delivered.Load())
	}
	// A caller cannot choose or override the scope minted by ext_authz.
	// Run these denials after the two authorized exports have drained so the
	// delivery counter cannot race a legitimate asynchronous batch flush.
	for _, forged := range []struct {
		header string
		value  string
	}{
		{tenantScopeHeader, "Tenant-B"},
		{projectScopeHeader, "Project-B"},
		{revisionScopeHeader, "999"},
		{storageScopeHeader, backendB},
		{"X-Scope-OrgID", "Tenant-B"},
		{"X-Tenant", "Tenant-B"},
	} {
		beforeSpoof := delivered.Load()
		spoofReq, err := http.NewRequestWithContext(ctx, http.MethodPost, edgeURL+"/v1/traces",
			bytes.NewReader(otlpBody("cccccccccccccccc", "forged-scope-span")))
		if err != nil {
			t.Fatal("construct forged scope request")
		}
		spoofReq.Header.Set("Authorization", "Bearer "+tokenA)
		spoofReq.Header.Set("Content-Type", "application/json")
		spoofReq.Header.Set(forged.header, forged.value)
		spoofResp, err := ingressClient.Do(spoofReq)
		if err != nil {
			t.Fatal("forged scope request failed at transport")
		}
		spoofResp.Body.Close()
		if spoofResp.StatusCode != http.StatusForbidden {
			t.Fatalf("client-selected scope header %s was not rejected: status=%d", forged.header, spoofResp.StatusCode)
		}
		if delivered.Load() != beforeSpoof {
			t.Fatalf("forged scope header %s reached Collector exporter", forged.header)
		}
	}
	if project != nil {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, edgeURL+"/v1/traces",
			bytes.NewReader(otlpBody("eeeeeeeeeeeeeeee", "unmapped-project-span")))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token(unmapped))
		req.Header.Set("Content-Type", "application/json")
		resp, err := ingressClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("unmapped project was not denied: %d", resp.StatusCode)
		}
	}
	time.Sleep(250 * time.Millisecond)
	if delivered.Load() != 2 {
		t.Fatalf("forged scope attempts changed export count: %d", delivered.Load())
	}
	if project != nil {
		verifyProjectHumanEdge(t, ctx, operator, edgeClient(t, authzCA.pool, "authz.example.test", proxyIdentity), authz.URL, unique, project, workloadA)
	}
	t.Log("PASS Envoy HTTP/2 OTLP/HTTP + gRPC -> mTLS Collector -> metadata-partitioned headers_setter scope export")
}

// verifyProjectHumanEdge exercises the private authenticated proxy boundary
// against actual PostgreSQL membership state. The disposable proxy identity
// supplies already-verified claims; this does not prove public human JWT auth.
func verifyProjectHumanEdge(t *testing.T, ctx context.Context, operator *sql.DB, client *http.Client, endpoint, suffix string, project *projectRoutingPilot, workload string) {
	t.Helper()
	humanA, humanB := "human-a-"+suffix, "human-b-"+suffix
	bind := func(subject, name string) int64 {
		t.Helper()
		var revision int64
		if err := operator.QueryRowContext(ctx,
			"SELECT public.trace_admin_create_binding($1,$2,'human',$3,$4,'membership_change')",
			edgeIssuer, subject, project.tenant, name).Scan(&revision); err != nil {
			t.Fatalf("human membership setup failed: %v", err)
		}
		return revision
	}
	revA, revB := bind(humanA, "Project-A"), bind(humanB, "Project-B")
	check := func(name, subject, selected string, forged bool, want int, storage string, revision int64) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet,
				endpoint+"/v1/projects/"+selected+"/traces/"+tempoPilotTraceID, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set(verifiedIssuerHeader, edgeIssuer)
			req.Header.Set(verifiedSubjectHeader, subject)
			if forged {
				req.Header.Set(storageScopeHeader, project.scopeB)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != want {
				t.Fatalf("expected status %d, got %d", want, resp.StatusCode)
			}
			for _, h := range []string{tenantScopeHeader, projectScopeHeader, revisionScopeHeader, storageScopeHeader} {
				if want != http.StatusOK && len(resp.Header.Values(h)) != 0 {
					t.Fatal("denied human request leaked scope")
				}
				if want == http.StatusOK && len(resp.Header.Values(h)) != 1 {
					t.Fatal("authorized human scope missing or duplicated")
				}
			}
			if want == http.StatusOK && (resp.Header.Get(storageScopeHeader) != storage ||
				resp.Header.Get(tenantScopeHeader) != project.tenant ||
				resp.Header.Get(projectScopeHeader) != selected ||
				resp.Header.Get(revisionScopeHeader) != strconv.FormatInt(revision, 10)) {
				t.Fatal("human query resolved to a different storage identity or revision")
			}
		})
	}
	check("human-a-storage", humanA, "Project-A", false, 200, project.scopeA, revA)
	check("human-b-storage", humanB, "Project-B", false, 200, project.scopeB, revB)
	check("same-tenant-wrong-project", humanA, "Project-B", false, 403, "", 0)
	check("workload-cannot-query", workload, "Project-A", false, 403, "", 0)
	check("human-storage-header-spoof", humanA, "Project-A", true, 403, "", 0)
	unmapped := "human-unmapped-"+suffix
	bind(unmapped, "Project-Unmapped")
	check("human-unmapped-project", unmapped, "Project-Unmapped", false, 403, "", 0)
	var next int64
	if err := operator.QueryRowContext(ctx, "SELECT public.trace_admin_reassign_binding($1,$2,$3,$4)", revA, project.tenant, "Project-B", "membership_change").Scan(&next); err != nil {
		t.Fatal(err)
	}
	check("old-project-after-reassignment", humanA, "Project-A", false, 403, "", 0)
	check("new-project-after-reassignment", humanA, "Project-B", false, 200, project.scopeB, next)
	if _, err := operator.ExecContext(ctx, "SELECT public.trace_admin_revoke_binding($1,$2)", next, "decommission"); err != nil {
		t.Fatal(err)
	}
	check("revoked-human", humanA, "Project-B", false, 403, "", 0)
	check("unrelated-membership-retained", humanB, "Project-B", false, 200, project.scopeB, revB)
	t.Log("PASS project human private mTLS authorization: shared storage identity, reassignment and revocation")
}
