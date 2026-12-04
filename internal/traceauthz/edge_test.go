package traceauthz

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	edgeIssuer = "https://m15-edge.example.test"
	edgeDNS    = "trace-envoy.example.test"
	queryA     = "/v1/projects/Project-A/traces/0123456789abcdef0123456789abcdef"
)

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
	pool *x509.CertPool
}

func newTestCA(t *testing.T) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "disposable trace root"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return testCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pool: pool}
}

func (ca testCA) leaf(t *testing.T, dns string, serial int64, usage x509.ExtKeyUsage) (tls.Certificate, []byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial), DNSNames: []string{dns},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{usage},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return cert, certPEM, keyPEM
}

type edgeFake struct{ calls atomic.Int64 }

func (f *edgeFake) ResolveWorkload(_ context.Context, p VerifiedPrincipal) (Scope, error) {
	f.calls.Add(1)
	if p.Subject == "db-down" {
		return Scope{}, ErrUnavailable
	}
	if p.Subject != "workload" {
		return Scope{}, ErrDenied
	}
	return Scope{"Tenant-A", "Project-A", 42}, nil
}

func (f *edgeFake) ResolveHuman(_ context.Context, p VerifiedPrincipal, project string) (Scope, error) {
	f.calls.Add(1)
	if p.Subject != "human" || project != "Project-A" {
		return Scope{}, ErrDenied
	}
	return Scope{"Tenant-A", "Project-A", 43}, nil
}

func startEdgeServer(t *testing.T, h *EdgeCheck, serverCert tls.Certificate, fixtureWrapper ...http.Handler) *httptest.Server {
	t.Helper()
	var handler http.Handler = h
	if len(fixtureWrapper) == 1 {
		handler = fixtureWrapper[0]
	}
	s := httptest.NewUnstartedServer(handler)
	s.TLS = h.ClientTLSConfig()
	s.TLS.Certificates = []tls.Certificate{serverCert}
	s.Config.ReadHeaderTimeout = 3 * time.Second
	s.Config.ReadTimeout = 6 * time.Second
	s.Config.WriteTimeout = 6 * time.Second
	s.Config.IdleTimeout = 10 * time.Second
	s.Config.MaxHeaderBytes = 16 << 10
	// Avoid emitting test certificate/identity values in logs.
	s.Config.ErrorLog = log.New(io.Discard, "", 0)
	s.StartTLS()
	t.Cleanup(s.Close)
	return s
}

func edgeClient(t *testing.T, serverRoots *x509.CertPool, serverDNS string, clientCert ...tls.Certificate) *http.Client {
	t.Helper()
	tr := &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: serverRoots, ServerName: serverDNS, Certificates: clientCert,
	}, ForceAttemptHTTP2: true}
	t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr, Timeout: 8 * time.Second}
}

func TestEdgeCheckMTLSAndClaimBoundary(t *testing.T) {
	ca := newTestCA(t)
	serverCA := newTestCA(t)
	serverCert, _, _ := serverCA.leaf(t, "authz.example.test", 2, x509.ExtKeyUsageServerAuth)
	peer, _, _ := ca.leaf(t, edgeDNS, 3, x509.ExtKeyUsageClientAuth)
	wrongPeer, _, _ := ca.leaf(t, "other.example.test", 4, x509.ExtKeyUsageClientAuth)
	untrustedCA := newTestCA(t)
	untrusted, _, _ := untrustedCA.leaf(t, edgeDNS, 5, x509.ExtKeyUsageClientAuth)
	fake := &edgeFake{}
	h, err := NewEdgeCheck(fake, ca.pool, edgeDNS, edgeIssuer)
	if err != nil {
		t.Fatal(err)
	}
	server := startEdgeServer(t, h, serverCert)
	good := edgeClient(t, serverCA.pool, "authz.example.test", peer)

	check := func(name, method, path, sub string, client *http.Client, mutate func(*http.Request), want int, revision string, transportError bool, resolverCalled bool) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			before := fake.calls.Load()
			req, err := http.NewRequest(method, server.URL+path, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set(verifiedIssuerHeader, edgeIssuer)
			req.Header.Set(verifiedSubjectHeader, sub)
			if mutate != nil {
				mutate(req)
			}
			resp, err := client.Do(req)
			if transportError {
				if err == nil {
					resp.Body.Close()
					t.Fatal("unverified TLS peer completed request")
				}
			} else {
				if err != nil {
					t.Fatal("request failed")
				}
				defer resp.Body.Close()
				if resp.StatusCode != want || resp.Header.Get(revisionScopeHeader) != revision {
					t.Fatalf("unexpected result: %d", resp.StatusCode)
				}
				if want == http.StatusOK {
					if resp.Header.Get(tenantScopeHeader) != "Tenant-A" || resp.Header.Get(projectScopeHeader) != "Project-A" {
						t.Fatal("wrong authorized scope")
					}
				} else if resp.Header.Get(tenantScopeHeader) != "" || resp.Header.Get(projectScopeHeader) != "" {
					t.Fatal("scope leaked on deny")
				}
			}
			delta := fake.calls.Load() - before
			if (delta == 1) != resolverCalled || delta > 1 {
				t.Fatal("unexpected resolver invocation")
			}
		})
	}
	check("workload", "POST", "/v1/traces", "workload", good, nil, 200, "42", false, true)
	check("grpc-trace-export", "POST", "/opentelemetry.proto.collector.trace.v1.TraceService/Export", "workload", good, nil, 200, "42", false, true)
	check("grpc-unknown-method", "POST", "/opentelemetry.proto.collector.trace.v1.TraceService/Other", "workload", good, nil, 403, "", false, false)
	check("human", "GET", queryA, "human", good, nil, 200, "43", false, true)
	check("no-cert", "POST", "/v1/traces", "workload", edgeClient(t, serverCA.pool, "authz.example.test"), nil, 0, "", true, false)
	check("wrong-ca", "POST", "/v1/traces", "workload", edgeClient(t, serverCA.pool, "authz.example.test", untrusted), nil, 0, "", true, false)
	check("wrong-san", "POST", "/v1/traces", "workload", edgeClient(t, serverCA.pool, "authz.example.test", wrongPeer), nil, 403, "", false, false)
	check("duplicate-subject", "POST", "/v1/traces", "workload", good, func(r *http.Request) { r.Header.Add(verifiedSubjectHeader, "human") }, 403, "", false, false)
	check("combined-subject", "POST", "/v1/traces", "workload,human", good, nil, 403, "", false, false)
	check("duplicate-issuer", "POST", "/v1/traces", "workload", good, func(r *http.Request) { r.Header.Add(verifiedIssuerHeader, edgeIssuer) }, 403, "", false, false)
	check("wrong-issuer", "POST", "/v1/traces", "workload", good, func(r *http.Request) { r.Header.Set(verifiedIssuerHeader, "https://other.example.test") }, 403, "", false, false)
	check("missing-subject", "POST", "/v1/traces", "", good, nil, 403, "", false, false)
	check("forged-scope", "POST", "/v1/traces", "workload", good, func(r *http.Request) { r.Header.Set(tenantScopeHeader, "Tenant-B") }, 403, "", false, false)
	check("backend-selector", "POST", "/v1/traces", "workload", good, func(r *http.Request) { r.Header.Set("X-Scope-OrgID", "Tenant-A|Tenant-B") }, 403, "", false, false)
	check("token-not-forwarded", "POST", "/v1/traces", "workload", good, func(r *http.Request) { r.Header.Set("Authorization", "Bearer unexpected") }, 403, "", false, false)
	check("body-not-forwarded", "POST", "/v1/traces", "workload", good, func(r *http.Request) { r.Body = io.NopCloser(strings.NewReader("fixture")); r.ContentLength = 7 }, 403, "", false, false)
	check("wrong-method", "GET", "/v1/traces", "workload", good, nil, 403, "", false, false)
	check("query-string", "GET", queryA+"?tenant=B", "human", good, nil, 403, "", false, false)
	check("encoded-project", "GET", strings.Replace(queryA, "Project-A", "Project%2DA", 1), "human", good, nil, 403, "", false, false)
	check("cross-project", "GET", strings.Replace(queryA, "Project-A", "Project-B", 1), "human", good, nil, 403, "", false, true)
	check("wrong-class", "GET", queryA, "workload", good, nil, 403, "", false, true)
	check("catalog-outage", "POST", "/v1/traces", "db-down", good, nil, 503, "", false, true)
	t.Log("PASS private mTLS trace check: peer, claim, route and scope boundary")
}
