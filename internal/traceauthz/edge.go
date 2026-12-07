package traceauthz

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
)

const (
	traceGRPCExportPath   = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"
	verifiedIssuerHeader  = "X-Ltp-Verified-Issuer"
	verifiedSubjectHeader = "X-Ltp-Verified-Subject"
	tenantScopeHeader     = "X-Ltp-Tenant-Id"
	projectScopeHeader    = "X-Ltp-Project-Id"
	revisionScopeHeader   = "X-Ltp-Authz-Revision"
	storageScopeHeader    = "X-Ltp-Storage-Scope-Id"
)

var traceQueryPath = regexp.MustCompile(`^/v1/projects/([A-Za-z0-9][A-Za-z0-9._-]{0,127})/traces/([0-9a-f]{32})$`)

type scopeResolver interface {
	ResolveWorkload(context.Context, VerifiedPrincipal) (Scope, error)
	ResolveHuman(context.Context, VerifiedPrincipal, string) (Scope, error)
}

type storageScopeResolver interface {
	ResolveStorageWorkload(context.Context, VerifiedPrincipal) (StorageScope, error)
	ResolveStorageHuman(context.Context, VerifiedPrincipal, string) (StorageScope, error)
}

// EdgeCheck is the private HTTP ext_authz check contract, not a public endpoint.
// The immediate peer must be an authenticated, dedicated Envoy client. Envoy
// must perform mandatory JWT verification before attaching the claim headers.
// Do not expose this handler through any unauthenticated listener or proxy.
type EdgeCheck struct {
	resolver scopeResolver
	storageResolver storageScopeResolver
	roots    *x509.CertPool
	peerDNS  string
	issuer   string
}

func NewEdgeCheck(resolver scopeResolver, clientRoots *x509.CertPool, peerDNS, issuer string) (*EdgeCheck, error) {
	if resolver == nil {
		return nil, errors.New("missing trace authorization resolver")
	}
	h, err := newEdgeCheck(clientRoots, peerDNS, issuer)
	if err != nil {
		return nil, err
	}
	h.resolver = resolver
	return h, nil
}

// NewStorageEdgeCheck enables the project-specific contract with no fallback
// to the legacy tenant-only resolver. Ingest and human paths share the mode.
func NewStorageEdgeCheck(resolver storageScopeResolver, clientRoots *x509.CertPool, peerDNS, issuer string) (*EdgeCheck, error) {
	if resolver == nil {
		return nil, errors.New("missing project storage authorization resolver")
	}
	h, err := newEdgeCheck(clientRoots, peerDNS, issuer)
	if err != nil {
		return nil, err
	}
	h.storageResolver = resolver
	return h, nil
}

func newEdgeCheck(clientRoots *x509.CertPool, peerDNS, issuer string) (*EdgeCheck, error) {
	if clientRoots == nil || peerDNS == "" || len(peerDNS) > 253 ||
		strings.ContainsAny(peerDNS, "*, \r\n\t") ||
		!validPrincipal(VerifiedPrincipal{Issuer: issuer, Subject: "probe"}) {
		return nil, errors.New("invalid trace authorization edge configuration")
	}
	return &EdgeCheck{roots: clientRoots.Clone(), peerDNS: peerDNS, issuer: issuer}, nil
}

// ClientTLSConfig requires certificate verification during the handshake.
// ServeTLS supplies the server certificate. EdgeCheck additionally verifies the
// expected proxy SAN and the dedicated roots at request admission.
func (h *EdgeCheck) ClientTLSConfig() *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  h.roots.Clone(),
	}
}

func (h *EdgeCheck) authenticatedPeer(r *http.Request) bool {
	s := r.TLS
	if s == nil || !s.HandshakeComplete || s.Version < tls.VersionTLS13 ||
		len(s.VerifiedChains) == 0 || len(s.PeerCertificates) == 0 {
		return false
	}
	leaf := s.PeerCertificates[0]
	// Exact SAN, not CommonName or wildcard matching.
	if len(leaf.DNSNames) != 1 || leaf.DNSNames[0] != h.peerDNS {
		return false
	}
	intermediates := x509.NewCertPool()
	for _, cert := range s.PeerCertificates[1:] {
		intermediates.AddCert(cert)
	}
	_, err := leaf.Verify(x509.VerifyOptions{
		Roots: h.roots, Intermediates: intermediates,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	return err == nil
}

func oneIdentityHeader(headers http.Header, name string, max int) (string, bool) {
	values := headers.Values(name)
	if len(values) != 1 || !visibleASCII(values[0], max) || strings.Contains(values[0], ",") {
		return "", false
	}
	return values[0], true
}

func (h *EdgeCheck) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	deny := func(status int) { w.WriteHeader(status) }
	if h == nil || !h.authenticatedPeer(r) {
		deny(http.StatusForbidden)
		return
	}
	// The authorization check must not carry a token, buffered body, or
	// client-selected scope. There is no path or body fallback.
	if r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
		deny(http.StatusForbidden)
		return
	}
	for _, name := range []string{"Authorization", tenantScopeHeader, projectScopeHeader, revisionScopeHeader, storageScopeHeader, "X-Scope-OrgID", "X-Tenant"} {
		if len(r.Header.Values(name)) != 0 {
			deny(http.StatusForbidden)
			return
		}
	}
	issuer, ok := oneIdentityHeader(r.Header, verifiedIssuerHeader, 2048)
	subject, subjectOK := oneIdentityHeader(r.Header, verifiedSubjectHeader, 255)
	p := VerifiedPrincipal{Issuer: issuer, Subject: subject}
	if !ok || !subjectOK || issuer != h.issuer || !validPrincipal(p) {
		deny(http.StatusForbidden)
		return
	}

	// Authorize the exact original request target. No percent decoding,
	// normalization, query string or alternate method is accepted here.
	var scope Scope
	var storage StorageScope
	var err error
	project := ""
	switch {
	case r.Method == http.MethodPost &&
		(r.RequestURI == "/v1/traces" || r.RequestURI == traceGRPCExportPath):
		if h.storageResolver != nil {
			storage, err = h.storageResolver.ResolveStorageWorkload(r.Context(), p)
			scope = storage.Scope
		} else if h.resolver != nil {
			scope, err = h.resolver.ResolveWorkload(r.Context(), p)
		} else {
			err = ErrUnavailable
		}
	case r.Method == http.MethodGet:
		match := traceQueryPath.FindStringSubmatch(r.RequestURI)
		if len(match) != 3 || match[2] == strings.Repeat("0", 32) {
			deny(http.StatusForbidden)
			return
		}
		project = match[1]
		if h.storageResolver != nil {
			storage, err = h.storageResolver.ResolveStorageHuman(r.Context(), p, project)
			scope = storage.Scope
		} else if h.resolver != nil {
			scope, err = h.resolver.ResolveHuman(r.Context(), p, project)
		} else {
			err = ErrUnavailable
		}
	default:
		deny(http.StatusForbidden)
		return
	}

	if errors.Is(err, ErrDenied) {
		deny(http.StatusForbidden)
		return
	}
	if err != nil || scope.Revision <= 0 || !scopeID.MatchString(scope.TenantID) ||
		!scopeID.MatchString(scope.ProjectID) || (project != "" && scope.ProjectID != project) {
		deny(http.StatusServiceUnavailable)
		return
	}
	if h.storageResolver != nil {
		if !storageScopeID.MatchString(storage.StorageID) {
			deny(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set(storageScopeHeader, storage.StorageID)
	}
	w.Header().Set(tenantScopeHeader, scope.TenantID)
	w.Header().Set(projectScopeHeader, scope.ProjectID)
	w.Header().Set(revisionScopeHeader, strconv.FormatInt(scope.Revision, 10))
	w.WriteHeader(http.StatusOK)
}
