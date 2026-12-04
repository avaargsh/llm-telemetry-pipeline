package traceauthz

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
)

// PrivateQueryHandler is the downstream HTTP boundary for an independently
// authenticated query-only proxy. It is NOT a public JWT verifier. Its proxy
// must verify the query audience and overwrite verified claim headers.
// A dedicated client CA and exact proxy SAN are required; never reuse a
// workload ingress client identity in production.
type PrivateQueryHandler struct {
	peer *EdgeCheck
	query *PrivateTraceQuery
}

func NewPrivateQueryHandler(query *PrivateTraceQuery, roots *x509.CertPool, peerDNS, issuer string) (*PrivateQueryHandler, error) {
	if query == nil || query.resolver == nil || query.client == nil {
		return nil, ErrUnavailable
	}
	peer, err := newEdgeCheck(roots, peerDNS, issuer)
	if err != nil {
		return nil, ErrUnavailable
	}
	return &PrivateQueryHandler{peer: peer, query: query}, nil
}

// ClientTLSConfig must be installed at the actual TLS listener.
func (h *PrivateQueryHandler) ClientTLSConfig() *tls.Config {
	return h.peer.ClientTLSConfig()
}

func (h *PrivateQueryHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Type", "application/json")
	fail := func(status int) {
		w.WriteHeader(status)
		switch status {
		case http.StatusForbidden:
			_, _ = w.Write([]byte("{\"error\":\"denied\"}\n"))
		case http.StatusNotFound:
			_, _ = w.Write([]byte("{\"error\":\"not_found\"}\n"))
		default:
			_, _ = w.Write([]byte("{\"error\":\"unavailable\"}\n"))
		}
	}
	if h == nil || h.peer == nil || !h.peer.authenticatedPeer(r) {
		fail(http.StatusForbidden)
		return
	}
	// The downstream service resolves authorization itself. No forwarded
	// scope, bearer token, body, query string, or alternate request target.
	if r.Method != http.MethodGet || r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
		fail(http.StatusForbidden)
		return
	}
	for _, name := range []string{"Authorization", tenantScopeHeader, projectScopeHeader,
		revisionScopeHeader, storageScopeHeader, "X-Scope-OrgID", "X-Tenant", "Baggage"} {
		if len(r.Header.Values(name)) != 0 {
			fail(http.StatusForbidden)
			return
		}
	}
	match := traceQueryPath.FindStringSubmatch(r.RequestURI)
	if len(match) != 3 || match[2] == strings.Repeat("0", 32) {
		fail(http.StatusForbidden)
		return
	}
	issuer, issuerOK := oneIdentityHeader(r.Header, verifiedIssuerHeader, 2048)
	subject, subjectOK := oneIdentityHeader(r.Header, verifiedSubjectHeader, 255)
	principal := VerifiedPrincipal{Issuer: issuer, Subject: subject}
	if !issuerOK || !subjectOK || issuer != h.peer.issuer || !validPrincipal(principal) {
		fail(http.StatusForbidden)
		return
	}
	result, err := h.query.Lookup(r.Context(), principal, match[1], match[2])
	switch {
	case errors.Is(err, ErrDenied):
		fail(http.StatusForbidden)
	case errors.Is(err, ErrTraceNotFound):
		fail(http.StatusNotFound)
	case err != nil:
		fail(http.StatusServiceUnavailable)
	default:
		// Marshal only the concrete allowlisted response. No backend body,
		// identity headers, or storage selectors are released.
		body, err := json.Marshal(result)
		if err != nil || r.Context().Err() != nil {
			fail(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(append(body, '\n'))
	}
}

// Compile-time check that the handler can be mounted without exposing the
// query resolver to client-selected headers.
var _ http.Handler = (*PrivateQueryHandler)(nil)
