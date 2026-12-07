package traceauthz

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"

	"github.com/avaargsh/llm-telemetry-pipeline/internal/traceprivacy"
)

type privateIngestResolver interface {
	ResolveStorageWorkload(context.Context, VerifiedPrincipal) (StorageScope, error)
}

// PrivateTraceIngestHandler is a private JSON-only admission boundary behind a
// dedicated workload JWT-verifying proxy. Install ClientTLSConfig on its
// listener and configure transport deadlines and concurrency limits. This is
// not a public JWT verifier, Collector configuration, or durable ACK service.
type PrivateTraceIngestHandler struct {
	peer *EdgeCheck
	admission http.Handler
}

func NewPrivateTraceIngestHandler(resolver privateIngestResolver, roots *x509.CertPool, peerDNS, issuer string, sink traceprivacy.ProjectedSink) (*PrivateTraceIngestHandler, error) {
	if resolver == nil || sink == nil {
		return nil, ErrUnavailable
	}
	peer, err := newEdgeCheck(roots, peerDNS, issuer)
	if err != nil {
		return nil, ErrUnavailable
	}
	admission, err := traceprivacy.NewJSONAdmission(func(r *http.Request) (string, error) {
		if !peer.authenticatedPeer(r) {
			return "", traceprivacy.ErrAdmissionDenied
		}
		// Only the verified issuer and subject from the dedicated proxy are
		// accepted. Resolve the storage scope afresh; never accept a forwarded
		// scope, bearer token, or baggage as authority.
		for _, name := range []string{"Authorization", tenantScopeHeader, projectScopeHeader,
			revisionScopeHeader, storageScopeHeader, "X-Scope-OrgID", "X-Tenant", "Baggage"} {
			if len(r.Header.Values(name)) != 0 {
				return "", traceprivacy.ErrAdmissionDenied
			}
		}
		issuer, issuerOK := oneIdentityHeader(r.Header, verifiedIssuerHeader, 2048)
		subject, subjectOK := oneIdentityHeader(r.Header, verifiedSubjectHeader, 255)
		principal := VerifiedPrincipal{Issuer: issuer, Subject: subject}
		if !issuerOK || !subjectOK || issuer != peer.issuer || !validPrincipal(principal) {
			return "", traceprivacy.ErrAdmissionDenied
		}
		scope, err := resolver.ResolveStorageWorkload(r.Context(), principal)
		if errors.Is(err, ErrDenied) {
			return "", traceprivacy.ErrAdmissionDenied
		}
		if err != nil || scope.Revision <= 0 || !scopeID.MatchString(scope.TenantID) ||
			!scopeID.MatchString(scope.ProjectID) || !storageScopeID.MatchString(scope.StorageID) {
			return "", ErrUnavailable
		}
		// Catalog resolution is the ingest admission point, not a revocation
		// lease. A subsequent revocation can race sink delivery.
		return scope.StorageID, nil
	}, sink)
	if err != nil {
		return nil, ErrUnavailable
	}
	return &PrivateTraceIngestHandler{peer: peer, admission: admission}, nil
}

func (h *PrivateTraceIngestHandler) ClientTLSConfig() *tls.Config {
	return h.peer.ClientTLSConfig()
}

func (h *PrivateTraceIngestHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h == nil || h.admission == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	h.admission.ServeHTTP(w, r)
}

var _ http.Handler = (*PrivateTraceIngestHandler)(nil)
