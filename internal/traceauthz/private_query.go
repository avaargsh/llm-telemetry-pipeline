package traceauthz

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// ErrTraceNotFound carries no backend diagnostic or storage identity.
var ErrTraceNotFound = errors.New("trace not found")

var queryTraceID = regexp.MustCompile(`^[0-9a-f]{32}$`)

const maxQueryBytes = 1 << 20
const maxQuerySpans = 4096

type humanStorageResolver interface {
	ResolveStorageHuman(context.Context, VerifiedPrincipal, string) (StorageScope, error)
}

// TraceSummary is an explicit metadata-only v1 projection. No span names,
// attributes, events, links, resource labels, storage IDs or backend errors.
type TraceSummary struct {
	SchemaVersion int    `json:"schema_version"`
	TraceID       string `json:"trace_id"`
	SpanCount     int    `json:"span_count"`
}

// PrivateTraceQuery is a service core, NOT an HTTP handler or JWT verifier.
// Its caller must independently verify the human principal and query audience.
// The lab transport permits only a configured literal loopback HTTP origin.
// Production transport identity, network isolation and audit are separate gates.
type PrivateTraceQuery struct {
	resolver humanStorageResolver
	origin   string
	client   *http.Client
}

func NewPrivateTraceQuery(resolver humanStorageResolver, origin string) (*PrivateTraceQuery, error) {
	u, err := url.Parse(origin)
	if resolver == nil || err != nil || u.Scheme != "http" || u.User != nil ||
		u.Opaque != "" || u.Path != "" || u.RawPath != "" || u.RawQuery != "" ||
		u.ForceQuery || u.Fragment != "" || strings.Contains(origin, "#") ||
		u.Port() == "" || net.ParseIP(u.Hostname()) == nil || !net.ParseIP(u.Hostname()).IsLoopback() {
		return nil, ErrUnavailable
	}
	// No environment proxy or redirects that could forward the backend scope.
	tr := &http.Transport{
		DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		DisableCompression: true,
		ResponseHeaderTimeout: 3 * time.Second,
		MaxResponseHeaderBytes: 16 << 10,
		IdleConnTimeout: 10 * time.Second,
	}
	return &PrivateTraceQuery{
		resolver: resolver,
		origin: u.String(),
		client: &http.Client{Transport: tr, Timeout: 5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}, nil
}

func (q *PrivateTraceQuery) CloseIdleConnections() {
	if q != nil && q.client != nil {
		q.client.CloseIdleConnections()
	}
}

func validQueryScope(scope StorageScope, project string) bool {
	return scope.Revision > 0 && scope.ProjectID == project &&
		scopeID.MatchString(scope.TenantID) && scopeID.MatchString(scope.ProjectID) &&
		storageScopeID.MatchString(scope.StorageID)
}

// Lookup authorizes before backend access and again immediately before
// returning a projected result (including not-found). Membership revision,
// tenant, project and storage identity must all remain identical.
// The final catalog read is the authorization linearization point; a revoke
// after that read can race response delivery. This is not a revocation lease.
func (q *PrivateTraceQuery) Lookup(ctx context.Context, principal VerifiedPrincipal, project, traceID string) (TraceSummary, error) {
	if !validPrincipal(principal) || !scopeID.MatchString(project) ||
		!queryTraceID.MatchString(traceID) || traceID == strings.Repeat("0", 32) {
		return TraceSummary{}, ErrDenied
	}
	if q == nil || q.resolver == nil || q.client == nil {
		return TraceSummary{}, ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	resolve := func() (StorageScope, error) {
		s, err := q.resolver.ResolveStorageHuman(ctx, principal, project)
		if errors.Is(err, ErrDenied) {
			return StorageScope{}, ErrDenied
		}
		if err != nil || !validQueryScope(s, project) {
			return StorageScope{}, ErrUnavailable
		}
		return s, nil
	}
	before, err := resolve()
	if err != nil {
		return TraceSummary{}, err
	}
	result, err := q.read(ctx, before.StorageID, traceID)
	if err != nil && !errors.Is(err, ErrTraceNotFound) {
		return TraceSummary{}, ErrUnavailable
	}
	after, recheckErr := resolve()
	if recheckErr != nil {
		return TraceSummary{}, recheckErr
	}
	if after != before {
		return TraceSummary{}, ErrDenied
	}
	if ctx.Err() != nil {
		return TraceSummary{}, ErrUnavailable
	}
	return result, err
}

func (q *PrivateTraceQuery) read(ctx context.Context, storage, traceID string) (TraceSummary, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, q.origin+"/api/traces/"+traceID, nil)
	if err != nil {
		return TraceSummary{}, ErrUnavailable
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Scope-OrgID", storage)
	resp, err := q.client.Do(req)
	if err != nil {
		return TraceSummary{}, ErrUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return TraceSummary{}, ErrTraceNotFound
	}
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode != http.StatusOK || err != nil || media != "application/json" ||
		resp.Header.Get("Content-Encoding") != "" {
		return TraceSummary{}, ErrUnavailable
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxQueryBytes+1))
	if err != nil || len(body) > maxQueryBytes {
		return TraceSummary{}, ErrUnavailable
	}
	return projectTraceSummary(body, traceID)
}

func queryWireID(raw string, n int) string {
	if b, err := hex.DecodeString(raw); err == nil && len(b) == n {
		return hex.EncodeToString(b)
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding} {
		if b, err := enc.DecodeString(raw); err == nil && len(b) == n {
			return hex.EncodeToString(b)
		}
	}
	return ""
}

func projectTraceSummary(body []byte, traceID string) (TraceSummary, error) {
	type span struct {
		TraceID string `json:"traceId"`
		SpanID string `json:"spanId"`
	}
	type batch struct {
		Scopes []struct { Spans []span `json:"spans"` } `json:"scopeSpans"`
	}
	var trace struct {
		Batches []batch `json:"batches"`
		ResourceSpans []batch `json:"resourceSpans"`
	}
	if err := json.Unmarshal(body, &trace); err != nil ||
		(len(trace.Batches) != 0 && len(trace.ResourceSpans) != 0) {
		return TraceSummary{}, ErrUnavailable
	}
	seen := make(map[string]struct{})
	for _, b := range append(trace.Batches, trace.ResourceSpans...) {
		for _, s := range b.Scopes {
			for _, span := range s.Spans {
				id := queryWireID(span.SpanID, 8)
				if queryWireID(span.TraceID, 16) != traceID || id == "" ||
					id == strings.Repeat("0", 16) || len(seen) >= maxQuerySpans {
					return TraceSummary{}, ErrUnavailable
				}
				if _, exists := seen[id]; exists {
					return TraceSummary{}, ErrUnavailable
				}
				seen[id] = struct{}{}
			}
		}
	}
	if len(seen) == 0 {
		return TraceSummary{}, ErrUnavailable
	}
	return TraceSummary{SchemaVersion: 1, TraceID: traceID, SpanCount: len(seen)}, nil
}
