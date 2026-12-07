package costconsumer

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

var (
	ErrInvalidQuery = errors.New("invalid published cost query")
	ErrUnauthorized = errors.New("published cost query unauthorized")
	ErrQueryLimit   = errors.New("published cost query limit exceeded")
	ErrUnavailable  = errors.New("published cost query unavailable")
)

// Client reads a single configured project's published cost evidence. Its
// origin and credential must be supplied by trusted operator configuration,
// never by a request parameter. It grants no user-facing authorization.
type Client struct {
	endpoint               url.URL
	token, tenant, project string
	http                   *http.Client
}

func NewClient(origin, token, tenant, project string) (*Client, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(origin, "#") || u.RawPath != "" || (u.Path != "" && u.Path != "/") || strings.HasSuffix(u.Host, ":") || len(token) < 32 || strings.TrimSpace(tenant) == "" || strings.TrimSpace(project) == "" {
		return nil, ErrInvalidQuery
	}
	for _, c := range token {
		if c < 33 || c > 126 {
			return nil, ErrInvalidQuery
		}
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return nil, ErrInvalidQuery
		}
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme != "https" && (u.Scheme != "http" || ip == nil || !ip.IsLoopback()) {
		return nil, ErrInvalidQuery
	}
	u.Path = "/v1/usage-cost/published"
	transport := &http.Transport{Proxy: nil, DialContext: (&net.Dialer{Timeout: 3 * time.Second}).DialContext, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, TLSHandshakeTimeout: 3 * time.Second, DisableCompression: true, DisableKeepAlives: true, MaxResponseHeaderBytes: 8 << 10}
	return &Client{endpoint: *u, token: token, tenant: tenant, project: project, http: &http.Client{Transport: transport, Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

// Query returns validated evidence or a fixed error, never stale or partial
// cost. Transport has no proxy, redirect, compression or reused-connection
// retry; remote TLS uses normal system trust and hostname verification.
func (c *Client) Query(ctx context.Context, from, to time.Time) (Evidence, error) {
	if c == nil || c.http == nil || ctx == nil || !validInstant(from) || !validInstant(to) || !from.Before(to) || to.Sub(from) > 31*24*time.Hour {
		return Evidence{}, ErrInvalidQuery
	}
	if ctx.Err() != nil {
		return Evidence{}, ErrUnavailable
	}
	u := c.endpoint
	q := url.Values{"from": {from.UTC().Format(time.RFC3339Nano)}, "to": {to.UTC().Format(time.RFC3339Nano)}}
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return Evidence{}, ErrInvalidQuery
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := c.http.Do(req)
	if err != nil {
		return Evidence{}, ErrUnavailable
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized:
		return Evidence{}, ErrUnauthorized
	case http.StatusUnprocessableEntity:
		return Evidence{}, ErrQueryLimit
	default:
		return Evidence{}, ErrUnavailable
	}
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || len(resp.Header.Values("Content-Type")) != 1 || len(resp.Header.Values("Content-Encoding")) != 0 || !hasNoStore(resp.Header.Values("Cache-Control")) || resp.ContentLength > MaxEvidenceBytes {
		return Evidence{}, ErrInvalidEvidence
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxEvidenceBytes+1))
	if err != nil || ctx.Err() != nil {
		return Evidence{}, ErrUnavailable
	}
	result, err := DecodeEvidence(raw, c.tenant, c.project, from, to)
	if ctx.Err() != nil {
		return Evidence{}, ErrUnavailable
	}
	return result, err
}

// The publisher emits exactly one no-store directive. Reject ambiguous or
// quoted extension directives rather than interpreting them as no-store.
func hasNoStore(values []string) bool {
	return len(values) == 1 && strings.EqualFold(strings.TrimSpace(values[0]), "no-store")
}
