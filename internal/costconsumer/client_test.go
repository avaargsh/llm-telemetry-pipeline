package costconsumer

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const clientToken = "synthetic-test-token-01234567890123456789"

func TestClientConfiguration(t *testing.T) {
	for _, tc := range []struct {
		base, token, tenant, project string
		ok                           bool
	}{
		{"http://127.0.0.1:8086", clientToken, "tenant-a", "project-a", true},
		{"http://[::1]:8086", clientToken, "tenant-a", "project-a", true},
		{"https://cost.example.invalid", clientToken, "tenant-a", "project-a", true},
		{"http://cost.example.invalid", clientToken, "tenant-a", "project-a", false},
		{"http://localhost:8086", clientToken, "tenant-a", "project-a", false},
		{"https://user:pass@cost.example.invalid", clientToken, "tenant-a", "project-a", false},
		{"https://cost.example.invalid/path", clientToken, "tenant-a", "project-a", false},
		{"https://cost.example.invalid?q=1", clientToken, "tenant-a", "project-a", false},
		{"https://cost.example.invalid#fragment", clientToken, "tenant-a", "project-a", false},
		{"http://127.0.0.1:99999", clientToken, "tenant-a", "project-a", false},
		{"https://cost.example.invalid", "short", "tenant-a", "project-a", false},
		{"https://cost.example.invalid", clientToken + "\n", "tenant-a", "project-a", false},
		{"https://cost.example.invalid", clientToken, "", "project-a", false},
	} {
		c, err := NewClient(tc.base, tc.token, tc.tenant, tc.project)
		if (err == nil) != tc.ok || (c != nil) != tc.ok {
			t.Errorf("unexpected configuration verdict for %q: %v", tc.base, err)
		}
	}
}

func TestClientQuery(t *testing.T) {
	e, from, to := fixture()
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name                               string
		status                             int
		contentType, cache, encoding, body string
		want                               error
	}{
		{"exact", 200, "application/json", "no-store", "", string(raw), nil},
		{"wrong scope", 200, "application/json", "no-store", "", strings.Replace(string(raw), "project-a", "project-b", 1), ErrInvalidEvidence},
		{"wrong type", 200, "text/html", "no-store", "", string(raw), ErrInvalidEvidence},
		{"missing no-store", 200, "application/json", "", "", string(raw), ErrInvalidEvidence},
		{"encoded", 200, "application/json", "no-store", "gzip", string(raw), ErrInvalidEvidence},
		{"oversize", 200, "application/json", "no-store", "", string(raw) + strings.Repeat(" ", MaxEvidenceBytes), ErrInvalidEvidence},
		{"unauthorized", 401, "application/json", "no-store", "", "private detail", ErrUnauthorized},
		{"limit", 422, "application/json", "no-store", "", "private detail", ErrQueryLimit},
		{"unavailable", 503, "application/json", "no-store", "", "private detail", ErrUnavailable},
		{"disabled", 404, "application/json", "no-store", "", "private detail", ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != "GET" || r.URL.Path != "/v1/usage-cost/published" || r.Header.Get("Authorization") != "Bearer "+clientToken || len(r.URL.Query()) != 2 || r.URL.Query().Get("from") != from.Format(time.RFC3339Nano) || r.URL.Query().Get("to") != to.Format(time.RFC3339Nano) {
					t.Error("unexpected request")
				}
				w.Header().Set("Content-Type", tc.contentType)
				w.Header().Set("Cache-Control", tc.cache)
				if tc.encoding != "" {
					w.Header().Set("Content-Encoding", tc.encoding)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer s.Close()
			c, err := NewClient(s.URL, clientToken, e.TenantID, e.ProjectID)
			if err != nil {
				t.Fatal(err)
			}
			got, err := c.Query(context.Background(), from, to)
			if err != tc.want || calls.Load() != 1 {
				t.Fatalf("error=%v calls=%d", err, calls.Load())
			}
			if tc.want == nil {
				if got.TotalCost != e.TotalCost {
					t.Fatal("cost mismatch")
				}
			} else if got.Windows != nil || got.TotalCost != "" {
				t.Fatal("partial result")
			}
		})
	}
}

func TestClientRedirectCancellationAndInvalidWindow(t *testing.T) {
	e, from, to := fixture()
	var destinationCalls, sourceCalls atomic.Int32
	dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { destinationCalls.Add(1) }))
	defer dest.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sourceCalls.Add(1)
		http.Redirect(w, r, dest.URL, http.StatusFound)
	}))
	defer source.Close()
	c, err := NewClient(source.URL, clientToken, e.TenantID, e.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Query(context.Background(), from, to); err != ErrUnavailable || destinationCalls.Load() != 0 {
		t.Fatal("redirect not refused")
	}
	if _, err := c.Query(context.Background(), to, from); err != ErrInvalidQuery || sourceCalls.Load() != 1 {
		t.Fatal("invalid window reached server")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Query(ctx, from, to); err != ErrUnavailable || sourceCalls.Load() != 1 {
		t.Fatal("canceled query reached server")
	}
}

func TestClientUntrustedTLS(t *testing.T) {
	e, from, to := fixture()
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("untrusted TLS request reached handler") }))
	defer s.Close()
	c, err := NewClient(s.URL, clientToken, e.TenantID, e.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := c.Query(context.Background(), from, to); err != ErrUnavailable || got.Windows != nil {
		t.Fatal("untrusted TLS accepted")
	}
}
