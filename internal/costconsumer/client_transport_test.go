package costconsumer

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestClientTrustedTLS(t *testing.T) {
	e, from, to := fixture()
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || r.Header.Get("Authorization") != "Bearer "+clientToken {
			t.Error("unexpected TLS request")
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(raw)
	}))
	defer s.Close()
	c, err := NewClient(s.URL, clientToken, e.TenantID, e.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	// Test-only explicit trust; do not disable normal certificate verification.
	roots := x509.NewCertPool()
	roots.AddCert(s.Certificate())
	c.http.Transport.(*http.Transport).TLSClientConfig.RootCAs = roots
	got, err := c.Query(context.Background(), from, to)
	if err != nil || got.TotalCost != e.TotalCost {
		t.Fatalf("trusted TLS failed: %v", err)
	}
}

func TestClientResponseHeaders(t *testing.T) {
	e, from, to := fixture()
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name            string
		cache, encoding []string
		want            error
	}{
		{"exact", []string{"no-store"}, nil, nil},
		{"case and whitespace", []string{" No-Store "}, nil, nil},
		{"quoted lookalike", []string{`extension="a, no-store, b"`}, nil, ErrInvalidEvidence},
		{"ambiguous cache", []string{"no-store", "public"}, nil, ErrInvalidEvidence},
		{"encoded after empty", []string{"no-store"}, []string{"", "gzip"}, ErrInvalidEvidence},
		{"empty encoding", []string{"no-store"}, []string{""}, ErrInvalidEvidence},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				for _, v := range tc.cache {
					w.Header().Add("Cache-Control", v)
				}
				for _, v := range tc.encoding {
					w.Header().Add("Content-Encoding", v)
				}
				_, _ = w.Write(raw)
			}))
			defer s.Close()
			c, err := NewClient(s.URL, clientToken, e.TenantID, e.ProjectID)
			if err != nil {
				t.Fatal(err)
			}
			got, err := c.Query(context.Background(), from, to)
			if err != tc.want {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if tc.want != nil && (got.Windows != nil || got.TotalCost != "") {
				t.Fatal("partial evidence")
			}
		})
	}
}

func TestClientStreamBoundaries(t *testing.T) {
	e, from, to := fixture()
	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		length   int
		declared int
		want     error
	}{
		{"chunked exact cap", MaxEvidenceBytes, 0, nil},
		{"chunked oversize", MaxEvidenceBytes + 1, 0, ErrInvalidEvidence},
		{"truncated declared length", len(raw), len(raw) + 1, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Cache-Control", "no-store")
				if tc.declared != 0 {
					w.Header().Set("Content-Length", fmt.Sprint(tc.declared))
				}
				w.WriteHeader(http.StatusOK)
				w.(http.Flusher).Flush()
				_, _ = w.Write(raw)
				_, _ = w.Write([]byte(strings.Repeat(" ", tc.length-len(raw))))
			}))
			defer s.Close()
			c, err := NewClient(s.URL, clientToken, e.TenantID, e.ProjectID)
			if err != nil {
				t.Fatal(err)
			}
			got, err := c.Query(context.Background(), from, to)
			if err != tc.want {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if tc.want != nil && (got.Windows != nil || got.TotalCost != "") {
				t.Fatal("partial evidence")
			}
		})
	}
}

func TestClientInFlightInterruption(t *testing.T) {
	e, from, to := fixture()
	for _, mode := range []string{"cancel", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			started := make(chan struct{})
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Cache-Control", "no-store")
				_, _ = w.Write([]byte("{"))
				w.(http.Flusher).Flush()
				close(started)
				<-r.Context().Done()
			}))
			defer s.Close()
			c, err := NewClient(s.URL, clientToken, e.TenantID, e.ProjectID)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "timeout" {
				c.http.Timeout = 500 * time.Millisecond
			}
			type result struct {
				e   Evidence
				err error
			}
			done := make(chan result, 1)
			go func() { got, err := c.Query(ctx, from, to); done <- result{got, err} }()
			select {
			case <-started:
			case <-time.After(3 * time.Second):
				t.Fatal("request did not start")
			}
			if mode == "cancel" {
				cancel()
			}
			select {
			case got := <-done:
				if got.err != ErrUnavailable || got.e.Windows != nil || got.e.TotalCost != "" {
					t.Fatal("interrupted response accepted")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("request did not terminate")
			}
		})
	}
}
