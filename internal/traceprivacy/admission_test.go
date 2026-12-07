package traceprivacy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdmissionProjectsBeforeSink(t *testing.T) {
	const scope = "s_0123456789abcdef0123456789abcdef"
	var authCalls, sinkCalls int
	h, err := NewJSONAdmission(func(r *http.Request) (string, error) {
		authCalls++
		if r.Header.Get("X-Test-Verified") != "yes" {
			return "", ErrAdmissionDenied
		}
		return scope, nil
	}, func(_ context.Context, gotScope string, body []byte) error {
		sinkCalls++
		if gotScope != scope {
			t.Fatal("scope mismatch")
		}
		want, err := ProjectJSON([]byte(sample))
		if err != nil || string(body) != string(want) || strings.Contains(string(body), "secret-canary") {
			t.Fatal("sink received nonprojected data")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, method, path, body, media, encoding string
		authorized                                bool
		status, auth, sink                        int
	}{
		{"valid", "POST", "/v1/traces", sample, "application/json", "", true, 200, 1, 1},
		{"denied", "POST", "/v1/traces", sample, "application/json", "", false, 403, 1, 0},
		{"invalid", "POST", "/v1/traces", `{"resourceSpans":[]}`, "application/json", "", true, 400, 1, 0},
		{"query", "POST", "/v1/traces?scope=other", sample, "application/json", "", true, 403, 0, 0},
		{"wrong-method", "GET", "/v1/traces", sample, "application/json", "", true, 403, 0, 0},
		{"protobuf", "POST", "/v1/traces", sample, "application/x-protobuf", "", true, 415, 0, 0},
		{"gzip", "POST", "/v1/traces", sample, "application/json", "gzip", true, 415, 0, 0},
		{"oversize", "POST", "/v1/traces", strings.Repeat("x", MaxJSONBytes+1), "application/json", "", true, 413, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, s := authCalls, sinkCalls
			r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", tc.media)
			if tc.authorized {
				r.Header.Set("X-Test-Verified", "yes")
			}
			if tc.encoding != "" {
				r.Header.Set("Content-Encoding", tc.encoding)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.status || authCalls-a != tc.auth || sinkCalls-s != tc.sink {
				t.Fatalf("status=%d auth=%d sink=%d", w.Code, authCalls-a, sinkCalls-s)
			}
			if strings.Contains(w.Body.String(), "secret-canary") || strings.Contains(w.Body.String(), scope) || w.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("response leaked")
			}
			if tc.status == 200 && w.Body.String() != "{}\n" {
				t.Fatal("unexpected success response")
			}
		})
	}
}

func TestAdmissionFailsClosed(t *testing.T) {
	const scope = "s_0123456789abcdef0123456789abcdef"
	for _, tc := range []struct {
		name, scope      string
		authErr, sinkErr error
		status, hits     int
	}{
		{"catalog-outage", "", errors.New("secret-canary"), nil, 503, 0},
		{"invalid-scope", "untrusted", nil, nil, 503, 0},
		{"sink-outage", scope, nil, errors.New("secret-canary"), 503, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hits := 0
			h, err := NewJSONAdmission(func(*http.Request) (string, error) { return tc.scope, tc.authErr }, func(context.Context, string, []byte) error { hits++; return tc.sinkErr })
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest("POST", "/v1/traces", strings.NewReader(sample))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.status || hits != tc.hits || strings.Contains(w.Body.String(), "secret-canary") {
				t.Fatal("unexpected fail-closed result")
			}
		})
	}
	if h, err := NewJSONAdmission(nil, func(context.Context, string, []byte) error { return nil }); h != nil || err == nil {
		t.Fatal("missing authorization accepted")
	}
	if h, err := NewJSONAdmission(func(*http.Request) (string, error) { return scope, nil }, nil); h != nil || err == nil {
		t.Fatal("missing sink accepted")
	}
}

func TestAdmissionBoundsUnknownLengthBody(t *testing.T) {
	h, err := NewJSONAdmission(func(*http.Request) (string, error) { return "s_0123456789abcdef0123456789abcdef", nil }, func(context.Context, string, []byte) error { t.Fatal("oversize forwarded"); return nil })
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/v1/traces", io.NopCloser(strings.NewReader(strings.Repeat("x", MaxJSONBytes+1))))
	r.Header.Set("Content-Type", "application/json")
	r.ContentLength = -1
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 413 {
		t.Fatalf("status=%d", w.Code)
	}
}
