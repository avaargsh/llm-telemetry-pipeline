package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPublishedCostRouteOptIn(t *testing.T) {
	usage := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/usage-summary", "/v1/usage-summary/models", "/v1/usage-summary/series":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("usage"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	cost := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("cost"))
	})
	for _, tc := range []struct {
		name, method, path string
		enabled            bool
		status             int
		body               string
	}{
		{"disabled-cost", "GET", "/v1/usage-cost/published", false, 404, ""},
		{"enabled-cost", "GET", "/v1/usage-cost/published?from=a&to=b", true, 200, "cost"},
		{"enabled-cost-method", "POST", "/v1/usage-cost/published", true, 405, ""},
		{"disabled-summary", "GET", "/v1/usage-summary", false, 200, "usage"},
		{"enabled-summary", "GET", "/v1/usage-summary", true, 200, "usage"},
		{"enabled-models", "GET", "/v1/usage-summary/models", true, 200, "usage"},
		{"enabled-series", "GET", "/v1/usage-summary/series", true, 200, "usage"},
		{"trailing-slash", "GET", "/v1/usage-cost/published/", true, 404, ""},
		{"unrelated", "GET", "/v1/usage-cost/other", true, 404, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var optional http.Handler
			if tc.enabled {
				optional = cost
			}
			h := withPublishedCostRoute(usage, optional)
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, httptest.NewRequest(tc.method, tc.path, nil))
			if rr.Code != tc.status || rr.Body.String() != tc.body {
				t.Fatalf("status=%d body=%q want=%d %q", rr.Code, rr.Body.String(), tc.status, tc.body)
			}
		})
	}
}
