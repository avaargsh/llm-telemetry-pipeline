package main

import "net/http"

// Preserve the existing handler when cost queries are disabled. Dispatch only
// the exact opt-in route; do not introduce ServeMux path-cleaning redirects.
func withPublishedCostRoute(usage, cost http.Handler) http.Handler {
	if cost == nil {
		return usage
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/usage-cost/published" {
			cost.ServeHTTP(w, r)
			return
		}
		usage.ServeHTTP(w, r)
	})
}
