//go:build !production

package main

import "os"

// defaultPostgresDSN preserves the disposable local-development workflow.
// Production Preview builds compile defaults_prod.go instead.
func defaultPostgresDSN() string {
	if value := os.Getenv("POSTGRES_DSN"); value != "" {
		return value
	}
	return "postgres://telemetry:localdev-only@localhost:15432/telemetry?sslmode=disable"
}
