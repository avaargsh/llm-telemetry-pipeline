//go:build production

package main

import "testing"

func TestProductionDefaultPostgresDSNRequiresExplicitConfiguration(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "")
	if got := defaultPostgresDSN(); got != "" {
		t.Fatalf("production default must be empty without explicit configuration, got %q", got)
	}
}

func TestProductionDefaultPostgresDSNUsesEnvironment(t *testing.T) {
	const want = "postgres://user:secret@db.example.invalid/telemetry?sslmode=verify-full"
	t.Setenv("POSTGRES_DSN", want)
	if got := defaultPostgresDSN(); got != want {
		t.Fatalf("defaultPostgresDSN() = %q, want %q", got, want)
	}
}
