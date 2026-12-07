//go:build production

package main

import "testing"

func TestProductionDefaultClickHousePasswordRequiresExplicitConfiguration(t *testing.T) {
	t.Setenv("CLICKHOUSE_PASSWORD", "")
	if got := defaultClickHousePassword(); got != "" {
		t.Fatalf("production default must be empty without explicit configuration, got %q", got)
	}
}

func TestProductionDefaultClickHousePasswordUsesEnvironment(t *testing.T) {
	const want = "explicit-secret-from-environment"
	t.Setenv("CLICKHOUSE_PASSWORD", want)
	if got := defaultClickHousePassword(); got != want {
		t.Fatalf("defaultClickHousePassword() = %q, want %q", got, want)
	}
}
