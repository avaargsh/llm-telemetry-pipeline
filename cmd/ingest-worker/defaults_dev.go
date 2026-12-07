//go:build !production

package main

import "os"

// defaultClickHousePassword preserves disposable local-development tests.
// Production Preview builds compile defaults_prod.go instead.
func defaultClickHousePassword() string {
	if value := os.Getenv("CLICKHOUSE_PASSWORD"); value != "" {
		return value
	}
	return "localdev-only"
}
