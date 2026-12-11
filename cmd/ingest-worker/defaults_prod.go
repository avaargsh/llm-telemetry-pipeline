//go:build production

package main

import "os"

// Production binaries never embed local-development credentials.
func defaultClickHousePassword() string {
	return os.Getenv("CLICKHOUSE_PASSWORD")
}
