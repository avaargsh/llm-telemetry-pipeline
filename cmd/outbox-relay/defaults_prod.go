//go:build production

package main

import "os"

// Production binaries never embed local-development credentials.
func defaultPostgresDSN() string {
	return os.Getenv("POSTGRES_DSN")
}
