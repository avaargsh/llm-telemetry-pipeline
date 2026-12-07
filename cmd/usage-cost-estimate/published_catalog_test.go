package main

import (
	"bytes"
	"testing"
)

func TestPublishedCatalogModeValidation(t *testing.T) {
	t.Setenv("USAGE_QUERY_DATABASE_URL", "")
	t.Setenv("USAGE_QUERY_TENANT_ID", "tenant")
	t.Setenv("USAGE_QUERY_PROJECT_ID", "project")
	const from = "2026-11-21T00:00:00Z"
	const to = "2026-11-21T01:00:00Z"
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"missing-window", []string{"--published-catalog"}, "published catalog mode requires --from and --to"},
		{"bad-time", []string{"--published-catalog", "--from", "bad", "--to", to}, "invalid published catalog time window"},
		{"reverse", []string{"--published-catalog", "--from", to, "--to", from}, "invalid published catalog time window"},
		{"submicrosecond", []string{"--published-catalog", "--from", "2026-11-21T00:00:00.000000001Z", "--to", to}, "invalid published catalog time window"},
		{"utc-year-underflow", []string{"--published-catalog", "--from", "0001-01-01T00:30:00+01:00", "--to", "0001-01-01T01:30:00+01:00"}, "invalid published catalog time window"},
		{"utc-year-overflow", []string{"--published-catalog", "--from", "9999-12-31T22:30:00-01:00", "--to", "9999-12-31T23:30:00-01:00"}, "invalid published catalog time window"},
		{"truncated-fraction", []string{"--published-catalog", "--from", "2026-11-21T00:00:00.0000000001Z", "--to", to}, "invalid published catalog time window"},
		{"valid-offset", []string{"--published-catalog", "--from", "2026-11-21T08:00:00.123456000+08:00", "--to", to}, "USAGE_QUERY_DATABASE_URL is required"},
		{"over-limit", []string{"--published-catalog", "--from", from, "--to", "2027-01-01T00:00:00Z"}, "invalid published catalog time window"},
		{"usage", []string{"--published-catalog", "--usage", "missing.json", "--from", from, "--to", to}, "published catalog mode cannot be combined with caller-supplied price or usage options"},
		{"prices", []string{"--published-catalog", "--prices", "missing.json", "--from", from, "--to", to}, "published catalog mode cannot be combined with caller-supplied price or usage options"},
		{"schedule", []string{"--published-catalog", "--schedule", "missing.json", "--from", from, "--to", to}, "published catalog mode cannot be combined with caller-supplied price or usage options"},
		{"bindings-before-read", []string{"--published-catalog", "--price-bindings", "missing.json", "--from", from, "--to", to}, "published catalog mode cannot be combined with caller-supplied price or usage options"},
		{"registry", []string{"--published-catalog", "--verify-price-registry", "--from", from, "--to", to}, "published catalog mode cannot be combined with caller-supplied price or usage options"},
		{"explicit-empty", []string{"--published-catalog", "--schedule=", "--from", from, "--to", to}, "published catalog mode cannot be combined with caller-supplied price or usage options"},
		{"missing-dsn", []string{"--published-catalog", "--from", from, "--to", to}, "USAGE_QUERY_DATABASE_URL is required"},
	}{
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			err := run(tc.args, &out)
			if err == nil || err.Error() != tc.want || out.Len() != 0 {
				t.Fatalf("error=%v output=%q", err, out.String())
			}
		})
	}
	t.Setenv("USAGE_QUERY_DATABASE_URL", "postgres://invalid.example.invalid/unused")
	t.Setenv("USAGE_QUERY_PROJECT_ID", "")
	var out bytes.Buffer
	err := run([]string{"--published-catalog","--from",from,"--to",to}, &out)
	if err == nil || err.Error() != "USAGE_QUERY_TENANT_ID and USAGE_QUERY_PROJECT_ID are required" || out.Len() != 0 {
		t.Fatal("missing scope must fail before database access")
	}
}
