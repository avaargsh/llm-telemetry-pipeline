package finops

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// Opt in to the process-level test only in the dedicated database fixture.
// Build the exact source under test, before starting the fixture deadline.
func buildPublishedCatalogCLI(t *testing.T) string {
	t.Helper()
	if os.Getenv("TEST_PUBLISHED_CATALOG_CLI") != "1" {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	bin := filepath.Join(t.TempDir(), "usage-cost-estimate")
	cmd := exec.CommandContext(ctx, "go", "build", "-o", bin, "../../cmd/usage-cost-estimate")
	if err := cmd.Run(); err != nil {
		t.Fatalf("build published catalog CLI: %v", err)
	}
	return bin
}

func checkPublishedCatalogCLI(t *testing.T, bin, role, password, tenant, project string,
	from, to time.Time, want *PublishedCatalogEstimate, wantError string) {
	t.Helper()
	if bin == "" {
		return
	}
	// The CI fixture uses a PostgreSQL URL. Give the child only its scoped
	// login, never the administrative fixture environment or connection URL.
	dsn, err := url.Parse(os.Getenv("TEST_POSTGRES_DSN"))
	if err != nil || dsn == nil || (dsn.Scheme != "postgres" && dsn.Scheme != "postgresql") || dsn.Host == "" {
		t.Fatal("published CLI integration requires a PostgreSQL URL fixture")
	}
	dsn.User = url.UserPassword(role, password)
	params := dsn.Query()
	params.Del("user")
	params.Del("password")
	dsn.RawQuery = params.Encode()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "--published-catalog", "--from", from.Format(time.RFC3339Nano), "--to", to.Format(time.RFC3339Nano))
	cmd.Env = []string{
		"USAGE_QUERY_DATABASE_URL=" + dsn.String(),
		"USAGE_QUERY_TENANT_ID=" + tenant,
		"USAGE_QUERY_PROJECT_ID=" + project,
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err = cmd.Run()
	if wantError != "" {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 ||
			stdout.Len() != 0 || stderr.String() != wantError+"\n" {
			t.Fatal("unexpected CLI rejection contract")
		}
		return
	}
	if err != nil || stderr.Len() != 0 || want == nil {
		t.Fatal("published CLI success failed")
	}
	var got struct {
		TenantID string `json:"tenant_id"`
		ProjectID string `json:"project_id"`
		PriceSource string `json:"price_source"`
		PublishedCatalogEstimate
	}
	dec := json.NewDecoder(&stdout)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&got); err != nil {
		t.Fatal("invalid published CLI response schema")
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		t.Fatal("unexpected trailing CLI output")
	}
	if got.TenantID != tenant || got.ProjectID != project || got.PriceSource != "published_catalog" ||
		!reflect.DeepEqual(got.PublishedCatalogEstimate, *want) {
		t.Fatal("CLI output differs from the independently checked cost evidence")
	}
}
