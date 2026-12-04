package traceauthz

import (
	"strings"
	"testing"
)

func TestValidIssuer(t *testing.T) {
	for _, value := range []string{
		"https://issuer.example",
		"https://issuer.example/",
		"https://issuer.example/oidc/tenant-a",
		"https://issuer.example:8443/realms/acme",
	} {
		if !validIssuer(value) {
			t.Errorf("valid issuer rejected: %q", value)
		}
	}
	for _, value := range []string{
		"", "http://issuer.example", "issuer.example",
		"https://", "https://user:pass@issuer.example",
		"https://issuer.example?tenant=a", "https://issuer.example#fragment",
		" https://issuer.example",
		"https://issuer.example ", "https://issuer.example\n",
		strings.Repeat("a", 513),
	} {
		if validIssuer(value) {
			t.Errorf("invalid issuer accepted: %q", value)
		}
	}
}

func TestValidOpaque(t *testing.T) {
	for _, value := range []string{"subject-1", "project:alpha", "tenant_01", "opaque value"} {
		if !validOpaque(value, 512) {
			t.Errorf("valid opaque value rejected: %q", value)
		}
	}
	for _, value := range []string{"", " ", " subject", "subject ", "a\nb", strings.Repeat("x", 513)} {
		if validOpaque(value, 512) {
			t.Errorf("invalid opaque value accepted: %q", value)
		}
	}
	if validOpaque(strings.Repeat("p", 257), 256) {
		t.Fatal("overlong project selector accepted")
	}
}

func TestNewPostgresResolverRequiresDatabase(t *testing.T) {
	if _, err := NewPostgresResolver(nil); err != ErrResolverUnavailable {
		t.Fatalf("got %v, want ErrResolverUnavailable", err)
	}
}
