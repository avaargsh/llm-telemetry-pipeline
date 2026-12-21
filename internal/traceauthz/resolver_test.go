package traceauthz

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestPrincipalAndProjectValidation(t *testing.T) {
	p := VerifiedPrincipal{Issuer: "https://issuer.example.test/oidc", Subject: "user-01"}
	if !validPrincipal(p) {
		t.Fatal("valid verified principal rejected")
	}
	for _, issuer := range []string{"", "http://issuer.example", "https://", "https://x@y", "https://x?", "https://x#fragment", "https://x/a\\b", "https://x/\n", strings.Repeat("a", 2049)} {
		if validPrincipal(VerifiedPrincipal{Issuer: issuer, Subject: p.Subject}) {
			t.Errorf("malformed issuer %q accepted", issuer)
		}
	}
	for _, subject := range []string{"", "user name", "user\n", "用戶", strings.Repeat("s", 256)} {
		if validPrincipal(VerifiedPrincipal{Issuer: p.Issuer, Subject: subject}) {
			t.Errorf("malformed subject %q accepted", subject)
		}
	}
	r := NewResolver(nil)
	for _, project := range []string{"", "a/b", "a|b", "a,b", "../a", "a%2Fb", "a\n", strings.Repeat("a", 129)} {
		scope, err := r.ResolveHuman(context.Background(), p, project)
		requireFailure(t, scope, err, ErrDenied)
	}
	scope, err := r.ResolveWorkload(context.Background(), VerifiedPrincipal{})
	requireFailure(t, scope, err, ErrDenied)
	scope, err = r.ResolveWorkload(context.Background(), p)
	requireFailure(t, scope, err, ErrUnavailable)
	scope, err = r.ResolveHuman(context.Background(), p, "Project-1")
	requireFailure(t, scope, err, ErrUnavailable)
}

func requireFailure(t *testing.T, scope Scope, err, want error) {
	t.Helper()
	if !errors.Is(err, want) || scope != (Scope{}) {
		t.Fatalf("expected empty scope and %v, got %+v / %v", want, scope, err)
	}
}
