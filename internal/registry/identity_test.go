package registry

import (
	"context"
	"crypto/ed25519"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/auth"
)

// fakeIdentityVerifier implements both the TokenVerifier interface and the
// additive identity interface, recording exactly which method is called.
type fakeIdentityVerifier struct {
	verifyCalls   []string
	identityCalls []string
	principal     auth.Principal
	err           error
}

func (f *fakeIdentityVerifier) Verify(raw, _, _ string, _ auth.Action) (auth.Principal, error) {
	f.verifyCalls = append(f.verifyCalls, raw)
	return f.principal, f.err
}

func (f *fakeIdentityVerifier) VerifyIdentity(raw, _ string) (auth.Principal, error) {
	f.identityCalls = append(f.identityCalls, raw)
	return f.principal, f.err
}

// typedNilIdentityVerifier is a local verifier used to prove the boundary
// rejects a TYPED-NIL verifier — an interface value holding a nil pointer —
// without dereferencing it. Both methods dereference the receiver, so an
// unguarded call panics.
type typedNilIdentityVerifier struct {
	subject string
}

func (f *typedNilIdentityVerifier) Verify(raw, _, _ string, _ auth.Action) (auth.Principal, error) {
	return auth.Principal{Subject: f.subject}, nil
}

func (f *typedNilIdentityVerifier) VerifyIdentity(raw, _ string) (auth.Principal, error) {
	return auth.Principal{Subject: f.subject}, nil
}

// TestAuthenticateIdentityHeaderCategories pins that the identity boundary has
// the same strict header handling and data-free error categories as
// Authenticate: blank is missing, every other malformed shape is invalid, and
// the verifier is only reached for a well-formed bearer value.
func TestAuthenticateIdentityHeaderCategories(t *testing.T) {
	t.Parallel()

	t.Run("blank is missing and never reaches the verifier", func(t *testing.T) {
		t.Parallel()
		fv := &fakeIdentityVerifier{err: errors.New("must not be reached")}
		a := BearerAuthenticator{Tokens: fv}
		for _, header := range []string{"", "   ", "\t\n"} {
			if _, err := a.AuthenticateIdentity(context.Background(), header, boundaryService); !errors.Is(err, auth.ErrMissingToken) {
				t.Errorf("header %q: got %v, want ErrMissingToken", header, err)
			}
		}
		if len(fv.identityCalls) != 0 || len(fv.verifyCalls) != 0 {
			t.Fatalf("blank headers must never reach the verifier: identity=%v verify=%v", fv.identityCalls, fv.verifyCalls)
		}
	})

	t.Run("malformed and wrong scheme invalid", func(t *testing.T) {
		t.Parallel()
		fv := &fakeIdentityVerifier{err: errors.New("must not be reached")}
		a := BearerAuthenticator{Tokens: fv}
		headers := []string{
			"Basic abc", "Digest abc", "Bearer", "Bearer ", "Bearer  token",
			"Bearer token extra", "Bearer\ttoken", " Bearer token", "Bearer token ",
			"bearer", "role:write", "Bearer role:write x",
		}
		for _, header := range headers {
			if _, err := a.AuthenticateIdentity(context.Background(), header, boundaryService); !errors.Is(err, auth.ErrInvalidToken) {
				t.Errorf("header %q: got %v, want ErrInvalidToken", header, err)
			}
		}
		if len(fv.identityCalls) != 0 {
			t.Fatalf("malformed headers must never reach the verifier, got %v", fv.identityCalls)
		}
	})

	t.Run("verifier errors collapse to invalid and never leak", func(t *testing.T) {
		t.Parallel()
		secrets := []error{errors.New("signature invalid"), auth.ErrScopeDenied, auth.ErrServiceNotAllowed}
		for _, verr := range secrets {
			fv := &fakeIdentityVerifier{err: verr}
			a := BearerAuthenticator{Tokens: fv}
			_, err := a.AuthenticateIdentity(context.Background(), "Bearer super-secret-raw", boundaryService)
			if !errors.Is(err, auth.ErrInvalidToken) {
				t.Fatalf("verifier err %v: got %v, want ErrInvalidToken", verr, err)
			}
			if strings.Contains(err.Error(), "super-secret-raw") {
				t.Fatalf("boundary error leaks the raw token: %v", err)
			}
			if len(fv.identityCalls) != 1 || fv.identityCalls[0] != "super-secret-raw" {
				t.Fatalf("verifier must receive exactly the raw JWT, got %v", fv.identityCalls)
			}
		}
	})

	t.Run("verifier without identity support fails closed", func(t *testing.T) {
		t.Parallel()
		a := BearerAuthenticator{Tokens: &fakeVerifier{err: errors.New("ignored")}}
		if _, err := a.AuthenticateIdentity(context.Background(), "Bearer raw", boundaryService); !errors.Is(err, auth.ErrInvalidToken) {
			t.Fatalf("got %v, want ErrInvalidToken", err)
		}
	})

	t.Run("nil verifier fails closed", func(t *testing.T) {
		t.Parallel()
		a := BearerAuthenticator{}
		if _, err := a.AuthenticateIdentity(context.Background(), "Bearer anything", boundaryService); !errors.Is(err, auth.ErrInvalidToken) {
			t.Fatalf("got %v", err)
		}
	})

	t.Run("typed-nil verifier fails closed without panic", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name   string
			tokens TokenVerifier
		}{
			{"registry token verifier", (*auth.RegistryTokenVerifier)(nil)},
			{"local fake", (*typedNilIdentityVerifier)(nil)},
		} {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				a := BearerAuthenticator{Tokens: tc.tokens}
				principal, err := a.AuthenticateIdentity(context.Background(), "Bearer raw-token", boundaryService)
				if !errors.Is(err, auth.ErrInvalidToken) {
					t.Fatalf("got %v, want ErrInvalidToken", err)
				}
				if principal.Subject != "" || principal.TokenID != "" || principal.Service != "" || principal.Repository != "" || len(principal.Actions) != 0 {
					t.Fatalf("typed-nil verifier must return a data-free principal, got %+v", principal)
				}
			})
		}
	})
}

// TestAuthenticateIdentityVerifiedPrincipal exercises the full identity path:
// login and repository tokens both establish identity but grant nothing, and
// credentials defects land in the invalid category.
func TestAuthenticateIdentityVerifiedPrincipal(t *testing.T) {
	t.Parallel()
	p := newBoundaryPair(t)

	login, err := p.issuer.IssueLogin("user:alice", boundaryService, time.Hour)
	if err != nil {
		t.Fatalf("issue login: %v", err)
	}

	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"login token", login},
		{"repository token", p.issue(t, "user:alice", boundaryService, boundaryRepo, []auth.Action{auth.ActionPull, auth.ActionPush}, time.Hour)},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			principal, err := p.authn.AuthenticateIdentity(context.Background(), "Bearer "+tc.raw, boundaryService)
			if err != nil {
				t.Fatalf("authenticate identity: %v", err)
			}
			if principal.Subject != "user:alice" || principal.Service != boundaryService || principal.TokenID == "" {
				t.Fatalf("unexpected principal: %+v", principal)
			}
			if principal.Repository != "" || len(principal.Actions) != 0 {
				t.Fatalf("identity must grant nothing: %+v", principal)
			}
		})
	}

	t.Run("invalid credentials", func(t *testing.T) {
		t.Parallel()
		expired := p.issue(t, "user:alice", boundaryService, boundaryRepo, []auth.Action{auth.ActionPull}, -time.Hour)
		for _, tc := range []struct {
			name    string
			header  string
			service string
		}{
			{"wrong service", "Bearer " + login, "other-host.example.test"},
			{"non-jwt garbage", "Bearer not-a-jwt-at-all", boundaryService},
			{"expired", "Bearer " + expired, boundaryService},
		} {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				if _, err := p.authn.AuthenticateIdentity(context.Background(), tc.header, tc.service); !errors.Is(err, auth.ErrInvalidToken) {
					t.Fatalf("%s: got %v, want ErrInvalidToken", tc.name, err)
				}
			})
		}
	})
}

// TestAuthenticateIdentityMultiServiceAllowlist pins that identity resolution
// honors the exact-host allowlist before any token parsing.
func TestAuthenticateIdentityMultiServiceAllowlist(t *testing.T) {
	t.Parallel()
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	issuer, err := auth.NewRegistryTokenIssuer(priv, auth.RegistryIssuer, boundaryKeyID)
	if err != nil {
		t.Fatalf("new issuer: %v", err)
	}
	verifier, err := auth.NewMultiServiceVerifier(memKeySet{boundaryKeyID: pub}, auth.RegistryIssuer, []string{boundaryService, "bob.uncloud-registry.com"})
	if err != nil {
		t.Fatalf("new verifier: %v", err)
	}
	a := BearerAuthenticator{Tokens: verifier}

	login, err := issuer.IssueLogin("user:alice", boundaryService, time.Hour)
	if err != nil {
		t.Fatalf("issue login: %v", err)
	}
	if _, err := a.AuthenticateIdentity(context.Background(), "Bearer "+login, boundaryService); err != nil {
		t.Fatalf("allowed host: %v", err)
	}
	if _, err := a.AuthenticateIdentity(context.Background(), "Bearer "+login, "not-listed.example.test"); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("unlisted host must fail closed, got %v", err)
	}
}
