package auth

import (
	"errors"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v4"
)

// identityBase returns a fully valid identity-only registry claim set (empty
// access) that individual cases mutate to exercise one defect at a time.
func identityBase() RegistryClaims {
	return RegistryClaims{
		TokenType: RegistryTokenType,
		Service:   testService,
		Access:    []RegistryAccess{},
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   testSubject,
			Issuer:    testIssuer,
			Audience:  jwt.ClaimStrings{testService},
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
			IssuedAt:  jwt.NewNumericDate(time.Now()),
			ID:        "jti",
		},
	}
}

// TestRegistryTokenVerifierVerifyIdentity pins that identity-only verification
// establishes subject/token id/service for both login and repository tokens
// without granting any repository operation.
func TestRegistryTokenVerifierVerifyIdentity(t *testing.T) {
	t.Parallel()
	p := newTestRegistryPair(t)

	t.Run("login token", func(t *testing.T) {
		t.Parallel()
		raw, err := p.issuer.IssueLogin(testSubject, testService, time.Hour)
		if err != nil {
			t.Fatalf("issue login: %v", err)
		}
		principal, err := p.verifier.VerifyIdentity(raw, testService)
		if err != nil {
			t.Fatalf("verify identity: %v", err)
		}
		if principal.Subject != testSubject || principal.Service != testService || principal.TokenID == "" {
			t.Fatalf("unexpected identity principal: %+v", principal)
		}
		if principal.Repository != "" || len(principal.Actions) != 0 {
			t.Fatalf("identity must not grant a repository operation: %+v", principal)
		}
	})

	t.Run("repository token grants no operation", func(t *testing.T) {
		t.Parallel()
		raw := p.issue(testSubject, testService, testRepo, []Action{ActionPull, ActionPush}, time.Hour)
		principal, err := p.verifier.VerifyIdentity(raw, testService)
		if err != nil {
			t.Fatalf("verify identity: %v", err)
		}
		if principal.Subject != testSubject || principal.Service != testService || principal.TokenID == "" {
			t.Fatalf("unexpected identity principal: %+v", principal)
		}
		if principal.Repository != "" || len(principal.Actions) != 0 {
			t.Fatalf("identity must not grant a repository operation: %+v", principal)
		}
	})

	t.Run("wrong service rejected", func(t *testing.T) {
		t.Parallel()
		raw, err := p.issuer.IssueLogin(testSubject, testService, time.Hour)
		if err != nil {
			t.Fatalf("issue login: %v", err)
		}
		if _, err := p.verifier.VerifyIdentity(raw, "other.example.test"); err == nil {
			t.Fatal("expected request-side service mismatch to be rejected")
		}
		wrong, err := p.issuer.IssueLogin(testSubject, "other.example.test", time.Hour)
		if err != nil {
			t.Fatalf("issue login: %v", err)
		}
		if _, err := p.verifier.VerifyIdentity(wrong, testService); err == nil {
			t.Fatal("expected token-side service mismatch to be rejected")
		}
	})

	t.Run("structural defects rejected", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name   string
			mutate func(*RegistryClaims)
		}{
			{"missing typ", func(c *RegistryClaims) { c.TokenType = "" }},
			{"wrong typ", func(c *RegistryClaims) { c.TokenType = "session" }},
			{"missing subject", func(c *RegistryClaims) { c.Subject = "" }},
			{"missing jti", func(c *RegistryClaims) { c.ID = "" }},
			{"missing expiry", func(c *RegistryClaims) { c.ExpiresAt = nil }},
			{"expired", func(c *RegistryClaims) { c.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-time.Hour)) }},
			{"missing issued-at", func(c *RegistryClaims) { c.IssuedAt = nil }},
			{"future issued-at", func(c *RegistryClaims) { c.IssuedAt = jwt.NewNumericDate(time.Now().Add(time.Hour)) }},
			{"missing audience", func(c *RegistryClaims) { c.Audience = nil }},
			{"multiple audiences", func(c *RegistryClaims) {
				c.Audience = jwt.ClaimStrings{testService, "extra-audience"}
			}},
			{"wrong issuer", func(c *RegistryClaims) { c.Issuer = "someone-else" }},
			{"session issuer", func(c *RegistryClaims) { c.Issuer = DefaultSessionIssuer }},
		}
		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				claims := identityBase()
				tc.mutate(&claims)
				if _, err := p.verifier.VerifyIdentity(p.signExact(claims), testService); err == nil {
					t.Fatalf("%s: expected rejection", tc.name)
				}
			})
		}

		if _, err := p.verifier.VerifyIdentity("not-a-jwt-at-all", testService); err == nil {
			t.Fatal("expected malformed token to be rejected")
		}
	})

	t.Run("malformed access rejected", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name   string
			access []RegistryAccess
		}{
			// Absent/null access is NOT a legitimate empty (login) access list:
			// only an encoded `[]` establishes a valid identity credential.
			{"absent access", nil},
			{"unsupported type", []RegistryAccess{{Type: "catalog", Name: testRepo, Actions: []Action{ActionPull}}}},
			{"empty repository name", []RegistryAccess{{Type: accessTypeRepo, Name: "", Actions: []Action{ActionPull}}}},
			{"unknown action", []RegistryAccess{{Type: accessTypeRepo, Name: testRepo, Actions: []Action{"delete"}}}},
			{"duplicate action", []RegistryAccess{{Type: accessTypeRepo, Name: testRepo, Actions: []Action{ActionPull, ActionPull}}}},
			// A repository entry that grants no action is malformed, whether the
			// empty list is encoded as `[]` or `null`.
			{"zero actions entry", []RegistryAccess{{Type: accessTypeRepo, Name: testRepo, Actions: []Action{}}}},
			{"null actions entry", []RegistryAccess{{Type: accessTypeRepo, Name: testRepo, Actions: nil}}},
			{"duplicate repository", []RegistryAccess{
				{Type: accessTypeRepo, Name: testRepo, Actions: []Action{ActionPull}},
				{Type: accessTypeRepo, Name: testRepo, Actions: []Action{ActionPush}},
			}},
		}
		for _, tc := range cases {
			tc := tc
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				claims := identityBase()
				claims.Access = tc.access
				if _, err := p.verifier.VerifyIdentity(p.signExact(claims), testService); err == nil {
					t.Fatalf("%s: expected rejection", tc.name)
				}
			})
		}
	})
}

// TestMultiServiceVerifierVerifyIdentity pins that identity-only verification
// honors the exact-host allowlist before any token parsing.
func TestMultiServiceVerifierVerifyIdentity(t *testing.T) {
	t.Parallel()
	_, issuer, verifier := newMultiTestPair(t)

	raw, err := issuer.IssueLogin("user:alice", multiHostA, time.Hour)
	if err != nil {
		t.Fatalf("issue login: %v", err)
	}

	principal, err := verifier.VerifyIdentity(raw, multiHostA)
	if err != nil {
		t.Fatalf("verify identity: %v", err)
	}
	if principal.Subject == "" || principal.Service != multiHostA {
		t.Fatalf("unexpected identity principal: %+v", principal)
	}

	if _, err := verifier.VerifyIdentity(raw, "not-allowed.example.test"); !errors.Is(err, ErrServiceNotAllowed) {
		t.Fatalf("expected ErrServiceNotAllowed, got %v", err)
	}
}
