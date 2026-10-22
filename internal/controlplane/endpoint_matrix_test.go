package controlplane

import (
	"context"
	"errors"
	"testing"

	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/policy"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// readFunc adapts an ObjectStore-style Get to the policy resolver's
// resolve.Reader, so the production authorizers run against the EXACT policy
// documents the outbox published.
type readFunc func(ctx context.Context, ref string) ([]byte, error)

func (f readFunc) Read(ctx context.Context, ref string) ([]byte, error) { return f(ctx, ref) }

// storageDenied reports whether a storage service method refused the caller for
// authorization reasons. A non-member is indistinguishable from a missing
// registry/membership (the service never enumerates), so NotFound is a denial
// too.
func storageDenied(err error) bool {
	return errors.Is(err, ErrStorageForbidden) || errors.Is(err, ErrStorageNotFound)
}

// TestProductionServiceMethodMatrix exercises the PRODUCTION service methods for
// token, repository, top-up, settings, members, and invites across
// owner/admin/maintainer/writer/reader/non-member. It asserts the real service
// behavior (not a capability helper), proving every role-gated path funnels
// through the capability primitive.
func TestProductionServiceMethodMatrix(t *testing.T) {
	type into struct {
		email string
		role  string // "" => non-member
	}
	cases := []struct {
		name      string
		actor     into
		settings  bool
		members   bool
		repos     bool
		topUp     bool
		tokenPull bool
		tokenPush bool
	}{
		{"owner", into{"owner@example.com", RoleAdmin}, true, true, true, true, true, true},
		{"admin", into{"admin@example.com", RoleAdmin}, true, true, true, true, true, true},
		{"maintainer", into{"maintainer@example.com", RoleMaintainer}, false, false, true, false, true, true},
		{"writer", into{"writer@example.com", RoleWriter}, false, false, false, false, true, true},
		{"reader", into{"reader@example.com", RoleReader}, false, false, false, false, true, false},
		{"non-member", into{"stranger@example.com", ""}, false, false, false, false, false, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := newRolePolicyWorld(t)
			ctx := context.Background()
			target := w.addMember(t, "target@example.com", RoleWriter)

			actorID := w.ownerID
			if tc.actor.email != "owner@example.com" {
				if tc.actor.role == "" {
					actorID = w.register(t, tc.actor.email).ID
				} else {
					actorID = w.addMember(t, tc.actor.email, tc.actor.role).ID
				}
			}

			// Settings (CapManageSettings).
			_, settingsErr := w.service.UpdateRegistrySettings(ctx, actorID, w.registry.ID, true, w.registry.DefaultStampBatchID)
			if got := settingsErr == nil; got != tc.settings {
				t.Fatalf("settings allowed = %v, want %v (err %v)", got, tc.settings, settingsErr)
			}

			// Members (CapManageMembers): role change of a non-owner target.
			_, roleErr := w.service.UpdateMemberRole(ctx, actorID, w.registry.ID, target.ID, RoleReader)
			if got := roleErr == nil; got != tc.members {
				t.Fatalf("members allowed = %v, want %v (err %v)", got, tc.members, roleErr)
			}
			// Invites (CapManageMembers).
			_, _, inviteErr := w.service.CreateInvite(ctx, w.registry.ID, actorID, "invitee@example.com", true, true)
			if got := inviteErr == nil; got != tc.members {
				t.Fatalf("invite allowed = %v, want %v (err %v)", got, tc.members, inviteErr)
			}

			// Repository creation (CapManageRepositories).
			_, repoErr := w.service.CreateRepository(ctx, actorID, w.registry.ID, RepositoryCreateRequest{Name: "app", Mode: "management"})
			if tc.repos {
				if storageDenied(repoErr) {
					t.Fatalf("an authorized role must pass the repository capability gate, got %v", repoErr)
				}
			} else if !storageDenied(repoErr) {
				t.Fatalf("an unauthorized role must be denied repository creation, got %v", repoErr)
			}

			// Top-up quote (CapManageStorage).
			_, topUpErr := w.service.GetTopUpQuote(ctx, actorID, w.registry.ID, w.registry.DefaultStampBatchID, 1)
			if tc.topUp {
				if storageDenied(topUpErr) {
					t.Fatalf("an authorized role must pass the top-up capability gate, got %v", topUpErr)
				}
			} else if !storageDenied(topUpErr) {
				t.Fatalf("an unauthorized role must be denied top-up, got %v", topUpErr)
			}

			// Registry tokens: subject + scope.
			_, pullErr := w.service.IssueRegistryToken(ctx, w.registry.Host, "repository:backend/api:pull", tc.actor.email, "password123")
			if got := pullErr == nil; got != tc.tokenPull {
				t.Fatalf("token pull allowed = %v, want %v (err %v)", got, tc.tokenPull, pullErr)
			}
			_, pushErr := w.service.IssueRegistryToken(ctx, w.registry.Host, "repository:backend/api:push", tc.actor.email, "password123")
			if got := pushErr == nil; got != tc.tokenPush {
				t.Fatalf("token push allowed = %v, want %v (err %v)", got, tc.tokenPush, pushErr)
			}
		})
	}
}

// TestRealTokenAuthorizerBeforeAndAfterPolicyLanding issues a REAL registry
// token for a writer and runs the PRODUCTION push authorizer against the
// published policy documents. The old token authorizes a push until the
// replacement policy is verified, then the production authorizer denies it —
// the token subject never changes; only the published policy moves.
func TestRealTokenAuthorizerBeforeAndAfterPolicyLanding(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	bob := w.addMember(t, "bob@example.com", RoleWriter)
	w.reconcile(t)

	// A real token for bob (verified subject user:<id>).
	token, err := w.service.IssueRegistryToken(ctx, w.registry.Host, "repository:backend/api:push", "bob@example.com", "password123")
	if err != nil {
		t.Fatalf("issue bob push token: %v", err)
	}
	verifier := auth.NewRegistryTokenVerifier(staticTestKeySet(w.pubKeys), auth.RegistryIssuer, w.registry.Host)
	principal, err := verifier.Verify(token, w.registry.Host, "backend/api", auth.ActionPush)
	if err != nil {
		t.Fatalf("verify bob push token: %v", err)
	}
	if principal.Subject != ActorForUserID(bob.ID) {
		t.Fatalf("token subject = %q, want %q", principal.Subject, ActorForUserID(bob.ID))
	}

	registryIdentity := resolve.RegistryIdentity{Host: w.registry.Host, Owner: w.registry.FeedOwnerAddress}
	push := policy.PushAuthorizer{
		AuthPolicies:  policy.AuthPolicyResolver{Docs: readFunc(w.uploader.Get), Feeds: w.feeds},
		StampPolicies: policy.StampPolicyResolver{Docs: readFunc(w.uploader.Get), Feeds: w.feeds},
	}

	batchID, ok, err := push.Authorize(ctx, registryIdentity, "backend/api", principal)
	if err != nil || !ok {
		t.Fatalf("bob must be authorized to push under the verified policy (batch=%q ok=%v err=%v)", batchID, ok, err)
	}

	// Demote bob: the DB role changes immediately, the replacement policy is
	// only enqueued — the previous policy stays authoritative.
	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); err != nil {
		t.Fatalf("demote bob: %v", err)
	}
	if _, ok, err := push.Authorize(ctx, registryIdentity, "backend/api", principal); err != nil || !ok {
		t.Fatalf("old policy must remain authoritative before verification (ok=%v err=%v)", ok, err)
	}

	// The replacement lands; the SAME token is now denied by the production
	// authorizer.
	w.reconcile(t)
	if _, ok, err := push.Authorize(ctx, registryIdentity, "backend/api", principal); err != nil {
		t.Fatalf("authorize after replacement: %v", err)
	} else if ok {
		t.Fatal("the demoted user must be denied by the production authorizer after the replacement lands")
	}
}
