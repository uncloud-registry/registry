package controlplane

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/spec"
)

// rolePolicyWorld is a real SQLite-backed fixture for the Task 4.7 role and
// policy-publication behavior: a ready registry with a working transactional
// outbox publisher and a reconciler that can publish policy updates.
type rolePolicyWorld struct {
	store    *Store
	service  *Service
	uploader *memoryUploader
	feeds    *MemoryRegistryFeedStore
	registry Registry
	ownerID  int64
	pubKeys  map[string]ed25519.PublicKey
}

func newRolePolicyWorld(t *testing.T) *rolePolicyWorld {
	t.Helper()
	ctx := context.Background()
	dsn := fmt.Sprintf("file:rolepolicy_%s?mode=memory&cache=shared", sanitizeDSN(t.Name()))
	store, err := OpenSQLite(dsn)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	registryTokens, pubKeys := newTestRegistryPair(t)
	uploader := &memoryUploader{refs: map[string][]byte{}}
	feeds := &MemoryRegistryFeedStore{Feeds: map[string]string{}}
	service := &Service{
		Store:          store,
		Tokens:         newTestSessionManager(t),
		RegistryTokens: registryTokens,
		RegistryDomain: "uncloud-registry.com",
		FeedKeys:       newTestFeedKeyCipher(t),
		Publisher: &Publisher{
			Documents:   uploader,
			Feeds:       feeds,
			FeedsReader: feeds,
		},
	}
	owner, _, err := service.RegisterUser(ctx, "owner@example.com", "password123")
	if err != nil {
		t.Fatalf("register owner: %v", err)
	}
	created := seedPublishingRegistry(t, store, service, owner.ID, "acme", "acme.eth", true, "batch-1")
	w := &rolePolicyWorld{store: store, service: service, uploader: uploader, feeds: feeds, registry: created.Registry, ownerID: owner.ID, pubKeys: pubKeys}
	w.reconcile(t)
	reg := w.reloadRegistry(t)
	if reg.ProvisioningState != ProvisioningStateReady {
		t.Fatalf("fixture registry must reach ready, got %q", reg.ProvisioningState)
	}
	w.registry = reg
	return w
}

func sanitizeDSN(name string) string {
	out := make([]rune, 0, len(name))
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			out = append(out, r)
		}
	}
	return string(out)
}

func (w *rolePolicyWorld) reconcile(t *testing.T) {
	t.Helper()
	rec, err := w.service.NewReconciler()
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}
	if err := rec.RunOnce(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
}

// reconcileAt runs one reconciler pass at a deterministic clock so tests can
// step past the retry backoff of a previously failed job.
func (w *rolePolicyWorld) reconcileAt(t *testing.T, now time.Time) {
	t.Helper()
	rec, err := w.service.NewReconciler()
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}
	rec.now = func() time.Time { return now }
	if err := rec.RunOnce(context.Background()); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
}

func (w *rolePolicyWorld) register(t *testing.T, email string) User {
	t.Helper()
	user, _, err := w.service.RegisterUser(context.Background(), email, "password123")
	if err != nil {
		t.Fatalf("register %s: %v", email, err)
	}
	return user
}

// addMember adds a user through the production invite/accept path and then
// reconciles so the registry's published policy reflects the new membership.
func (w *rolePolicyWorld) addMember(t *testing.T, email, role string) User {
	t.Helper()
	ctx := context.Background()
	user := w.register(t, email)
	_, token, err := w.service.CreateInvite(ctx, w.registry.ID, w.ownerID, email, true, true)
	if err != nil {
		t.Fatalf("create invite for %s: %v", email, err)
	}
	if _, err := w.service.AcceptInvite(ctx, token, user.ID); err != nil {
		t.Fatalf("accept invite for %s: %v", email, err)
	}
	if role != RoleWriter {
		if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, user.ID, role); err != nil {
			t.Fatalf("set role %s for %s: %v", role, email, err)
		}
	}
	w.reconcile(t)
	return user
}

func (w *rolePolicyWorld) membership(t *testing.T, userID int64) Membership {
	t.Helper()
	m, err := w.store.FindMembership(context.Background(), w.registry.ID, userID)
	if err != nil {
		t.Fatalf("find membership %d: %v", userID, err)
	}
	return m
}

func (w *rolePolicyWorld) reloadRegistry(t *testing.T) Registry {
	t.Helper()
	reg, err := w.store.FindRegistryByID(context.Background(), w.registry.ID)
	if err != nil {
		t.Fatalf("re-read registry: %v", err)
	}
	return reg
}

func (w *rolePolicyWorld) publishedAuthPolicy(t *testing.T) spec.AuthPolicyDocument {
	t.Helper()
	feed := authPolicyFeedRef(w.registry)
	ref := w.feeds.Feeds[feed]
	if ref == "" {
		t.Fatalf("no auth policy feed published for %s", feed)
	}
	data, err := w.uploader.Get(context.Background(), ref)
	if err != nil {
		t.Fatalf("read auth policy object: %v", err)
	}
	doc, err := spec.DecodeAuthPolicyDocument(data)
	if err != nil {
		t.Fatalf("decode auth policy: %v", err)
	}
	return doc
}

func containsActor(actors []string, want string) bool {
	for _, a := range actors {
		if a == want {
			return true
		}
	}
	return false
}

// TestPolicyActorsStableUserIDOrder pins that pull/push actor lists are derived
// from memberships in stable user-ID order and that anonymous pull is the exact
// auth.AnonymousSubject prepended to pull only.
func TestPolicyActorsStableUserIDOrder(t *testing.T) {
	memberships := []Membership{
		{UserID: 3, Role: RoleWriter},
		{UserID: 1, Role: RoleAdmin},
		{UserID: 2, Role: RoleReader},
	}
	pull, push := PolicyActors(memberships, true)
	wantPull := []string{auth.AnonymousSubject, "user:1", "user:2", "user:3"}
	wantPush := []string{"user:1", "user:3"}
	if len(pull) != len(wantPull) {
		t.Fatalf("pull actors = %v, want %v", pull, wantPull)
	}
	for i := range wantPull {
		if pull[i] != wantPull[i] {
			t.Fatalf("pull actors = %v, want %v", pull, wantPull)
		}
	}
	if len(push) != len(wantPush) {
		t.Fatalf("push actors = %v, want %v", push, wantPush)
	}
	for i := range wantPush {
		if push[i] != wantPush[i] {
			t.Fatalf("push actors = %v, want %v", push, wantPush)
		}
	}

	// anonymousPull false: anonymous is never emitted.
	pullNoAnon, _ := PolicyActors(memberships, false)
	if containsActor(pullNoAnon, auth.AnonymousSubject) {
		t.Fatalf("anonymous must not be emitted when anonymous pull is off: %v", pullNoAnon)
	}
}

// TestCapabilityMatrixAllRolesAndNonMember pins the complete service
// authorization matrix: the four canonical roles map to exact capabilities and
// a non-member has none. Capabilities are the ONLY service authorization source.
func TestCapabilityMatrixAllRolesAndNonMember(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	matrix := map[string]Capabilities{
		RoleAdmin:      {CanPull: true, CanPush: true, CanCreateRepo: true, CanManageMembers: true, CanTopUp: true},
		RoleMaintainer: {CanPull: true, CanPush: true, CanCreateRepo: true},
		RoleWriter:     {CanPull: true, CanPush: true},
		RoleReader:     {CanPull: true},
	}
	caps := []Capability{CapPull, CapPush, CapCreateRepo, CapManageMembers, CapTopUp}

	for role, want := range matrix {
		user := w.addMember(t, role+"@example.com", role)
		got, err := w.service.RegistryCapabilities(ctx, user.ID, w.registry.ID)
		if err != nil {
			t.Fatalf("capabilities for %s: %v", role, err)
		}
		if got != want {
			t.Fatalf("capabilities for %s = %+v, want %+v", role, got, want)
		}
		for _, cap := range caps {
			ok, err := w.service.AuthorizeCapability(ctx, user.ID, w.registry.ID, cap)
			if err != nil {
				t.Fatalf("authorize %s/%v: %v", role, cap, err)
			}
			if ok != want.Has(cap) {
				t.Fatalf("authorize %s/%v = %v, want %v", role, cap, ok, want.Has(cap))
			}
		}
	}

	// Non-member: zero capabilities, every check false, no error.
	stranger := w.register(t, "stranger@example.com")
	got, err := w.service.RegistryCapabilities(ctx, stranger.ID, w.registry.ID)
	if err != nil {
		t.Fatalf("non-member capabilities: %v", err)
	}
	if got != (Capabilities{}) {
		t.Fatalf("non-member capabilities = %+v, want zero", got)
	}
	for _, cap := range caps {
		ok, err := w.service.AuthorizeCapability(ctx, stranger.ID, w.registry.ID, cap)
		if err != nil {
			t.Fatalf("non-member authorize %v: %v", cap, err)
		}
		if ok {
			t.Fatalf("non-member must not hold capability %v", cap)
		}
	}
}

// TestOwnerIsImmutableAdmin proves the owner membership is an admin, cannot be
// demoted, and cannot be removed by anyone (including the owner).
func TestOwnerIsImmutableAdmin(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	ownerMembership := w.membership(t, w.ownerID)
	if ownerMembership.Role != RoleAdmin {
		t.Fatalf("owner role = %q, want admin", ownerMembership.Role)
	}
	if caps, _ := CapabilitiesForRole(ownerMembership.Role); !caps.CanManageMembers {
		t.Fatal("owner admin must be able to manage members")
	}

	for _, role := range []string{RoleMaintainer, RoleWriter, RoleReader} {
		if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, w.ownerID, role); !errors.Is(err, errOwnerMembershipImmutable) {
			t.Fatalf("demote owner to %s = %v, want errOwnerMembershipImmutable", role, err)
		}
	}
	if err := w.service.RemoveMember(ctx, w.ownerID, w.registry.ID, w.ownerID); !errors.Is(err, errOwnerMembershipImmutable) {
		t.Fatalf("remove owner = %v, want errOwnerMembershipImmutable", err)
	}
	if got := w.membership(t, w.ownerID); got.Role != RoleAdmin {
		t.Fatalf("owner role changed to %q", got.Role)
	}
}

// TestAdminManagesOnlyNonOwnerMembers proves another admin may manage non-owner
// members but never the owner, and a non-admin member may manage nobody.
func TestAdminManagesOnlyNonOwnerMembers(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	carol := w.addMember(t, "carol@example.com", RoleAdmin)
	bob := w.addMember(t, "bob@example.com", RoleWriter)

	// Carol (admin) demotes Bob (non-owner): allowed.
	if _, err := w.service.UpdateMemberRole(ctx, carol.ID, w.registry.ID, bob.ID, RoleReader); err != nil {
		t.Fatalf("admin must manage a non-owner member: %v", err)
	}
	if got := w.membership(t, bob.ID); got.Role != RoleReader {
		t.Fatalf("bob role = %q, want reader", got.Role)
	}

	// Carol cannot demote or remove the owner.
	if _, err := w.service.UpdateMemberRole(ctx, carol.ID, w.registry.ID, w.ownerID, RoleReader); !errors.Is(err, errOwnerMembershipImmutable) {
		t.Fatalf("admin demoting owner = %v, want errOwnerMembershipImmutable", err)
	}
	if err := w.service.RemoveMember(ctx, carol.ID, w.registry.ID, w.ownerID); !errors.Is(err, errOwnerMembershipImmutable) {
		t.Fatalf("admin removing owner = %v, want errOwnerMembershipImmutable", err)
	}

	// Bob (reader) may not manage anyone.
	if _, err := w.service.UpdateMemberRole(ctx, bob.ID, w.registry.ID, carol.ID, RoleReader); !errors.Is(err, errMemberManagementForbidden) {
		t.Fatalf("reader managing a member = %v, want errMemberManagementForbidden", err)
	}
	if err := w.service.RemoveMember(ctx, bob.ID, w.registry.ID, carol.ID); !errors.Is(err, errMemberManagementForbidden) {
		t.Fatalf("reader removing a member = %v, want errMemberManagementForbidden", err)
	}

	// Unknown role is rejected.
	if _, err := w.service.UpdateMemberRole(ctx, carol.ID, w.registry.ID, bob.ID, "root"); !errors.Is(err, errInvalidRole) {
		t.Fatalf("unknown role = %v, want errInvalidRole", err)
	}
}

// TestIssueRegistryTokenUsesUserSubject proves every registry token subject is
// exactly user:<id>, including after a role change; the policy document, not
// the token, carries the authorization.
func TestIssueRegistryTokenUsesUserSubject(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	bob := w.addMember(t, "bob@example.com", RoleWriter)
	token, err := w.service.IssueRegistryToken(ctx, w.registry.Host, "repository:backend/api:push", "bob@example.com", "password123")
	if err != nil {
		t.Fatalf("issue writer token: %v", err)
	}
	verifier := auth.NewRegistryTokenVerifier(staticTestKeySet(w.pubKeys), auth.RegistryIssuer, w.registry.Host)
	principal, err := verifier.Verify(token, w.registry.Host, "backend/api", auth.ActionPush)
	if err != nil {
		t.Fatalf("verify writer token: %v", err)
	}
	want := ActorForUserID(bob.ID)
	if principal.Subject != want {
		t.Fatalf("writer token subject = %q, want %q", principal.Subject, want)
	}

	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); err != nil {
		t.Fatalf("demote bob: %v", err)
	}
	pullToken, err := w.service.IssueRegistryToken(ctx, w.registry.Host, "repository:backend/api:pull", "bob@example.com", "password123")
	if err != nil {
		t.Fatalf("issue pull token: %v", err)
	}
	principal, err = verifier.Verify(pullToken, w.registry.Host, "backend/api", auth.ActionPull)
	if err != nil {
		t.Fatalf("verify pull token: %v", err)
	}
	if principal.Subject != want {
		t.Fatalf("pull token subject = %q, want %q", principal.Subject, want)
	}
}

// TestMembershipWriteEnqueuesCoalescedPolicyWithoutInlinePublish proves a role
// change never publishes inline: it enqueues exactly one auth and one stamp
// policy job transactionally and marks the registry policy pending.
func TestMembershipWriteEnqueuesCoalescedPolicyWithoutInlinePublish(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	bob := w.addMember(t, "bob@example.com", RoleWriter)
	carol := w.addMember(t, "carol@example.com", RoleWriter)
	w.reconcile(t)

	putsBefore := w.uploader.order
	feedsBefore := len(w.feeds.Feeds)

	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); err != nil {
		t.Fatalf("demote bob: %v", err)
	}
	if w.uploader.order != putsBefore {
		t.Fatalf("role change must not publish inline: uploads went from %d to %d", putsBefore, w.uploader.order)
	}
	if len(w.feeds.Feeds) != feedsBefore {
		t.Fatalf("role change must not update feeds inline: %d -> %d", feedsBefore, len(w.feeds.Feeds))
	}

	reg := w.reloadRegistry(t)
	if !reg.PolicyPending {
		t.Fatal("policy_pending must be set after a membership role change")
	}

	assertPendingJobs(t, w, []int64{bob.ID, carol.ID})

	// A second change coalesces into the SAME two job rows.
	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, carol.ID, RoleReader); err != nil {
		t.Fatalf("demote carol: %v", err)
	}
	assertPendingJobs(t, w, []int64{bob.ID, carol.ID})
}

// assertPendingJobs asserts exactly one pending auth and one pending stamp job
// whose payloads list the given users as pull actors (plus anonymous) and keep
// the canonical stamp batch.
func assertPendingJobs(t *testing.T, w *rolePolicyWorld, memberIDs []int64) {
	t.Helper()
	ctx := context.Background()
	for _, kind := range []string{PublicationKindAuth, PublicationKindStamp} {
		var count int
		if err := w.store.DB.QueryRowContext(ctx, `select count(*) from registry_publication_jobs where registry_id = ? and kind = ?`, w.registry.ID, kind).Scan(&count); err != nil {
			t.Fatalf("count %s jobs: %v", kind, err)
		}
		if count != 1 {
			t.Fatalf("expected exactly one %s job row, got %d", kind, count)
		}
		var state string
		var payload []byte
		if err := w.store.DB.QueryRowContext(ctx, `select state, payload_json from registry_publication_jobs where registry_id = ? and kind = ?`, w.registry.ID, kind).Scan(&state, &payload); err != nil {
			t.Fatalf("read %s job: %v", kind, err)
		}
		if state != PublicationStatePending {
			t.Fatalf("%s job state = %q, want pending", kind, state)
		}
		if kind == PublicationKindAuth {
			var doc spec.AuthPolicyDocument
			if err := json.Unmarshal(payload, &doc); err != nil {
				t.Fatalf("decode auth payload: %v", err)
			}
			if doc.DefaultRepo == nil {
				t.Fatal("auth payload missing default repo")
			}
			if !containsActor(doc.DefaultRepo.Pull, auth.AnonymousSubject) {
				t.Fatalf("auth pull actors must include anonymous: %v", doc.DefaultRepo.Pull)
			}
			for _, id := range memberIDs {
				if !containsActor(doc.DefaultRepo.Pull, ActorForUserID(id)) {
					t.Fatalf("auth pull actors missing user:%d: %v", id, doc.DefaultRepo.Pull)
				}
			}
		} else {
			var doc spec.StampPolicyDocument
			if err := json.Unmarshal(payload, &doc); err != nil {
				t.Fatalf("decode stamp payload: %v", err)
			}
			if doc.DefaultPolicy.BatchID != w.registry.DefaultStampBatchID {
				t.Fatalf("stamp batch = %q, want %q", doc.DefaultPolicy.BatchID, w.registry.DefaultStampBatchID)
			}
		}
	}
}

// TestPolicyPendingUntilBothJobsVerified proves policy_pending stays true until
// BOTH the auth and stamp policy jobs are verified, then clears.
func TestPolicyPendingUntilBothJobsVerified(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	bob := w.addMember(t, "bob@example.com", RoleWriter)
	w.reconcile(t)
	if reg := w.reloadRegistry(t); reg.PolicyPending {
		t.Fatal("precondition: policy must be current after reconciliation")
	}

	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); err != nil {
		t.Fatalf("demote bob: %v", err)
	}
	if !w.reloadRegistry(t).PolicyPending {
		t.Fatal("policy_pending must be true while jobs are outstanding")
	}

	w.reconcile(t)
	if w.reloadRegistry(t).PolicyPending {
		t.Fatal("policy_pending must clear once both policy jobs are verified")
	}
	doc := w.publishedAuthPolicy(t)
	if containsActor(doc.DefaultRepo.Push, ActorForUserID(bob.ID)) {
		t.Fatalf("demoted user must not be a push actor in the published policy: %v", doc.DefaultRepo.Push)
	}
}

// TestPublicationFailurePreservesRoleAndRetries proves a publication failure
// leaves the database role changed, keeps policy_pending true, and retries
// through the outbox until it lands.
func TestPublicationFailurePreservesRoleAndRetries(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	bob := w.addMember(t, "bob@example.com", RoleWriter)
	w.reconcile(t)

	w.uploader.failPut = true
	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); err != nil {
		t.Fatalf("demote bob: %v", err)
	}
	if got := w.membership(t, bob.ID); got.Role != RoleReader {
		t.Fatalf("database role must change even when publication fails, got %q", got.Role)
	}
	w.reconcile(t)
	if !w.reloadRegistry(t).PolicyPending {
		t.Fatal("policy_pending must remain true after a publication failure")
	}
	var attempts int
	var state string
	if err := w.store.DB.QueryRowContext(ctx, `select attempts, state from registry_publication_jobs where registry_id = ? and kind = 'auth'`, w.registry.ID).Scan(&attempts, &state); err != nil {
		t.Fatalf("read auth job: %v", err)
	}
	if state != PublicationStatePending || attempts == 0 {
		t.Fatalf("failed publication must be retryable: state=%q attempts=%d", state, attempts)
	}

	w.uploader.failPut = false
	w.reconcileAt(t, time.Now().UTC().Add(time.Hour))
	if w.reloadRegistry(t).PolicyPending {
		t.Fatal("policy_pending must clear after the retry lands")
	}
	doc := w.publishedAuthPolicy(t)
	if containsActor(doc.DefaultRepo.Push, ActorForUserID(bob.ID)) {
		t.Fatalf("demoted user must be denied after the replacement lands: %v", doc.DefaultRepo.Push)
	}
}

// TestRemovedUserDeniedAfterPolicyLands proves the previous verified policy
// remains authoritative until the replacement lands, and the removed/demoted
// user is denied afterward.
func TestRemovedUserDeniedAfterPolicyLands(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	bob := w.addMember(t, "bob@example.com", RoleWriter)
	w.reconcile(t)

	before := w.publishedAuthPolicy(t)
	if !containsActor(before.DefaultRepo.Push, ActorForUserID(bob.ID)) {
		t.Fatalf("precondition: bob must be a published push actor: %v", before.DefaultRepo.Push)
	}

	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); err != nil {
		t.Fatalf("demote bob: %v", err)
	}
	// Before the replacement lands the OLD policy is still authoritative.
	during := w.publishedAuthPolicy(t)
	if !containsActor(during.DefaultRepo.Push, ActorForUserID(bob.ID)) {
		t.Fatalf("old policy must remain authoritative before verification: %v", during.DefaultRepo.Push)
	}

	w.reconcile(t)
	after := w.publishedAuthPolicy(t)
	if containsActor(after.DefaultRepo.Push, ActorForUserID(bob.ID)) {
		t.Fatalf("removed/demoted user must be denied after the replacement lands: %v", after.DefaultRepo.Push)
	}
}
