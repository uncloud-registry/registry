package controlplane

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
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

type blockingPolicyFeedStore struct {
	base    *MemoryRegistryFeedStore
	target  string
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingPolicyFeedStore) UpdateRegistryFeed(ctx context.Context, reg Registry, feed, ref, batchID string, createOnly bool) error {
	if feed == b.target {
		b.once.Do(func() { close(b.entered) })
		select {
		case <-b.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return b.base.UpdateRegistryFeed(ctx, reg, feed, ref, batchID, createOnly)
}

func (b *blockingPolicyFeedStore) ResolveFeed(ctx context.Context, feed string) (string, error) {
	return b.base.ResolveFeed(ctx, feed)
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

// reconcileWithAttempts runs one reconciler pass at a deterministic clock with
// a bounded terminal-attempt rule, so tests can drive a policy job past the
// configured threshold.
func (w *rolePolicyWorld) reconcileWithAttempts(t *testing.T, maxAttempts int, now time.Time) {
	t.Helper()
	rec, err := w.service.NewReconciler()
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}
	rec.MaxAttempts = maxAttempts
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
	caps := []Capability{CapPull, CapPush, CapManageRepositories, CapManageStorage, CapManageMembers, CapManageSettings}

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

// TestAuthenticatedNonMemberUsesAnonymousPath proves authenticated non-members
// are denied token issuance even on a public registry. Only the separate
// unauthenticated path may produce the exact anonymous subject.
func TestAuthenticatedNonMemberUsesAnonymousPath(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	w.register(t, "stranger@example.com")
	verifier := auth.NewRegistryTokenVerifier(staticTestKeySet(w.pubKeys), auth.RegistryIssuer, w.registry.Host)

	if _, err := w.service.IssueRegistryToken(ctx, w.registry.Host, "", "stranger@example.com", "password123"); err == nil {
		t.Fatal("scope-less authenticated non-member login must be denied")
	}
	if _, err := w.service.IssueRegistryToken(ctx, w.registry.Host, "repository:backend/api:pull", "stranger@example.com", "password123"); err == nil {
		t.Fatal("authenticated non-member pull must be denied; public access uses the anonymous path")
	}
	if _, err := w.service.IssueRegistryToken(ctx, w.registry.Host, "repository:backend/api:push", "stranger@example.com", "password123"); err == nil {
		t.Fatal("authenticated non-member push must be denied")
	}

	// The unauthenticated path is the ONLY source of the exact anonymous
	// subject.
	anonToken, err := w.service.IssueAnonymousRegistryToken(ctx, w.registry.Host, "repository:backend/api:pull")
	if err != nil {
		t.Fatalf("anonymous pull issuance: %v", err)
	}
	anonPrincipal, err := verifier.Verify(anonToken, w.registry.Host, "backend/api", auth.ActionPull)
	if err != nil {
		t.Fatalf("verify anonymous token: %v", err)
	}
	if anonPrincipal.Subject != auth.AnonymousSubject {
		t.Fatalf("anonymous subject = %q, want %q", anonPrincipal.Subject, auth.AnonymousSubject)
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

// TestSettingsMutationAndPolicyEnqueueAreOneTransaction proves the settings
// mutation and its required policy jobs commit in ONE transaction: a failure
// after the settings UPDATE but before the enqueue rolls the settings change
// back, so there is never a committed settings change with no outstanding
// policy work.
func TestSettingsMutationAndPolicyEnqueueAreOneTransaction(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	before := w.reloadRegistry(t)
	if !before.AnonymousPull {
		t.Fatal("precondition: fixture registry must start with anonymous pull on")
	}
	if before.DefaultStampBatchID == "" {
		t.Fatal("precondition: fixture registry must start with a management batch")
	}
	batchBefore := before.DefaultStampBatchID

	w.store.settingsEnqueueHook = func() error { return errors.New("injected enqueue failure") }
	if _, err := w.service.UpdateRegistrySettings(ctx, w.ownerID, w.registry.ID, false, "batch-2"); err == nil {
		t.Fatal("expected the injected enqueue failure to surface")
	}
	w.store.settingsEnqueueHook = nil

	after := w.reloadRegistry(t)
	if !after.AnonymousPull || after.DefaultStampBatchID != batchBefore {
		t.Fatalf("settings change must roll back with its enqueue: anonymousPull=%v batch=%q want %q", after.AnonymousPull, after.DefaultStampBatchID, batchBefore)
	}
	if after.PolicyPending {
		t.Fatal("a rolled-back settings change must not leave policy_pending set")
	}
	var pending int
	if err := w.store.DB.QueryRowContext(ctx, `select count(*) from registry_publication_jobs where registry_id = ? and state <> 'succeeded'`, w.registry.ID).Scan(&pending); err != nil {
		t.Fatalf("count non-succeeded jobs: %v", err)
	}
	if pending != 0 {
		t.Fatalf("a rolled-back settings change must not leave outstanding jobs, got %d", pending)
	}

	// A successful change commits settings AND work together.
	if _, err := w.service.UpdateRegistrySettings(ctx, w.ownerID, w.registry.ID, false, "batch-2"); err != nil {
		t.Fatalf("settings change: %v", err)
	}
	after = w.reloadRegistry(t)
	if after.AnonymousPull || after.DefaultStampBatchID == batchBefore || after.DefaultStampBatchID == "" {
		t.Fatalf("settings did not commit: anonymousPull=%v batch=%q (before %q)", after.AnonymousPull, after.DefaultStampBatchID, batchBefore)
	}
	if !after.PolicyPending {
		t.Fatal("a committed settings change must set policy_pending")
	}
	w.reconcile(t)
	if w.reloadRegistry(t).PolicyPending {
		t.Fatal("policy_pending must clear once the settings policy update lands")
	}
	doc := w.publishedAuthPolicy(t)
	if containsActor(doc.DefaultRepo.Pull, auth.AnonymousSubject) {
		t.Fatalf("published auth policy must drop anonymous after anonymous pull is disabled: %v", doc.DefaultRepo.Pull)
	}
}

// TestSettingsEmptyBatchRejected proves a ready registry cannot erase its
// management batch without a verifiable stamp-policy revocation. The settings
// and both previously verified publication rows remain unchanged.
func TestSettingsEmptyBatchRejected(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()
	before := w.reloadRegistry(t)

	if _, err := w.service.UpdateRegistrySettings(ctx, w.ownerID, w.registry.ID, !before.AnonymousPull, ""); !errors.Is(err, errDefaultStampBatchRequired) {
		t.Fatalf("empty-batch service settings change = %v, want errDefaultStampBatchRequired", err)
	}
	if _, err := w.store.UpdateRegistrySettingsAndEnqueuePolicy(ctx, w.registry.ID, !before.AnonymousPull, ""); !errors.Is(err, errDefaultStampBatchRequired) {
		t.Fatalf("empty-batch store settings change = %v, want errDefaultStampBatchRequired", err)
	}
	after := w.reloadRegistry(t)
	if after.AnonymousPull != before.AnonymousPull || after.DefaultStampBatchID != before.DefaultStampBatchID || after.PolicyPending != before.PolicyPending {
		t.Fatalf("rejected settings changed registry: before=%+v after=%+v", before, after)
	}
	for _, kind := range []string{PublicationKindAuth, PublicationKindStamp} {
		var state string
		if err := w.store.DB.QueryRowContext(ctx, `select state from registry_publication_jobs where registry_id = ? and kind = ?`, w.registry.ID, kind).Scan(&state); err != nil {
			t.Fatalf("read %s job: %v", kind, err)
		}
		if state != PublicationStateSucceeded {
			t.Fatalf("%s job state = %q, want unchanged succeeded", kind, state)
		}
	}
}

func TestReadyRegistryWithoutBatchRejectsPolicyMutation(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()
	bob := w.addMember(t, "bob@example.com", RoleWriter)
	w.reconcile(t)

	if _, err := w.store.DB.ExecContext(ctx, `update registries set default_stamp_batch_id = '' where id = ?`, w.registry.ID); err != nil {
		t.Fatalf("craft batch-less ready registry: %v", err)
	}
	if _, err := w.store.DB.ExecContext(ctx, `delete from registry_publication_jobs where registry_id = ? and kind = ?`, w.registry.ID, PublicationKindStamp); err != nil {
		t.Fatalf("craft absent stamp row: %v", err)
	}
	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); !errors.Is(err, errDefaultStampBatchRequired) {
		t.Fatalf("batch-less ready mutation = %v, want errDefaultStampBatchRequired", err)
	}
	membership, err := w.store.FindMembership(ctx, w.registry.ID, bob.ID)
	if err != nil {
		t.Fatalf("reload bob: %v", err)
	}
	if membership.Role != RoleWriter {
		t.Fatalf("rejected batch-less mutation changed role to %q", membership.Role)
	}
	if _, err := w.store.DB.ExecContext(ctx, `update registries set policy_pending = 1 where id = ?`, w.registry.ID); err != nil {
		t.Fatalf("craft pending batch-less registry: %v", err)
	}
	verified, err := w.store.RegistryPolicyJobsVerified(ctx, w.registry.ID)
	if err != nil {
		t.Fatalf("verify batch-less policy jobs: %v", err)
	}
	if verified {
		t.Fatal("batch-less registry must never verify auth-only policy work")
	}
	if err := w.store.ClearRegistryPolicyPending(ctx, w.registry.ID); err != nil {
		t.Fatalf("attempt batch-less pending clear: %v", err)
	}
	if !w.reloadRegistry(t).PolicyPending {
		t.Fatal("batch-less registry must retain policy_pending")
	}
}

// TestReadyPolicyUpdateRetriesBeyondMaxAttempts proves a READY registry's policy
// update remains durably retryable past the reconciler's bounded terminal rule:
// bootstrap jobs still reach terminal failure, but a ready registry's policy
// jobs never become terminal-failed and policy_pending is never stranded.
func TestReadyPolicyUpdateRetriesBeyondMaxAttempts(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	bob := w.addMember(t, "bob@example.com", RoleWriter)
	w.reconcile(t)
	if w.reloadRegistry(t).PolicyPending {
		t.Fatal("precondition: policy must be current")
	}

	const maxAttempts = 2
	w.uploader.failPut = true
	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); err != nil {
		t.Fatalf("demote bob: %v", err)
	}

	base := time.Now().UTC()
	// Drive well past the configured attempt threshold.
	for i := 0; i < maxAttempts+3; i++ {
		w.reconcileWithAttempts(t, maxAttempts, base.Add(time.Duration(i+1)*time.Hour))
	}

	if reg := w.reloadRegistry(t); reg.ProvisioningState != ProvisioningStateReady {
		t.Fatalf("a ready registry must stay ready, got %q", reg.ProvisioningState)
	}
	if !w.reloadRegistry(t).PolicyPending {
		t.Fatal("policy_pending must remain set past the attempt threshold")
	}
	for _, kind := range []string{PublicationKindAuth, PublicationKindStamp} {
		var state string
		var attempts int
		if err := w.store.DB.QueryRowContext(ctx, `select state, attempts from registry_publication_jobs where registry_id = ? and kind = ?`, w.registry.ID, kind).Scan(&state, &attempts); err != nil {
			t.Fatalf("read %s job: %v", kind, err)
		}
		if state != PublicationStatePending {
			t.Fatalf("%s job state = %q, want pending (ready policy updates are never terminal)", kind, state)
		}
		if attempts == 0 {
			t.Fatalf("%s job must record attempts, got 0", kind)
		}
	}

	w.uploader.failPut = false
	w.reconcileAt(t, base.Add(48*time.Hour))
	if w.reloadRegistry(t).PolicyPending {
		t.Fatal("policy_pending must clear once the retry eventually lands")
	}
	doc := w.publishedAuthPolicy(t)
	if containsActor(doc.DefaultRepo.Push, ActorForUserID(bob.ID)) {
		t.Fatalf("demoted user must be denied after the retry lands: %v", doc.DefaultRepo.Push)
	}
}

// TestPolicyMutationRejectedBeforeFeedFence proves the durable publication
// claim excludes a newer role mutation before the worker enters its feed-write
// boundary. The rejected mutation rolls back and succeeds after publication.
func TestPolicyMutationRejectedBeforeFeedFence(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	bob := w.addMember(t, "bob@example.com", RoleWriter)
	w.reconcile(t)
	before := w.publishedAuthPolicy(t)
	if !containsActor(before.DefaultRepo.Pull, auth.AnonymousSubject) || !containsActor(before.DefaultRepo.Push, ActorForUserID(bob.ID)) {
		t.Fatalf("precondition: unexpected published policy: %+v", before.DefaultRepo)
	}

	// Generation A: turn anonymous pull off (auth+stamp jobs become pending).
	if _, err := w.service.UpdateRegistrySettings(ctx, w.ownerID, w.registry.ID, false, w.registry.DefaultStampBatchID); err != nil {
		t.Fatalf("generation A settings change: %v", err)
	}

	fired := false
	rec, err := w.service.NewReconciler()
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}
	rec.now = func() time.Time { return time.Now().UTC() }
	var supersedeErr error
	rec.PolicyBeforeFence = func(job PublicationJob) {
		if fired {
			return
		}
		fired = true
		_, supersedeErr = w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader)
	}
	if err := rec.RunOnce(ctx); err != nil {
		t.Fatalf("fenced reconcile: %v", err)
	}
	if !errors.Is(supersedeErr, errPolicyPublicationInFlight) {
		t.Fatalf("mutation while claimed error = %v, want errPolicyPublicationInFlight", supersedeErr)
	}
	member, err := w.store.FindMembership(ctx, w.registry.ID, bob.ID)
	if err != nil {
		t.Fatalf("reload bob: %v", err)
	}
	if member.Role != RoleWriter {
		t.Fatalf("rejected mutation committed role %q, want %q", member.Role, RoleWriter)
	}

	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); err != nil {
		t.Fatalf("retry demotion: %v", err)
	}
	w.reconcile(t)
	after := w.publishedAuthPolicy(t)
	if containsActor(after.DefaultRepo.Push, ActorForUserID(bob.ID)) {
		t.Fatalf("replacement must deny the demoted user: %v", after.DefaultRepo.Push)
	}
	if w.reloadRegistry(t).PolicyPending {
		t.Fatal("policy_pending must clear once the replacement lands")
	}
}

// TestPolicyMutationRejectedAfterFeedWrite proves the durable claim remains the
// exclusion boundary after the external write until verified completion. A
// newer mutation cannot commit in that residual window and succeeds afterward.
func TestPolicyMutationRejectedAfterFeedWrite(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	bob := w.addMember(t, "bob@example.com", RoleWriter)
	w.reconcile(t)

	// Generation A: turn anonymous pull off.
	if _, err := w.service.UpdateRegistrySettings(ctx, w.ownerID, w.registry.ID, false, w.registry.DefaultStampBatchID); err != nil {
		t.Fatalf("generation A settings change: %v", err)
	}

	fired := false
	rec, err := w.service.NewReconciler()
	if err != nil {
		t.Fatalf("new reconciler: %v", err)
	}
	rec.now = func() time.Time { return time.Now().UTC() }
	var supersedeErr error
	rec.PolicyAfterFeedWrite = func(job PublicationJob) {
		if fired {
			return
		}
		fired = true
		_, supersedeErr = w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader)
	}
	if err := rec.RunOnce(ctx); err != nil {
		t.Fatalf("post-write reconcile: %v", err)
	}
	if !errors.Is(supersedeErr, errPolicyPublicationInFlight) {
		t.Fatalf("mutation after feed write but before completion error = %v, want errPolicyPublicationInFlight", supersedeErr)
	}
	if w.reloadRegistry(t).PolicyPending {
		t.Fatal("the first policy must complete while the newer mutation is rejected")
	}

	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); err != nil {
		t.Fatalf("retry demotion: %v", err)
	}
	w.reconcile(t)
	if w.reloadRegistry(t).PolicyPending {
		t.Fatal("the newest policy must eventually land and clear pending")
	}
	after := w.publishedAuthPolicy(t)
	if containsActor(after.DefaultRepo.Push, ActorForUserID(bob.ID)) {
		t.Fatalf("superseded generation must not remain authoritative: %v", after.DefaultRepo.Push)
	}
}

func TestPolicyMutationCannotCommitDuringExternalFeedWrite(t *testing.T) {
	w := newRolePolicyWorld(t)
	ctx := context.Background()

	bob := w.addMember(t, "bob@example.com", RoleWriter)
	w.reconcile(t)
	if _, err := w.service.UpdateRegistrySettings(ctx, w.ownerID, w.registry.ID, false, w.registry.DefaultStampBatchID); err != nil {
		t.Fatalf("enqueue first policy: %v", err)
	}

	blocked := &blockingPolicyFeedStore{
		base: w.feeds, target: authPolicyFeedRef(w.registry),
		entered: make(chan struct{}), release: make(chan struct{}),
	}
	w.service.Publisher.Feeds = blocked
	w.service.Publisher.FeedsReader = blocked

	reconcileErr := make(chan error, 1)
	go func() {
		rec, err := w.service.NewReconciler()
		if err == nil {
			err = rec.RunOnce(ctx)
		}
		reconcileErr <- err
	}()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("policy feed write did not start")
	}

	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); !errors.Is(err, errPolicyPublicationInFlight) {
		t.Fatalf("mutation during feed write error = %v, want errPolicyPublicationInFlight", err)
	}
	member, err := w.store.FindMembership(ctx, w.registry.ID, bob.ID)
	if err != nil {
		t.Fatalf("reload bob membership: %v", err)
	}
	if member.Role != RoleWriter {
		t.Fatalf("rejected mutation committed role %q, want %q", member.Role, RoleWriter)
	}

	close(blocked.release)
	if err := <-reconcileErr; err != nil {
		t.Fatalf("finish first policy: %v", err)
	}
	if _, err := w.service.UpdateMemberRole(ctx, w.ownerID, w.registry.ID, bob.ID, RoleReader); err != nil {
		t.Fatalf("retry mutation after publication: %v", err)
	}
	w.reconcile(t)
	if containsActor(w.publishedAuthPolicy(t).DefaultRepo.Push, ActorForUserID(bob.ID)) {
		t.Fatal("retried demotion did not become authoritative")
	}
}
