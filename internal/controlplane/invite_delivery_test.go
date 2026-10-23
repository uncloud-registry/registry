package controlplane

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
)

// recordingMailer captures every delivered InviteMail and can be forced to fail.
type recordingMailer struct {
	mu    sync.Mutex
	mails []InviteMail
	err   error
}

func (m *recordingMailer) SendInvite(ctx context.Context, mail InviteMail) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mails = append(m.mails, mail)
	return m.err
}

func (m *recordingMailer) snapshot() []InviteMail {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]InviteMail, len(m.mails))
	copy(out, m.mails)
	return out
}

func newInviteMailService(t *testing.T, name string, mailer InviteMailer) (*Store, *Service) {
	t.Helper()
	store := newInviteTestStore(t, name)
	svc := &Service{
		Store:          store,
		Tokens:         newTestSessionManager(t),
		RegistryDomain: "uncloud-registry.com",
		FeedKeys:       newTestFeedKeyCipher(t),
		Publisher:      newMemPublisher(),
		Mailer:         mailer,
	}
	return store, svc
}

// setupMailFixture registers an owner, creates a ready registry, and returns
// the owner and the registry.
func setupMailFixture(t *testing.T, svc *Service, ctx context.Context) (User, CreatedRegistry) {
	t.Helper()
	alice, _, err := svc.RegisterUser(ctx, "alice@example.com", "password123")
	if err != nil {
		t.Fatalf("register alice: %v", err)
	}
	reg, err := createReadyTestRegistry(t, svc, ctx, alice.ID, "alice", "alice.eth", false, "batch-1")
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	return alice, reg
}

// TestCreateInviteEmailModeSendsAndReturnsNoToken pins that email mode delivers
// the raw token exactly once, persists delivery=sent, and returns no token.
func TestCreateInviteEmailModeSendsAndReturnsNoToken(t *testing.T) {
	mailer := &recordingMailer{}
	_, svc := newInviteMailService(t, "invite_email_create", mailer)
	ctx := context.Background()
	alice, reg := setupMailFixture(t, svc, ctx)

	invite, link, err := svc.CreateInvite(ctx, reg.Registry.ID, alice.ID, "bob@example.com", RoleWriter)
	if err != nil {
		t.Fatalf("create invite: %v", err)
	}
	if link != "" {
		t.Fatalf("email mode must not return a token/link, got %q", link)
	}
	if invite.DeliveryStatus != "sent" || invite.LastDeliveryAt == nil {
		t.Fatalf("email mode must persist delivery=sent, got %+v", invite)
	}
	// The raw token was delivered exactly once and only inside the email.
	mails := mailer.snapshot()
	if len(mails) != 1 {
		t.Fatalf("expected exactly 1 delivered email, got %d", len(mails))
	}
	if mails[0].To != "bob@example.com" || mails[0].Role != RoleWriter || mails[0].InviterEmail != "alice@example.com" {
		t.Fatalf("delivered mail wrong: %+v", mails[0])
	}
	// The accept link in the email is a valid canonical token link.
	if !strings.HasPrefix(mails[0].AcceptURL, "/accept?token=") && !strings.HasPrefix(mails[0].AcceptURL, "https://") {
		t.Fatalf("accept URL missing: %q", mails[0].AcceptURL)
	}
}

// TestCreateInviteEmailModeFailurePersistsFailed pins that a delivery failure
// is not silent: the invite is stored with delivery=failed and no error.
func TestCreateInviteEmailModeFailurePersistsFailed(t *testing.T) {
	mailer := &recordingMailer{err: errors.New("smtp down")}
	_, svc := newInviteMailService(t, "invite_email_fail", mailer)
	ctx := context.Background()
	alice, reg := setupMailFixture(t, svc, ctx)

	invite, link, err := svc.CreateInvite(ctx, reg.Registry.ID, alice.ID, "bob@example.com", RoleReader)
	if err != nil {
		t.Fatalf("delivery failure must not fail creation: %v", err)
	}
	if link != "" {
		t.Fatalf("email mode must not return a token/link, got %q", link)
	}
	if invite.DeliveryStatus != "failed" || invite.DeliveryErrorClass == nil || invite.LastDeliveryAt == nil {
		t.Fatalf("email-mode failure must persist delivery=failed with a class, got %+v", invite)
	}
}

// TestCreateInviteManualModeReturnsToken pins that a nil mailer persists
// delivery=manual and returns the raw one-time token.
func TestCreateInviteManualModeReturnsToken(t *testing.T) {
	_, svc := newInviteMailService(t, "invite_manual_create", nil)
	ctx := context.Background()
	alice, reg := setupMailFixture(t, svc, ctx)

	invite, token, err := svc.CreateInvite(ctx, reg.Registry.ID, alice.ID, "bob@example.com", RoleWriter)
	if err != nil {
		t.Fatalf("create invite: %v", err)
	}
	if token == "" {
		t.Fatal("manual mode must return the one-time token")
	}
	if invite.DeliveryStatus != "manual" || invite.LastDeliveryAt != nil {
		t.Fatalf("manual mode must persist delivery=manual with no delivery timestamp, got %+v", invite)
	}
	// The returned token is the raw canonical one-time credential.
	if _, err := ParseInviteToken(token); err != nil {
		t.Fatalf("manual token must be canonical: %v", err)
	}
}

// TestCreateInviteDerivesPermissionsFromRole pins that legacy permission flags
// are derived from the canonical role and an unknown role is rejected.
func TestCreateInviteDerivesPermissionsFromRole(t *testing.T) {
	_, svc := newInviteMailService(t, "invite_role_derive", nil)
	ctx := context.Background()
	alice, reg := setupMailFixture(t, svc, ctx)

	reader, _, err := svc.CreateInvite(ctx, reg.Registry.ID, alice.ID, "bob@example.com", RoleReader)
	if err != nil {
		t.Fatalf("reader invite: %v", err)
	}
	if !reader.CanPull || reader.CanPush {
		t.Fatalf("reader must grant pull only, got %+v", reader)
	}
	writer, _, err := svc.CreateInvite(ctx, reg.Registry.ID, alice.ID, "carol@example.com", RoleWriter)
	if err != nil {
		t.Fatalf("writer invite: %v", err)
	}
	if !writer.CanPull || !writer.CanPush {
		t.Fatalf("writer must grant pull+push, got %+v", writer)
	}
	if _, _, err := svc.CreateInvite(ctx, reg.Registry.ID, alice.ID, "dave@example.com", "member"); !errors.Is(err, errInvalidRole) {
		t.Fatalf("legacy role must be rejected, got %v", err)
	}
}

// TestResendInviteInvalidatesOldToken pins that resend replaces the digest and
// expiry atomically: the old token no longer accepts, the new one does.
func TestResendInviteInvalidatesOldToken(t *testing.T) {
	mailer := &recordingMailer{}
	store, svc := newInviteMailService(t, "invite_resend_invalidate", mailer)
	ctx := context.Background()
	alice, reg := setupMailFixture(t, svc, ctx)
	bob, _, err := svc.RegisterUser(ctx, "bob@example.com", "password123")
	if err != nil {
		t.Fatalf("register bob: %v", err)
	}

	invite, oldToken, err := svc.CreateInvite(ctx, reg.Registry.ID, alice.ID, "bob@example.com", RoleWriter)
	if err != nil {
		t.Fatalf("create invite: %v", err)
	}
	// Resend with no mailer is exercised in a dedicated manual test; here the
	// mailer is set, so the new token is emailed and not returned.
	resent, link, err := svc.ResendInvite(ctx, alice.ID, reg.Registry.ID, invite.ID)
	if err != nil {
		t.Fatalf("resend: %v", err)
	}
	if link != "" {
		t.Fatalf("email-mode resend must not return a token, got %q", link)
	}
	if resent.DeliveryStatus != "sent" {
		t.Fatalf("resend must persist sent, got %+v", resent)
	}
	mails := mailer.snapshot()
	if len(mails) != 2 {
		t.Fatalf("expected create + resend emails, got %d", len(mails))
	}
	newToken := extractTokenFromURL(mails[1].AcceptURL)
	if newToken == "" {
		t.Fatal("resend email must carry the fresh token")
	}
	// The old token is invalidated; the fresh one accepts.
	if _, err := store.AcceptInvite(ctx, oldToken, bob); !errors.Is(err, errInviteNotFound) {
		t.Fatalf("old token must be invalidated, got %v", err)
	}
	if _, err := store.AcceptInvite(ctx, newToken, bob); err != nil {
		t.Fatalf("new token must accept: %v", err)
	}
}

// TestResendInviteManualReturnsFreshToken pins manual-mode resend returning a
// fresh token and invalidating the prior one.
func TestResendInviteManualReturnsFreshToken(t *testing.T) {
	store, svc := newInviteMailService(t, "invite_resend_manual", nil)
	ctx := context.Background()
	alice, reg := setupMailFixture(t, svc, ctx)
	bob, _, err := svc.RegisterUser(ctx, "bob@example.com", "password123")
	if err != nil {
		t.Fatalf("register bob: %v", err)
	}
	invite, oldToken, err := svc.CreateInvite(ctx, reg.Registry.ID, alice.ID, "bob@example.com", RoleReader)
	if err != nil {
		t.Fatalf("create invite: %v", err)
	}
	resent, freshToken, err := svc.ResendInvite(ctx, alice.ID, reg.Registry.ID, invite.ID)
	if err != nil {
		t.Fatalf("resend: %v", err)
	}
	if freshToken == "" || freshToken == oldToken {
		t.Fatalf("manual resend must return a fresh token, got %q", freshToken)
	}
	if resent.DeliveryStatus != "manual" {
		t.Fatalf("manual resend must stay manual, got %+v", resent)
	}
	if _, err := store.AcceptInvite(ctx, oldToken, bob); !errors.Is(err, errInviteNotFound) {
		t.Fatalf("old token must be invalidated, got %v", err)
	}
	if _, err := store.AcceptInvite(ctx, freshToken, bob); err != nil {
		t.Fatalf("fresh token must accept: %v", err)
	}
}

// TestResendInviteNonAdminDeniedNonEnumerating pins that a non-admin resend is
// a generic not-found (no invite-state enumeration).
func TestResendInviteNonAdminDeniedNonEnumerating(t *testing.T) {
	store, svc := newInviteMailService(t, "invite_resend_deny", nil)
	ctx := context.Background()
	alice, reg := setupMailFixture(t, svc, ctx)
	// mallory is a plain member (reader).
	mallory, _, err := svc.RegisterUser(ctx, "mallory@example.com", "password123")
	if err != nil {
		t.Fatalf("register mallory: %v", err)
	}
	if _, err := store.CreateMembership(ctx, Membership{RegistryID: reg.Registry.ID, UserID: mallory.ID, Role: RoleReader, CanPull: true, CanPush: false}); err != nil {
		t.Fatalf("seed mallory membership: %v", err)
	}
	invite, _, err := svc.CreateInvite(ctx, reg.Registry.ID, alice.ID, "bob@example.com", RoleReader)
	if err != nil {
		t.Fatalf("create invite: %v", err)
	}
	// Non-admin resend of a real invite and of a nonexistent invite are both
	// the same generic not-found.
	if _, _, err := svc.ResendInvite(ctx, mallory.ID, reg.Registry.ID, invite.ID); !errors.Is(err, errInviteNotFound) {
		t.Fatalf("non-admin resend must be generic not-found, got %v", err)
	}
	if _, _, err := svc.ResendInvite(ctx, mallory.ID, reg.Registry.ID, 999999); !errors.Is(err, errInviteNotFound) {
		t.Fatalf("non-admin resend of unknown invite must be generic not-found, got %v", err)
	}
}

// TestResendInviteConcurrentLeavesExactlyOneValidToken races two manual-mode
// resends and proves exactly one of the two fresh tokens remains acceptable.
func TestResendInviteConcurrentLeavesExactlyOneValidToken(t *testing.T) {
	store, svc := newInviteMailService(t, "invite_resend_race", nil)
	ctx := context.Background()
	alice, reg := setupMailFixture(t, svc, ctx)
	bob, _, err := svc.RegisterUser(ctx, "bob@example.com", "password123")
	if err != nil {
		t.Fatalf("register bob: %v", err)
	}
	invite, _, err := svc.CreateInvite(ctx, reg.Registry.ID, alice.ID, "bob@example.com", RoleReader)
	if err != nil {
		t.Fatalf("create invite: %v", err)
	}

	const n = 8
	tokens := make([]string, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, tokens[i], errs[i] = svc.ResendInvite(ctx, alice.ID, reg.Registry.ID, invite.ID)
		}(i)
	}
	close(start)
	wg.Wait()
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("resend %d: %v", i, errs[i])
		}
		if tokens[i] == "" {
			t.Fatalf("resend %d returned empty token", i)
		}
	}

	// Exactly one of the returned tokens must still accept; every other token
	// was overwritten by the last committed digest.
	accepting := 0
	for _, tok := range tokens {
		if _, err := store.AcceptInvite(ctx, tok, bob); err == nil {
			accepting++
		}
	}
	if accepting != 1 {
		t.Fatalf("expected exactly 1 valid token after concurrent resends, got %d", accepting)
	}
}

func extractTokenFromURL(u string) string {
	i := strings.Index(u, "token=")
	if i < 0 {
		return ""
	}
	return u[i+len("token="):]
}
