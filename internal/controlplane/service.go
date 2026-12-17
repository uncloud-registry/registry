package controlplane

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/uncloud-registry/registry/internal/auth"
	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/spec"
	"github.com/uncloud-registry/registry/internal/stamper"
)

type Service struct {
	Store          *Store
	Tokens         *auth.SessionTokenManager
	RegistryTokens *auth.RegistryTokenIssuer
	RegistryDomain string
	ENSSuffix      string
	Publisher      *Publisher
	// Mailer delivers invite emails. A nil Mailer selects manual delivery:
	// the one-time raw token is returned to the inviter instead of emailed.
	Mailer InviteMailer
	// ExternalURL is the canonical external origin used to build the email
	// accept link ({external}/accept?token=...). A nil value (development)
	// yields a relative accept link.
	ExternalURL *url.URL
	// SessionTTL is the lifetime of issued session tokens. Zero means the
	// default 24h (test/back-compat). RegisterUser and Login use it, and the
	// session cookie's MaxAge/Expires align to the same value.
	SessionTTL time.Duration
	// FeedKeys is the AES-GCM cipher wrapping registry feed-owner signing keys
	// at rest. Startup always loads it (cmd/controlplane requires the
	// master-key file in every mode and loads it before the database);
	// operations that would otherwise store or expose plaintext fail closed
	// when it is nil.
	FeedKeys *FeedKeyCipher
	// BatchOwnerCheck, when non-nil, is the optional postage-batch ownership
	// hook. Chunk mode sets it to StampBatchOwnerCheck so a registry can only
	// set or create with a batch it owns. It is nil when no chunk backend is
	// configured.
	BatchOwnerCheck func(ctx context.Context, registryID int64, batchID string) error
	// ChainExecutor is the durable approve/create/top-up executor assembled at
	// startup when postage-chain configuration is present. Construction only:
	// this task starts no worker and exposes no endpoint over it; lifecycle
	// tasks invoke it explicitly. It is nil when no chain is configured.
	ChainExecutor *ChainExecutor
	// Postage is the read-only chain batch/economics source used by stamp
	// inventory. It is nil when no chain is configured.
	Postage chainpkg.PostageReader
	// Stamps is the reservation-usage reader. It is the ONE stamper service for
	// this database and is nil when no chunk backend is configured.
	Stamps *stamper.Service
	// Funding reads the owner's BZZ and native balances before a top-up.
	Funding FundingReader
	// Quotes prices registry/dedicated purchases and top-ups.
	Quotes LifecycleQuoteSource
	// TopUpQuotes prices approve+topUp gas and amounts. ChainQuoteSource
	// implements it in production.
	TopUpQuotes TopUpQuoteSource
	// RepoIndex is the single-writer v1:repos index writer used by explicit
	// repository creation.
	RepoIndex *RepoIndexWriter
	// BlockTime is the chain's expected block time for expiry estimates.
	BlockTime time.Duration
	// LifecycleProvisioningAvailable is set only after the production lifecycle
	// worker has been constructed. V1 creation fails closed while it is false.
	LifecycleProvisioningAvailable bool
	// StampExpiringThreshold is how close to expiry a stamp becomes "expiring".
	// Zero uses a 7-day default.
	StampExpiringThreshold time.Duration
	// StorageNow is a TEST-ONLY injectable clock for storage reads/writes.
	StorageNow func() time.Time

	// TEST-ONLY crash hooks for durable storage-operation recovery. Each hook
	// runs after the named durable boundary and before the next side effect.
	StorageAfterTopUpPersist        func() error
	StorageAfterTopUpApproveReserve func() error
	StorageAfterTopUpApprove        func() error
	StorageAfterTopUpTopUpReserve   func() error
	StorageAfterTopUpConfirm        func() error
	StorageAfterTopUpExpiry         func() error
	StorageAfterTopUpExpiryApplied  func() error
	StorageAfterTopUpCompleted      func() error
	StorageAfterRepoReserve         func() error
	StorageAfterRepoQuote           func() error
	StorageAfterRepoApproveReserve  func() error
	StorageAfterRepoApprove         func() error
	StorageAfterRepoCreateReserve   func() error
	StorageAfterRepoCreate          func() error
	StorageAfterRepoBatch           func() error
	StorageAfterRepoIndex           func() error
	StorageAfterRepoCompleted       func() error
	StorageAfterRepoClaimRenew      func()

	// topUpCalls coalesces concurrent identical in-flight top-up starts. The
	// durable storage_topups/chain_operations rows remain the authority.
	topUpCalls sync.Map
	// storageWriteMu serialises chain-writing storage operations so distinct
	// top-ups/purchases can never join each other's executor step.
	storageWriteMu sync.Mutex
	// Test overrides for the durable repository-name claim heartbeat.
	repoNameClaimLease         time.Duration
	repoNameClaimRenewInterval time.Duration
}

// errInvalidCredentials is the single, public credential failure. It is
// returned for unknown email, wrong password, and every other authentication
// failure so a caller can never distinguish which part was wrong (no account
// enumeration).
var errInvalidCredentials = errors.New("invalid email or password")

// Member-management authorization sentinels. They are stable and data-free so
// the API/dashboard can map them to a clear response without leaking internals.
var (
	errMemberManagementForbidden = errors.New("user is not allowed to manage registry members")
	errOwnerMembershipImmutable  = errors.New("registry owner membership is immutable")
	errInvalidRole               = errors.New("invalid registry role")
)

// authCause is a safe, coarse internal cause classification for correlated
// logging. Values never carry credentials, tokens, scope, or PII, so they can
// be logged verbatim.
type authCause string

const (
	causeUnknownAccount   authCause = "unknown_account"
	causeInvalidPassword  authCause = "invalid_password"
	causeDatastore        authCause = "datastore"
	causeInvalidScope     authCause = "invalid_scope"
	causeForbidden        authCause = "forbidden"
	causeSigning          authCause = "signing"
	causeRegistryNotFound authCause = "registry_not_found"
)

// tokenFailureClass is an internal, coarse class the registry-token endpoint
// uses to select a fixed generic public status+body. No class carries an
// internal error string; the response text for every class is a constant.
type tokenFailureClass int

const (
	tokenClassCredential tokenFailureClass = iota // generic 401
	tokenClassMalformed                           // generic 400 (malformed request/scope)
	tokenClassForbidden                           // generic 403
	tokenClassNotFound                            // 404 (caller-chosen registry missing)
	tokenClassBackend                             // generic 503 (backend/datastore)
	tokenClassSigning                             // generic 500 (signing/issuer)
)

// classifiedFailure is an internal failure carrying a safe cause and a coarse
// public class. It still satisfies errors.Is(errInvalidCredentials) and its
// public text is always the generic credential message, so nothing internal
// leaks through the error value itself.
type classifiedFailure struct {
	cause authCause
	class tokenFailureClass
}

func (e *classifiedFailure) Error() string { return errInvalidCredentials.Error() }

func (e *classifiedFailure) Unwrap() error { return errInvalidCredentials }

// credentialCause extracts the safe classification, or "" for a non-classified
// failure (the caller then logs a generic cause).
func credentialCause(err error) string {
	var cf *classifiedFailure
	if errors.As(err, &cf) {
		return string(cf.cause)
	}
	return ""
}

// dummyPasswordHash is a valid bcrypt hash used to keep comparison work
// constant between a recognised and an unknown email, closing the timing
// side-channel that would otherwise reveal whether an account exists.
const dummyPasswordHash = "$2a$10$KtQ49oBiPrKD2p2IlHaRteBOWzn99gdPl9mzZdHGi0s3o2xh.vige"

// comparePassword validates password against a stored hash, or against the
// dummy hash when no account exists, so both paths perform a bcrypt compare.
func comparePassword(storedHash string, password string) bool {
	hash := storedHash
	if storedHash == "" {
		hash = dummyPasswordHash
	}
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil
}

type CreatedRegistry struct {
	Registry  Registry             `json:"registry"`
	Bootstrap BootstrapPublication `json:"bootstrap"`
	// State is the registry's provisioning state at creation; it is always
	// 'provisioning', because bootstrap is enqueued, not yet published. Public
	// signalling of the transition to ready/failed happens through the
	// registry's provisioningState.
	State string `json:"state"`
}

type RegistryDashboard struct {
	Registry    Registry                 `json:"registry"`
	Memberships []Membership             `json:"memberships"`
	Invites     []Invite                 `json:"invites"`
	AuthPolicy  spec.AuthPolicyDocument  `json:"authPolicy"`
	StampPolicy spec.StampPolicyDocument `json:"stampPolicy"`
}

// defaultSessionTokenTTL is the lifetime used when Service.SessionTTL is zero
// (test/back-compat) — identical to the config default.
const defaultSessionTokenTTL = 24 * time.Hour

// sessionTTL returns the configured session lifetime, defaulting to 24h when
// unset so existing tests and zero-value services keep working.
func (s *Service) sessionTTL() time.Duration {
	if s.SessionTTL > 0 {
		return s.SessionTTL
	}
	return defaultSessionTokenTTL
}

func (s *Service) RegisterUser(ctx context.Context, email string, password string) (User, string, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return User{}, "", err
	}
	user, err := s.Store.CreateUser(ctx, email, string(hash))
	if err != nil {
		return User{}, "", err
	}
	token, err := s.Tokens.Issue(fmt.Sprintf("user:%d", user.ID), s.sessionTTL())
	return user, token, err
}

func (s *Service) Login(ctx context.Context, email string, password string) (User, string, error) {
	if s.Tokens == nil {
		return User{}, "", &classifiedFailure{cause: causeSigning, class: tokenClassCredential}
	}
	user, err := s.Store.FindUserByEmail(ctx, email)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// Unknown account: still compare a bcrypt hash so an attacker
			// cannot time the difference between a known and unknown email.
			_ = bcrypt.CompareHashAndPassword([]byte(dummyPasswordHash), []byte(password))
			return User{}, "", &classifiedFailure{cause: causeUnknownAccount, class: tokenClassCredential}
		}
		// A backend/datastore failure is logged as such; the public response
		// stays the identical generic 401 so no backend detail leaks.
		return User{}, "", &classifiedFailure{cause: causeDatastore, class: tokenClassBackend}
	}
	if !comparePassword(user.PasswordHash, password) {
		return User{}, "", &classifiedFailure{cause: causeInvalidPassword, class: tokenClassCredential}
	}
	token, err := s.Tokens.Issue(fmt.Sprintf("user:%d", user.ID), s.sessionTTL())
	return user, token, err
}

func (s *Service) CreateRegistry(ctx context.Context, ownerUserID int64, slug string, ensName string, anonymousPull bool, defaultStampBatchID string) (CreatedRegistry, error) {
	// Legacy creation entry point. A creation-time batch is no longer part of
	// the lifecycle: the batch is purchased after funds are observed and the
	// registry reaches buying. The argument is retained for source
	// compatibility and deliberately ignored. Callers that need an explicit
	// quote use CreateRegistryWithQuote.
	_ = defaultStampBatchID
	return s.CreateRegistryWithQuote(ctx, ownerUserID, slug, ensName, anonymousPull, RegistryQuoteInputs{
		SizeBytes:    1 << 30,
		DurationDays: 30,
		Redundancy:   "medium",
	})
}

// canonicalJSON marshals a policy document to its deterministic canonical JSON.
// For these fixed-shape documents (string-keyed maps, ordered slices) encoding/
// json emits stable output, so a retried outbox upload is byte-identical.
func canonicalJSON(v any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("encode bootstrap policy payload: %w", err)
	}
	return data, nil
}

func (s *Service) ListRegistries(ctx context.Context, userID int64) ([]Registry, error) {
	return s.Store.ListRegistriesForUser(ctx, userID)
}

// NewReconciler builds the provisioning outbox reconciler over this service's
// already-open store and configured publisher. It FAILS CLOSED (returns the
// data-free errReconcilerNotConfigured) when the service cannot publish and
// verify a job — no Store, no Publisher, or a Publisher missing its Documents,
// Feeds, or feed read-back resolver — so a worker is never silently created
// that could skip a stage or complete an unverified job. It performs no I/O
// and opens no database.
func (s *Service) NewReconciler() (*Reconciler, error) {
	// isNilDependency rejects a nil-capable typed nil in the Store or
	// Publisher slots too, so a facade that would panic on use fails closed.
	if isNilDependency(s.Store) || isNilDependency(s.Publisher) {
		return nil, errReconcilerNotConfigured
	}
	return NewReconciler(s.Store, s.Publisher.Documents, s.Publisher.Feeds, s.Publisher.FeedsReader)
}

func (s *Service) GetRegistry(ctx context.Context, userID int64, registryID int64) (Registry, error) {
	if _, err := s.Store.FindMembership(ctx, registryID, userID); err != nil {
		return Registry{}, err
	}
	return s.Store.FindRegistryByID(ctx, registryID)
}

func (s *Service) GetRegistryDashboard(ctx context.Context, userID int64, registryID int64) (RegistryDashboard, error) {
	registry, err := s.GetRegistry(ctx, userID, registryID)
	if err != nil {
		return RegistryDashboard{}, err
	}
	memberships, err := s.Store.ListMembershipsForRegistry(ctx, registryID)
	if err != nil {
		return RegistryDashboard{}, err
	}
	invites, err := s.Store.ListInvitesForRegistry(ctx, registryID)
	if err != nil {
		return RegistryDashboard{}, err
	}
	return RegistryDashboard{
		Registry:    registry,
		Memberships: memberships,
		Invites:     invites,
		AuthPolicy:  buildAuthPolicyDocument(registry, membershipSubjects(memberships)),
		StampPolicy: buildStampPolicyDocument(registry, membershipSubjects(memberships)),
	}, nil
}

func (s *Service) UpdateRegistrySettings(ctx context.Context, userID int64, registryID int64, anonymousPull bool, defaultStampBatchID string) (RegistryDashboard, error) {
	if _, err := s.requireCapability(ctx, userID, registryID, CapManageSettings); err != nil {
		return RegistryDashboard{}, err
	}
	if defaultStampBatchID == "" {
		return RegistryDashboard{}, errDefaultStampBatchRequired
	}
	// A postage batch may only be set by the registry that owns it. The check
	// runs BEFORE the store write so a foreign or unknown batch can never be
	// persisted. The error is data-free.
	if s.BatchOwnerCheck != nil && defaultStampBatchID != "" {
		if err := s.BatchOwnerCheck(ctx, registryID, defaultStampBatchID); err != nil {
			return RegistryDashboard{}, errBatchNotOwned
		}
	}
	if _, err := s.Store.UpdateRegistrySettingsAndEnqueuePolicy(ctx, registryID, anonymousPull, defaultStampBatchID); err != nil {
		return RegistryDashboard{}, err
	}
	// Settings change the auth/stamp policy inputs (anonymous pull, default
	// batch). Publication is NEVER performed inline from the request: the
	// settings mutation and its coalesced policy update commit in ONE store
	// transaction and are published by the verified outbox, keeping the request
	// path free of network writes and free of a committed-settings-without-work
	// gap.
	return s.GetRegistryDashboard(ctx, userID, registryID)
}

// CreateInvite validates an inviter-authorized, recipient-bound invite and
// persists ONLY the digest. The recipient address is normalized with the
// shared identity semantics (NormalizeEmail); the role is the canonical role
// (admin|maintainer|writer|reader), from which the legacy permission flags are
// derived; the expiry is a bounded future window (inviteDefaultTTL from the
// store clock, capped by inviteMaxTTL at the persistence boundary).
//
// Delivery: with a configured Mailer the raw token is emailed exactly once and
// the invite is persisted with delivery=sent/failed — the raw token is never
// returned. With a nil Mailer (manual mode) the invite is persisted with
// delivery=manual and the raw one-time token is returned to the inviter
// explicitly (the current behaviour; the API/dashboard turn it into the one-time
// link).
func (s *Service) CreateInvite(ctx context.Context, registryID int64, inviterUserID int64, email string, role string) (Invite, string, error) {
	ok, err := s.AuthorizeCapability(ctx, inviterUserID, registryID, CapManageMembers)
	if err != nil {
		return Invite{}, "", err
	}
	if !ok {
		return Invite{}, "", errMemberManagementForbidden
	}
	email = NormalizeEmail(email)
	if email == "" {
		return Invite{}, "", errInviteRecipientRequired
	}
	canPull, canPush, ok := legacyFlagProjectionForRole(role)
	if !ok {
		return Invite{}, "", errInvalidRole
	}
	invitedBy, err := s.invitedByEmail(ctx, inviterUserID)
	if err != nil {
		return Invite{}, "", err
	}
	invite, token, err := s.Store.CreateInvite(ctx, Invite{
		RegistryID:     registryID,
		Email:          email,
		Role:           role,
		CanPull:        canPull,
		CanPush:        canPush,
		InvitedByEmail: invitedBy,
		ExpiresAt:      time.Now().UTC().Add(inviteDefaultTTL),
	})
	if err != nil {
		return Invite{}, "", err
	}
	if isNilDependency(s.Mailer) {
		// Manual mode: persist manual (done by the store) and return the
		// one-time raw token explicitly.
		return invite, token, nil
	}
	return s.deliverInvite(ctx, invite, token)
}

// ResendInvite issues a fresh token for a pending invite, invalidating the
// previous one atomically (see Store.ResendInvite) before any delivery. The
// authorization denial is non-enumerating: a non-admin caller receives the
// same generic not-found as an unknown or terminal invite. In manual mode the
// fresh token is returned explicitly; in email mode it is delivered once and
// never returned.
func (s *Service) ResendInvite(ctx context.Context, callerUserID int64, registryID int64, inviteID int64) (Invite, string, error) {
	ok, err := s.AuthorizeCapability(ctx, callerUserID, registryID, CapManageMembers)
	if err != nil {
		return Invite{}, "", err
	}
	if !ok {
		return Invite{}, "", errInviteNotFound
	}
	invitedBy, err := s.invitedByEmail(ctx, callerUserID)
	if err != nil || invitedBy == nil {
		return Invite{}, "", errInviteNotFound
	}
	invite, token, err := s.Store.ResendInvite(ctx, registryID, inviteID, *invitedBy, time.Now().UTC().Add(inviteDefaultTTL))
	if err != nil {
		return Invite{}, "", err
	}
	if isNilDependency(s.Mailer) {
		return invite, token, nil
	}
	return s.deliverInvite(ctx, invite, token)
}

// invitedByEmail resolves the normalized email of the inviter principal for
// the persisted inviter attribution and the rendered email body.
func (s *Service) invitedByEmail(ctx context.Context, inviterUserID int64) (*string, error) {
	inviter, err := s.Store.FindUserByID(ctx, inviterUserID)
	if err != nil {
		return nil, err
	}
	email := NormalizeEmail(inviter.Email)
	return &email, nil
}

// deliverInvite renders and sends the invite email once, then persists
// delivery=sent or delivery=failed. A delivery failure is NOT surfaced as an
// error (the invite remains valid and its delivery_status reports the
// failure); only a persistence failure after the send is returned.
func (s *Service) deliverInvite(ctx context.Context, invite Invite, token string) (Invite, string, error) {
	mail, err := s.buildInviteMail(ctx, invite, token)
	if err != nil {
		return Invite{}, "", err
	}
	if isNilDependency(s.Mailer) {
		return invite, token, nil
	}
	if err := s.Mailer.SendInvite(ctx, mail); err != nil {
		updated, merr := s.Store.MarkInviteFailed(ctx, invite.ID, inviteDeliveryErrorClassSMTP)
		if merr != nil {
			return Invite{}, "", merr
		}
		return updated, "", nil
	}
	updated, err := s.Store.MarkInviteSent(ctx, invite.ID)
	if err != nil {
		return Invite{}, "", err
	}
	return updated, "", nil
}

// buildInviteMail assembles the delivery model from the persisted invite and
// the one-time token, resolving the registry host for the body.
func (s *Service) buildInviteMail(ctx context.Context, invite Invite, token string) (InviteMail, error) {
	registry, err := s.Store.FindRegistryByID(ctx, invite.RegistryID)
	if err != nil {
		return InviteMail{}, err
	}
	inviter := ""
	if invite.InvitedByEmail != nil {
		inviter = *invite.InvitedByEmail
	}
	return InviteMail{
		To:           invite.Email,
		InviterEmail: inviter,
		RegistryHost: registry.Host,
		Role:         invite.Role,
		AcceptURL:    s.inviteAcceptURL(token),
		ExpiresAt:    invite.ExpiresAt,
	}, nil
}

// inviteAcceptURL builds the external one-time accept link. With a configured
// external origin it is {origin}/accept?token=...; otherwise (development) it
// is the relative path. The raw token appears ONLY in this URL, never in a
// log.
func (s *Service) inviteAcceptURL(token string) string {
	path := "/accept?token=" + url.QueryEscape(token)
	if s.ExternalURL == nil {
		return path
	}
	return s.ExternalURL.String() + path
}

// AcceptInvite binds the session user (by ID) to the invitation, recipient-
// bound and atomically. The user is loaded fresh from the database and the
// store re-loads it inside the acceptance transaction by ID; the caller-
// supplied email/role are never trusted. Every failure mode maps to the
// single generic errInviteNotFound so no caller can distinguish invite states.
func (s *Service) AcceptInvite(ctx context.Context, token string, userID int64) (Invite, error) {
	user, err := s.Store.FindUserByID(ctx, userID)
	if err != nil {
		// Unknown/invalid session principal: same generic story as any other
		// acceptance failure.
		return Invite{}, errInviteNotFound
	}
	return s.Store.AcceptInvite(ctx, token, user)
}

// GetInvite resolves the public acceptance page for a canonical raw token:
// the invite must still be pending and unexpired, otherwise the generic
// errInviteNotFound applies (revoked, expired, accepted, unknown, or malformed
// tokens are indistinguishable). Only public fields of the invite are used by
// callers; the digest is never returned.
func (s *Service) GetInvite(ctx context.Context, token string) (Invite, Registry, error) {
	canonical, err := ParseInviteToken(token)
	if err != nil {
		return Invite{}, Registry{}, errInviteNotFound
	}
	invite, err := s.Store.FindInviteByDigest(ctx, DigestInviteToken(canonical))
	if err != nil {
		return Invite{}, Registry{}, errInviteNotFound
	}
	if invite.Status != "pending" || !time.Now().UTC().Before(invite.ExpiresAt) {
		return Invite{}, Registry{}, errInviteNotFound
	}
	registry, err := s.Store.FindRegistryByID(ctx, invite.RegistryID)
	if err != nil {
		return Invite{}, Registry{}, err
	}
	return invite, registry, nil
}

// RevokeInvite revokes a pending invite. Authorization is OWNER-LEVEL: only an
// owner/admin of the registry may revoke; every other principal (non-member,
// plain member, unknown registry) receives the generic errInviteNotFound so
// invite existence is never enumerated. The invite must be pending — an
// accepted invite cannot be revoked, and an already-revoked invite is an
// idempotent success for the same authorized request.
func (s *Service) RevokeInvite(ctx context.Context, callerUserID int64, registryID int64, inviteID int64) (Invite, error) {
	ok, err := s.AuthorizeCapability(ctx, callerUserID, registryID, CapManageMembers)
	if err != nil {
		return Invite{}, err
	}
	if !ok {
		return Invite{}, errInviteNotFound
	}
	return s.Store.RevokeInvite(ctx, registryID, inviteID)
}

func (s *Service) requireCapability(ctx context.Context, userID int64, registryID int64, cap Capability) (Registry, error) {
	ok, err := s.AuthorizeCapability(ctx, userID, registryID, cap)
	if err != nil {
		return Registry{}, err
	}
	if !ok {
		return Registry{}, errMemberManagementForbidden
	}
	return s.Store.FindRegistryByID(ctx, registryID)
}

// RegistryCapabilities returns the capabilities of userID within registryID.
// Capabilities are the ONLY service authorization source and are always
// recomputed from the durable role. A non-member (or unknown registry) yields
// the zero Capabilities — fail closed, never an error.
func (s *Service) RegistryCapabilities(ctx context.Context, userID int64, registryID int64) (Capabilities, error) {
	membership, err := s.Store.FindMembership(ctx, registryID, userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Capabilities{}, nil
		}
		return Capabilities{}, err
	}
	capabilities, _ := CapabilitiesForRole(membership.Role)
	return capabilities, nil
}

// AuthorizeCapability reports whether userID holds cap in registryID. It is the
// single authorization primitive every role-gated service method consults.
func (s *Service) AuthorizeCapability(ctx context.Context, userID int64, registryID int64, cap Capability) (bool, error) {
	capabilities, err := s.RegistryCapabilities(ctx, userID, registryID)
	if err != nil {
		return false, err
	}
	return capabilities.Has(cap), nil
}

// UpdateMemberRole sets a non-owner member's canonical role. The caller must
// hold CapManageMembers (admin/owner). The owner membership is immutable, and
// the store write and the coalesced auth+stamp policy enqueue happen in ONE
// transaction; nothing is published inline.
func (s *Service) UpdateMemberRole(ctx context.Context, callerUserID int64, registryID int64, targetUserID int64, role string) (Membership, error) {
	ok, err := s.AuthorizeCapability(ctx, callerUserID, registryID, CapManageMembers)
	if err != nil {
		return Membership{}, err
	}
	if !ok {
		return Membership{}, errMemberManagementForbidden
	}
	if _, valid := CapabilitiesForRole(role); !valid {
		return Membership{}, errInvalidRole
	}
	return s.Store.SetMembershipRoleAndEnqueuePolicy(ctx, registryID, targetUserID, role)
}

// RemoveMember removes a non-owner member. The caller must hold
// CapManageMembers; the owner membership can never be removed.
func (s *Service) RemoveMember(ctx context.Context, callerUserID int64, registryID int64, targetUserID int64) error {
	ok, err := s.AuthorizeCapability(ctx, callerUserID, registryID, CapManageMembers)
	if err != nil {
		return err
	}
	if !ok {
		return errMemberManagementForbidden
	}
	return s.Store.RemoveMembershipAndEnqueuePolicy(ctx, registryID, targetUserID)
}

func (s *Service) UpdateCollaboratorPermissions(ctx context.Context, userID int64, registryID int64, updates []Membership) (RegistryDashboard, error) {
	if _, err := s.requireCapability(ctx, userID, registryID, CapManageMembers); err != nil {
		return RegistryDashboard{}, err
	}
	current, err := s.Store.ListMembershipsForRegistry(ctx, registryID)
	if err != nil {
		return RegistryDashboard{}, err
	}
	byUserID := make(map[int64]Membership, len(current))
	for _, membership := range current {
		byUserID[membership.UserID] = membership
	}

	allowed := make([]Membership, 0, len(updates))
	for _, update := range updates {
		existing, ok := byUserID[update.UserID]
		if !ok {
			return RegistryDashboard{}, fmt.Errorf("unknown collaborator %d", update.UserID)
		}
		if existingCaps, _ := CapabilitiesForRole(existing.Role); existingCaps.Has(CapManageMembers) {
			continue
		}
		update.RegistryID = registryID
		update.Role = existing.Role
		update.Email = existing.Email
		if update.CanPush {
			update.CanPull = true
		}
		allowed = append(allowed, update)
	}

	if err := s.Store.UpdateMembershipPermissionsAndEnqueuePolicy(ctx, registryID, allowed); err != nil {
		return RegistryDashboard{}, err
	}
	return s.GetRegistryDashboard(ctx, userID, registryID)
}

// MigrateLegacyFeedKeys encrypts every legacy plaintext feed key at rest using
// the configured cipher and clears the plaintext in the same per-row
// transaction. It is invoked ONLY by cmd/controlplane startup when the
// operator explicitly opts in (CONTROLPLANE_MIGRATE_LEGACY_KEYS=true); the
// schema migration itself never touches legacy plaintext. Returns the number
// of rows migrated. Errors are data-free (no key or owner material).
func (s *Service) MigrateLegacyFeedKeys(ctx context.Context) (int, error) {
	if s.FeedKeys == nil {
		return 0, errFeedKeyCipherNotConfigured
	}
	return s.Store.MigrateLegacyFeedKeys(ctx, s.FeedKeys)
}

// FeedKeyReencryptResult reports a ReencryptFeedKeys pass. Reencrypted counts
// rows rotated to the target version; Skipped counts rows left untouched
// (rows not at fromVersion — e.g. already rotated in an earlier pass — and
// rows without a stored key).
type FeedKeyReencryptResult struct {
	Reencrypted int
	Skipped     int
}

// ReencryptFeedKeys rotates every registry feed key from fromVersion to
// toVersion, one registry transaction at a time. The target version must be
// the explicitly requested LOADED version (not merely `current`), the source
// version must also be loaded (it is what authenticates the old rows), and
// every row's owner is preserved: each row is decrypted under its own
// ID/owner AAD and re-sealed under the same owner with the target version.
// Rows not at fromVersion and rows without a stored key are skipped untouched,
// so a pass interrupted midway is safe to resume. A row whose old ciphertext
// fails authentication aborts the pass (fail closed) and is left fully
// unchanged. Errors carry no key or owner material.
func (s *Service) ReencryptFeedKeys(ctx context.Context, fromVersion, toVersion int) (FeedKeyReencryptResult, error) {
	if s.FeedKeys == nil {
		return FeedKeyReencryptResult{}, errFeedKeyCipherNotConfigured
	}
	if fromVersion == toVersion {
		return FeedKeyReencryptResult{}, errors.New("re-encrypt feed keys: fromVersion and toVersion must differ")
	}
	if !s.FeedKeys.HasVersion(fromVersion) {
		return FeedKeyReencryptResult{}, fmt.Errorf("re-encrypt feed keys: source version %d is not loaded", fromVersion)
	}
	if !s.FeedKeys.HasVersion(toVersion) {
		return FeedKeyReencryptResult{}, fmt.Errorf("re-encrypt feed keys: target version %d is not loaded", toVersion)
	}

	registries, err := s.Store.ListRegistries(ctx)
	if err != nil {
		return FeedKeyReencryptResult{}, fmt.Errorf("re-encrypt feed keys: %w", err)
	}
	res := FeedKeyReencryptResult{}
	for _, registry := range registries {
		// Only the ID is passed: the row's owner and envelope are re-read
		// inside the per-row transaction, so rotation never uses (or can be
		// skewed by) a stale enumerated owner.
		ok, err := s.Store.ReencryptRegistryFeedKey(ctx, registry.ID, fromVersion, toVersion, s.FeedKeys)
		if err != nil {
			return res, err
		}
		if ok {
			res.Reencrypted++
		} else {
			res.Skipped++
		}
	}
	return res, nil
}

// WithDecryptedFeedKey resolves the transient plaintext signing key for a
// registry from the row's OWN current stored context (fresh read that also
// validates the envelope invariant) and hands it to fn as mutable bytes OWNED
// by this operation. The bytes are valid only inside fn (the callback is the
// immediate signing boundary); the buffer is zeroed after fn returns, on both
// success and error paths, and is never stringified or persisted. Errors
// never contain key or owner material.
func (s *Service) WithDecryptedFeedKey(ctx context.Context, registryID int64, fn func([]byte) error) error {
	if s.FeedKeys == nil {
		return errFeedKeyCipherNotConfigured
	}
	if fn == nil {
		return errors.New("resolve feed key: nil callback")
	}
	row, err := s.Store.FindRegistryByID(ctx, registryID)
	if err != nil {
		return fmt.Errorf("resolve feed key: %w", err)
	}
	if !row.FeedKeySet {
		return errors.New("registry has no stored encrypted feed key")
	}
	plaintext, err := s.FeedKeys.Decrypt(row.ID, row.FeedOwnerAddress, row.FeedKey)
	if err != nil {
		return err
	}
	defer zeroBytes(plaintext)
	return fn(plaintext)
}

func (s *Service) RegisterAndAcceptInvite(ctx context.Context, token string, email string, password string) (User, Invite, string, error) {
	user, sessionToken, err := s.RegisterUser(ctx, email, password)
	if err != nil {
		return User{}, Invite{}, "", err
	}
	invite, err := s.AcceptInvite(ctx, token, user.ID)
	if err != nil {
		return User{}, Invite{}, "", err
	}
	return user, invite, sessionToken, nil
}

func (s *Service) IssueRegistryToken(ctx context.Context, host string, scope string, email string, password string) (string, error) {
	if s.RegistryTokens == nil {
		return "", &classifiedFailure{cause: causeSigning, class: tokenClassSigning}
	}
	user, err := s.Store.FindUserByEmail(ctx, email)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// Unknown account: comparable bcrypt work, generic failure (no
			// account enumeration via the token endpoint).
			_ = bcrypt.CompareHashAndPassword([]byte(dummyPasswordHash), []byte(password))
			return "", &classifiedFailure{cause: causeUnknownAccount, class: tokenClassCredential}
		}
		// A backend/datastore failure: classify it (never "unknown_account")
		// so operators can diagnose while the public response stays generic.
		return "", &classifiedFailure{cause: causeDatastore, class: tokenClassBackend}
	}
	if !comparePassword(user.PasswordHash, password) {
		return "", &classifiedFailure{cause: causeInvalidPassword, class: tokenClassCredential}
	}
	registry, err := s.Store.FindRegistryByHost(ctx, host)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// The caller chose the host, so a missing registry reveals nothing
			// about users or credentials.
			return "", &classifiedFailure{cause: causeRegistryNotFound, class: tokenClassNotFound}
		}
		return "", &classifiedFailure{cause: causeDatastore, class: tokenClassBackend}
	}

	membership, err := s.Store.FindMembership(ctx, registry.ID, user.ID)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			return "", &classifiedFailure{cause: causeDatastore, class: tokenClassBackend}
		}
		// Authenticated issuance, including scope-less Docker login, is
		// membership-bound. Public pull remains available only through the
		// separate unauthenticated token path.
		return "", &classifiedFailure{cause: causeForbidden, class: tokenClassForbidden}
	}

	// A scope-less request is the Docker CLI's `docker login` credential
	// check: credentials and registry are already verified above, so answer
	// with a token that grants no repository access.
	if scope == "" {
		tok, err := s.RegistryTokens.IssueLogin("user:"+strconv.FormatInt(user.ID, 10), host, time.Minute)
		if err != nil {
			return "", &classifiedFailure{cause: causeSigning, class: tokenClassSigning}
		}
		return tok, nil
	}

	repository, actions, err := auth.ParseDockerScope(scope)
	if err != nil {
		return "", &classifiedFailure{cause: causeInvalidScope, class: tokenClassMalformed}
	}

	// Capabilities are the SOLE authorization source: the token subject is the
	// stable user:<id> actor, and the scope check is a capability check derived
	// from the membership role.
	capabilities, _ := CapabilitiesForRole(membership.Role)
	for _, a := range actions {
		switch a {
		case auth.ActionPush:
			if !capabilities.CanPush {
				return "", &classifiedFailure{cause: causeForbidden, class: tokenClassForbidden}
			}
		case auth.ActionPull:
			if !capabilities.CanPull && !registry.AnonymousPull {
				return "", &classifiedFailure{cause: causeForbidden, class: tokenClassForbidden}
			}
		}
	}

	return s.classifiedIssue(host, ActorForUserID(user.ID), repository, actions)
}

// IssueAnonymousRegistryToken answers a /token request that carries no
// credentials (podman/docker pulling a public repo). It issues a pull-only
// token for the "anonymous" subject, and only when the registry allows
// anonymous pull; anything else is a credential failure so the client is
// re-challenged for basic auth.
func (s *Service) IssueAnonymousRegistryToken(ctx context.Context, host string, scope string) (string, error) {
	if s.RegistryTokens == nil {
		return "", &classifiedFailure{cause: causeSigning, class: tokenClassSigning}
	}
	// Every non-issuable case (unknown host, no scope, policy off, bad scope)
	// is the same credential failure, so an unauthenticated caller learns
	// nothing about which registries exist.
	deny := &classifiedFailure{cause: causeUnknownAccount, class: tokenClassCredential}
	if host == "" || scope == "" {
		return "", deny
	}
	registry, err := s.Store.FindRegistryByHost(ctx, host)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", deny
		}
		return "", &classifiedFailure{cause: causeDatastore, class: tokenClassBackend}
	}
	if !registry.AnonymousPull {
		return "", deny
	}
	repository, actions, err := auth.ParseDockerScope(scope)
	if err != nil {
		return "", deny
	}
	for _, a := range actions {
		if a != auth.ActionPull {
			return "", deny
		}
	}
	return s.classifiedIssue(host, auth.AnonymousSubject, repository, actions)
}

// classifiedIssue signs a registry token, classifying any failure as signing
// (never exposing the internal issuer error text).
func (s *Service) classifiedIssue(service, subject, repository string, actions []auth.Action) (string, error) {
	if s.RegistryTokens == nil {
		return "", &classifiedFailure{cause: causeSigning, class: tokenClassSigning}
	}
	tok, err := s.RegistryTokens.Issue(context.Background(), auth.RegistryTokenRequest{
		Subject:    subject,
		Service:    service,
		Repository: repository,
		Actions:    actions,
		TTL:        time.Hour,
	})
	if err != nil {
		return "", &classifiedFailure{cause: causeSigning, class: tokenClassSigning}
	}
	return tok, nil
}

func UserIDFromSubject(subject string) (int64, error) {
	var id int64
	if _, err := fmt.Sscanf(subject, "user:%d", &id); err != nil {
		return 0, fmt.Errorf("invalid subject %q", subject)
	}
	return id, nil
}

func membershipSubjects(memberships []Membership) []MembershipSubject {
	subjects := make([]MembershipSubject, 0, len(memberships))
	for _, membership := range memberships {
		subjects = append(subjects, MembershipSubject{
			UserID:  membership.UserID,
			Role:    membership.Role,
			CanPull: membership.CanPull,
			CanPush: membership.CanPush,
		})
	}
	return subjects
}

func buildAuthPolicyDocument(registry Registry, subjects []MembershipSubject) spec.AuthPolicyDocument {
	pullActors, pushActors := policyActorsForSubjects(subjects, registry.AnonymousPull)
	return spec.AuthPolicyDocument{
		Version:       1,
		DefaultAccess: "deny",
		DefaultRepo: &spec.RepoAuthPolicyEntry{
			Pull: pullActors,
			Push: pushActors,
		},
		Repos: map[string]spec.RepoAuthPolicyEntry{},
	}
}

func buildStampPolicyDocument(registry Registry, subjects []MembershipSubject) spec.StampPolicyDocument {
	_, pushActors := policyActorsForSubjects(subjects, registry.AnonymousPull)
	return spec.StampPolicyDocument{
		Version: 1,
		DefaultPolicy: spec.StampAccessPolicy{
			BatchID:      registry.DefaultStampBatchID,
			AllowPushFor: pushActors,
		},
		Repos: map[string]spec.StampAccessPolicy{},
	}
}

// generatePrivateKeyBytes returns 32 fresh cryptographically random bytes:
// the raw feed-owner signing key. The caller owns the slice and MUST wipe it
// (zeroBytes) once the immediate operation is done; it is never stringified.
func generatePrivateKeyBytes() ([]byte, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return nil, err
	}
	return raw, nil
}
