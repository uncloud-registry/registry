package controlplane

import "time"

// Public DTOs and explicit conversions are the single trust boundary through
// which persistence records reach the HTTP API and UI. Persistence structs
// (User, Registry, Membership, Invite) must never be marshaled or handed to a
// template directly; secrets such as User.PasswordHash, Registry.FeedKey
// (the at-rest AES-GCM envelope for the feed-owner signing key), and
// Invite.TokenDigest (the one-way SHA-256 of the raw invite token) have no
// public representation.

type PublicUser struct {
	ID        int64     `json:"id"`
	Email     string    `json:"email"`
	CreatedAt time.Time `json:"createdAt"`
}

func NewPublicUser(user User) PublicUser {
	return PublicUser{
		ID:        user.ID,
		Email:     user.Email,
		CreatedAt: user.CreatedAt,
	}
}

type PublicRegistry struct {
	ID                  int64  `json:"id"`
	Slug                string `json:"slug"`
	Host                string `json:"host"`
	ENSName             string `json:"ensName"`
	FeedOwnerAddress    string `json:"feedOwnerAddress"`
	DefaultStampBatchID string `json:"defaultStampBatchID"`
	AnonymousPull       bool   `json:"anonymousPull"`
	// ProvisioningState is the canonical lifecycle vocabulary
	// (created|awaiting_funds|funded|buying|publishing|ready|failed). It is
	// not secret; it signals where the registry is in its lifecycle. It is
	// retained alongside the additive LifecycleState field for compatibility
	// until Task 4.9/5.8 replaces the legacy field.
	ProvisioningState string `json:"provisioningState"`
	// LifecycleState is the canonical lifecycle name for the frozen v1
	// contract (additive alias of ProvisioningState).
	LifecycleState string `json:"lifecycleState"`
	// Retryable reports whether a failed registry has a safe retry path.
	Retryable bool `json:"retryable"`
	// FailureReason is a bounded, non-secret failure summary (failed only).
	FailureReason *string `json:"failureReason,omitempty"`
	// PolicyPending reports an outstanding policy publication.
	PolicyPending bool      `json:"policyPending"`
	CreatedAt     time.Time `json:"createdAt"`
}

func NewPublicRegistry(registry Registry) PublicRegistry {
	return PublicRegistry{
		ID:                  registry.ID,
		Slug:                registry.Slug,
		Host:                registry.Host,
		ENSName:             registry.ENSName,
		FeedOwnerAddress:    registry.FeedOwnerAddress,
		DefaultStampBatchID: registry.DefaultStampBatchID,
		AnonymousPull:       registry.AnonymousPull,
		ProvisioningState:   registry.ProvisioningState,
		LifecycleState:      registry.ProvisioningState,
		Retryable:           registry.Retryable,
		FailureReason:       registry.FailureReason,
		PolicyPending:       registry.PolicyPending,
		CreatedAt:           registry.CreatedAt,
	}
}

func newPublicRegistries(registries []Registry) []PublicRegistry {
	out := make([]PublicRegistry, 0, len(registries))
	for _, registry := range registries {
		out = append(out, NewPublicRegistry(registry))
	}
	return out
}

type PublicMembership struct {
	ID         int64  `json:"id"`
	RegistryID int64  `json:"registryID"`
	UserID     int64  `json:"userID"`
	Email      string `json:"email"`
	Role       string `json:"role"`
	CanPull    bool   `json:"canPull"`
	CanPush    bool   `json:"canPush"`
	// Capabilities is the pure, derived authorization view of Role. Unknown
	// roles yield the zero value (fail closed).
	Capabilities Capabilities `json:"capabilities"`
	CreatedAt    time.Time    `json:"createdAt"`
}

func NewPublicMembership(membership Membership) PublicMembership {
	capabilities, _ := CapabilitiesForRole(membership.Role)
	return PublicMembership{
		ID:           membership.ID,
		RegistryID:   membership.RegistryID,
		UserID:       membership.UserID,
		Email:        membership.Email,
		Role:         membership.Role,
		CanPull:      membership.CanPull,
		CanPush:      membership.CanPush,
		Capabilities: capabilities,
		CreatedAt:    membership.CreatedAt,
	}
}

type PublicInvite struct {
	ID         int64  `json:"id"`
	RegistryID int64  `json:"registryID"`
	Email      string `json:"email"`
	Role       string `json:"role"`
	CanPull    bool   `json:"canPull"`
	CanPush    bool   `json:"canPush"`
	Status     string `json:"status"`
	// DeliveryStatus is the canonical invite delivery vocabulary
	// (sent|failed|manual). The internal delivery error class is deliberately
	// NOT exposed.
	DeliveryStatus string     `json:"deliveryStatus"`
	LastDeliveryAt *time.Time `json:"lastDeliveryAt,omitempty"`
	// InvitedBy is the normalized email of the principal who invited the
	// recipient. It is empty for migrated pre-Phase-4 invites whose historical
	// inviter is unknowable.
	InvitedBy string    `json:"invitedBy"`
	ExpiresAt time.Time `json:"expiresAt"`
	CreatedAt time.Time `json:"createdAt"`
}

func NewPublicInvite(invite Invite) PublicInvite {
	invitedBy := ""
	if invite.InvitedByEmail != nil {
		invitedBy = *invite.InvitedByEmail
	}
	return PublicInvite{
		ID:             invite.ID,
		RegistryID:     invite.RegistryID,
		Email:          invite.Email,
		Role:           invite.Role,
		CanPull:        invite.CanPull,
		CanPush:        invite.CanPush,
		Status:         invite.Status,
		DeliveryStatus: invite.DeliveryStatus,
		LastDeliveryAt: invite.LastDeliveryAt,
		InvitedBy:      invitedBy,
		ExpiresAt:      invite.ExpiresAt,
		CreatedAt:      invite.CreatedAt,
	}
}

// PublicRegistryDashboard is the UI view-model for the registry settings page.
// It carries public DTOs only so persistence records never reach the template.
type PublicRegistryDashboard struct {
	Registry    PublicRegistry     `json:"registry"`
	Memberships []PublicMembership `json:"memberships"`
	Invites     []PublicInvite     `json:"invites"`
}

func NewPublicRegistryDashboard(dashboard RegistryDashboard) PublicRegistryDashboard {
	memberships := make([]PublicMembership, 0, len(dashboard.Memberships))
	for _, membership := range dashboard.Memberships {
		memberships = append(memberships, NewPublicMembership(membership))
	}
	invites := make([]PublicInvite, 0, len(dashboard.Invites))
	for _, invite := range dashboard.Invites {
		invites = append(invites, NewPublicInvite(invite))
	}
	return PublicRegistryDashboard{
		Registry:    NewPublicRegistry(dashboard.Registry),
		Memberships: memberships,
		Invites:     invites,
	}
}
