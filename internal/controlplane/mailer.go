package controlplane

import (
	"context"
	"time"
)

// InviteMail is the delivery model for a single collaborator-invite email. It
// carries only the data the rendered message needs; it deliberately has no raw
// token field — the token exists only inside AcceptURL and the persisted
// one-way digest. Callers must treat AcceptURL as secret material (never log
// it) and treat every address field as untrusted text that the renderer must
// escape.
type InviteMail struct {
	// To is the normalized recipient address.
	To string
	// InviterEmail is the normalized address of the principal who invited the
	// recipient (rendered as "inviter").
	InviterEmail string
	// RegistryHost is the registry hostname the recipient is invited into.
	RegistryHost string
	// Role is the canonical invite role (admin|maintainer|writer|reader); the
	// renderer expands it to plain language.
	Role string
	// AcceptURL is the one-time external accept link ({external}/accept?token=...).
	AcceptURL string
	// ExpiresAt is the invite's expiry, rendered for the recipient.
	ExpiresAt time.Time
}

// InviteMailer delivers an invite email. It is the LOCKED interface for SMTP
// delivery: implementations must not widen it. A nil InviteMailer on a Service
// means manual delivery (the one-time link is returned to the inviter).
type InviteMailer interface {
	SendInvite(context.Context, InviteMail) error
}

// roleLabel expands a canonical role to its plain-language label. Unknown roles
// are passed through verbatim (fail-safe, never an empty label).
func roleLabel(role string) string {
	switch role {
	case RoleAdmin:
		return "Administrator"
	case RoleMaintainer:
		return "Maintainer"
	case RoleWriter:
		return "Writer"
	case RoleReader:
		return "Reader"
	default:
		return role
	}
}
