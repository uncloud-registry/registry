package controlplane

import (
	"sort"
	"strconv"

	"github.com/uncloud-registry/registry/internal/auth"
)

// Role vocabulary. The canonical roles are the ONLY role values persisted
// after migration 22; every legacy role string ("owner", "member", ...) is
// projected onto one of these at the write boundary and by the migration
// backfill. The legacy owner concept is represented by the admin role: the
// registry owner always holds an admin membership (enforced by schema).
const (
	RoleAdmin      = "admin"
	RoleMaintainer = "maintainer"
	RoleWriter     = "writer"
	RoleReader     = "reader"
)

// Capabilities is the pure, derived authorization view of a role. It is not
// persisted: the role is the single durable authority, and capabilities are
// always recomputed from it so the two can never drift. Its JSON shape is the
// frozen-contract vocabulary, so it never renames or omits a field.
type Capabilities struct {
	CanPull          bool `json:"canPull"`
	CanPush          bool `json:"canPush"`
	CanCreateRepo    bool `json:"canCreateRepo"`
	CanManageMembers bool `json:"canManageMembers"`
	CanTopUp         bool `json:"canTopUp"`
}

// Capability names one of the six registry capabilities. It exists so service
// authorization is expressed as a capability check against a role, never as a
// raw role-string comparison scattered through the handlers.
type Capability int

const (
	CapPull Capability = iota
	CapPush
	CapManageRepositories
	CapManageStorage
	CapManageMembers
	CapManageSettings
)

// Has reports whether this capability set grants cap.
func (c Capabilities) Has(cap Capability) bool {
	switch cap {
	case CapPull:
		return c.CanPull
	case CapPush:
		return c.CanPush
	case CapManageRepositories:
		return c.CanCreateRepo
	case CapManageStorage:
		return c.CanTopUp
	case CapManageMembers:
		return c.CanManageMembers
	case CapManageSettings:
		return c.CanManageMembers
	default:
		return false
	}
}

// ActorForUserID is the stable policy actor identity for a user. Registry
// tokens and policy documents use exactly this form; no role-derived actor is
// ever emitted.
func ActorForUserID(id int64) string {
	return "user:" + strconv.FormatInt(id, 10)
}

// PolicyActors derives the auth-policy pull and push actor lists from the
// registry's memberships. Actors are emitted in stable user-ID order so a
// recomputed policy document is deterministic. Only members whose role grants
// the capability appear; an unknown/legacy role fails closed (omitted). The
// exact auth.AnonymousSubject is prepended to pull only when anonymous pull is
// enabled.
func PolicyActors(memberships []Membership, anonymousPull bool) (pull, push []string) {
	actors := make([]memberActor, 0, len(memberships))
	for _, membership := range memberships {
		actors = append(actors, memberActor{userID: membership.UserID, role: membership.Role})
	}
	return policyActors(actors, anonymousPull)
}

// policyActorsForSubjects is the MembershipSubject projection used by the
// publisher and the outbox payload builders.
func policyActorsForSubjects(subjects []MembershipSubject, anonymousPull bool) (pull, push []string) {
	actors := make([]memberActor, 0, len(subjects))
	for _, subject := range subjects {
		actors = append(actors, memberActor{userID: subject.UserID, role: subject.Role})
	}
	return policyActors(actors, anonymousPull)
}

type memberActor struct {
	userID int64
	role   string
}

func policyActors(actors []memberActor, anonymousPull bool) (pull, push []string) {
	sort.Slice(actors, func(i, j int) bool { return actors[i].userID < actors[j].userID })
	for _, actor := range actors {
		caps, ok := CapabilitiesForRole(actor.role)
		if !ok {
			continue
		}
		if caps.CanPull {
			pull = append(pull, ActorForUserID(actor.userID))
		}
		if caps.CanPush {
			push = append(push, ActorForUserID(actor.userID))
		}
	}
	if anonymousPull {
		pull = append([]string{auth.AnonymousSubject}, pull...)
	}
	return pull, push
}

// CapabilitiesForRole maps a canonical role to its capability set. Unknown or
// legacy roles fail closed: zero capabilities and false, never a partial grant.
func CapabilitiesForRole(role string) (Capabilities, bool) {
	switch role {
	case RoleAdmin:
		return Capabilities{CanPull: true, CanPush: true, CanCreateRepo: true, CanManageMembers: true, CanTopUp: true}, true
	case RoleMaintainer:
		return Capabilities{CanPull: true, CanPush: true, CanCreateRepo: true}, true
	case RoleWriter:
		return Capabilities{CanPull: true, CanPush: true}, true
	case RoleReader:
		return Capabilities{CanPull: true}, true
	default:
		return Capabilities{}, false
	}
}

// legacyFlagProjectionForRole returns the exact legacy can_pull/can_push
// projection a canonical role must carry. It is the single source of truth for
// the schema's role/flag agreement invariant.
func legacyFlagProjectionForRole(role string) (canPull, canPush bool, ok bool) {
	switch role {
	case RoleAdmin, RoleMaintainer, RoleWriter:
		return true, true, true
	case RoleReader:
		return true, false, true
	default:
		return false, false, false
	}
}

// strongerCanonicalRole returns the more privileged canonical role. Role
// capabilities are intentionally nested in this order for invitation merges.
func strongerCanonicalRole(a, b string) (string, bool) {
	rank := func(role string) (int, bool) {
		switch role {
		case RoleReader:
			return 1, true
		case RoleWriter:
			return 2, true
		case RoleMaintainer:
			return 3, true
		case RoleAdmin:
			return 4, true
		default:
			return 0, false
		}
	}
	aRank, aOK := rank(a)
	bRank, bOK := rank(b)
	if !aOK || !bOK {
		return "", false
	}
	if bRank > aRank {
		return b, true
	}
	return a, true
}

// canonicalRoleForWrite resolves a requested role and legacy permission flags
// into the canonical role plus its exact projection. A canonical role wins and
// has its flags normalized to the projection; the legacy owner/admin aliases
// resolve to admin; any other (legacy "member" or unknown) role is derived from
// the flags. A request that grants neither capability is rejected rather than
// upgraded or downgraded silently.
func canonicalRoleForWrite(role string, canPull, canPush bool) (string, bool, bool, bool) {
	switch role {
	case RoleAdmin, "owner":
		return RoleAdmin, true, true, true
	case RoleMaintainer:
		return RoleMaintainer, true, true, true
	case RoleWriter:
		return RoleWriter, true, true, true
	case RoleReader:
		return RoleReader, true, false, true
	}
	switch {
	case canPush:
		return RoleWriter, true, true, true
	case canPull:
		return RoleReader, true, false, true
	default:
		return "", false, false, false
	}
}
