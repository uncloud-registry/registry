package controlplane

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
// always recomputed from it so the two can never drift.
type Capabilities struct {
	CanPull, CanPush, CanCreateRepo, CanManageMembers, CanTopUp bool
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
