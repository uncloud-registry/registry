import { ROLES } from "../../lib/api/types";
import type { Capabilities, Role } from "../../lib/api/types";

/** Presentation-only role mirrors. Authorization always comes from the API DTO. */
export const ROLE_CAPABILITIES: Readonly<Record<Role, Capabilities>> = {
  admin: { canPull: true, canPush: true, canCreateRepo: true, canManageMembers: true, canTopUp: true },
  maintainer: { canPull: true, canPush: true, canCreateRepo: true, canManageMembers: false, canTopUp: false },
  writer: { canPull: true, canPush: true, canCreateRepo: false, canManageMembers: false, canTopUp: false },
  reader: { canPull: true, canPush: false, canCreateRepo: false, canManageMembers: false, canTopUp: false },
};

export function roleCapabilitiesFor(role: Role): Capabilities {
  return { ...ROLE_CAPABILITIES[role] };
}

export function isKnownRole(value: string): value is Role {
  return (ROLES as readonly string[]).includes(value);
}

export function canEditMember(member: { isOwner: boolean }, actor: { canManageMembers: boolean }): boolean {
  return !member.isOwner && actor.canManageMembers;
}
