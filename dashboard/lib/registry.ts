/**
 * Registry-request field validation. Validation is exactly the frozen contract
 * grammar/limits — nothing more — so the Name step never invents additional
 * client-side rules. The create request requires `slug`, `host`, and `ensName`
 * exactly; none of them are derived from the others.
 */

export const REGISTRY_SLUG_PATTERN = /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/;
export const REGISTRY_SLUG_MAX_LENGTH = 63;
export const REGISTRY_HOST_MAX_LENGTH = 253;
export const REGISTRY_ENS_MAX_LENGTH = 253;

export function validateRegistryName(value: string): string | null {
  if (typeof value !== "string" || value.length === 0) {
    return "Enter a registry name.";
  }
  if (value.length > REGISTRY_SLUG_MAX_LENGTH) {
    return "Registry names are at most 63 characters.";
  }
  if (!REGISTRY_SLUG_PATTERN.test(value)) {
    return "Use lowercase letters, numbers, and hyphens, starting and ending with a letter or number.";
  }
  return null;
}

/** Host validation: the contract only requires a non-empty string of at most 253 characters. */
export function validateRegistryHost(value: string): string | null {
  if (typeof value !== "string" || value.length === 0) {
    return "Enter a host.";
  }
  if (value.length > REGISTRY_HOST_MAX_LENGTH) {
    return "Hosts are at most 253 characters.";
  }
  return null;
}

/** ENS name validation: the contract only requires a non-empty string of at most 253 characters. */
export function validateRegistryEnsName(value: string): string | null {
  if (typeof value !== "string" || value.length === 0) {
    return "Enter an ENS name.";
  }
  if (value.length > REGISTRY_ENS_MAX_LENGTH) {
    return "ENS names are at most 253 characters.";
  }
  return null;
}
