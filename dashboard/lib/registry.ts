/**
 * Registry-request field validation. The create request requires only `slug`;
 * the server derives host and ENS name.
 */

export const REGISTRY_SLUG_PATTERN = /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/;
export const REGISTRY_SLUG_MAX_LENGTH = 63;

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
