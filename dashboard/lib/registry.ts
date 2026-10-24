/**
 * Registry-name validation and identifier derivation. Validation is exactly
 * the frozen contract grammar/limits — nothing more — so the Name step never
 * invents additional client-side rules.
 */

export const REGISTRY_SLUG_PATTERN = /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/;

export function validateRegistryName(value: string): string | null {
  if (typeof value !== "string" || value.length === 0) {
    return "Enter a registry name.";
  }
  if (value.length > 63) {
    return "Registry names are at most 63 characters.";
  }
  if (!REGISTRY_SLUG_PATTERN.test(value)) {
    return "Use lowercase letters, numbers, and hyphens, starting and ending with a letter or number.";
  }
  return null;
}

export interface RegistryIdentifiers {
  readonly slug: string;
  readonly host: string;
  readonly ensName: string;
}

/**
 * Derives the create-request host and ENS name from the slug. The host domain
 * is a mocked-task placeholder: the frozen `Chain` payload carries no registry
 * domain, so the real host derivation is revisited at Phase 5.8 integration.
 */
export function registryIdentifiers(slug: string): RegistryIdentifiers {
  return {
    slug,
    host: `${slug}.example.com`,
    ensName: `${slug}.eth`,
  };
}
