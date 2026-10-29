import { useSessionStore } from "./stores/session";

export interface Credentials {
  readonly email: string;
  readonly password: string;
}

export type AuthMode = "login" | "register";

/**
 * Fixed same-origin authentication endpoints. They already coexist with the
 * frozen `/api/v1` contract, which deliberately declares no auth operations;
 * the real cookie/session wiring is Task 5.8. Screens never construct paths
 * from user input — only these constants are used.
 */
export const AUTH_ENDPOINTS = {
  login: "/api/auth/login",
  register: "/api/users/register",
  logout: "/api/auth/logout",
} as const;

export type AuthFailureKind =
  | "invalid_credentials"
  | "validation"
  | "conflict"
  | "rate_limited"
  | "network"
  | "aborted"
  | "unexpected";

/** A bounded, data-free authentication failure. Never carries credentials or response bodies. */
export class AuthRequestError extends Error {
  readonly kind: AuthFailureKind;

  constructor(kind: AuthFailureKind) {
    super("authentication request failed");
    this.name = "AuthRequestError";
    this.kind = kind;
  }
}

/** The credential request succeeded, but the resulting session could not be checked. */
export class AuthSessionVerificationError extends Error {
  constructor() {
    super("authentication session verification failed");
    this.name = "AuthSessionVerificationError";
  }
}

export interface AuthGateway {
  authenticate(mode: AuthMode, credentials: Credentials, signal?: AbortSignal): Promise<void>;
  logout(signal?: AbortSignal): Promise<void>;
}

export interface FetchAuthGatewayOptions {
  readonly fetch?: typeof globalThis.fetch;
  readonly getCsrfToken?: () => string | null | undefined;
}

function isAbortName(error: unknown): boolean {
  return error instanceof Error && error.name === "AbortError";
}

/**
 * Same-origin authentication gateway. It posts only the two credential fields,
 * maps every failure to a fixed, data-free error, and never touches browser
 * storage.
 */
export class FetchAuthGateway implements AuthGateway {
  private readonly fetchImpl: typeof globalThis.fetch;
  private readonly getCsrfToken: () => string | null | undefined;

  constructor(options: FetchAuthGatewayOptions = {}) {
    this.fetchImpl =
      options.fetch ??
      ((...args: Parameters<typeof globalThis.fetch>) => globalThis.fetch(...args));
    this.getCsrfToken = options.getCsrfToken ?? (() => null);
  }

  async authenticate(
    mode: AuthMode,
    credentials: Credentials,
    signal?: AbortSignal,
  ): Promise<void> {
    const path = mode === "login" ? AUTH_ENDPOINTS.login : AUTH_ENDPOINTS.register;
    const headers: Record<string, string> = { "content-type": "application/json" };
    const token = this.getCsrfToken();
    if (typeof token === "string" && token.length > 0) {
      headers["x-csrf-token"] = token;
    }
    let response: Response;
    try {
      response = await this.fetchImpl(path, {
        method: "POST",
        headers,
        body: JSON.stringify({ email: credentials.email, password: credentials.password }),
        credentials: "same-origin",
        signal,
      });
    } catch (error) {
      if (signal?.aborted || isAbortName(error)) throw new AuthRequestError("aborted");
      throw new AuthRequestError("network");
    }
    if (response.ok) return;
    switch (response.status) {
      case 400:
        throw new AuthRequestError("validation");
      case 401:
        throw new AuthRequestError("invalid_credentials");
      case 409:
        throw new AuthRequestError("conflict");
      case 429:
        throw new AuthRequestError("rate_limited");
      default:
        throw new AuthRequestError("unexpected");
    }
  }

  async logout(signal?: AbortSignal): Promise<void> {
    const headers: Record<string, string> = {};
    const token = this.getCsrfToken();
    if (typeof token === "string" && token.length > 0) {
      headers["x-csrf-token"] = token;
    }
    let response: Response;
    try {
      response = await this.fetchImpl(AUTH_ENDPOINTS.logout, {
        method: "POST",
        headers,
        credentials: "same-origin",
        signal,
      });
    } catch (error) {
      if (signal?.aborted || isAbortName(error)) throw new AuthRequestError("aborted");
      throw new AuthRequestError("network");
    }
    // A rejected logout must never look successful: the session cookie may
    // still be valid. Reject with a bounded, data-free error and never read the
    // response body, so no server detail can leak through the UI.
    if (!response.ok) throw new AuthRequestError("unexpected");
  }
}

let defaultGateway: AuthGateway | null = null;

export function getDefaultAuthGateway(): AuthGateway {
  if (defaultGateway === null) {
    defaultGateway = new FetchAuthGateway({
      getCsrfToken: () => useSessionStore.getState().csrfToken,
    });
  }
  return defaultGateway;
}

export function setDefaultAuthGateway(next: AuthGateway | null): void {
  defaultGateway = next;
}
