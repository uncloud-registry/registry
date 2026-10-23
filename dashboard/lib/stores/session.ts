import { create } from "zustand";
import { FetchApiClient } from "../api/client";
import type { ApiClient } from "../api/client";
import { ApiError } from "../api/errors";
import { ERROR_STATUS } from "../api/types";
import type { User } from "../api/types";

export type SessionStatus = "anonymous" | "loading" | "authenticated";

export interface SessionState {
  readonly status: SessionStatus;
  readonly user: User | null;
  readonly csrfToken: string | null;
  bootstrap(client?: ApiClient): Promise<void>;
  reset(): void;
}

const UNAUTHENTICATED_STATUS = ERROR_STATUS.unauthenticated;

let defaultClient: ApiClient | null = null;
let sessionGeneration = 0;

export function getDefaultClient(): ApiClient {
  if (defaultClient === null) {
    defaultClient = new FetchApiClient({
      getCsrfToken: () => useSessionStore.getState().csrfToken,
      onUnauthorized: () => useSessionStore.getState().reset(),
    });
  }
  return defaultClient;
}

export function setDefaultClient(client: ApiClient | null): void {
  defaultClient = client;
}

const ANONYMOUS = { status: "anonymous", user: null, csrfToken: null } as const;

/**
 * Holds the session user and CSRF token in memory only. No persistence layer is
 * wired, so browser storage APIs are never touched by bootstrap or reset.
 */
export const useSessionStore = create<SessionState>()((set, get) => ({
  status: "anonymous",
  user: null,
  csrfToken: null,
  async bootstrap(client = getDefaultClient()) {
    const generation = ++sessionGeneration;
    set({ status: "loading" });
    try {
      const session = await client.call("getSession");
      if (generation !== sessionGeneration) return;
      set({
        status: "authenticated",
        user: session.user,
        csrfToken: session.csrfToken,
      });
    } catch (error) {
      if (generation !== sessionGeneration) return;
      if (error instanceof ApiError && error.status === UNAUTHENTICATED_STATUS) {
        get().reset();
        return;
      }
      set({ ...ANONYMOUS });
    }
  },
  reset() {
    sessionGeneration += 1;
    set({ ...ANONYMOUS });
  },
}));
