import { create } from "zustand";
import { FetchApiClient } from "../api/client";
import type { ApiClient, RequestOptions } from "../api/client";
import { ApiError } from "../api/errors";
import { ERROR_STATUS } from "../api/types";
import type { OperationId, OperationResponseMap, User } from "../api/types";

export type SessionStatus = "anonymous" | "loading" | "authenticated";
export type SessionEndReason = "unauthenticated" | "logout" | "unavailable" | null;

export interface SessionState {
  readonly status: SessionStatus;
  readonly user: User | null;
  readonly csrfToken: string | null;
  readonly endReason: SessionEndReason;
  bootstrap(client?: ApiClient): Promise<void>;
  reset(reason?: Exclude<SessionEndReason, null>): void;
}

const UNAUTHENTICATED_STATUS = ERROR_STATUS.unauthenticated;

let defaultClient: ApiClient | null = null;
let sessionGeneration = 0;

class SessionAwareApiClient implements ApiClient {
  constructor(private readonly inner: ApiClient) {}

  async call<K extends OperationId>(
    operationId: K,
    options?: RequestOptions<K>,
  ): Promise<OperationResponseMap[K]> {
    const generation = sessionGeneration;
    try {
      return await this.inner.call(operationId, options);
    } catch (error) {
      if (
        error instanceof ApiError &&
        error.status === UNAUTHENTICATED_STATUS &&
        generation === sessionGeneration
      ) {
        useSessionStore.getState().reset("unauthenticated");
      }
      throw error;
    }
  }
}

export function getDefaultClient(): ApiClient {
  if (defaultClient === null) {
    const transport = new FetchApiClient({
      getCsrfToken: () => useSessionStore.getState().csrfToken,
    });
    defaultClient = new SessionAwareApiClient(transport);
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
  endReason: null,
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
        endReason: null,
      });
    } catch (error) {
      if (generation !== sessionGeneration) return;
      if (error instanceof ApiError && error.status === UNAUTHENTICATED_STATUS) {
        get().reset("unauthenticated");
        return;
      }
      set({ ...ANONYMOUS, endReason: "unavailable" });
    }
  },
  reset(reason = "logout") {
    sessionGeneration += 1;
    set({ ...ANONYMOUS, endReason: reason });
  },
}));
