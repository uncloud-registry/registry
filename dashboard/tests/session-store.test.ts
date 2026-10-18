import { beforeEach, describe, expect, it, vi } from "vitest";
import { authenticatedSession, sessionUser } from "../lib/api/fixtures";
import { ApiError, ApiNetworkError } from "../lib/api/errors";
import { useSessionStore } from "../lib/stores/session";
import type { ApiClient } from "../lib/api/client";

function successClient(): ApiClient {
  return { call: vi.fn(async () => authenticatedSession) } as unknown as ApiClient;
}

interface StorageWatch {
  readonly calls: string[];
}

function watchStorage(): StorageWatch {
  const calls: string[] = [];
  for (const method of ["getItem", "setItem", "removeItem", "clear", "key"] as const) {
    vi.spyOn(Storage.prototype, method).mockImplementation(() => {
      calls.push(method);
      throw new Error(`storage.${method} must never be called`);
    });
  }
  return { calls };
}

describe("session store (memory only)", () => {
  beforeEach(() => {
    useSessionStore.getState().reset();
  });

  it("bootstraps the user and CSRF token into memory without touching storage", async () => {
    const storage = watchStorage();

    await useSessionStore.getState().bootstrap(successClient());

    const state = useSessionStore.getState();
    expect(state.status).toBe("authenticated");
    expect(state.user).toEqual(sessionUser);
    expect(state.csrfToken).toBe(authenticatedSession.csrfToken);
    expect(storage.calls).toEqual([]);
  });

  it("is never rehydrated from storage on import or reset", () => {
    const storage = watchStorage();
    useSessionStore.getState().reset();
    expect(useSessionStore.getState().csrfToken).toBeNull();
    expect(storage.calls).toEqual([]);
  });

  it("resets to anonymous when a 401 unauthenticated error arrives", async () => {
    await useSessionStore.getState().bootstrap(successClient());
    expect(useSessionStore.getState().status).toBe("authenticated");

    const storage = watchStorage();
    const failure: ApiClient = {
      call: vi.fn(async () => {
        throw new ApiError("unauthenticated", 401, false);
      }),
    };

    await useSessionStore.getState().bootstrap(failure);

    const state = useSessionStore.getState();
    expect(state.status).toBe("anonymous");
    expect(state.user).toBeNull();
    expect(state.csrfToken).toBeNull();
    expect(storage.calls).toEqual([]);
  });

  it("clears memory on a network failure without rejecting or touching storage", async () => {
    await useSessionStore.getState().bootstrap(successClient());

    const storage = watchStorage();
    const failure: ApiClient = {
      call: vi.fn(async () => {
        throw new ApiNetworkError();
      }),
    };

    await expect(useSessionStore.getState().bootstrap(failure)).resolves.toBeUndefined();

    const state = useSessionStore.getState();
    expect(state.status).toBe("anonymous");
    expect(state.user).toBeNull();
    expect(state.csrfToken).toBeNull();
    expect(storage.calls).toEqual([]);
  });

  it("drops the CSRF token on logout via reset without storage", async () => {
    await useSessionStore.getState().bootstrap(successClient());
    const storage = watchStorage();

    useSessionStore.getState().reset();

    expect(useSessionStore.getState().csrfToken).toBeNull();
    expect(useSessionStore.getState().user).toBeNull();
    expect(storage.calls).toEqual([]);
  });
});
