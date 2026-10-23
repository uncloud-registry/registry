import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { authenticatedSession, sessionUser } from "../lib/api/fixtures";
import { ApiError, ApiNetworkError } from "../lib/api/errors";
import { getDefaultClient, setDefaultClient, useSessionStore } from "../lib/stores/session";
import type { ApiClient } from "../lib/api/client";
import { deferred } from "./support/react";

function jsonResponseLike(body: unknown, status: number): Response {
  const bytes = new TextEncoder().encode(JSON.stringify(body));
  let done = false;
  return {
    status,
    headers: { get: () => String(bytes.byteLength) },
    body: {
      getReader: () => ({
        read: async () =>
          done ? { done: true, value: undefined } : ((done = true), { done: false, value: bytes }),
        cancel: async () => undefined,
      }),
    },
  } as unknown as Response;
}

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
    setDefaultClient(null);
    useSessionStore.getState().reset();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    setDefaultClient(null);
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

  it("ignores a stale successful bootstrap after reset", async () => {
    const pending = deferred<typeof authenticatedSession>();
    const client = { call: vi.fn(() => pending.promise) } as unknown as ApiClient;

    const bootstrap = useSessionStore.getState().bootstrap(client);
    expect(useSessionStore.getState().status).toBe("loading");
    useSessionStore.getState().reset();

    pending.resolve(authenticatedSession);
    await bootstrap;

    expect(useSessionStore.getState().status).toBe("anonymous");
    expect(useSessionStore.getState().user).toBeNull();
    expect(useSessionStore.getState().csrfToken).toBeNull();
  });
});

describe("default client global session reset", () => {
  beforeEach(() => {
    setDefaultClient(null);
    useSessionStore.getState().reset();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    setDefaultClient(null);
  });

  it("clears the in-memory session on a contract-valid 401 from any operation", async () => {
    await useSessionStore.getState().bootstrap(successClient());
    expect(useSessionStore.getState().csrfToken).not.toBeNull();

    const storage = watchStorage();
    const fetchMock = vi.fn(async () =>
      jsonResponseLike(
        { error: { code: "unauthenticated", message: "no session", retryable: false } },
        401,
      ),
    );
    vi.stubGlobal("fetch", fetchMock);

    const client = getDefaultClient();
    await expect(client.call("listRegistries")).rejects.toBeInstanceOf(ApiError);

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const state = useSessionStore.getState();
    expect(state.status).toBe("anonymous");
    expect(state.user).toBeNull();
    expect(state.csrfToken).toBeNull();
    expect(storage.calls).toEqual([]);
  });

  it("ignores a stale 401 from a request started before a newer bootstrap", async () => {
    await useSessionStore.getState().bootstrap(successClient());
    const response = deferred<Response>();
    vi.stubGlobal("fetch", vi.fn(() => response.promise));

    const staleRequest = getDefaultClient().call("listRegistries");
    await useSessionStore.getState().bootstrap(successClient());
    response.resolve(
      jsonResponseLike(
        { error: { code: "unauthenticated", message: "old session", retryable: false } },
        401,
      ),
    );

    await expect(staleRequest).rejects.toBeInstanceOf(ApiError);
    expect(useSessionStore.getState().status).toBe("authenticated");
    expect(useSessionStore.getState().user).toEqual(sessionUser);
    expect(useSessionStore.getState().csrfToken).toBe(authenticatedSession.csrfToken);
  });
});
