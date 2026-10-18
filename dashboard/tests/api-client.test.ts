// @vitest-environment node
import { describe, expect, it, vi } from "vitest";
import {
  authenticatedSession,
  memberList,
  sentInvite,
  stampList,
  topUpOperation,
  topUpQuote,
} from "../lib/api/fixtures";
import {
  ApiAbortError,
  ApiError,
  ApiNetworkError,
  ApiProtocolError,
  ApiUsageError,
} from "../lib/api/errors";
import { FetchApiClient } from "../lib/api/client";
import type { ApiClient } from "../lib/api/client";
import type { OperationId } from "../lib/api/types";

const BATCH_ID = "a".repeat(64);
const SESSION = "session-secret-value";
const TOKEN = "csrf-secret-value";

interface RecordedCall {
  readonly url: string;
  readonly init: RequestInit;
}

function recordingFetch(
  handler: (url: string, init: RequestInit) => Response | Promise<Response>,
): { readonly fetchImpl: typeof globalThis.fetch; readonly calls: RecordedCall[] } {
  const calls: RecordedCall[] = [];
  const fetchImpl = (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const url = typeof input === "string" ? input : String(input);
    const resolved = init ?? {};
    calls.push({ url, init: resolved });
    return Promise.resolve(handler(url, resolved));
  };
  return { fetchImpl: fetchImpl as typeof globalThis.fetch, calls };
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function headersOf(init: RequestInit): Headers {
  return new Headers(init.headers as HeadersInit | undefined);
}

async function capture(promise: Promise<unknown>): Promise<Error> {
  try {
    await promise;
  } catch (error) {
    if (error instanceof Error) return error;
    throw error;
  }
  throw new Error("expected the call to reject");
}

function rawClient(client: FetchApiClient): (id: OperationId, options?: unknown) => Promise<unknown> {
  return client.call.bind(client) as (id: OperationId, options?: unknown) => Promise<unknown>;
}

describe("FetchApiClient request safety", () => {
  it("issues a same-origin GET without a JSON content type or CSRF header", async () => {
    const { fetchImpl, calls } = recordingFetch(() => jsonResponse(authenticatedSession));
    const client = new FetchApiClient({ fetch: fetchImpl, getCsrfToken: () => TOKEN });

    const session = await client.call("getSession");

    expect(session).toEqual(authenticatedSession);
    expect(calls).toHaveLength(1);
    expect(calls[0].url).toBe("/api/v1/session");
    expect(calls[0].init.method).toBe("GET");
    expect(calls[0].init.credentials).toBe("same-origin");
    expect(headersOf(calls[0].init).get("content-type")).toBeNull();
    expect(headersOf(calls[0].init).get("x-csrf-token")).toBeNull();
    expect(calls[0].init.body).toBeUndefined();
  });

  it("adds a JSON content type and the CSRF header only for a mutation body", async () => {
    const { fetchImpl, calls } = recordingFetch(() => jsonResponse(topUpOperation, 202));
    const client = new FetchApiClient({ fetch: fetchImpl, getCsrfToken: () => TOKEN });

    await client.call("startTopUp", {
      pathParams: { registryId: 4, batchId: BATCH_ID },
      body: { days: 30 },
    });

    expect(calls[0].url).toBe(`/api/v1/registries/4/stamps/${BATCH_ID}/topup`);
    expect(calls[0].init.method).toBe("POST");
    expect(calls[0].init.credentials).toBe("same-origin");
    expect(headersOf(calls[0].init).get("content-type")).toBe("application/json");
    expect(headersOf(calls[0].init).get("x-csrf-token")).toBe(TOKEN);
    expect(calls[0].init.body).toBe(JSON.stringify({ days: 30 }));
  });

  it("omits the CSRF header when no token is held, even for a mutation", async () => {
    const { fetchImpl, calls } = recordingFetch(() => jsonResponse(sentInvite));
    const client = new FetchApiClient({ fetch: fetchImpl, getCsrfToken: () => null });

    await client.call("createInvite", {
      pathParams: { registryId: 9 },
      body: { email: "bob@example.com", role: "reader" },
    });

    expect(headersOf(calls[0].init).get("x-csrf-token")).toBeNull();
    expect(headersOf(calls[0].init).get("content-type")).toBe("application/json");
  });

  it("propagates the caller AbortSignal and rejects a pre-aborted call before fetching", async () => {
    const { fetchImpl, calls } = recordingFetch(() => jsonResponse(authenticatedSession));
    const client = new FetchApiClient({ fetch: fetchImpl });
    const controller = new AbortController();

    await client.call("getSession", { signal: controller.signal });
    expect(calls[0].init.signal).toBe(controller.signal);

    const aborted = new AbortController();
    aborted.abort();
    await expect(
      client.call("getSession", { signal: aborted.signal }),
    ).rejects.toBeInstanceOf(ApiAbortError);
    expect(calls).toHaveLength(1);
  });

  it("normalizes an abort during flight into a fixed abort error", async () => {
    const { fetchImpl } = recordingFetch(
      (_url, init) =>
        new Promise<Response>((_resolve, reject) => {
          init.signal?.addEventListener("abort", () =>
            reject(new DOMException("aborted", "AbortError")),
          );
        }),
    );
    const client = new FetchApiClient({ fetch: fetchImpl });
    const controller = new AbortController();

    const pending = client.call("getSession", { signal: controller.signal });
    controller.abort();

    await expect(pending).rejects.toBeInstanceOf(ApiAbortError);
  });

  it("rejects an oversized declared Content-Length before reading the body", async () => {
    const response = {
      status: 200,
      ok: true,
      headers: new Headers({ "content-length": "9999999" }),
      get body(): never {
        throw new Error("body must not be read");
      },
    } as unknown as Response;
    const client = new FetchApiClient({
      fetch: (() => Promise.resolve(response)) as typeof globalThis.fetch,
      maxResponseBytes: 1024,
    });

    await expect(client.call("getSession")).rejects.toBeInstanceOf(ApiProtocolError);
  });

  it("enforces the byte bound while streaming when Content-Length is absent", async () => {
    const response = new Response("x".repeat(64), { status: 200 });
    response.headers.delete("content-length");
    const client = new FetchApiClient({
      fetch: (() => Promise.resolve(response)) as typeof globalThis.fetch,
      maxResponseBytes: 8,
    });

    await expect(client.call("getSession")).rejects.toBeInstanceOf(ApiProtocolError);
  });

  it("enforces the byte bound when a declared Content-Length is false", async () => {
    const response = new Response("x".repeat(64), {
      status: 200,
      headers: { "content-length": "4" },
    });
    const client = new FetchApiClient({
      fetch: (() => Promise.resolve(response)) as typeof globalThis.fetch,
      maxResponseBytes: 8,
    });

    await expect(client.call("getSession")).rejects.toBeInstanceOf(ApiProtocolError);
  });

  it("maps the fixed error envelope to frozen code/status/retryable without leaking data", async () => {
    const backend = {
      error: {
        code: "not_found",
        message: `registry 42 ${SESSION} at /api/v1/registries/42?token=${TOKEN}`,
        retryable: false,
      },
    };
    const { fetchImpl } = recordingFetch(() => jsonResponse(backend, 404));
    const client = new FetchApiClient({ fetch: fetchImpl, getCsrfToken: () => TOKEN });

    const error = await capture(
      client.call("getRegistry", { pathParams: { registryId: 42 } }),
    );

    expect(error).toBeInstanceOf(ApiError);
    const apiError = error as ApiError;
    expect(apiError.code).toBe("not_found");
    expect(apiError.status).toBe(404);
    expect(apiError.retryable).toBe(false);
    expect(error.message).not.toContain(SESSION);
    expect(error.message).not.toContain(TOKEN);
    expect(error.message).not.toContain("/api/v1/registries/42");
    expect(JSON.stringify(error)).not.toContain(SESSION);
  });

  it("maps a 401 to an unauthenticated error for session reset", async () => {
    const { fetchImpl } = recordingFetch(() =>
      jsonResponse(
        { error: { code: "unauthenticated", message: "no session", retryable: false } },
        401,
      ),
    );
    const client = new FetchApiClient({ fetch: fetchImpl });

    const error = await capture(client.call("getSession"));
    expect(error).toBeInstanceOf(ApiError);
    expect((error as ApiError).code).toBe("unauthenticated");
    expect((error as ApiError).status).toBe(401);
  });

  it("rejects a malformed or status-inconsistent error envelope as a protocol error", async () => {
    const unknownCode = recordingFetch(() =>
      jsonResponse({ error: { code: "teapot", message: "nope", retryable: false } }, 400),
    );
    await expect(
      new FetchApiClient({ fetch: unknownCode.fetchImpl }).call("getSession"),
    ).rejects.toBeInstanceOf(ApiProtocolError);

    const mismatch = recordingFetch(() =>
      jsonResponse(
        { error: { code: "not_found", message: "nope", retryable: false } },
        409,
      ),
    );
    await expect(
      new FetchApiClient({ fetch: mismatch.fetchImpl }).call("getSession"),
    ).rejects.toBeInstanceOf(ApiProtocolError);
  });

  it("rejects a success body that violates the contract and a non-JSON success body", async () => {
    const invalid = recordingFetch(() => jsonResponse({ user: {}, csrfToken: "" }));
    await expect(
      new FetchApiClient({ fetch: invalid.fetchImpl }).call("getSession"),
    ).rejects.toBeInstanceOf(ApiProtocolError);

    const html = recordingFetch(
      () =>
        new Response("<html>nope</html>", {
          status: 200,
          headers: { "content-type": "text/html" },
        }),
    );
    await expect(
      new FetchApiClient({ fetch: html.fetchImpl }).call("getSession"),
    ).rejects.toBeInstanceOf(ApiProtocolError);
  });

  it("normalizes a network failure without leaking the URL", async () => {
    const { fetchImpl } = recordingFetch(() => {
      throw new TypeError(`failed to fetch https://evil.example/${SESSION}`);
    });
    const client = new FetchApiClient({ fetch: fetchImpl });

    const error = await capture(client.call("getSession"));
    expect(error).toBeInstanceOf(ApiNetworkError);
    expect(error.message).not.toContain("evil.example");
    expect(error.message).not.toContain(SESSION);
  });
});

describe("FetchApiClient path parameters", () => {
  it("builds only from the operation template with canonical ids", async () => {
    const { fetchImpl, calls } = recordingFetch((url) =>
      url.endsWith("/members") ? jsonResponse(memberList) : jsonResponse(stampList),
    );
    const client = new FetchApiClient({ fetch: fetchImpl });

    await client.call("listMembers", { pathParams: { registryId: 7 } });
    await client.call("listStamps", { pathParams: { registryId: 123456 } });

    expect(calls.map((call) => call.url)).toEqual([
      "/api/v1/registries/7/members",
      "/api/v1/registries/123456/stamps",
    ]);
  });

  it("rejects non-canonical integer path parameters before fetching", async () => {
    const { fetchImpl, calls } = recordingFetch(() => jsonResponse(authenticatedSession));
    const client = new FetchApiClient({ fetch: fetchImpl });
    const raw = rawClient(client);

    for (const registryId of [0, -1, 1.5, Number.NaN, Number.MAX_SAFE_INTEGER + 1]) {
      await expect(
        raw("listMembers", { pathParams: { registryId } }),
      ).rejects.toBeInstanceOf(ApiUsageError);
    }
    expect(calls).toHaveLength(0);
  });

  it("rejects injected free-form path fragments instead of encoding them", async () => {
    const { fetchImpl, calls } = recordingFetch(() => jsonResponse(authenticatedSession));
    const client = new FetchApiClient({ fetch: fetchImpl });
    const raw = rawClient(client);

    await expect(
      raw("listMembers", { pathParams: { registryId: "1/../../admin" } }),
    ).rejects.toBeInstanceOf(ApiUsageError);
    await expect(
      raw("listMembers", { pathParams: { registryId: "07" } }),
    ).rejects.toBeInstanceOf(ApiUsageError);
    expect(calls).toHaveLength(0);
  });

  it("validates batch ids with the generated contract parser", async () => {
    const { fetchImpl, calls } = recordingFetch(() => jsonResponse(topUpQuote));
    const client = new FetchApiClient({ fetch: fetchImpl });
    const raw = rawClient(client);

    await expect(
      raw("getTopUpQuote", {
        pathParams: { registryId: 1, batchId: "NOT-A-BATCH" },
      }),
    ).rejects.toBeInstanceOf(ApiUsageError);
    expect(calls).toHaveLength(0);

    await client.call("getTopUpQuote", {
      pathParams: { registryId: 1, batchId: BATCH_ID },
    });
    expect(calls[0].url).toBe(`/api/v1/registries/1/stamps/${BATCH_ID}/topup-quote`);
  });

  it("rejects a missing or extra path-parameter key", async () => {
    const { fetchImpl, calls } = recordingFetch(() => jsonResponse(authenticatedSession));
    const client = new FetchApiClient({ fetch: fetchImpl });
    const raw = rawClient(client);

    await expect(raw("listMembers", {})).rejects.toBeInstanceOf(ApiUsageError);
    await expect(
      raw("listMembers", { pathParams: { registryId: 1, extra: 2 } }),
    ).rejects.toBeInstanceOf(ApiUsageError);
    expect(calls).toHaveLength(0);
  });
});

describe("ApiClient surface", () => {
  it("exposes a structural call signature usable by stores", () => {
    const fake = {
      call: vi.fn(async () => authenticatedSession),
    } as unknown as ApiClient;
    expect(typeof fake.call).toBe("function");
  });
});
