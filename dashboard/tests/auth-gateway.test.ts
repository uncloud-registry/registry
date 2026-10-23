import { afterEach, describe, expect, it, vi } from "vitest";
import {
  AUTH_ENDPOINTS,
  AuthRequestError,
  FetchAuthGateway,
  getDefaultAuthGateway,
  setDefaultAuthGateway,
} from "../lib/auth";

const EMAIL = "alice@example.com";
const PASSWORD = "correct-horse-battery-SECRET";

function responseLike(status: number): Response {
  return { ok: status >= 200 && status < 300, status } as Response;
}

function gateway(): FetchAuthGateway {
  return new FetchAuthGateway({ getCsrfToken: () => "a".repeat(64) });
}

afterEach(() => {
  vi.unstubAllGlobals();
  setDefaultAuthGateway(null);
});

describe("FetchAuthGateway", () => {
  it("posts login credentials as JSON to the fixed same-origin endpoint", async () => {
    const fetchMock = vi.fn(async () => responseLike(200));
    vi.stubGlobal("fetch", fetchMock);

    await gateway().authenticate("login", { email: EMAIL, password: PASSWORD });

    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe(AUTH_ENDPOINTS.login);
    expect(init.method).toBe("POST");
    expect(init.credentials).toBe("same-origin");
    expect((init.headers as Record<string, string>)["content-type"]).toBe("application/json");
    expect((init.headers as Record<string, string>)["x-csrf-token"]).toBe("a".repeat(64));
    expect(JSON.parse(String(init.body))).toEqual({ email: EMAIL, password: PASSWORD });
  });

  it("posts registration to the fixed register endpoint", async () => {
    const fetchMock = vi.fn(async () => responseLike(201));
    vi.stubGlobal("fetch", fetchMock);

    await gateway().authenticate("register", { email: EMAIL, password: PASSWORD });

    const [url] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe(AUTH_ENDPOINTS.register);
  });

  it("maps credential rejection to a bounded error that never carries the secret", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => responseLike(401)));

    const error = await gateway()
      .authenticate("login", { email: EMAIL, password: PASSWORD })
      .catch((thrown: unknown) => thrown);

    expect(error).toBeInstanceOf(AuthRequestError);
    expect((error as AuthRequestError).kind).toBe("invalid_credentials");
    expect((error as Error).message).not.toContain(EMAIL);
    expect((error as Error).message).not.toContain(PASSWORD);
  });

  it("classifies validation, conflict, and transport failures", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => responseLike(400)));
    await expect(
      gateway().authenticate("register", { email: EMAIL, password: PASSWORD }),
    ).rejects.toMatchObject({ kind: "validation" });

    vi.stubGlobal("fetch", vi.fn(async () => responseLike(409)));
    await expect(
      gateway().authenticate("register", { email: EMAIL, password: PASSWORD }),
    ).rejects.toMatchObject({ kind: "conflict" });

    vi.stubGlobal(
      "fetch",
      vi.fn(async () => {
        throw new TypeError("network down");
      }),
    );
    await expect(
      gateway().authenticate("login", { email: EMAIL, password: PASSWORD }),
    ).rejects.toMatchObject({ kind: "network" });
  });

  it("classifies rate limiting without reporting rejected credentials", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => responseLike(429)));

    await expect(
      gateway().authenticate("login", { email: EMAIL, password: PASSWORD }),
    ).rejects.toMatchObject({ kind: "rate_limited" });
  });

  it("posts logout with the in-memory CSRF token and no body secret", async () => {
    const fetchMock = vi.fn(async () => responseLike(204));
    vi.stubGlobal("fetch", fetchMock);

    await gateway().logout();

    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit];
    expect(url).toBe(AUTH_ENDPOINTS.logout);
    expect(init.method).toBe("POST");
    expect(init.credentials).toBe("same-origin");
    expect((init.headers as Record<string, string>)["x-csrf-token"]).toBe("a".repeat(64));
    expect(init.body).toBeUndefined();
  });

  it("rejects a non-success logout with a bounded error that never leaks the response body", async () => {
    const bodySecret = "logout-response-body-SECRET";
    const fetchMock = vi.fn(async () => ({
      ok: false,
      status: 500,
      text: async () => bodySecret,
      json: async () => ({ error: { message: bodySecret } }),
      headers: { get: () => null },
    } as unknown as Response));
    vi.stubGlobal("fetch", fetchMock);

    const error = await gateway().logout().catch((thrown: unknown) => thrown);

    expect(error).toBeInstanceOf(AuthRequestError);
    expect((error as AuthRequestError).kind).toBe("unexpected");
    expect((error as Error).message).toBe("authentication request failed");
    expect((error as Error).message).not.toContain(bodySecret);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });
});

describe("default auth gateway injection", () => {
  it("can be replaced for deterministic tests and reset", () => {
    const fake = { authenticate: vi.fn(), logout: vi.fn() };
    setDefaultAuthGateway(fake);
    expect(getDefaultAuthGateway()).toBe(fake);
    setDefaultAuthGateway(null);
    expect(getDefaultAuthGateway()).not.toBe(fake);
  });
});
