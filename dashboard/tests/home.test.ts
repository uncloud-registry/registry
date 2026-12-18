import { createElement } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import Home from "../app/page";
import type { Credentials } from "../components/auth/AuthForm";
import { ApiError, ApiNetworkError } from "../lib/api/errors";
import { authenticatedSession, registryList, repositoryList } from "../lib/api/fixtures";
import { AuthRequestError, setDefaultAuthGateway } from "../lib/auth";
import type { AuthGateway } from "../lib/auth";
import { setDefaultClient, useSessionStore } from "../lib/stores/session";
import { useRegistryStore } from "../lib/stores/registry";
import type { ApiClient } from "../lib/api/client";
import { act, deferred, query, render, setInputValue, submitForm } from "./support/react";
import type { Rendered } from "./support/react";

const LOGOUT_FAILURE_MESSAGE =
  "We couldn't sign you out. You are still signed in. Please try again.";

const cleanups: Array<() => void> = [];

async function flush(): Promise<void> {
  await act(async () => {
    await new Promise((resolve) => setTimeout(resolve, 0));
  });
}

function fakeClient(isEstablished: () => boolean): ApiClient {
  return {
    call: vi.fn(async (operation: string) => {
      if (operation === "getSession") {
        if (!isEstablished()) throw new ApiError("unauthenticated", 401, false);
        return authenticatedSession;
      }
      if (operation === "listRegistries") return registryList;
      if (operation === "listRepositories") return repositoryList;
      throw new Error(`unexpected operation: ${operation}`);
    }),
  } as unknown as ApiClient;
}

function mount(): Rendered {
  const view = render(createElement(Home));
  cleanups.push(view.unmount);
  return view;
}

function gateway(overrides: Partial<AuthGateway> = {}): AuthGateway {
  return {
    authenticate: vi.fn(async () => undefined),
    logout: vi.fn(async () => undefined),
    ...overrides,
  };
}

async function clickLogout(view: Rendered): Promise<void> {
  const button = query<HTMLButtonElement>(view.container, '[data-testid="session-logout"]');
  await act(async () => {
    button.click();
  });
  await flush();
}

beforeEach(() => {
  setDefaultAuthGateway(null);
  setDefaultClient(null);
  useSessionStore.getState().reset();
  useRegistryStore.getState().stop();
});

afterEach(() => {
  while (cleanups.length > 0) cleanups.pop()?.();
  document.body.innerHTML = "";
  setDefaultAuthGateway(null);
  setDefaultClient(null);
  useSessionStore.getState().reset();
  useRegistryStore.getState().stop();
  window.history.replaceState({}, "", "/");
});

describe("Home authentication flows", () => {
  it("shows the registry table and follows its repository link", async () => {
    setDefaultClient(fakeClient(() => true));
    window.history.replaceState({}, "", "/registries");
    const view = mount();
    await flush();
    const row = query<HTMLTableRowElement>(view.container, '[data-testid="registry-list"] tbody tr');
    expect(row.cells[1]?.textContent).toBe(registryList.registries[0]?.host);
    expect(row.cells[3]?.textContent).toBe(String(repositoryList.repositories.length));
    await act(async () => { query<HTMLAnchorElement>(row, '[data-testid="registry-row-link"]').click(); });
    expect(window.location.pathname).toBe("/registries/42/repositories");
  });

  it("protects repository pages and keeps their full return path", async () => {
    setDefaultClient(fakeClient(() => false));
    window.history.replaceState({}, "", "/registries/42/repositories/org/app");
    const view = mount();
    await flush();
    expect(window.location.pathname).toBe("/login");
    expect(new URLSearchParams(window.location.search).get("returnTo")).toBe("/registries/42/repositories/org/app");
    expect(view.container.querySelector('[data-testid="registry-shell"]')).toBeNull();
  });

  it("returns to a protected repository after login", async () => {
    let established = false;
    setDefaultClient(fakeClient(() => established));
    setDefaultAuthGateway(gateway({ authenticate: vi.fn(async () => { established = true; }) }));
    window.history.replaceState({}, "", `/login?returnTo=${encodeURIComponent("/registries/42/repositories/org/app")}`);
    const view = mount();
    await flush();
    setInputValue(query<HTMLInputElement>(view.container, "#login-email"), "alice@example.com");
    setInputValue(query<HTMLInputElement>(view.container, "#login-password"), "password123");
    await submitForm(query<HTMLFormElement>(view.container, '[data-testid="auth-form"]'));
    await flush();
    expect(window.location.pathname).toBe("/registries/42/repositories/org/app");
    expect(query(view.container, '[data-testid="route-registry-repository"]')).toBeTruthy();
  });

  it("shows a standalone login card without the dashboard heading", async () => {
    setDefaultClient(fakeClient(() => false));
    window.history.replaceState({}, "", "/login");
    const view = mount();
    await flush();
    expect(query(view.container, '[data-testid="route-login"] [data-testid="auth-form"]')).toBeTruthy();
    expect(view.container.querySelector('[data-testid="smoke-heading"]')).toBeNull();
    expect(view.container.querySelector('[data-testid="registry-shell"]')).toBeNull();
  });

  it("redacts an invite token before rendering the standalone accept card", async () => {
    setDefaultClient(fakeClient(() => false));
    const token = "top-secret-invite-token-12";
    window.history.replaceState({}, "", `/accept?token=${token}`);
    const view = mount();
    await flush();
    expect(query(view.container, '[data-testid="route-accept"] [data-testid="accept-invite"]')).toBeTruthy();
    expect(window.location.href).not.toContain(token);
    expect(view.container.innerHTML).not.toContain(token);
    expect(view.container.querySelector('[data-testid="smoke-heading"]')).toBeNull();
  });

  it("supports registry switcher keyboard navigation and dismissal", async () => {
    const twoRegistries = { ...registryList, registries: [...registryList.registries, { ...registryList.registries[0], id: 43, slug: "second" }] };
    setDefaultClient({ call: vi.fn(async (operation: string) => {
      if (operation === "getSession") return authenticatedSession;
      if (operation === "listRegistries") return twoRegistries;
      throw new Error(`unexpected operation: ${operation}`);
    }) } as unknown as ApiClient);
    window.history.replaceState({}, "", "/registries");
    const view = mount();
    await flush();
    const trigger = query<HTMLButtonElement>(view.container, '[aria-haspopup="menu"]');
    await act(async () => { trigger.click(); });
    const menu = query<HTMLElement>(view.container, '[role="menu"]');
    const items = [...menu.querySelectorAll<HTMLButtonElement>('[role="menuitem"]')];
    expect(items.length).toBeGreaterThan(1);
    expect(document.activeElement).toBe(items[0]);
    await act(async () => { menu.dispatchEvent(new KeyboardEvent("keydown", { key: "End", bubbles: true })); });
    expect(document.activeElement).toBe(items.at(-1));
    await act(async () => { menu.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowDown", bubbles: true })); });
    expect(document.activeElement).toBe(items[0]);
    await act(async () => { menu.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowUp", bubbles: true })); });
    expect(document.activeElement).toBe(items.at(-1));
    await act(async () => { menu.dispatchEvent(new KeyboardEvent("keydown", { key: "Home", bubbles: true })); });
    expect(document.activeElement).toBe(items[0]);
    await act(async () => { menu.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })); });
    expect(document.activeElement).toBe(trigger);
    expect(trigger.getAttribute("aria-expanded")).toBe("false");
    await act(async () => { trigger.click(); });
    await act(async () => { document.body.dispatchEvent(new MouseEvent("pointerdown", { bubbles: true })); });
    expect(trigger.getAttribute("aria-expanded")).toBe("false");
    await act(async () => { trigger.click(); });
    await act(async () => { query<HTMLElement>(view.container, '[role="menu"]').dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowDown", bubbles: true })); });
    await act(async () => { query<HTMLElement>(view.container, '[role="menu"]').dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true })); });
    expect(window.location.pathname).toBe("/registries/43/repositories");
  });
  it("withholds authentication controls until the initial session bootstrap settles", async () => {
    const initial = deferred<typeof authenticatedSession>();
    const client = {
      call: vi.fn(async (operation: string) => {
        if (operation === "getSession") return initial.promise;
        if (operation === "listRegistries") return registryList;
        throw new Error(`unexpected operation: ${operation}`);
      }),
    } as unknown as ApiClient;
    setDefaultClient(client);
    window.history.replaceState({}, "", "/login");

    const view = mount();
    await flush();

    expect(query(view.container, '[data-testid="session-loading"]')).toBeTruthy();
    expect(view.container.querySelector('[data-testid="auth-form"]')).toBeNull();

    await act(async () => {
      initial.resolve(authenticatedSession);
      await initial.promise;
    });
    await flush();

    expect(query(view.container, '[data-testid="auth-form"]')).toBeTruthy();
  });

  it("never mounts protected registry content before an anonymous bootstrap redirects", async () => {
    const initial = deferred<typeof authenticatedSession>();
    const call = vi.fn(async (operation: string) => {
      if (operation === "getSession") return initial.promise;
      if (operation === "listRegistries") return registryList;
      throw new Error(`unexpected operation: ${operation}`);
    });
    setDefaultClient({ call } as unknown as ApiClient);
    window.history.replaceState({}, "", "/registries");

    const view = mount();
    await flush();

    expect(view.container.querySelector('[data-testid="registry-list"]')).toBeNull();
    expect(view.container.querySelector('[data-testid="registries-loading"]')).toBeNull();
    expect(call).toHaveBeenCalledTimes(1);

    await act(async () => {
      initial.reject(new ApiError("unauthenticated", 401, false));
      await initial.promise.catch(() => undefined);
    });
    await flush();

    expect(window.location.pathname).toBe("/login");
    expect(view.container.querySelector('[data-testid="registry-list"]')).toBeNull();
    expect(call).toHaveBeenCalledTimes(1);
  });

  it("submits registration, establishes the mocked session, and navigates to /registries", async () => {
    let established = false;
    setDefaultClient(fakeClient(() => established));
    const auth = gateway({
      authenticate: vi.fn(async () => {
        established = true;
      }),
    });
    setDefaultAuthGateway(auth);

    window.history.replaceState({}, "", "/register");
    const view = mount();
    await flush();
    expect(query(view.container, '[data-testid="route-register"]')).toBeTruthy();

    setInputValue(query<HTMLInputElement>(view.container, "#register-email"), "new@example.com");
    setInputValue(
      query<HTMLInputElement>(view.container, "#register-password"),
      "correct-horse-battery",
    );
    await submitForm(query<HTMLFormElement>(view.container, '[data-testid="auth-form"]'));
    await flush();

    expect(auth.authenticate).toHaveBeenCalledWith("register", {
      email: "new@example.com",
      password: "correct-horse-battery",
    });
    expect(useSessionStore.getState().status).toBe("authenticated");
    expect(useSessionStore.getState().user?.email).toBe(authenticatedSession.user.email);
    expect(window.location.pathname).toBe("/registries");
  });

  it("ignores an auth completion after navigation switches to the other auth route", async () => {
    let established = false;
    const pending = deferred<void>();
    setDefaultClient(fakeClient(() => established));
    setDefaultAuthGateway(
      gateway({
        authenticate: vi.fn(async () => {
          await pending.promise;
          established = true;
        }),
      }),
    );

    window.history.replaceState({}, "", "/login");
    const view = mount();
    await flush();
    setInputValue(query<HTMLInputElement>(view.container, "#login-email"), "alice@example.com");
    setInputValue(
      query<HTMLInputElement>(view.container, "#login-password"),
      "correct-horse-battery",
    );
    await submitForm(query<HTMLFormElement>(view.container, '[data-testid="auth-form"]'));

    await act(async () => {
      query<HTMLAnchorElement>(view.container, '[data-testid="auth-switch"]').click();
    });
    expect(window.location.pathname).toBe("/register");
    expect(query<HTMLInputElement>(view.container, "#register-email").value).toBe("");
    expect(query<HTMLInputElement>(view.container, "#register-password").value).toBe("");
    expect(query<HTMLButtonElement>(view.container, '[data-testid="auth-submit"]').disabled).toBe(
      false,
    );

    await act(async () => {
      pending.resolve();
      await pending.promise;
    });
    await flush();

    expect(window.location.pathname).toBe("/register");
    expect(query(view.container, '[data-testid="route-register"]')).toBeTruthy();
    expect(useSessionStore.getState().status).toBe("authenticated");
    expect(useSessionStore.getState().user?.email).toBe(authenticatedSession.user.email);
  });

  it("explains session expiry when a remount bootstrap rejects an existing session", async () => {
    setDefaultClient(fakeClient(() => true));
    await useSessionStore.getState().bootstrap();
    expect(useSessionStore.getState().status).toBe("authenticated");

    setDefaultClient(fakeClient(() => false));
    window.history.replaceState({}, "", "/registries");
    const view = mount();
    await flush();
    await flush();

    expect(window.location.pathname).toBe("/login");
    expect(query(view.container, '[data-testid="auth-notice"]').textContent).toContain(
      "Your session expired",
    );
  });

  it("distinguishes a remount session-check failure from expiry", async () => {
    setDefaultClient(fakeClient(() => true));
    await useSessionStore.getState().bootstrap();
    setDefaultClient({
      call: vi.fn(async () => {
        throw new ApiNetworkError();
      }),
    } as unknown as ApiClient);
    window.history.replaceState({}, "", "/registries");

    const view = mount();
    await flush();
    await flush();

    expect(window.location.pathname).toBe("/login");
    const notice = query(view.container, '[data-testid="auth-notice"]').textContent ?? "";
    expect(notice).toContain("couldn't verify your session");
    expect(notice).not.toContain("expired");
  });

  it("does not report successful authentication as bad credentials when session verification fails", async () => {
    let authenticated = false;
    setDefaultClient({
      call: vi.fn(async (operation: string) => {
        if (operation !== "getSession") throw new Error(`unexpected operation: ${operation}`);
        if (!authenticated) throw new ApiError("unauthenticated", 401, false);
        throw new ApiNetworkError();
      }),
    } as unknown as ApiClient);
    setDefaultAuthGateway(
      gateway({
        authenticate: vi.fn(async () => {
          authenticated = true;
        }),
      }),
    );
    window.history.replaceState({}, "", "/register");
    const view = mount();
    await flush();
    setInputValue(query<HTMLInputElement>(view.container, "#register-email"), "new@example.com");
    setInputValue(
      query<HTMLInputElement>(view.container, "#register-password"),
      "correct-horse-battery",
    );
    await submitForm(query<HTMLFormElement>(view.container, '[data-testid="auth-form"]'));
    await flush();

    const error = query(view.container, '[data-testid="auth-error-summary"]').textContent ?? "";
    expect(error).toContain("couldn't verify the session");
    expect(error).not.toContain("create your account");
  });

  it("reports a post-authentication 401 as session establishment failure", async () => {
    setDefaultClient(fakeClient(() => false));
    setDefaultAuthGateway(gateway());
    window.history.replaceState({}, "", "/login");
    const view = mount();
    await flush();
    setInputValue(query<HTMLInputElement>(view.container, "#login-email"), "alice@example.com");
    setInputValue(
      query<HTMLInputElement>(view.container, "#login-password"),
      "correct-horse-battery",
    );
    await submitForm(query<HTMLFormElement>(view.container, '[data-testid="auth-form"]'));
    await flush();

    const error = query(view.container, '[data-testid="auth-error-summary"]').textContent ?? "";
    expect(error).toContain("couldn't verify the session");
    expect(error).not.toContain("password is incorrect");
  });

  it("serializes superseding credential requests so the latest session wins", async () => {
    const first = deferred<void>();
    const second = deferred<void>();
    let activeEmail: string | null = null;
    const authenticate = vi.fn(async (_mode: string, credentials: Credentials) => {
      if (credentials.email === "alice@example.com") await first.promise;
      else await second.promise;
      activeEmail = credentials.email;
    });
    setDefaultAuthGateway(gateway({ authenticate }));
    setDefaultClient({
      call: vi.fn(async (operation: string) => {
        if (operation === "getSession") {
          if (activeEmail === null) throw new ApiError("unauthenticated", 401, false);
          return {
            ...authenticatedSession,
            user: { ...authenticatedSession.user, email: activeEmail },
          };
        }
        if (operation === "listRegistries") return registryList;
        throw new Error(`unexpected operation: ${operation}`);
      }),
    } as unknown as ApiClient);

    window.history.replaceState({}, "", "/login");
    const view = mount();
    await flush();
    setInputValue(query<HTMLInputElement>(view.container, "#login-email"), "alice@example.com");
    setInputValue(query<HTMLInputElement>(view.container, "#login-password"), "first-password");
    await submitForm(query<HTMLFormElement>(view.container, '[data-testid="auth-form"]'));
    await act(async () => {
      window.history.pushState({}, "", "/not-a-dashboard-route");
      window.dispatchEvent(new PopStateEvent("popstate"));
    });
    expect(query(view.container, '[data-testid="route-not-found"]')).toBeTruthy();
    await act(async () => {
      window.history.pushState({}, "", "/register");
      window.dispatchEvent(new PopStateEvent("popstate"));
    });
    setInputValue(query<HTMLInputElement>(view.container, "#register-email"), "bob@example.com");
    setInputValue(query<HTMLInputElement>(view.container, "#register-password"), "second-password");
    await submitForm(query<HTMLFormElement>(view.container, '[data-testid="auth-form"]'));

    expect(authenticate).toHaveBeenCalledTimes(1);
    await act(async () => {
      first.resolve();
      await first.promise;
    });
    await flush();
    expect(authenticate).toHaveBeenCalledTimes(2);

    await act(async () => {
      second.resolve();
      await second.promise;
    });
    await flush();

    expect(useSessionStore.getState().status).toBe("authenticated");
    expect(useSessionStore.getState().user?.email).toBe("bob@example.com");
    expect(window.location.pathname).toBe("/registries");
  });

  it("serializes credential requests across Home unmount and remount", async () => {
    const first = deferred<void>();
    const second = deferred<void>();
    let activeEmail: string | null = null;
    const authenticate = vi.fn(async (_mode: string, credentials: Credentials) => {
      if (credentials.email === "alice@example.com") await first.promise;
      else await second.promise;
      activeEmail = credentials.email;
    });
    setDefaultAuthGateway(gateway({ authenticate }));
    setDefaultClient({
      call: vi.fn(async (operation: string) => {
        if (operation === "getSession") {
          if (activeEmail === null) throw new ApiError("unauthenticated", 401, false);
          return {
            ...authenticatedSession,
            user: { ...authenticatedSession.user, email: activeEmail },
          };
        }
        if (operation === "listRegistries") return registryList;
        throw new Error(`unexpected operation: ${operation}`);
      }),
    } as unknown as ApiClient);

    window.history.replaceState({}, "", "/login");
    const firstView = render(createElement(Home));
    await flush();
    setInputValue(
      query<HTMLInputElement>(firstView.container, "#login-email"),
      "alice@example.com",
    );
    setInputValue(
      query<HTMLInputElement>(firstView.container, "#login-password"),
      "first-password",
    );
    await submitForm(query<HTMLFormElement>(firstView.container, '[data-testid="auth-form"]'));
    firstView.unmount();

    window.history.replaceState({}, "", "/register");
    const secondView = mount();
    await flush();
    setInputValue(
      query<HTMLInputElement>(secondView.container, "#register-email"),
      "bob@example.com",
    );
    setInputValue(
      query<HTMLInputElement>(secondView.container, "#register-password"),
      "second-password",
    );
    await submitForm(query<HTMLFormElement>(secondView.container, '[data-testid="auth-form"]'));

    expect(authenticate).toHaveBeenCalledTimes(1);
    await act(async () => {
      first.resolve();
      await first.promise;
    });
    await flush();
    expect(authenticate).toHaveBeenCalledTimes(2);
    await act(async () => {
      second.resolve();
      await second.promise;
    });
    await flush();

    expect(useSessionStore.getState().user?.email).toBe("bob@example.com");
    expect(window.location.pathname).toBe("/registries");
  });

  it.each([
    ["https://evil.example.com/steal", "absolute external origin"],
    ["//evil.example.com", "protocol-relative"],
    ["/api/v1/session", "service prefix"],
    ["/not-a-dashboard-route", "unknown route"],
  ])("cannot escape to an unsafe returnTo (%s) and falls back to /registries", async (target) => {
    let established = false;
    setDefaultClient(fakeClient(() => established));
    setDefaultAuthGateway(
      gateway({
        authenticate: vi.fn(async () => {
          established = true;
        }),
      }),
    );

    window.history.replaceState({}, "", `/login?returnTo=${encodeURIComponent(target)}`);
    const view = mount();
    await flush();
    const origin = window.location.origin;
    expect(query(view.container, '[data-testid="route-login"]')).toBeTruthy();

    setInputValue(query<HTMLInputElement>(view.container, "#login-email"), "alice@example.com");
    setInputValue(
      query<HTMLInputElement>(view.container, "#login-password"),
      "correct-horse-battery",
    );
    await submitForm(query<HTMLFormElement>(view.container, '[data-testid="auth-form"]'));
    await flush();

    expect(useSessionStore.getState().status).toBe("authenticated");
    expect(window.location.pathname).toBe("/registries");
    expect(window.location.origin).toBe(origin);
    expect(window.location.href).not.toContain("evil.example.com");
  });

  it("retains the authenticated session and shows an accessible failure when logout is rejected", async () => {
    setDefaultClient(fakeClient(() => true));
    setDefaultAuthGateway(
      gateway({
        logout: vi.fn(async () => {
          throw new AuthRequestError("unexpected");
        }),
      }),
    );

    window.history.replaceState({}, "", "/registries");
    const view = mount();
    await flush();
    expect(query(view.container, '[data-testid="session-user"]')).toBeTruthy();

    await clickLogout(view);

    expect(useSessionStore.getState().status).toBe("authenticated");
    expect(query(view.container, '[data-testid="session-user"]')).toBeTruthy();
    expect(window.location.pathname).toBe("/registries");

    const failure = query<HTMLElement>(view.container, '[data-testid="logout-error"]');
    expect(failure.getAttribute("role")).toBe("alert");
    expect(failure.textContent).toContain(LOGOUT_FAILURE_MESSAGE);
  });

  it("retains the authenticated session and shows the failure when logout has a transport error", async () => {
    setDefaultClient(fakeClient(() => true));
    setDefaultAuthGateway(
      gateway({
        logout: vi.fn(async () => {
          throw new AuthRequestError("network");
        }),
      }),
    );

    window.history.replaceState({}, "", "/registries");
    const view = mount();
    await flush();

    await clickLogout(view);

    expect(useSessionStore.getState().status).toBe("authenticated");
    expect(window.location.pathname).toBe("/registries");
    expect(
      query<HTMLElement>(view.container, '[data-testid="logout-error"]').textContent,
    ).toContain(LOGOUT_FAILURE_MESSAGE);
  });

  it("clears the session and navigates to /login on successful logout", async () => {
    setDefaultClient(fakeClient(() => true));
    setDefaultAuthGateway(gateway());

    window.history.replaceState({}, "", "/registries");
    const view = mount();
    await flush();

    await clickLogout(view);

    expect(useSessionStore.getState().status).toBe("anonymous");
    expect(window.location.pathname).toBe("/login");
    expect(view.container.querySelector('[data-testid="logout-error"]')).toBeNull();
  });

  it("serializes immediate logout activations", async () => {
    const pending = deferred<void>();
    const logout = vi.fn(() => pending.promise);
    setDefaultClient(fakeClient(() => true));
    setDefaultAuthGateway(gateway({ logout }));

    window.history.replaceState({}, "", "/registries");
    const view = mount();
    await flush();

    const button = query<HTMLButtonElement>(view.container, '[data-testid="session-logout"]');
    await act(async () => {
      button.click();
      button.click();
    });

    expect(logout).toHaveBeenCalledTimes(1);
    expect(button.disabled).toBe(true);

    await act(async () => {
      pending.resolve();
      await pending.promise;
    });
    await flush();
    expect(useSessionStore.getState().status).toBe("anonymous");
  });

  it("finishes logout before a sign-in started from browser navigation", async () => {
    let established = true;
    const pendingLogout = deferred<void>();
    const logout = vi.fn(async () => {
      await pendingLogout.promise;
      established = false;
    });
    const authenticate = vi.fn(async () => {
      established = true;
    });
    setDefaultClient(fakeClient(() => established));
    setDefaultAuthGateway(gateway({ authenticate, logout }));

    window.history.replaceState({}, "", "/registries");
    const view = mount();
    await flush();
    const button = query<HTMLButtonElement>(view.container, '[data-testid="session-logout"]');
    await act(async () => {
      button.click();
    });
    await act(async () => {
      window.history.pushState({}, "", "/login");
      window.dispatchEvent(new PopStateEvent("popstate"));
    });
    setInputValue(query<HTMLInputElement>(view.container, "#login-email"), "alice@example.com");
    setInputValue(query<HTMLInputElement>(view.container, "#login-password"), "correct-horse-battery");
    await submitForm(query<HTMLFormElement>(view.container, '[data-testid="auth-form"]'));

    expect(authenticate).not.toHaveBeenCalled();
    await act(async () => {
      pendingLogout.resolve();
      await pendingLogout.promise;
    });
    await flush();

    expect(logout).toHaveBeenCalledTimes(1);
    expect(authenticate).toHaveBeenCalledTimes(1);
    expect(useSessionStore.getState().status).toBe("authenticated");
    expect(window.location.pathname).toBe("/registries");
  });

  it("does not report intentional logout as expiry after Home remount", async () => {
    let established = true;
    const pending = deferred<void>();
    setDefaultClient(fakeClient(() => established));
    setDefaultAuthGateway(
      gateway({
        logout: vi.fn(async () => {
          await pending.promise;
          established = false;
        }),
      }),
    );
    window.history.replaceState({}, "", "/registries");
    const firstView = render(createElement(Home));
    await flush();
    await act(async () => {
      query<HTMLButtonElement>(firstView.container, '[data-testid="session-logout"]').click();
    });
    firstView.unmount();

    const secondView = mount();
    await flush();
    await act(async () => {
      pending.resolve();
      await pending.promise;
    });
    await flush();

    expect(window.location.pathname).toBe("/login");
    expect(window.location.search).toBe("");
    expect(secondView.container.querySelector('[data-testid="auth-notice"]')).toBeNull();
  });

  it("does not claim logout failed while the session is still signed in after expiry", async () => {
    const pending = deferred<void>();
    let established = true;
    setDefaultClient(fakeClient(() => established));
    setDefaultAuthGateway(
      gateway({
        logout: vi.fn(async () => {
          await pending.promise;
          throw new AuthRequestError("unexpected");
        }),
      }),
    );
    useSessionStore.setState({
      status: "authenticated",
      user: authenticatedSession.user,
      csrfToken: authenticatedSession.csrfToken,
    });
    window.history.replaceState({}, "", "/registries");
    const view = mount();
    await flush();
    await act(async () => {
      query<HTMLButtonElement>(view.container, '[data-testid="session-logout"]').click();
    });
    established = false;
    await act(async () => {
      useSessionStore.getState().reset("unauthenticated");
    });
    await act(async () => {
      pending.resolve();
      await pending.promise;
    });
    await flush();

    expect(useSessionStore.getState().status).toBe("anonymous");
    expect(view.container.querySelector('[data-testid="logout-error"]')).toBeNull();
  });

  it("keeps logout retryable when neither logout nor reconciliation can be verified", async () => {
    let calls = 0;
    let logoutCalls = 0;
    setDefaultClient({
      call: vi.fn(async (operation: string) => {
        if (operation !== "getSession") throw new Error(`unexpected operation: ${operation}`);
        calls += 1;
        if (calls === 2) throw new ApiNetworkError();
        return authenticatedSession;
      }),
    } as unknown as ApiClient);
    setDefaultAuthGateway(
      gateway({
        logout: vi.fn(async () => {
          logoutCalls += 1;
          if (logoutCalls === 1) throw new AuthRequestError("network");
          expect(useSessionStore.getState().csrfToken).toBe(authenticatedSession.csrfToken);
        }),
      }),
    );
    window.history.replaceState({}, "", "/registries");
    const view = mount();
    await flush();

    await clickLogout(view);

    expect(useSessionStore.getState().endReason).toBe("unavailable");
    expect(query(view.container, '[data-testid="logout-error"]').textContent).toContain(
      "couldn't confirm whether you were signed out",
    );
    const retry = query<HTMLButtonElement>(view.container, '[data-testid="session-logout"]');
    await act(async () => {
      retry.click();
    });
    await flush();

    expect(calls).toBe(3);
    expect(logoutCalls).toBe(2);
    expect(useSessionStore.getState().status).toBe("anonymous");
    expect(view.container.querySelector('[data-testid="logout-error"]')).toBeNull();
  });

  it("clears an uncertain logout warning after successful authentication", async () => {
    let calls = 0;
    setDefaultClient({
      call: vi.fn(async (operation: string) => {
        if (operation !== "getSession") throw new Error(`unexpected operation: ${operation}`);
        calls += 1;
        if (calls === 2) throw new ApiNetworkError();
        return authenticatedSession;
      }),
    } as unknown as ApiClient);
    setDefaultAuthGateway(
      gateway({
        logout: vi.fn(async () => {
          throw new AuthRequestError("network");
        }),
      }),
    );
    window.history.replaceState({}, "", "/registries");
    const view = mount();
    await flush();
    await clickLogout(view);
    expect(query(view.container, '[data-testid="logout-error"]')).toBeTruthy();

    setInputValue(query<HTMLInputElement>(view.container, "#login-email"), "alice@example.com");
    setInputValue(
      query<HTMLInputElement>(view.container, "#login-password"),
      "correct-horse-battery",
    );
    await submitForm(query<HTMLFormElement>(view.container, '[data-testid="auth-form"]'));
    await flush();

    expect(useSessionStore.getState().status).toBe("authenticated");
    expect(view.container.querySelector('[data-testid="logout-error"]')).toBeNull();
    expect(query(view.container, '[data-testid="session-logout"]').textContent).toBe("Log out");
  });
});
