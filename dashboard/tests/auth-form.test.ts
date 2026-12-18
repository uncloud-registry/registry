import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  AuthForm,
  GENERIC_CREDENTIAL_ERROR,
} from "../components/auth/AuthForm";
import type { Credentials } from "../components/auth/AuthForm";
import { AuthRequestError } from "../lib/auth";
import {
  act,
  deferred,
  query,
  render,
  setInputValue,
  submitForm,
} from "./support/react";

function authMarkup(mode: "login" | "register"): string {
  return renderToStaticMarkup(
    createElement(AuthForm, {
      mode,
      onSubmit: async () => undefined,
      onNavigate: () => undefined,
    }),
  );
}

const cleanups: Array<() => void> = [];

afterEach(() => {
  while (cleanups.length > 0) cleanups.pop()?.();
  document.body.innerHTML = "";
});

describe("AuthForm static markup", () => {
  it("renders a labeled, password-manager-compatible login form", () => {
    const markup = authMarkup("login");

    expect(markup).toContain('aria-labelledby="login-heading"');
    expect(markup).toContain('id="login-heading"');
    expect(markup).not.toContain('class="auth-card"');
    expect(markup).toContain('data-testid="auth-form"');
    expect(markup).toContain('data-mode="login"');

    expect(markup).toContain('<label for="login-email">Email</label>');
    expect(markup).toContain('id="login-email"');
    expect(markup).toContain('type="email"');
    expect(markup).toContain('name="email"');
    expect(markup.toLowerCase()).toContain('autocomplete="username"');
    expect(markup).toContain("required");

    expect(markup).toContain('<label for="login-password">Password</label>');
    expect(markup).toContain('id="login-password"');
    expect(markup).toContain('type="password"');
    expect(markup).toContain('name="password"');
    expect(markup.toLowerCase()).toContain('autocomplete="current-password"');

    expect(markup).toContain("Sign in");
  });

  it("renders a labeled registration form that opts into new-password autofill", () => {
    const markup = authMarkup("register");

    expect(markup).toContain('aria-labelledby="register-heading"');
    expect(markup).toContain('data-mode="register"');
    expect(markup).toContain('<label for="register-email">Email</label>');
    expect(markup).toContain('<label for="register-password">Password</label>');
    expect(markup.toLowerCase()).toContain('autocomplete="new-password"');
    expect(markup).toContain("Create account");
  });

  it("never prints credentials into the rendered markup", () => {
    const markup = authMarkup("login");
    expect(markup).not.toMatch(/value="[^"]+"/);
  });

  it("shows a session-expiry notice when one is supplied", () => {
    const markup = renderToStaticMarkup(
      createElement(AuthForm, {
        mode: "login",
        onSubmit: async () => undefined,
        onNavigate: () => undefined,
        notice: "Your session expired. Sign in again to continue.",
      }),
    );
    expect(markup).toContain("Your session expired. Sign in again to continue.");
  });
});

describe("AuthForm interaction", () => {
  it("focuses an error summary and withholds submit for invalid input", async () => {
    const onSubmit = vi.fn(async () => undefined);
    const view = render(
      createElement(AuthForm, {
        mode: "login",
        onSubmit,
        onNavigate: () => undefined,
      }),
    );
    cleanups.push(view.unmount);

    await submitForm(query<HTMLFormElement>(view.container, "form"));

    expect(onSubmit).not.toHaveBeenCalled();
    const summary = query<HTMLElement>(view.container, '[data-testid="auth-error-summary"]');
    expect(document.activeElement).toBe(summary);
    expect(query<HTMLInputElement>(view.container, "#login-email").getAttribute("aria-invalid")).toBe(
      "true",
    );
  });

  it("prevents a duplicate submit while a request is in flight", async () => {
    const pending = deferred<void>();
    const onSubmit = vi.fn(() => pending.promise);
    const view = render(
      createElement(AuthForm, {
        mode: "login",
        onSubmit,
        onNavigate: () => undefined,
      }),
    );
    cleanups.push(view.unmount);

    setInputValue(query<HTMLInputElement>(view.container, "#login-email"), "alice@example.com");
    setInputValue(query<HTMLInputElement>(view.container, "#login-password"), "correct-horse-battery");
    const form = query<HTMLFormElement>(view.container, "form");

    await submitForm(form);
    const button = query<HTMLButtonElement>(view.container, '[data-testid="auth-submit"]');
    expect(button.disabled).toBe(true);
    expect(onSubmit).toHaveBeenCalledTimes(1);

    await submitForm(form);
    expect(onSubmit).toHaveBeenCalledTimes(1);

    await act(async () => {
      pending.resolve();
      await pending.promise;
    });
    expect(button.disabled).toBe(false);
  });

  it("maps any credential rejection to one generic, non-enumerating message", async () => {
    const onSubmit = vi.fn(async (_credentials: Credentials) => {
      throw new Error("email not found");
    });
    const view = render(
      createElement(AuthForm, {
        mode: "login",
        onSubmit,
        onNavigate: () => undefined,
      }),
    );
    cleanups.push(view.unmount);

    setInputValue(query<HTMLInputElement>(view.container, "#login-email"), "nobody@example.com");
    setInputValue(query<HTMLInputElement>(view.container, "#login-password"), "correct-horse-battery");
    await submitForm(query<HTMLFormElement>(view.container, "form"));

    const summary = query<HTMLElement>(view.container, '[data-testid="auth-error-summary"]');
    expect(summary.textContent).toContain(GENERIC_CREDENTIAL_ERROR);
    expect(summary.textContent?.toLowerCase()).not.toContain("not found");
    expect(document.activeElement).toBe(summary);
  });

  it("distinguishes a retryable connection failure from rejected credentials", async () => {
    const view = render(
      createElement(AuthForm, {
        mode: "login",
        onSubmit: async () => {
          throw new AuthRequestError("network");
        },
        onNavigate: () => undefined,
      }),
    );
    cleanups.push(view.unmount);
    setInputValue(query<HTMLInputElement>(view.container, "#login-email"), "alice@example.com");
    setInputValue(query<HTMLInputElement>(view.container, "#login-password"), "correct-horse-battery");

    await submitForm(query<HTMLFormElement>(view.container, "form"));

    const summary = query<HTMLElement>(view.container, '[data-testid="auth-error-summary"]');
    expect(summary.textContent).toContain("couldn't reach the service");
    expect(summary.textContent).not.toContain(GENERIC_CREDENTIAL_ERROR);
  });

  it("distinguishes rate limiting from rejected credentials", async () => {
    const view = render(
      createElement(AuthForm, {
        mode: "login",
        onSubmit: async () => {
          throw new AuthRequestError("rate_limited");
        },
        onNavigate: () => undefined,
      }),
    );
    cleanups.push(view.unmount);
    setInputValue(query<HTMLInputElement>(view.container, "#login-email"), "alice@example.com");
    setInputValue(query<HTMLInputElement>(view.container, "#login-password"), "correct-horse-battery");

    await submitForm(query<HTMLFormElement>(view.container, "form"));

    const summary = query<HTMLElement>(view.container, '[data-testid="auth-error-summary"]');
    expect(summary.textContent).toContain("Too many attempts");
    expect(summary.textContent).not.toContain(GENERIC_CREDENTIAL_ERROR);
  });

  it("navigates to the other auth route with safe client routing", async () => {
    const onNavigate = vi.fn();
    const view = render(
      createElement(AuthForm, {
        mode: "login",
        onSubmit: async () => undefined,
        onNavigate,
      }),
    );
    cleanups.push(view.unmount);

    const link = query<HTMLAnchorElement>(view.container, '[data-testid="auth-switch"]');
    link.dispatchEvent(new MouseEvent("click", { bubbles: true, cancelable: true }));
    expect(onNavigate).toHaveBeenCalledWith("/register");
  });
});
