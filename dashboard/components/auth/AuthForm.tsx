"use client";

import { useRef, useState } from "react";
import type { FormEvent } from "react";
import { AuthRequestError, AuthSessionVerificationError } from "../../lib/auth";
import styles from "./AuthForm.module.css";
import { Banner } from "../ui/Banner";
import { Button } from "../ui/Button";
import { ErrorSummary } from "../ui/ErrorSummary";
import { Panel } from "../ui/Panel";
import { TextField } from "../ui/TextField";

export interface Credentials {
  readonly email: string;
  readonly password: string;
}

export type AuthMode = "login" | "register";

/** One generic failure for every credential rejection: never enumerate accounts. */
export const GENERIC_CREDENTIAL_ERROR = "Email or password is incorrect.";
export const GENERIC_REGISTER_ERROR =
  "We couldn't create your account. Check your details and try again.";
export const SESSION_VERIFICATION_ERROR =
  "Your account request succeeded, but we couldn't verify the session. Check your connection before trying again.";
export const AUTH_CONNECTION_ERROR =
  "We couldn't reach the service. Check your connection and try again.";
export const AUTH_RATE_LIMIT_ERROR = "Too many attempts. Wait a moment and try again.";
const FIELD_ERROR_MESSAGE = "Check the highlighted fields and try again.";

const EMAIL_PATTERN = /^[^@\s]+@[^@\s]+\.[^@\s]+$/;
const MIN_PASSWORD_LENGTH = 8;

export interface AuthFormProps {
  readonly mode: AuthMode;
  readonly onSubmit: (credentials: Credentials) => Promise<void>;
  readonly onNavigate: (path: string) => void;
  readonly notice?: string | null;
}

interface FieldErrors {
  email?: string;
  password?: string;
}

function validate(
  email: string,
  password: string,
  isLogin: boolean,
): FieldErrors {
  const errors: FieldErrors = {};
  if (email.trim().length === 0) {
    errors.email = "Enter your email address.";
  } else if (!EMAIL_PATTERN.test(email)) {
    errors.email = "Enter an email address in the format name@example.com.";
  }
  if (password.length === 0) {
    errors.password = "Enter your password.";
  } else if (!isLogin && password.length < MIN_PASSWORD_LENGTH) {
    errors.password = `Use at least ${MIN_PASSWORD_LENGTH} characters.`;
  }
  return errors;
}

export function AuthForm({ mode, onSubmit, onNavigate, notice }: AuthFormProps) {
  const isLogin = mode === "login";
  const emailRef = useRef<HTMLInputElement>(null);
  const passwordRef = useRef<HTMLInputElement>(null);
  const [fieldErrors, setFieldErrors] = useState<FieldErrors>({});
  const [formError, setFormError] = useState<string | null>(null);
  const [pending, setPending] = useState(false);
  const [focusKey, setFocusKey] = useState(0);

  const emailId = `${mode}-email`;
  const passwordId = `${mode}-password`;
  const summaryId = `${mode}-error-summary`;

  async function handleSubmit(event: FormEvent<HTMLFormElement>): Promise<void> {
    event.preventDefault();
    if (pending) return;

    const email = emailRef.current?.value ?? "";
    const password = passwordRef.current?.value ?? "";
    const errors = validate(email, password, isLogin);
    setFieldErrors(errors);
    if (Object.keys(errors).length > 0) {
      setFormError(FIELD_ERROR_MESSAGE);
      setFocusKey((key) => key + 1);
      return;
    }

    setFormError(null);
    setPending(true);
    try {
      await onSubmit({ email, password });
    } catch (error) {
      setFormError(
        error instanceof AuthSessionVerificationError
          ? SESSION_VERIFICATION_ERROR
          : error instanceof AuthRequestError && error.kind === "network"
            ? AUTH_CONNECTION_ERROR
            : error instanceof AuthRequestError && error.kind === "rate_limited"
              ? AUTH_RATE_LIMIT_ERROR
          : isLogin
            ? GENERIC_CREDENTIAL_ERROR
            : GENERIC_REGISTER_ERROR,
      );
      setFocusKey((key) => key + 1);
    } finally {
      setPending(false);
    }
  }

  const switchPath = isLogin ? "/register" : "/login";
  const switchLabel = isLogin ? "Create an account" : "Sign in";

  return (
    <div className={styles.page}>
      <Panel className={styles.card} aria-labelledby={`${mode}-heading`}>
        {notice ? (
          <div data-testid="auth-notice"><Banner tone="warning">{notice}</Banner></div>
        ) : null}
        <h1 id={`${mode}-heading`}>{isLogin ? "Sign in" : "Create an account"}</h1>
        <p className={styles.lede}>
          {isLogin
            ? "Sign in with your email address and password."
            : "Create an account with your email address and a password."}
        </p>
        <ErrorSummary id={summaryId} message={formError} focusKey={focusKey} />
        <form data-testid="auth-form" data-mode={mode} onSubmit={handleSubmit} noValidate>
          <TextField
            ref={emailRef}
            id={emailId}
            label="Email"
            type="email"
            name="email"
            autoComplete={isLogin ? "username" : "email"}
            required
            error={fieldErrors.email}
          />
          <TextField
            ref={passwordRef}
            id={passwordId}
            label="Password"
            type="password"
            name="password"
            autoComplete={isLogin ? "current-password" : "new-password"}
            required
            error={fieldErrors.password}
            hint={isLogin ? undefined : `Use at least ${MIN_PASSWORD_LENGTH} characters.`}
          />
          <Button type="submit" data-testid="auth-submit" disabled={pending} aria-busy={pending}>
            {pending
              ? isLogin
                ? "Signing in…"
                : "Creating account…"
              : isLogin
                ? "Sign in"
                : "Create account"}
          </Button>
        </form>
        <p className={styles.switch}>
          {isLogin ? "Need an account? " : "Already registered? "}
          <a
            href={switchPath}
            data-testid="auth-switch"
            onClick={(event) => {
              event.preventDefault();
              onNavigate(switchPath);
            }}
          >
            {switchLabel}
          </a>
        </p>
      </Panel>
    </div>
  );
}
