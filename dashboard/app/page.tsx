"use client";

import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { AuthForm } from "../components/auth/AuthForm";
import type { AuthMode, Credentials } from "../components/auth/AuthForm";
import { RegistryList } from "../components/registries/RegistryList";
import { RegistryWizard } from "../components/wizard/RegistryWizard";
import { Button } from "../components/ui/Button";
import { Callout } from "../components/ui/Callout";
import { AuthSessionVerificationError, getDefaultAuthGateway } from "../lib/auth";
import { parseRoute } from "../lib/routing";
import type { Route } from "../lib/routing";
import { serializeSessionTransition } from "../lib/session-transitions";
import { attachRegistryPoller } from "../lib/stores/registry-lifecycle";
import { useRegistryStore } from "../lib/stores/registry";
import { useSessionStore } from "../lib/stores/session";
import { RegistryShell } from "../components/registry/RegistryShell";
import { RepositoryTable } from "../components/repositories/RepositoryTable";
import { StorageView } from "../components/storage/StorageView";
import { MemberTable } from "../components/members/MemberTable";
import { RegistrySettings } from "../components/settings/RegistrySettings";
import { AcceptInvite } from "../components/invites/AcceptInvite";
import { AppShell } from "../components/layout/AppShell";
import styles from "./page.module.css";

const SESSION_EXPIRED_NOTICE = "Your session expired. Sign in again to continue.";
const SESSION_UNAVAILABLE_NOTICE =
  "We couldn't verify your session. Check your connection and sign in again.";
const DEFAULT_RETURN_PATH = "/registries";
const LOGOUT_FAILURE_MESSAGE =
  "We couldn't sign you out. You are still signed in. Please try again.";
const LOGOUT_UNKNOWN_MESSAGE =
  "We couldn't confirm whether you were signed out. Check your connection and try logging out again.";

let boundaryInviteToken: string | null = null;
function captureInviteTokenAtRouteBoundary(): string | null {
  if (typeof window === "undefined" || window.location.pathname !== "/accept") return null;
  const token = new URLSearchParams(window.location.search).get("token");
  if (token && boundaryInviteToken === null) {
    boundaryInviteToken = token;
    window.history.replaceState({}, "", "/accept");
  }
  return boundaryInviteToken;
}

const PROTECTED_ROUTE_KINDS = new Set<Route["kind"]>([
  "registries",
  "registries-new",
  "registry-repositories",
  "registry-repository",
  "registry-members",
  "registry-storage",
  "registry-settings",
]);

function isProtectedRoute(route: Route): boolean {
  return PROTECTED_ROUTE_KINDS.has(route.kind);
}

/** Only an approved dashboard route can be a post-auth return target. */
function safeReturnPath(candidate: string | null): string | null {
  if (candidate === null || candidate.length === 0) return null;
  if (candidate === "/accept") return candidate;
  return isProtectedRoute(parseRoute(candidate)) ? candidate : null;
}

function preservesInviteBoundary(path: string): boolean {
  const parsed = new URL(path, window.location.origin);
  if (parsed.pathname === "/accept") return true;
  return (parsed.pathname === "/login" || parsed.pathname === "/register") &&
    safeReturnPath(parsed.searchParams.get("returnTo")) === "/accept";
}

export default function Home() {
  // This executes during the route boundary render, before any effect (including
  // session bootstrap) can issue a request or render a child.
  // Do not use a lazy state initializer here: hydration reuses the server state
  // and would skip the client-side capture entirely.
  const capturedInviteToken = captureInviteTokenAtRouteBoundary();
  const [acceptToken, setAcceptToken] = useState<string | null>(capturedInviteToken);
  useLayoutEffect(() => {
    // The app router may restore the requested query while hydration commits.
    // Redact it again before passive effects (including session bootstrap) run.
    if (window.location.pathname === "/accept" && window.location.search) {
      window.history.replaceState({}, "", "/accept");
    }
  }, []);
  const consumeInviteToken = useCallback(() => { boundaryInviteToken = null; setAcceptToken(null); }, []);
  const [route, setRoute] = useState<Route | null>(null);
  const [resumeRegistryId, setResumeRegistryId] = useState<number | undefined>();
  const [notice, setNotice] = useState<string | null>(null);
  const [logoutError, setLogoutError] = useState<string | null>(null);
  const [initialSessionReady, setInitialSessionReady] = useState(false);
  const [logoutPending, setLogoutPending] = useState(false);
  const status = useSessionStore((state) => state.status);
  const user = useSessionStore((state) => state.user);
  const bootstrap = useSessionStore((state) => state.bootstrap);
  const endReason = useSessionStore((state) => state.endReason);
  const logoutInFlight = useRef(false);
  const authAttempt = useRef(0);
  const mounted = useRef(false);

  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
      authAttempt.current += 1;
    };
  }, []);

  const navigate = useCallback((path: string) => {
    authAttempt.current += 1;
    if (window.location.pathname !== "/accept" && !preservesInviteBoundary(path)) {
      boundaryInviteToken = null;
      setAcceptToken(null);
    }
    window.history.pushState({}, "", path);
    const token = captureInviteTokenAtRouteBoundary();
    if (token !== null) setAcceptToken(token);
    setRoute(parseRoute(window.location.pathname));
    const resume = new URLSearchParams(window.location.search).get("resume");
    const id = resume && /^\d+$/.test(resume) ? Number(resume) : NaN;
    setResumeRegistryId(Number.isSafeInteger(id) && id > 0 ? id : undefined);
  }, []);

  useEffect(() => {
    const sync = () => {
      authAttempt.current += 1;
      const token = captureInviteTokenAtRouteBoundary();
      if (token !== null) setAcceptToken(token);
      if (window.location.pathname !== "/accept" && !preservesInviteBoundary(window.location.href)) {
        boundaryInviteToken = null;
        setAcceptToken(null);
      }
      setRoute(parseRoute(window.location.pathname));
    const resume = new URLSearchParams(window.location.search).get("resume");
    const id = resume && /^\d+$/.test(resume) ? Number(resume) : NaN;
    setResumeRegistryId(Number.isSafeInteger(id) && id > 0 ? id : undefined);
    };
    sync();
    window.addEventListener("popstate", sync);
    return () => window.removeEventListener("popstate", sync);
  }, []);

  useEffect(() => {
    let active = true;
    void bootstrap().finally(() => {
      if (active) setInitialSessionReady(true);
    });
    return () => {
      active = false;
    };
  }, [bootstrap]);

  useEffect(() => {
    if (route === null) return;
    const handle = attachRegistryPoller({
      store: useRegistryStore,
      route,
      authenticated: status === "authenticated",
      target: {
        addEventListener: (type, listener) => window.addEventListener(type, listener),
        removeEventListener: (type, listener) => window.removeEventListener(type, listener),
      },
      isHidden: () => document.visibilityState === "hidden",
    });
    return () => handle.dispose();
  }, [route, status]);

  useEffect(() => {
    if (!initialSessionReady || route === null) return;
    if (status !== "anonymous" || !isProtectedRoute(route)) return;
    const target = `${window.location.pathname}${window.location.search}`;
    queueMicrotask(() => {
      if (endReason === "logout") {
        setNotice(null);
        navigate("/login");
        return;
      }
      setNotice(
        endReason === "unavailable" ? SESSION_UNAVAILABLE_NOTICE : SESSION_EXPIRED_NOTICE,
      );
      navigate(`/login?returnTo=${encodeURIComponent(target)}`);
    });
  }, [status, endReason, route, navigate, initialSessionReady]);

  const handleAuth = useCallback(
    async (mode: AuthMode, credentials: Credentials) => {
      const attempt = ++authAttempt.current;
      const expectedPath = mode === "login" ? "/login" : "/register";
      await serializeSessionTransition(async () => {
        if (attempt !== authAttempt.current || window.location.pathname !== expectedPath) return;
        try {
          await getDefaultAuthGateway().authenticate(mode, credentials);
        } catch (error) {
          if (
            !mounted.current ||
            attempt !== authAttempt.current ||
            window.location.pathname !== expectedPath
          ) {
            return;
          }
          throw error;
        }
        await useSessionStore.getState().bootstrap();
        if (
          !mounted.current ||
          attempt !== authAttempt.current ||
          window.location.pathname !== expectedPath
        ) {
          return;
        }
        if (useSessionStore.getState().status !== "authenticated") {
          throw new AuthSessionVerificationError();
        }
        setNotice(null);
        setLogoutError(null);
        const requested = safeReturnPath(
          new URLSearchParams(window.location.search).get("returnTo"),
        );
        navigate(requested ?? DEFAULT_RETURN_PATH);
      });
    },
    [navigate],
  );

  const handleAuthNavigate = useCallback(
    (path: string) => {
      const requested = safeReturnPath(
        new URLSearchParams(window.location.search).get("returnTo"),
      );
      navigate(requested ? `${path}?returnTo=${encodeURIComponent(requested)}` : path);
    },
    [navigate],
  );

  const handleLogout = useCallback(async () => {
    if (logoutInFlight.current) return;
    logoutInFlight.current = true;
    setLogoutPending(true);
    setLogoutError(null);
    try {
      await serializeSessionTransition(async () => {
        const currentSession = useSessionStore.getState();
        if (currentSession.status === "anonymous" && currentSession.endReason === "unavailable") {
          await currentSession.bootstrap();
          const verifiedSession = useSessionStore.getState();
          if (verifiedSession.endReason === "unavailable") {
            if (mounted.current) setLogoutError(LOGOUT_UNKNOWN_MESSAGE);
            return;
          }
          if (verifiedSession.status === "anonymous") {
            if (mounted.current) {
              setNotice(null);
              const currentRoute = parseRoute(window.location.pathname);
              if (currentRoute.kind !== "login" && currentRoute.kind !== "register") {
                navigate("/login");
              }
            }
            return;
          }
        }
        try {
          await getDefaultAuthGateway().logout();
        } catch {
          await useSessionStore.getState().bootstrap();
          const session = useSessionStore.getState();
          if (mounted.current) {
            if (session.status === "authenticated") setLogoutError(LOGOUT_FAILURE_MESSAGE);
            else if (session.endReason === "unavailable") setLogoutError(LOGOUT_UNKNOWN_MESSAGE);
          }
          return;
        }
        useSessionStore.getState().reset("logout");
        if (!mounted.current) return;
        setLogoutError(null);
        setNotice(null);
        const currentRoute = parseRoute(window.location.pathname);
        if (currentRoute.kind !== "login" && currentRoute.kind !== "register") {
          navigate("/login");
        }
      });
    } finally {
      logoutInFlight.current = false;
      if (mounted.current) setLogoutPending(false);
    }
  }, [navigate]);

  function renderRoute() {
    if (route === null) return null;
    if (isProtectedRoute(route) && status !== "authenticated") {
      return <p data-testid="protected-route-loading" role="status">Checking session…</p>;
    }
    switch (route.kind) {
      case "login":
        if (!initialSessionReady) {
          return <p data-testid="auth-bootstrap-loading" role="status">Checking session…</p>;
        }
        return (
          <div data-testid="route-login">
            <AuthForm
              key="login"
              mode="login"
              onSubmit={(credentials) => handleAuth("login", credentials)}
              onNavigate={handleAuthNavigate}
              notice={notice}
            />
          </div>
        );
      case "register":
        if (!initialSessionReady) {
          return <p data-testid="auth-bootstrap-loading" role="status">Checking session…</p>;
        }
        return (
          <div data-testid="route-register">
            <AuthForm
              key="register"
              mode="register"
              onSubmit={(credentials) => handleAuth("register", credentials)}
              onNavigate={handleAuthNavigate}
              notice={notice}
            />
          </div>
        );
      case "registries":
        return (
          <div data-testid="route-registries">
            <RegistryList onNavigate={navigate} />
          </div>
        );
      case "registries-new":
        return (
          <div data-testid="route-registries-new">
            <RegistryWizard onNavigate={navigate} resumeRegistryId={resumeRegistryId} />
          </div>
        );
      case "registry-repositories":
        return (
          <RegistryShell key={route.registryId} registryId={route.registryId} section="repositories" onNavigate={navigate}>
            <RepositoryTable registryId={route.registryId} />
          </RegistryShell>
        );
      case "registry-repository":
        return <RegistryShell key={`${route.registryId}:${route.repositoryName}`} registryId={route.registryId} section="repositories" repositoryName={route.repositoryName} onNavigate={navigate}>
          <div data-testid="route-registry-repository"><a href={`/registries/${route.registryId}/repositories`} onClick={(event) => { event.preventDefault(); navigate(`/registries/${route.registryId}/repositories`); }}>Back to repositories</a></div>
        </RegistryShell>;
      case "registry-members":
        return (
          <RegistryShell key={route.registryId} registryId={route.registryId} section="members" onNavigate={navigate}>
            <div data-testid="route-registry-members"><MemberTable registryId={route.registryId} /></div>
          </RegistryShell>
        );
      case "registry-storage":
        return (
          <RegistryShell key={route.registryId} registryId={route.registryId} section="storage" onNavigate={navigate}>
            <StorageView registryId={route.registryId} />
          </RegistryShell>
        );
      case "registry-settings":
        return (
          <RegistryShell key={route.registryId} registryId={route.registryId} section="settings" onNavigate={navigate}>
            <div data-testid="route-registry-settings"><RegistrySettings registryId={route.registryId} /></div>
          </RegistryShell>
        );
      case "accept":
        return <div data-testid="route-accept"><AcceptInvite token={acceptToken} onConsumed={consumeInviteToken} /></div>;
      case "not-found":
      default:
        return <p data-testid="route-not-found">Not Found</p>;
    }
  }

  const shellRoute = route?.kind === "registries" || route?.kind === "registry-repositories" || route?.kind === "registry-repository" || route?.kind === "registry-members" || route?.kind === "registry-storage" || route?.kind === "registry-settings";
  const shellSection = route?.kind === "registry-repository" || route?.kind === "registry-repositories" ? "repositories" : route?.kind === "registry-members" ? "members" : route?.kind === "registry-storage" ? "storage" : route?.kind === "registry-settings" ? "settings" : undefined;
  const shellVisible = shellRoute && status === "authenticated";
  const sessionState = <section className={shellVisible ? "visually-hidden" : undefined} data-testid="session-state" data-session-status={status}>
    {status === "authenticated" && user ? <span data-testid={shellVisible ? undefined : "session-user"}>{user.email}</span> : status === "loading" ? <span data-testid="session-loading">loading session</span> : <span data-testid="session-anonymous">anonymous</span>}
    {!shellVisible && (status === "authenticated" || logoutError === LOGOUT_UNKNOWN_MESSAGE) ? <Button variant="link" data-testid="session-logout" onClick={handleLogout} disabled={logoutPending} aria-busy={logoutPending}>{logoutPending ? "Signing out…" : logoutError === LOGOUT_UNKNOWN_MESSAGE ? "Try logging out again" : "Log out"}</Button> : null}
  </section>;
  const content = <>{logoutError ? <Callout tone="danger" testId="logout-error">{logoutError}</Callout> : null}<section data-testid="route">{renderRoute()}</section></>;
  return (
    <>
      <a className="skip-link" data-testid="skip-link" href="#main-content">
        Skip to main content
      </a>
      {shellVisible ? <AppShell registryId={"registryId" in route! ? route.registryId : undefined} section={shellSection} onNavigate={navigate} onLogout={handleLogout} userEmail={user?.email} logoutPending={logoutPending} logoutUnknown={logoutError === LOGOUT_UNKNOWN_MESSAGE}>{sessionState}{content}</AppShell> : <main className={route?.kind === "registries-new" ? styles.wizardStandalone : styles.standalone} id="main-content" tabIndex={-1}>{route?.kind !== "registries-new" && <h1 data-testid="smoke-heading">uncloud-registry dashboard</h1>}{sessionState}{content}</main>}
    </>
  );
}
