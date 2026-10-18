"use client";

import { useEffect, useState } from "react";
import { parseRoute } from "../lib/routing";
import type { Route } from "../lib/routing";
import { useRegistryStore } from "../lib/stores/registry";
import { attachRegistryPoller } from "../lib/stores/registry-lifecycle";
import { useSessionStore } from "../lib/stores/session";

function RouteView({ route }: { route: Route | null }) {
  if (route === null) return null;
  switch (route.kind) {
    case "login":
      return <p data-testid="route-login">Sign in</p>;
    case "register":
      return <p data-testid="route-register">Create an account</p>;
    case "registries":
      return <p data-testid="route-registries">Registries</p>;
    case "registries-new":
      return <p data-testid="route-registries-new">New registry</p>;
    case "registry-repositories":
      return (
        <p data-testid="route-registry-repositories">
          Repositories for registry {route.registryId}
        </p>
      );
    case "registry-members":
      return (
        <p data-testid="route-registry-members">
          Members for registry {route.registryId}
        </p>
      );
    case "registry-storage":
      return (
        <p data-testid="route-registry-storage">
          Storage for registry {route.registryId}
        </p>
      );
    case "registry-settings":
      return (
        <p data-testid="route-registry-settings">
          Settings for registry {route.registryId}
        </p>
      );
    case "accept":
      return <p data-testid="route-accept">Accept invitation</p>;
    case "not-found":
    default:
      return <p data-testid="route-not-found">Not Found</p>;
  }
}

export default function Home() {
  const [route, setRoute] = useState<Route | null>(null);
  const status = useSessionStore((state) => state.status);
  const user = useSessionStore((state) => state.user);
  const bootstrap = useSessionStore((state) => state.bootstrap);

  useEffect(() => {
    const sync = () => setRoute(parseRoute(window.location.pathname));
    sync();
    window.addEventListener("popstate", sync);
    return () => window.removeEventListener("popstate", sync);
  }, []);

  useEffect(() => {
    void bootstrap();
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

  return (
    <main>
      <h1 data-testid="smoke-heading">uncloud-registry dashboard</h1>
      <p data-testid="smoke-status">
        Static export shell. No live network requests are made.
      </p>
      <section data-testid="session-state" data-session-status={status}>
        {status === "authenticated" && user ? (
          <span data-testid="session-user">{user.email}</span>
        ) : status === "loading" ? (
          <span data-testid="session-loading">loading session</span>
        ) : (
          <span data-testid="session-anonymous">anonymous</span>
        )}
      </section>
      <section data-testid="route">
        <RouteView route={route} />
      </section>
    </main>
  );
}
