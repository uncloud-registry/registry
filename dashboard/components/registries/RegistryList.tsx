"use client";

import { useEffect, useState } from "react";
import { isApiError } from "../../lib/api/errors";
import type { ApiClient } from "../../lib/api/client";
import type { RegistrySummary } from "../../lib/api/types";
import { getDefaultClient } from "../../lib/stores/session";
import { RegistryCard } from "./RegistryCard";
import { EmptyState } from "../ui/EmptyState";
import { ErrorState } from "../ui/ErrorState";
import { LoadingState } from "../ui/LoadingState";

type Phase = "loading" | "ready" | "empty" | "error" | "unauthenticated";

export interface RegistryListProps {
  readonly client?: ApiClient;
  readonly onNavigate: (path: string) => void;
}

export const NEW_REGISTRY_PATH = "/registries/new";

export function RegistryList({ client, onNavigate }: RegistryListProps) {
  const [phase, setPhase] = useState<Phase>("loading");
  const [registries, setRegistries] = useState<RegistrySummary[]>([]);
  const [reloadKey, setReloadKey] = useState(0);

  useEffect(() => {
    const activeClient = client ?? getDefaultClient();
    const controller = new AbortController();
    let cancelled = false;

    activeClient
      .call("listRegistries", { signal: controller.signal })
      .then((list) => {
        if (cancelled) return;
        setRegistries(list.registries);
        setPhase(list.registries.length === 0 ? "empty" : "ready");
      })
      .catch((error: unknown) => {
        if (cancelled) return;
        if (error instanceof Error && error.name === "AbortError") return;
        if (isApiError(error) && error.status === 401) {
          setPhase("unauthenticated");
          return;
        }
        setPhase("error");
      });

    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [client, reloadKey]);

  const createAction = (
    <a
      href={NEW_REGISTRY_PATH}
      data-testid="registries-create"
      onClick={(event) => {
        event.preventDefault();
        onNavigate(NEW_REGISTRY_PATH);
      }}
    >
      New registry
    </a>
  );

  if (phase === "loading") {
    return <div data-testid="registries-loading"><LoadingState message="Loading registries…" /></div>;
  }

  if (phase === "error") {
    return <ErrorState testId="registries-error" retryTestId="registries-retry" message="We couldn't load your registries." retry={() => { setPhase("loading"); setReloadKey((key) => key + 1); }} />;
  }

  if (phase === "unauthenticated") {
    return <ErrorState testId="registries-unauthenticated" terminal message="Your session expired. Sign in again to continue." />;
  }

  if (phase === "empty") {
    return <EmptyState testId="registries-empty" message="No registries yet. Create your first registry to get started." action={<p>{createAction}</p>} />;
  }

  return (
    <div>
      <div className="registry-toolbar">
        <h1>Registries</h1>
        {createAction}
      </div>
      <ul className="registry-list" data-testid="registry-list">
        {registries.map((registry) => (
          <RegistryCard key={registry.id} registry={registry} onNavigate={onNavigate} />
        ))}
      </ul>
    </div>
  );
}
