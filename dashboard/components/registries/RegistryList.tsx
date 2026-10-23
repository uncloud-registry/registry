"use client";

import { useEffect, useState } from "react";
import { isApiError } from "../../lib/api/errors";
import type { ApiClient } from "../../lib/api/client";
import type { RegistrySummary } from "../../lib/api/types";
import { getDefaultClient } from "../../lib/stores/session";
import { Button } from "../ui/Button";
import { RegistryCard } from "./RegistryCard";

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
    return (
      <div className="state-panel" data-testid="registries-loading" role="status" aria-live="polite">
        Loading registries…
      </div>
    );
  }

  if (phase === "error") {
    return (
      <div className="state-panel" data-testid="registries-error" role="alert">
        <p>We couldn&apos;t load your registries.</p>
        <Button
          variant="secondary"
          data-testid="registries-retry"
          onClick={() => {
            setPhase("loading");
            setReloadKey((key) => key + 1);
          }}
        >
          Retry
        </Button>
      </div>
    );
  }

  if (phase === "unauthenticated") {
    return (
      <div className="state-panel" data-testid="registries-unauthenticated" role="alert">
        Your session expired. Sign in again to continue.
      </div>
    );
  }

  if (phase === "empty") {
    return (
      <div className="state-panel" data-testid="registries-empty">
        <p>No registries yet. Create your first registry to get started.</p>
        <p>{createAction}</p>
      </div>
    );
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
