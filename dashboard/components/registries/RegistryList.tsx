"use client";

import { useEffect, useState } from "react";
import { isApiError } from "../../lib/api/errors";
import type { ApiClient } from "../../lib/api/client";
import type { RegistrySummary } from "../../lib/api/types";
import { getDefaultClient } from "../../lib/stores/session";
import { RegistryCard } from "./RegistryCard";
import { Badge } from "../ui/Badge";
import { DataTable } from "../ui/DataTable";
import { EmptyState } from "../ui/EmptyState";
import { ErrorState } from "../ui/ErrorState";
import { LoadingState } from "../ui/LoadingState";
import styles from "./RegistryList.module.css";

type Phase = "loading" | "ready" | "empty" | "error" | "unauthenticated";

export interface RegistryListProps {
  readonly client?: ApiClient;
  readonly onNavigate: (path: string) => void;
}

export const NEW_REGISTRY_PATH = "/registries/new";

export function RegistryList({ client, onNavigate }: RegistryListProps) {
  const [phase, setPhase] = useState<Phase>("loading");
  const [registries, setRegistries] = useState<RegistrySummary[]>([]);
  const [counts, setCounts] = useState<Record<number, number>>({});
  const [reloadKey, setReloadKey] = useState(0);

  useEffect(() => {
    const activeClient = client ?? getDefaultClient();
    const controller = new AbortController();
    let cancelled = false;

    activeClient
      .call("listRegistries", { signal: controller.signal })
      .then((list) => {
        if (cancelled) return;
        setCounts({});
        setRegistries(list.registries);
        setPhase(list.registries.length === 0 ? "empty" : "ready");

        const ready = list.registries.filter((registry) => registry.lifecycleState === "ready");
        void Promise.allSettled(ready.map((registry) =>
          activeClient.call("listRepositories", {
            pathParams: { registryId: registry.id },
            signal: controller.signal,
          }),
        )).then((results) => {
          if (cancelled) return;
          const nextCounts: Record<number, number> = {};
          results.forEach((result, index) => {
            const registry = ready[index];
            if (registry && result.status === "fulfilled") {
              nextCounts[registry.id] = result.value.repositories.length;
            }
          });
          setCounts(nextCounts);
        });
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
      className={styles.create}
      href={NEW_REGISTRY_PATH}
      data-testid="registries-create"
      onClick={(event) => {
        event.preventDefault();
        onNavigate(NEW_REGISTRY_PATH);
      }}
    >
      Create registry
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
      <div className={styles.toolbar}>
        <h1>Registries</h1>
        {createAction}
      </div>
      <div className={styles.list} data-testid="registry-list">
        <DataTable
          columns={[
            { key: "name", heading: "Name", cell: (registry: RegistrySummary) => <RegistryCard registry={registry} onNavigate={onNavigate} /> },
            { key: "host", heading: "Host", cell: (registry) => registry.host },
            { key: "status", heading: "Status", cell: (registry) => <span data-testid="lifecycle-state" data-lifecycle={registry.lifecycleState}><Badge state={registry.lifecycleState} /></span> },
            { key: "count", heading: "Repositories", cell: (registry) => counts[registry.id] ?? "—" },
          ]}
          rows={registries}
          rowKey={(registry) => String(registry.id)}
          emptyMessage="No registries yet."
        />
      </div>
    </div>
  );
}
