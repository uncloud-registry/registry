"use client";
/* Registry identity changes intentionally clear unsafe cross-registry state synchronously. */
/* eslint-disable react-hooks/set-state-in-effect */

import { useEffect, useRef, useState, type ReactNode } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { Chain, RegistryDetail, Stamp } from "../../lib/api/types";
import { StorageBanner } from "./StorageBanner";
import { TopUpDialog } from "../storage/TopUpDialog";
import { getDefaultClient } from "../../lib/stores/session";

export type RegistrySection = "repositories" | "members" | "storage" | "settings";
export interface RegistryShellProps {
  readonly registryId: number;
  readonly section: RegistrySection;
  readonly onNavigate: (path: string) => void;
  readonly children?: ReactNode;
  readonly client?: ApiClient;
}

const sections: readonly RegistrySection[] = ["repositories", "members", "storage", "settings"];

export function RegistryShell({ registryId, section, onNavigate, children, client }: RegistryShellProps) {
  const heading = useRef<HTMLHeadingElement>(null);
  const [selectedStamp, setSelectedStamp] = useState<Stamp | null>(null);
  const [detail, setDetail] = useState<RegistryDetail | null>(null);
  const [chain, setChain] = useState<Chain | null>(null);
  const [refreshKey, setRefreshKey] = useState(0);
  useEffect(() => { setSelectedStamp(null); setDetail(null); setChain(null); }, [registryId]);
  useEffect(() => {
    const api = client ?? getDefaultClient();
    const controller = new AbortController();
    void Promise.all([api.call("getRegistry", { pathParams: { registryId }, signal: controller.signal }), api.call("getChain", { signal: controller.signal })])
      .then(([nextDetail, nextChain]) => { if (nextDetail.registry.id !== registryId) return; setDetail(nextDetail); setChain(nextChain); })
      .catch(() => undefined);
    return () => controller.abort();
  }, [client, registryId]);
  useEffect(() => { heading.current?.focus(); }, [section]);
  return (
    <div data-testid="registry-shell">
      <h1 ref={heading} tabIndex={-1}>Registry {registryId}</h1>
      <nav aria-label="Registry sections" data-testid="registry-tabs">
        {sections.map((name) => {
          const path = `/registries/${registryId}/${name}`;
          return <a key={name} href={path} aria-current={section === name ? "page" : undefined} onClick={(event) => { event.preventDefault(); onNavigate(path); }}>{name[0].toUpperCase() + name.slice(1)}</a>;
        })}
      </nav>
      <StorageBanner registryId={registryId} client={client} refreshKey={refreshKey} onTopUp={setSelectedStamp} />
      <section data-testid={`registry-section-${section}`}>{children}</section>
      {selectedStamp && detail?.registry.id === registryId && chain ? <TopUpDialog registryId={registryId} stamp={selectedStamp} chain={chain} fundingAddress={detail.registry.fundingAddress} client={client} onClose={() => setSelectedStamp(null)} onStarted={() => setRefreshKey((value) => value + 1)} /> : null}
    </div>
  );
}
