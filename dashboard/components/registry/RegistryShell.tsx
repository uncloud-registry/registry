"use client";
/* Registry identity changes intentionally clear unsafe cross-registry state synchronously. */
/* eslint-disable react-hooks/set-state-in-effect */

import { useContext, useEffect, useRef, useState, type ReactNode } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { Chain, RegistryDetail, Stamp } from "../../lib/api/types";
import { StorageBanner } from "./StorageBanner";
import { TopUpDialog } from "../storage/TopUpDialog";
import { getDefaultClient } from "../../lib/stores/session";
import { Banner } from "../ui/Banner";
import { PageHeader } from "../layout/PageHeader";
import { RegistryLabelContext } from "../layout/RegistryLabelContext";
import styles from "./RegistryShell.module.css";

export type RegistrySection = "repositories" | "members" | "storage" | "settings";
export interface RegistryShellProps {
  readonly registryId: number;
  readonly section: RegistrySection;
  readonly onNavigate: (path: string) => void;
  readonly children?: ReactNode;
  readonly client?: ApiClient;
  readonly repositoryName?: string;
}
export function RegistryShell({ registryId, section, onNavigate, children, client, repositoryName }: RegistryShellProps) {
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
  const reportLabel = useContext(RegistryLabelContext);
  const slug = detail?.registry.id === registryId ? detail.registry.slug : null;
  useEffect(() => { reportLabel(slug); }, [reportLabel, slug]);
  return (
    <div className={styles.shell} data-testid="registry-shell">
      <PageHeader headingRef={heading} title={repositoryName ?? `Registry ${registryId}`} breadcrumbs={repositoryName ? <a href={`/registries/${registryId}/repositories`} onClick={(event) => { event.preventDefault(); onNavigate(`/registries/${registryId}/repositories`); }}>Repositories</a> : undefined} />
      {detail?.registry.id === registryId && detail.lifecycle.state !== "ready" ? <Banner tone={detail.lifecycle.state === "failed" ? "danger" : "warning"} action={<a href={`/registries/new?resume=${registryId}`} onClick={(event) => { event.preventDefault(); onNavigate(`/registries/new?resume=${registryId}`); }}>{detail.lifecycle.state === "failed" ? "Retry" : detail.lifecycle.state === "created" || detail.lifecycle.state === "awaiting_funds" ? "Continue setup" : "View progress"}</a>}>Registry setup: {detail.lifecycle.state.replaceAll("_", " ")}</Banner> : null}
      <StorageBanner registryId={registryId} client={client} refreshKey={refreshKey} onTopUp={setSelectedStamp} />
      <section data-testid={`registry-section-${section}`}>{children}</section>
      {selectedStamp && detail?.registry.id === registryId && chain ? <TopUpDialog registryId={registryId} stamp={selectedStamp} chain={chain} fundingAddress={detail.registry.fundingAddress} client={client} onClose={() => setSelectedStamp(null)} onStarted={() => setRefreshKey((value) => value + 1)} /> : null}
    </div>
  );
}
