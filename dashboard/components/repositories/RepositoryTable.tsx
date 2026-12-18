"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { Repository, Stamp } from "../../lib/api/types";
import { getDefaultClient, useSessionStore } from "../../lib/stores/session";
import { stampExpiryCopy } from "../../lib/storage";
import { PageHeader } from "../layout/PageHeader";
import { Button } from "../ui/Button";
import { EmptyState } from "../ui/EmptyState";
import { ErrorState } from "../ui/ErrorState";
import { LoadingState } from "../ui/LoadingState";
import { CreateRepositoryDialog } from "./CreateRepositoryDialog";
import { formatTimestamp } from "../../lib/dates";
import styles from "./RepositoryTable.module.css";

export interface RepositoryTableProps {
  readonly registryId: number;
  readonly client?: ApiClient;
  readonly canCreateRepo?: boolean;
  readonly onNavigate: (path: string) => void;
}

function repositoryPath(registryId: number, name: string): string | null {
  const segments = name.split("/");
  if (name.length > 200 || !segments.every((segment) => /^[a-z0-9][a-z0-9._-]*$/.test(segment) && !segment.includes(".."))) return null;
  return `/registries/${registryId}/repositories/${segments.join("/")}`;
}

export function RepositoryTable({ registryId, client, canCreateRepo: capabilityOverride, onNavigate }: RepositoryTableProps) {
  const [repositories, setRepositories] = useState<Repository[]>([]);
  const [loaded, setLoaded] = useState(false);
  const [capability, setCapability] = useState(false);
  const [stamps, setStamps] = useState<Stamp[]>([]);
  const [error, setError] = useState(false);
  const [open, setOpen] = useState(false);
  const [filter, setFilter] = useState("");
  const requestId = useRef(0);
  const userId = useSessionStore((state) => state.user?.id);
  const canCreateRepo = capabilityOverride ?? capability;

  const load = useCallback(() => {
    const current = ++requestId.current;
    const api = client ?? getDefaultClient();
    setError(false);
    void Promise.all([
      api.call("listRepositories", { pathParams: { registryId } }),
      api.call("listMembers", { pathParams: { registryId } }),
      api.call("listStamps", { pathParams: { registryId } }),
    ]).then(([repos, members, stampList]) => {
      if (current !== requestId.current) return;
      setRepositories(repos.repositories);
      setStamps(stampList.stamps);
      setCapability(members.members.find((member) => member.userId === userId)?.capabilities.canCreateRepo ?? false);
      setLoaded(true);
    }).catch(() => {
      if (current !== requestId.current) return;
      setError(true);
      setLoaded(true);
    });
  }, [client, registryId, userId]);

  useEffect(() => {
    let cancelled = false;
    void Promise.resolve().then(() => { if (!cancelled) load(); });
    return () => { cancelled = true; requestId.current += 1; };
  }, [load]);

  const visible = repositories.filter((repo) => repo.name.toLowerCase().includes(filter.trim().toLowerCase()));
  return <section className={styles.section} data-testid="repository-table">
    <PageHeader level={2} title="Repositories" actions={canCreateRepo ? <Button data-testid="repository-create" onClick={() => setOpen(true)}>New repository</Button> : undefined} />
    {loaded && !error && repositories.length > 0 ? <div className={styles.filterRow}><label htmlFor="repository-filter">Filter repositories</label><input id="repository-filter" className={styles.filter} value={filter} onChange={(event) => setFilter(event.target.value)} placeholder="Search repositories" type="search" /></div> : null}
    {!loaded ? <LoadingState message="Loading repositories…" testId="repositories-loading" /> : error ? <ErrorState testId="repositories-error" message="We couldn't load repositories. Try again." retry={load} /> : repositories.length === 0 ? <EmptyState testId="repositories-empty" message="No repositories yet." action={canCreateRepo ? <Button onClick={() => setOpen(true)}>Create your first repository</Button> : undefined} /> : visible.length === 0 ? <EmptyState testId="repositories-empty" message="No repositories match your filter." /> : <div className={styles.scroll}><table className={styles.table}><thead><tr><th>Repository</th><th>Tags</th><th>Last pushed</th><th>Storage mode</th></tr></thead><tbody>{visible.map((repo) => {
      const stamp = repo.batchId ? stamps.find((candidate) => candidate.batchId === repo.batchId) : undefined;
      const path = repositoryPath(registryId, repo.name);
      return <tr key={repo.name}><td>{path ? <a href={path} onClick={(event) => { event.preventDefault(); onNavigate(path); }}>{repo.name}</a> : repo.name}</td><td>{repo.tagCount}</td><td>{repo.lastPushAt ? <time dateTime={repo.lastPushAt} title={repo.lastPushAt}>{formatTimestamp(repo.lastPushAt)}</time> : repo.tagCount > 0 ? "Unknown" : "Never"}</td><td>{repo.mode === "management" ? "Management" : "Dedicated"}{stamp ? ` — ${stamp.label}, ${stampExpiryCopy(stamp)}` : ""}</td></tr>;
    })}</tbody></table></div>}
    {open ? <CreateRepositoryDialog registryId={registryId} client={client} onClose={() => setOpen(false)} onCreated={() => { setOpen(false); load(); }} /> : null}
  </section>;
}
