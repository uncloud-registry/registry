"use client";

import { useCallback, useEffect, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { Repository, Stamp } from "../../lib/api/types";
import { getDefaultClient } from "../../lib/stores/session";
import { useSessionStore } from "../../lib/stores/session";
import { stampExpiryCopy } from "../../lib/storage";
import { Button } from "../ui/Button";
import { CreateRepositoryDialog } from "./CreateRepositoryDialog";

export interface RepositoryTableProps { readonly registryId: number; readonly client?: ApiClient; readonly canCreateRepo?: boolean; }
export function RepositoryTable({ registryId, client, canCreateRepo: capabilityOverride }: RepositoryTableProps) {
  const [repositories, setRepositories] = useState<Repository[]>([]);
  const [loaded, setLoaded] = useState(false);
  const [capability, setCapability] = useState(false);
  const [stamps, setStamps] = useState<Stamp[]>([]);
  const [error, setError] = useState(false);
  const [open, setOpen] = useState(false);
  const userId = useSessionStore((state) => state.user?.id);
  const canCreateRepo = capabilityOverride ?? capability;
  const load = useCallback(() => { const api = client ?? getDefaultClient(); setError(false); void Promise.all([api.call("listRepositories", { pathParams: { registryId } }), api.call("listMembers", { pathParams: { registryId } }), api.call("listStamps", { pathParams: { registryId } })]).then(([repos, members, stampList]) => { setRepositories(repos.repositories); setStamps(stampList.stamps); setCapability(members.members.find((member) => member.userId === userId)?.capabilities.canCreateRepo ?? false); setLoaded(true); }).catch(() => { setError(true); setLoaded(true); }); }, [client, registryId, userId]);
  useEffect(() => { void Promise.resolve().then(load); }, [load]);
  return <section data-testid="repository-table">
    <div className="registry-toolbar"><h2>Repositories</h2>{canCreateRepo ? <Button data-testid="repository-create" onClick={() => setOpen(true)}>New repository</Button> : null}</div>
    {!loaded ? <p role="status">Loading repositories…</p> : error ? <p role="alert" data-testid="repositories-error">We couldn&apos;t load repositories. Try again.</p> : repositories.length === 0 ? <div data-testid="repositories-empty"><p>No repositories yet.</p>{canCreateRepo ? <Button onClick={() => setOpen(true)}>Create your first repository</Button> : null}</div> : <table><thead><tr><th>Repository</th><th>Stamp</th><th>Tags</th><th>Last push</th></tr></thead><tbody>{repositories.map((repo) => { const stamp = repo.batchId ? stamps.find((candidate) => candidate.batchId === repo.batchId) : undefined; return <tr key={repo.name}><td>{repo.name}</td><td>{repo.mode === "management" ? "Management" : "Dedicated"}{stamp ? ` — ${stamp.label}, ${stampExpiryCopy(stamp)}` : ""}</td><td>{repo.tagCount}</td><td>{repo.lastPushAt ?? "Never"}</td></tr>; })}</tbody></table>}
    {open ? <CreateRepositoryDialog registryId={registryId} client={client} onClose={() => setOpen(false)} onCreated={() => { setOpen(false); load(); }} /> : null}
  </section>;
}
