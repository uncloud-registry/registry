"use client";
/* Registry/user changes synchronously clear unsafe cross-identity state. */
/* eslint-disable react-hooks/set-state-in-effect */

import { useEffect, useRef, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { Capabilities, RegistryDetail, RegistrySummary } from "../../lib/api/types";
import { getDefaultClient, useSessionStore } from "../../lib/stores/session";
import { custodyCopy } from "../../lib/lifecycle";
import { ErrorState } from "../ui/ErrorState";
import { LoadingState } from "../ui/LoadingState";

const NO_CAPABILITIES: Capabilities = { canPull: false, canPush: false, canCreateRepo: false, canManageMembers: false, canTopUp: false };

export function RegistrySettings({ registryId, client = getDefaultClient(), capabilities }: { readonly registryId: number; readonly client?: ApiClient; readonly capabilities?: Capabilities }) {
  const user = useSessionStore((state) => state.user); const [detail, setDetail] = useState<RegistryDetail | null>(null); const [server, setServer] = useState<RegistrySummary | null>(null); const [memberCapabilities, setMemberCapabilities] = useState<Capabilities>(capabilities ?? NO_CAPABILITIES); const [saving, setSaving] = useState(false); const [error, setError] = useState<string | null>(null); const generation = useRef(0); const controller = useRef<AbortController | null>(null);
  useEffect(() => { const current = ++generation.current; controller.current?.abort(); const abort = new AbortController(); controller.current = abort; setDetail(null); setServer(null); setError(null); setMemberCapabilities(capabilities ?? NO_CAPABILITIES); void Promise.all([client.call("getRegistry", { pathParams: { registryId }, signal: abort.signal }), client.call("listMembers", { pathParams: { registryId }, signal: abort.signal })]).then(([nextDetail, members]) => { if (current !== generation.current || nextDetail.registry.id !== registryId || members.registryId !== registryId) throw new Error("stale registry response"); setDetail(nextDetail); setServer(nextDetail.registry); const own = members.members.find((member) => member.userId === user?.id); setMemberCapabilities(own?.capabilities ?? capabilities ?? NO_CAPABILITIES); }).catch(() => { if (current === generation.current && !abort.signal.aborted) setError("We couldn't load registry settings."); }); return () => { generation.current += 1; abort.abort(); }; }, [capabilities, client, registryId, user?.id]);
  async function toggle(): Promise<void> { if (!server || !memberCapabilities.canManageMembers || saving) return; const current = generation.current; const previous = server.anonymousPull; const next = !previous; setServer({ ...server, anonymousPull: next }); setSaving(true); setError(null); try { const result = await client.call("updateRegistrySettings", { pathParams: { registryId }, body: { anonymousPull: next } }); if (current !== generation.current) return; if (result.id !== registryId) throw new Error("mismatched settings response"); setServer(result); } catch { if (current === generation.current) { setServer((value) => value ? { ...value, anonymousPull: previous } : value); setError("We couldn't save this setting. The server value was restored."); } } finally { if (current === generation.current) setSaving(false); } }
  if (error && (!server || !detail)) return <ErrorState testId="settings-error" message={error} />;
  if (!server || !detail) return <LoadingState testId="settings-loading" message="Loading settings…" />;
  return <section data-testid="registry-settings"><h2>Registry settings</h2>{error ? <p role="alert">{error}</p> : null}<label><input type="checkbox" checked={server.anonymousPull} onChange={() => void toggle()} disabled={!memberCapabilities.canManageMembers || saving} /> Allow anonymous pulls</label>{saving ? <p role="status">Saving…</p> : null}<p>Redundancy: {detail.quote.redundancy}</p><p>Custody: {custodyCopy("settings")}</p>{!memberCapabilities.canManageMembers ? <p role="status">Your account cannot change registry settings.</p> : null}</section>;
}
