"use client";
import { useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import { isApiError } from "../../lib/api/errors";
import type { Invite, Role } from "../../lib/api/types";
import { Dialog } from "../ui/Dialog";
import { Button } from "../ui/Button";

type ManualInvite = Extract<Invite, { delivery: "manual" }>;
export type InviteRow = Exclude<Invite, ManualInvite> | Omit<ManualInvite, "manual_url">;
function rowProjection(invite: Invite): InviteRow {
  if (invite.delivery === "manual") { const { manual_url: _secret, ...row } = invite; return row; }
  return invite;
}

export function InviteDialog({ registryId, client, onClose, onCreated, resendInviteId }: { readonly registryId: number; readonly client: ApiClient; readonly onClose: () => void; readonly onCreated: (invite: InviteRow) => void; readonly resendInviteId?: number }) {
  const isResend = resendInviteId !== undefined;
  const [email, setEmail] = useState(""); const [role, setRole] = useState<Role>("reader");
  const [pending, setPending] = useState(false); const [error, setError] = useState<string | null>(null); const [retryAllowed, setRetryAllowed] = useState(true);
  const [manualUrl, setManualUrl] = useState<string | null>(null); const [copyState, setCopyState] = useState<"idle" | "copied" | "failed">("idle");
  async function submit(event: React.FormEvent): Promise<void> {
    event.preventDefault(); if (!retryAllowed) return; setPending(true); setError(null);
    try {
      const invite = isResend ? await client.call("resendInvite", { pathParams: { registryId, inviteId: resendInviteId } }) : await client.call("createInvite", { pathParams: { registryId }, body: { email, role } });
      onCreated(rowProjection(invite)); setRetryAllowed(true);
      if (invite.delivery === "manual") { setManualUrl(invite.manual_url); setCopyState("idle"); } else onClose();
    } catch (cause) { const retryable = !isApiError(cause) || cause.retryable; setRetryAllowed(retryable); setError(retryable ? "Delivery failed. You can retry." : "We couldn't complete this invitation."); }
    finally { setPending(false); }
  }
  async function copy(): Promise<void> { if (!manualUrl) return; try { if (!navigator.clipboard) throw new Error("clipboard unavailable"); await navigator.clipboard.writeText(manualUrl); setCopyState("copied"); } catch { setCopyState("failed"); } }
  const acknowledged = copyState === "copied";
  return <Dialog labelledBy="invite-dialog-title" onClose={() => { if (!manualUrl || acknowledged) { setManualUrl(null); onClose(); } }} pending={pending}>
    <form onSubmit={submit} data-testid="invite-dialog"><h2 id="invite-dialog-title">{isResend ? "Resend invitation" : "Invite a member"}</h2>
      {!isResend ? <><label htmlFor="invite-email">Email</label><input id="invite-email" type="email" value={email} onChange={(e) => setEmail(e.target.value)} disabled={pending || Boolean(manualUrl)} required /><label htmlFor="invite-role">Role</label><select id="invite-role" value={role} onChange={(e) => setRole(e.target.value as Role)} disabled={pending || Boolean(manualUrl)}><option value="admin">Admin</option><option value="maintainer">Maintainer</option><option value="writer">Writer</option><option value="reader">Reader</option></select></> : null}
      {error ? <p role="alert">{error}</p> : null}
      {manualUrl ? <div data-testid="manual-invite"><p>Delivery needs a manual link. Copy it once, then acknowledge it.</p><code>{manualUrl}</code><Button type="button" onClick={() => void copy()}>{acknowledged ? "Copied and acknowledged" : "Copy manual link"}</Button>{copyState === "failed" ? <><p role="alert">Copy failed. Retry or acknowledge after saving the link.</p><Button type="button" variant="secondary" onClick={() => { setCopyState("copied"); setManualUrl(null); onClose(); }}>Acknowledge manually</Button></> : null}<Button type="button" variant="secondary" onClick={() => { setManualUrl(null); onClose(); }} disabled={!acknowledged && copyState !== "failed"}>Close</Button></div> : <><Button type="submit" disabled={pending || !retryAllowed}>{pending ? "Sending…" : isResend ? "Resend invite" : "Send invite"}</Button><Button type="button" variant="secondary" onClick={onClose} disabled={pending}>Cancel</Button></>}</form>
  </Dialog>;
}
