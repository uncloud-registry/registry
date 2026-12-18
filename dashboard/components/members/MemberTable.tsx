"use client";
/* Registry/user changes synchronously clear unsafe cross-identity state. */
/* eslint-disable react-hooks/set-state-in-effect */
import { useEffect, useRef, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import { isApiError } from "../../lib/api/errors";
import { getDefaultClient, useSessionStore } from "../../lib/stores/session";
import type { Member, PendingInvite, Role } from "../../lib/api/types";
import { Button } from "../ui/Button";
import { InviteDialog } from "./InviteDialog";
import { RoleDialog } from "./RoleDialog";
import { canEditMember } from "./roleCapabilities";
import { ErrorState } from "../ui/ErrorState";
import { LoadingState } from "../ui/LoadingState";
import { DataTable } from "../ui/DataTable";
import styles from "./MemberTable.module.css";

function inviteRow(invite: PendingInvite): PendingInvite { return { id: invite.id, email: invite.email, role: invite.role, createdAt: invite.createdAt, expiresAt: invite.expiresAt }; }
interface PendingRole { readonly memberId: number; readonly desiredRole: Role; readonly mutationGeneration: number; readonly retries: number; }

export function MemberTable({ registryId, client = getDefaultClient() }: { readonly registryId: number; readonly client?: ApiClient }) {
  const user = useSessionStore((state) => state.user);
  return <MemberTableSession key={`${registryId}:${user?.id ?? "anonymous"}`} registryId={registryId} client={client} userId={user?.id ?? null} />;
}

function MemberTableSession({ registryId, client, userId }: { readonly registryId: number; readonly client: ApiClient; readonly userId: number | null }) {
  const [members, setMembers] = useState<Member[]>([]); const [invites, setInvites] = useState<PendingInvite[]>([]);
  const [selected, setSelected] = useState<Member | null>(null); const [inviteOpen, setInviteOpen] = useState(false); const [resendId, setResendId] = useState<number | null>(null);
  const [loading, setLoading] = useState(true); const [error, setError] = useState<string | null>(null); const [pending, setPending] = useState<ReadonlyMap<number, PendingRole>>(new Map());
  const generation = useRef(0); const mutationGeneration = useRef(0); const controller = useRef<AbortController | null>(null); const authoritativeMembers = useRef<Member[]>([]); const rollbackAuthority = useRef(new Map<number, Member>()); const pendingRef = useRef(new Map<number, PendingRole>()); const memberGeneration = useRef(new Map<number, number>()); const snapshotSequence = useRef(0); const appliedSnapshotSequence = useRef(0); const inviteSequence = useRef(0); const actor = members.find((member) => member.userId === userId);
  useEffect(() => {
    const current = ++generation.current; const abort = new AbortController(); controller.current?.abort(); controller.current = abort;
    pendingRef.current.clear(); memberGeneration.current.clear(); authoritativeMembers.current = []; rollbackAuthority.current.clear(); snapshotSequence.current = 0; appliedSnapshotSequence.current = 0; inviteSequence.current = 0;
    setMembers([]); setInvites([]); setPending(new Map()); setLoading(true); setError(null);
    const request = ++snapshotSequence.current;
    void client.call("listMembers", { pathParams: { registryId }, signal: abort.signal }).then((result) => {
      if (current !== generation.current || result.registryId !== registryId) return;
      if (request > appliedSnapshotSequence.current) {
        appliedSnapshotSequence.current = request;
        authoritativeMembers.current = result.members;
        rollbackAuthority.current = new Map(result.members.map((member) => [member.id, member]));
        setMembers(result.members);
        const canManage = result.members.find((member) => member.userId === userId)?.capabilities.canManageMembers === true;
        if (canManage) { const inviteRequest = ++inviteSequence.current; void client.call("listInvites", { pathParams: { registryId }, signal: abort.signal }).then((listed) => {
          if (current === generation.current && !abort.signal.aborted && inviteRequest === inviteSequence.current && listed.registryId === registryId) setInvites(listed.invites.map(inviteRow));
        }).catch(() => { if (current === generation.current && !abort.signal.aborted && inviteRequest === inviteSequence.current) setError("We couldn't load pending invites. Reload the page to try again."); });
        }
      }
      setLoading(false);
    }).catch(() => { if (current === generation.current && !abort.signal.aborted) { setError("We couldn't load members. Try again."); setLoading(false); } });
    return () => { generation.current += 1; abort.abort(); };
  }, [client, registryId, userId]);

  useEffect(() => {
    const timers = [...pending.values()].map((target) => {
      const current = generation.current;
      return setTimeout(() => {
        const abort = new AbortController();
        const request = ++snapshotSequence.current;
        void client.call("listMembers", { pathParams: { registryId }, signal: abort.signal }).then((result) => {
          if (current !== generation.current || result.registryId !== registryId) return;
          const live = pendingRef.current.get(target.memberId);
          if (!live || live.mutationGeneration !== target.mutationGeneration || memberGeneration.current.get(target.memberId) !== target.mutationGeneration) return;
          if (request <= appliedSnapshotSequence.current) return;
          appliedSnapshotSequence.current = request;
          authoritativeMembers.current = result.members;
          rollbackAuthority.current = new Map(result.members.map((member) => [member.id, member]));
          mergeAuthoritative();
          const authoritative = result.members.find((member) => member.id === target.memberId);
          if (!authoritative) {
            if (live.retries < 8) retry(live);
            else restore(live.memberId, live.mutationGeneration, "The member role update did not finish. The latest server state was restored.");
            return;
          }
          if (authoritative.policyState === "current" && authoritative.role === live.desiredRole) {
            removePending(live.memberId, live.mutationGeneration);
            applyTargetAuthority(live.memberId);
          } else if (live.retries < 8) retry(live);
          else restore(live.memberId, live.mutationGeneration, "The member role update did not finish. The latest server state was restored.");
        }).catch((cause) => {
          if (current !== generation.current) return;
          const live = pendingRef.current.get(target.memberId);
          if (!live || live.mutationGeneration !== target.mutationGeneration || memberGeneration.current.get(target.memberId) !== target.mutationGeneration) return;
          if (live.retries < 8 && !(isApiError(cause) && !cause.retryable)) { retry(live); return; }
          restore(live.memberId, live.mutationGeneration, "The member role update could not be confirmed. The latest server state was restored.");
        });
      }, 250);
    });
    return () => timers.forEach(clearTimeout);
  // The polling helpers intentionally read synchronous refs; pending is the only
  // render value that controls which timers exist.
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [client, pending, registryId]);

  function applyTargetAuthority(memberId: number): void {
    const authority = rollbackAuthority.current.get(memberId);
    if (!authority) { mergeAuthoritative(); return; }
    setMembers((old) => old.map((member) => member.id === memberId ? authority : member));
  }
  function mergeAuthoritative(): void {
    setMembers((old) => {
      const byId = new Map(old.map((member) => [member.id, member]));
      return authoritativeMembers.current.flatMap((serverMember) => {
        const live = pendingRef.current.get(serverMember.id);
        if (!live) return [serverMember];
        const displayed = byId.get(serverMember.id) ?? serverMember;
        return [{ ...displayed, ...serverMember, role: live.desiredRole, policyState: "pending" as const }];
      }).concat(old.filter((member) => !authoritativeMembers.current.some((serverMember) => serverMember.id === member.id) && pendingRef.current.has(member.id)));
    });
  }
  function retry(target: PendingRole): void { const next = { ...target, retries: target.retries + 1 }; if (pendingRef.current.get(target.memberId)?.mutationGeneration !== target.mutationGeneration) return; pendingRef.current.set(target.memberId, next); setPending((old) => new Map(old).set(target.memberId, next)); }
  function removePending(memberId: number, mutation: number): void { if (pendingRef.current.get(memberId)?.mutationGeneration !== mutation) return; pendingRef.current.delete(memberId); memberGeneration.current.set(memberId, ++mutationGeneration.current); setPending((old) => { const next = new Map(old); next.delete(memberId); return next; }); }
  function restore(memberId: number, mutation: number, message: string): void { if (pendingRef.current.get(memberId)?.mutationGeneration !== mutation) return; removePending(memberId, mutation); applyTargetAuthority(memberId); setError(message); }
  function failMutation(memberId: number): void { const live = pendingRef.current.get(memberId); if (live) restore(memberId, live.mutationGeneration, "We couldn't update this member's role. The latest server state was restored."); }
  function optimistic(memberId: number, role: Role): void { const mutation = ++mutationGeneration.current; const target = { memberId, desiredRole: role, mutationGeneration: mutation, retries: 0 }; memberGeneration.current.set(memberId, mutation); pendingRef.current.set(memberId, target); setPending((old) => new Map(old).set(memberId, target)); setMembers((old) => old.map((member) => member.id === memberId ? { ...member, role, policyState: "pending" } : member)); }
  function authoritative(member: Member): void {
    // A pending PATCH response confirms submission, not newer list authority.
    // Keep the optimistic row and the latest sequence-fenced rollback snapshot.
    if (member.policyState === "pending") return;
    rollbackAuthority.current.set(member.id, member);
    authoritativeMembers.current = authoritativeMembers.current.map((current) => current.id === member.id ? member : current);
    const live = pendingRef.current.get(member.id);
    if (live) removePending(member.id, live.mutationGeneration);
    mergeAuthoritative();
  }
  function inviteCreated(invite: PendingInvite): void { ++inviteSequence.current; setInvites((old) => [...old.filter((item) => item.id !== invite.id), inviteRow(invite)]); }
  const canManage = actor?.capabilities.canManageMembers === true;
  const dialogGeneration = generation.current;
  const dialogIsLive = () => generation.current === dialogGeneration && actor?.userId === userId;
  const closeRole = () => { if (dialogIsLive()) setSelected(null); };
  const closeInvite = () => { if (dialogIsLive()) { setInviteOpen(false); setResendId(null); } };
  const fencedOptimistic = (memberId: number, role: Role) => { if (dialogIsLive()) optimistic(memberId, role); };
  const fencedAuthoritative = (member: Member) => { if (dialogIsLive()) authoritative(member); };
  const fencedFailure = (memberId: number) => { if (dialogIsLive()) failMutation(memberId); };
  const fencedCreated = (invite: PendingInvite) => { if (dialogIsLive()) inviteCreated(invite); };
  useEffect(() => { if (!canManage) { setInviteOpen(false); setResendId(null); setInvites([]); } }, [canManage]);
  if (loading) return <LoadingState testId="members-loading" message="Loading members…" />;
  if (error && members.length === 0) return <ErrorState testId="members-error" message={error} />;
  return <section data-testid="member-table" className={styles.sections}><div><div className={styles.heading}><h2>Members</h2>{canManage ? <Button onClick={() => setInviteOpen(true)}>Invite member</Button> : null}</div>{error ? <p role="alert" data-testid="member-table-error">{error}</p> : null}<DataTable columns={[{ key: "email", heading: "Email", cell: (member: Member) => <>{member.email}{member.isOwner ? " (owner)" : ""}</> }, { key: "role", heading: "Role", cell: (member) => member.role }, { key: "status", heading: "Status", cell: (member) => pending.has(member.id) || member.policyState === "pending" ? "Policy update pending" : "Current" }, { key: "action", heading: "Action", cell: (member) => canEditMember(member, { canManageMembers: canManage }) ? <Button variant="secondary" aria-label={`Change role for ${member.email}`} onClick={() => setSelected(member)}>Change role</Button> : member.isOwner ? <span>Owner immutable</span> : null }]} rows={members} rowKey={(member) => String(member.id)} emptyMessage="No members." /></div>{canManage ? <section className={styles.pending} aria-labelledby="pending-invites-heading"><h2 id="pending-invites-heading">Pending invites</h2><DataTable columns={[{ key: "email", heading: "Email", cell: (invite: PendingInvite) => invite.email }, { key: "role", heading: "Role", cell: (invite) => invite.role }, { key: "expires", heading: "Expires", cell: (invite) => invite.expiresAt }, { key: "action", heading: "Action", cell: (invite) => <Button variant="secondary" aria-label={`Resend for ${invite.email}`} onClick={() => setResendId(invite.id)}>Resend</Button> }]} rows={invites} rowKey={(invite) => String(invite.id)} emptyMessage="No pending invites." /></section> : null}{selected && dialogIsLive() ? <RoleDialog registryId={registryId} member={selected} client={client} onClose={closeRole} onOptimistic={fencedOptimistic} onAuthoritative={fencedAuthoritative} onFailure={fencedFailure} /> : null}{canManage && inviteOpen && dialogIsLive() ? <InviteDialog registryId={registryId} client={client} onClose={closeInvite} onCreated={fencedCreated} /> : null}{canManage && resendId !== null && dialogIsLive() ? <InviteDialog registryId={registryId} client={client} resendInviteId={resendId} onClose={closeInvite} onCreated={fencedCreated} /> : null}</section>;
}
