"use client";

import { useEffect, useRef, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { Member, Role } from "../../lib/api/types";
import { Dialog } from "../ui/Dialog";
import { Button } from "../ui/Button";
import styles from "./RoleDialog.module.css";

export function RoleDialog({ registryId, member, client, onClose, onOptimistic, onAuthoritative, onFailure }: {
  readonly registryId: number;
  readonly member: Member;
  readonly client: ApiClient;
  readonly onClose: () => void;
  readonly onOptimistic: (memberId: number, role: Role) => void;
  readonly onAuthoritative: (member: Member) => void;
  readonly onFailure: (memberId: number) => void;
}) {
  const [role, setRole] = useState<Role>(member.role);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const submitInFlight = useRef(false);
  const live = useRef(true);
  useEffect(() => { live.current = true; return () => { live.current = false; }; }, []);

  async function submit(event: React.FormEvent): Promise<void> {
    event.preventDefault();
    if (submitInFlight.current) return;
    if (member.isOwner || role === member.role) { onClose(); return; }
    submitInFlight.current = true;
    setPending(true); setError(null); onOptimistic(member.id, role);
    try {
      const result = await client.call("updateMemberRole", {
        pathParams: { registryId, memberId: member.id }, body: { role },
      });
      if (!live.current) return;
      onAuthoritative({ ...result, policyState: "pending" });
      onClose();
    } catch {
      if (live.current) { setError("We couldn't update this member's role. The server state was restored."); onFailure(member.id); }
    } finally { submitInFlight.current = false; if (live.current) setPending(false); }
  }

  return <Dialog labelledBy="role-dialog-title" onClose={onClose} pending={pending}>
    <form onSubmit={submit} data-testid="role-dialog" className={styles.form}>
      <h2 id="role-dialog-title">Change role</h2>
      <p>{member.email}</p>
      <label htmlFor="member-role">Role</label>
      <select id="member-role" value={role} onChange={(event) => setRole(event.target.value as Role)} disabled={pending}>
        <option value="admin">Admin</option><option value="maintainer">Maintainer</option>
        <option value="writer">Writer</option><option value="reader">Reader</option>
      </select>
      {member.isOwner ? <p role="status">The registry owner is immutable.</p> : null}
      {error ? <p role="alert">{error}</p> : null}
      <Button type="submit" disabled={pending || member.isOwner}>{pending ? "Saving…" : "Save role"}</Button>
      <Button type="button" variant="secondary" onClick={onClose} disabled={pending}>Cancel</Button>
    </form>
  </Dialog>;
}
