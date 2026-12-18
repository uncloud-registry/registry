"use client";
import { useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { RepositoryMode } from "../../lib/api/types";
import { getDefaultClient } from "../../lib/stores/session";
import { Button } from "../ui/Button";
import { Dialog } from "../ui/Dialog";
import { TextField } from "../ui/TextField";
import styles from "./CreateRepositoryDialog.module.css";
export interface CreateRepositoryDialogProps { readonly registryId: number; readonly client?: ApiClient; readonly onClose: () => void; readonly onCreated: () => void; readonly onDedicatedFunding?: () => Promise<void>; }
export function CreateRepositoryDialog({ registryId, client, onClose, onCreated, onDedicatedFunding }: CreateRepositoryDialogProps) {
  const [name, setName] = useState(""); const [mode, setMode] = useState<RepositoryMode>("management"); const [pending, setPending] = useState(false); const [error, setError] = useState(false);
  async function submit(event: React.FormEvent) { event.preventDefault(); setPending(true); setError(false); try { if (mode === "dedicated") { setError(true); return; } await (client ?? getDefaultClient()).call("createRepository", { pathParams: { registryId }, body: { name, mode } }); onCreated(); } catch { setError(true); } finally { setPending(false); } }
  return <Dialog labelledBy="create-repo-heading" onClose={onClose} pending={pending}><h2 id="create-repo-heading">New repository</h2><form className={styles.form} onSubmit={submit}><TextField id="repo-name" label="Name" value={name} onChange={(e) => setName(e.target.value)} required /><fieldset className={styles.storage}><legend>Storage</legend><label><input type="radio" checked={mode === "management"} onChange={() => setMode("management")} /> Use management stamp</label><label><input type="radio" checked={mode === "dedicated"} onChange={() => setMode("dedicated")} /> Buy a dedicated batch</label></fieldset>{mode === "dedicated" ? <p role="status">Dedicated funding unavailable in this contract.</p> : null}{error ? <p role="alert">Repository creation failed. Try again.</p> : null}<div className={styles.actions}><Button type="submit" disabled={pending || mode === "dedicated"}>{pending ? "Creating…" : "Create repository"}</Button><Button variant="secondary" onClick={onClose}>Cancel</Button></div></form></Dialog>;
}
