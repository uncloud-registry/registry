"use client";

import { useCallback, useState, type ReactNode } from "react";
import type { RegistrySummary } from "../../lib/api/types";
import { getDefaultClient } from "../../lib/stores/session";
import type { RegistrySection } from "../registry/RegistryShell";
import { RegistryLabelContext } from "./RegistryLabelContext";
import { Sidebar } from "./Sidebar";
import { TopBar } from "./TopBar";
import styles from "./AppShell.module.css";

export function AppShell({ registryId, section, children, onNavigate, onLogout, userEmail, logoutPending, logoutUnknown }: { readonly registryId?: number; readonly section?: RegistrySection; readonly children: ReactNode; readonly onNavigate: (path: string) => void; readonly onLogout: () => void; readonly userEmail?: string; readonly logoutPending?: boolean; readonly logoutUnknown?: boolean }) {
  const [menuOpen, setMenuOpen] = useState(false);
  const [registryLabel, setRegistryLabel] = useState<string | null>(null);
  // The switcher list is fetched only when its menu opens; the label comes
  // from the registry page via RegistryLabelContext.
  const loadRegistries = useCallback(async (signal: AbortSignal): Promise<readonly RegistrySummary[]> =>
    (await getDefaultClient().call("listRegistries", { signal })).registries, []);
  const navigate = (path: string) => { setMenuOpen(false); onNavigate(path); };
  return <RegistryLabelContext.Provider value={setRegistryLabel}><div className={styles.frame} data-testid="app-shell">
    <TopBar loadRegistries={loadRegistries} registryLabel={registryId === undefined ? null : registryLabel} registryId={registryId} onNavigate={navigate} onLogout={onLogout} userEmail={userEmail} logoutPending={logoutPending} logoutUnknown={logoutUnknown} menuOpen={menuOpen} onToggleMenu={() => setMenuOpen((value) => !value)} />
    <Sidebar registryId={registryId} section={section} open={menuOpen} onNavigate={navigate} />
    <main id="main-content" className={styles.main} tabIndex={-1}><div className={styles.content}>{children}</div></main>
  </div></RegistryLabelContext.Provider>;
}
