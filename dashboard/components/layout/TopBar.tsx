"use client";

import type { RegistrySummary } from "../../lib/api/types";
import { Button } from "../ui/Button";
import { Icon } from "../ui/Icon";
import { RegistrySwitcher } from "./RegistrySwitcher";
import styles from "./TopBar.module.css";

export function TopBar({ loadRegistries, registryLabel, registryId, onNavigate, onLogout, userEmail, logoutPending, logoutUnknown, onToggleMenu, menuOpen }: { readonly loadRegistries: (signal: AbortSignal) => Promise<readonly RegistrySummary[]>; readonly registryLabel: string | null; readonly registryId?: number; readonly onNavigate: (path: string) => void; readonly onLogout: () => void; readonly userEmail?: string; readonly logoutPending?: boolean; readonly logoutUnknown?: boolean; readonly onToggleMenu: () => void; readonly menuOpen: boolean }) {
  return <header className={styles.bar}>
    <div className={styles.left}><button className={styles.menuButton} aria-label="Toggle navigation" aria-expanded={menuOpen} aria-controls="registry-sidebar" onClick={onToggleMenu}><Icon name="menu" /></button><a className={styles.brand} href="/registries" onClick={(event) => { event.preventDefault(); onNavigate("/registries"); }}>uncloud registry</a><RegistrySwitcher loadRegistries={loadRegistries} label={registryLabel} selectedId={registryId} onNavigate={onNavigate} /></div>
    <div className={styles.account}><span data-testid="session-user">{userEmail}</span><Button variant="link" size="compact" data-testid="session-logout" onClick={onLogout} disabled={logoutPending} aria-busy={logoutPending}>{logoutPending ? "Signing out…" : logoutUnknown ? "Try logging out again" : "Log out"}</Button></div>
  </header>;
}
