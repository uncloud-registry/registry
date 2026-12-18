"use client";

import type { RegistrySection } from "../registry/RegistryShell";
import styles from "./Sidebar.module.css";

const sections: readonly RegistrySection[] = ["repositories", "storage", "members", "settings"];
export function Sidebar({ registryId, section, open, onNavigate }: { readonly registryId?: number; readonly section?: RegistrySection; readonly open: boolean; readonly onNavigate: (path: string) => void }) {
  return <aside className={`${styles.sidebar} ${open ? styles.open : ""}`} id="registry-sidebar"><nav aria-label="Registry sections" data-testid="registry-tabs">
    {registryId ? sections.map((name) => { const path = `/registries/${registryId}/${name}`; return <a key={name} href={path} aria-current={section === name ? "page" : undefined} onClick={(event) => { event.preventDefault(); onNavigate(path); }}>{name[0].toUpperCase() + name.slice(1)}</a>; }) : <a href="/registries" aria-current="page" onClick={(event) => { event.preventDefault(); onNavigate("/registries"); }}>Registries</a>}
  </nav></aside>;
}
