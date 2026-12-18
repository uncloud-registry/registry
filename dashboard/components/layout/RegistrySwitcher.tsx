"use client";

import { useEffect, useRef, useState, type KeyboardEvent } from "react";
import type { RegistrySummary } from "../../lib/api/types";
import { Icon } from "../ui/Icon";
import styles from "./RegistrySwitcher.module.css";

type ListState = { readonly status: "loading" } | { readonly status: "error" } | { readonly status: "ready"; readonly registries: readonly RegistrySummary[] };
const NO_REGISTRIES: readonly RegistrySummary[] = [];

export function RegistrySwitcher({ loadRegistries, label, selectedId, onNavigate }: { readonly loadRegistries: (signal: AbortSignal) => Promise<readonly RegistrySummary[]>; readonly label: string | null; readonly selectedId?: number; readonly onNavigate: (path: string) => void }) {
  const [open, setOpen] = useState(false);
  const [list, setList] = useState<ListState>({ status: "loading" });
  const rootRef = useRef<HTMLDivElement>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const itemRefs = useRef<Array<HTMLButtonElement | null>>([]);
  const registries = list.status === "ready" ? list.registries : NO_REGISTRIES;
  // Fetch on every open so newly created registries appear.
  useEffect(() => {
    if (!open) return;
    const controller = new AbortController();
    loadRegistries(controller.signal)
      .then((next) => { if (!controller.signal.aborted) setList({ status: "ready", registries: next }); })
      .catch(() => { if (!controller.signal.aborted) setList({ status: "error" }); });
    return () => controller.abort();
  }, [open, loadRegistries]);
  useEffect(() => {
    if (!open) return;
    itemRefs.current[Math.max(0, registries.findIndex((registry) => registry.id === selectedId))]?.focus();
  }, [open, registries, selectedId]);
  useEffect(() => {
    if (!open) return;
    const outside = (event: PointerEvent) => { if (!rootRef.current?.contains(event.target as Node)) setOpen(false); };
    document.addEventListener("pointerdown", outside);
    return () => document.removeEventListener("pointerdown", outside);
  }, [open]);
  const select = (id: number) => { setOpen(false); onNavigate(`/registries/${id}/repositories`); };
  const onKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    if (!open) return;
    if (event.key === "Escape") { event.preventDefault(); setOpen(false); triggerRef.current?.focus(); return; }
    if (registries.length === 0) return;
    const focused = itemRefs.current.indexOf(document.activeElement as HTMLButtonElement);
    let next = focused;
    switch (event.key) {
      case "ArrowDown": next = (focused + 1) % registries.length; break;
      case "ArrowUp": next = (focused - 1 + registries.length) % registries.length; break;
      case "Home": next = 0; break;
      case "End": next = registries.length - 1; break;
      case "Enter":
      case " ": if (focused >= 0) { event.preventDefault(); select(registries[focused].id); } return;
      default: return;
    }
    event.preventDefault();
    itemRefs.current[next]?.focus();
  };
  return <div className={styles.switcher} ref={rootRef} onKeyDown={onKeyDown}>
    <button className={styles.trigger} ref={triggerRef} aria-haspopup="menu" aria-expanded={open} aria-controls="registry-switcher-menu" onClick={() => { if (!open) setList({ status: "loading" }); setOpen(!open); }}>
      {label ?? "Registries"} <Icon name="chevron" />
    </button>
    {open && <div id="registry-switcher-menu" className={styles.menu} role="menu" aria-busy={list.status === "loading"}>
      {registries.map((registry, index) => <button className={styles.item} key={registry.id} role="menuitem" aria-current={registry.id === selectedId ? "page" : undefined} ref={(node) => { itemRefs.current[index] = node; }} onClick={() => select(registry.id)}>{registry.slug}</button>)}
      {list.status === "loading" && <span className={styles.empty}>Loading registries…</span>}
      {list.status === "error" && <span className={styles.empty}>Couldn’t load registries</span>}
      {list.status === "ready" && registries.length === 0 && <span className={styles.empty}>No registries</span>}
    </div>}
  </div>;
}
