"use client";

import styles from "./LoadingState.module.css";

export function LoadingState({
  message = "Loading…",
  testId = "loading-state",
}: { readonly message?: string; readonly testId?: string }) {
  return <div className={styles.panel} data-testid={testId} role="status" aria-live="polite"><span className={styles.marker} aria-hidden="true">…</span><span>{message}</span></div>;
}
