"use client";

import styles from "./EmptyState.module.css";
import type { ReactNode } from "react";

export function EmptyState({
  message,
  testId = "empty-state",
  action,
}: { readonly message: ReactNode; readonly testId?: string; readonly action?: ReactNode }) {
  return <div className={styles.panel} data-testid={testId}><span className={styles.marker} aria-hidden="true">—</span><div><p>{message}</p>{action}</div></div>;
}
