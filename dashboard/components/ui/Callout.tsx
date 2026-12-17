"use client";

import styles from "./Callout.module.css";
import type { ReactNode } from "react";

export type CalloutTone = "info" | "warning" | "danger";

export interface CalloutProps {
  readonly tone?: CalloutTone;
  readonly testId?: string;
  readonly children: ReactNode;
}

export function Callout({ tone = "info", testId, children }: CalloutProps) {
  return (
    <div
      className={`${styles.callout} ${styles[tone]}`}
      data-testid={testId}
      role={tone === "danger" ? "alert" : "status"}
    >
      {children}
    </div>
  );
}
