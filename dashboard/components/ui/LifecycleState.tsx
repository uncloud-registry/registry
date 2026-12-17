"use client";

import styles from "./LifecycleState.module.css";
import type { ReactNode } from "react";
import type { LifecycleState as LifecycleStateValue } from "../../lib/api/types";

export const LIFECYCLE_LABELS: Record<LifecycleStateValue, string> = {
  created: "Created",
  awaiting_funds: "Awaiting funds",
  funded: "Funded",
  buying: "Buying storage",
  publishing: "Publishing",
  ready: "Ready",
  failed: "Failed",
};

const ICONS: Record<LifecycleStateValue, ReactNode> = {
  created: <circle cx="8" cy="8" r="5" />,
  awaiting_funds: (
    <>
      <circle cx="8" cy="8" r="6" />
      <path d="M8 4.5V8l2.5 1.5" />
    </>
  ),
  funded: (
    <>
      <circle cx="8" cy="8" r="6" />
      <path d="M5.5 8.5 7 10l3.5-4" />
    </>
  ),
  buying: (
    <>
      <path d="M3 8h10" />
      <path d="M9 4l4 4-4 4" />
    </>
  ),
  publishing: (
    <>
      <path d="M8 11V3" />
      <path d="M4.5 6.5 8 3l3.5 3.5" />
      <path d="M3 12.5h10" />
    </>
  ),
  ready: (
    <>
      <circle cx="8" cy="8" r="6" />
      <path d="M5 8.5 7 10.5l4-5" />
    </>
  ),
  failed: (
    <>
      <circle cx="8" cy="8" r="6" />
      <path d="M5.5 5.5l5 5" />
      <path d="M10.5 5.5l-5 5" />
    </>
  ),
};

/**
 * Lifecycle status as text plus icon. The label is the authoritative signal;
 * colour and icon are redundant. The component never derives funding or
 * storage state — it renders exactly the server-provided lifecycle value.
 */
export function LifecycleState({ state }: { readonly state: LifecycleStateValue }) {
  return (
    <span
      className={`${styles.lifecycle} ${styles[state] ?? ""}`}
      data-testid="lifecycle-state"
      data-lifecycle={state}
    >
      <svg
        viewBox="0 0 16 16"
        fill="none"
        stroke="currentColor"
        strokeWidth="1.75"
        strokeLinecap="round"
        strokeLinejoin="round"
        aria-hidden="true"
        focusable="false"
      >
        {ICONS[state]}
      </svg>
      <span>{LIFECYCLE_LABELS[state]}</span>
    </span>
  );
}
