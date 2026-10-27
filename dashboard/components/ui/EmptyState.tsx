"use client";

import type { ReactNode } from "react";

export function EmptyState({
  message,
  testId = "empty-state",
  action,
}: { readonly message: ReactNode; readonly testId?: string; readonly action?: ReactNode }) {
  return <div className="state-panel state-panel-empty" data-testid={testId}><span className="state-marker" aria-hidden="true">—</span><div><p>{message}</p>{action}</div></div>;
}
