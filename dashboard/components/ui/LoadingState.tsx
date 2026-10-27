"use client";

export function LoadingState({
  message = "Loading…",
  testId = "loading-state",
}: { readonly message?: string; readonly testId?: string }) {
  return <div className="state-panel state-panel-loading" data-testid={testId} role="status" aria-live="polite"><span className="state-marker" aria-hidden="true">…</span><span>{message}</span></div>;
}
