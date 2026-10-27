"use client";

import { Button } from "./Button";

export function ErrorState({
  message,
  testId = "error-state",
  retry,
  retryTestId,
  terminal = false,
}: { readonly message: string; readonly testId?: string; readonly retry?: () => void; readonly retryTestId?: string; readonly terminal?: boolean }) {
  return <div className={`state-panel state-panel-error${terminal ? " state-panel-terminal" : ""}`} data-testid={testId} role="alert"><span className="state-marker" aria-hidden="true">!</span><div><p>{message}</p>{retry ? <Button variant="secondary" data-testid={retryTestId} onClick={retry}>Retry</Button> : null}</div></div>;
}
