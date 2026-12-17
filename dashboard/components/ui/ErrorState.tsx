"use client";

import styles from "./ErrorState.module.css";
import { Button } from "./Button";

export function ErrorState({
  message,
  testId = "error-state",
  retry,
  retryTestId,
  terminal = false,
}: { readonly message: string; readonly testId?: string; readonly retry?: () => void; readonly retryTestId?: string; readonly terminal?: boolean }) {
  return <div className={`${styles.panel} ${terminal ? styles.terminal : ""}`} data-testid={testId} role="alert"><span className={styles.marker} aria-hidden="true">!</span><div><p>{message}</p>{retry ? <Button variant="secondary" data-testid={retryTestId} onClick={retry}>Retry</Button> : null}</div></div>;
}
