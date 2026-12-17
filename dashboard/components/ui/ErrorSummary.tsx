"use client";

import styles from "./ErrorSummary.module.css";
import { useEffect, useRef } from "react";

export interface ErrorSummaryProps {
  readonly id: string;
  readonly message: string | null;
  readonly title?: string;
  readonly focusKey?: number;
}

/**
 * An accessible error summary. When a message appears (or `focusKey` changes,
 * so repeated failures refocus) the summary receives focus so keyboard and
 * screen-reader users are taken straight to the problem.
 */
export function ErrorSummary({
  id,
  message,
  title = "There is a problem",
  focusKey = 0,
}: ErrorSummaryProps) {
  const ref = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (message) ref.current?.focus();
  }, [message, focusKey]);

  if (!message) return null;

  return (
    <div
      id={id}
      ref={ref}
      role="alert"
      tabIndex={-1}
      className={styles.summary}
      data-testid="auth-error-summary"
    >
      <p className={styles.title}>{title}</p>
      <p className={styles.message}>{message}</p>
    </div>
  );
}
