"use client";

import { useEffect, useRef, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import type { LifecycleState, RegistryDetail } from "../../lib/api/types";
import { BUY_PROGRESS_STEPS, lifecycleProgressIndex } from "../../lib/lifecycle";
import { createRegistryStore } from "../../lib/stores/registry";
import type { RegistryRuntime } from "../../lib/stores/registry";
import { getDefaultClient } from "../../lib/stores/session";
import { Button } from "../ui/Button";
import { Callout } from "../ui/Callout";
import styles from "./BuyProgress.module.css";

export interface BuyProgressProps {
  readonly registryId: number;
  readonly client?: ApiClient;
  readonly intervalMs?: number;
  readonly runtime?: RegistryRuntime;
  readonly onReady?: (detail: RegistryDetail) => void;
}

type StepStatus = "done" | "current" | "pending";

function statusFor(index: number, state: LifecycleState | null): StepStatus {
  if (state === "ready") return "done";
  if (state === null || state === "failed") return "pending";
  const current = lifecycleProgressIndex(state);
  if (index < current) return "done";
  if (index === current) return "current";
  return "pending";
}

/**
 * Final wizard step. Drives a fresh registry poller against `getRegistry` and
 * maps every approved lifecycle state onto the buy-progress list. Authority is
 * the server lifecycle only — wallet receipts are never consulted. `failed`
 * renders a retry action when the server marks it retryable; `ready` fires
 * `onReady` exactly once. Remounting simply re-polls the server, so reloads
 * and route re-entries never replay wallet sends.
 */
export function BuyProgress({
  registryId,
  client,
  intervalMs,
  runtime,
  onReady,
}: BuyProgressProps) {
  const [store] = useState(() => createRegistryStore());
  const [retrying, setRetrying] = useState(false);
  const [retryError, setRetryError] = useState(false);
  const firedReady = useRef(false);

  const detail = store((state) => state.detail);
  const lastError = store((state) => state.lastError);

  function start(): void {
    store.getState().start({ registryId, client, intervalMs, runtime });
  }

  useEffect(() => {
    start();
    return () => store.getState().stop();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [store, registryId, client, intervalMs, runtime]);

  const state = detail?.lifecycle.state ?? null;

  useEffect(() => {
    if (state === "ready" && detail !== null && !firedReady.current) {
      firedReady.current = true;
      onReady?.(detail);
    }
  }, [state, detail, onReady]);

  async function handleRetry(): Promise<void> {
    const activeClient = client ?? getDefaultClient();
    setRetrying(true);
    setRetryError(false);
    try {
      await activeClient.call("retryRegistry", { pathParams: { registryId } });
      start();
    } catch {
      setRetryError(true);
    } finally {
      setRetrying(false);
    }
  }

  return (
    <section data-testid="wizard-buy-step" aria-labelledby="wizard-buy-heading">
      <h2 id="wizard-buy-heading">Activate registry</h2>

      {lastError === "unauthenticated" ? (
        <Callout tone="danger" testId="wizard-buy-unauthenticated">
          Your session expired. Sign in again to continue.
        </Callout>
      ) : null}

      {state === "failed" ? (
        <Callout tone="danger" testId="wizard-buy-failed">
          The registry could not be provisioned
          {detail?.lifecycle.failureReason ? `: ${detail.lifecycle.failureReason}` : "."}
        </Callout>
      ) : null}

      {state === "ready" ? (
        <Callout tone="info" testId="wizard-buy-ready">
          Your registry is ready.
        </Callout>
      ) : null}

      {state === null && lastError !== "unauthenticated" ? (
        <p data-testid="wizard-buy-loading" role="status">
          Checking registry status…
        </p>
      ) : null}

      <ol className={styles.progress} data-testid="wizard-buy-progress">
        {BUY_PROGRESS_STEPS.map((step, index) => (
          <li key={step.id} data-step={step.id} data-status={statusFor(index, state)}>
            {step.label}
          </li>
        ))}
      </ol>

      {state === "failed" && detail?.lifecycle.retryable ? (
        <Button
          data-testid="wizard-buy-retry"
          onClick={handleRetry}
          disabled={retrying}
          aria-busy={retrying}
        >
          {retrying ? "Retrying…" : "Retry"}
        </Button>
      ) : null}

      {retryError ? (
        <Callout tone="danger" testId="wizard-buy-retry-error">
          We couldn&apos;t retry. Try again.
        </Callout>
      ) : null}
    </section>
  );
}
