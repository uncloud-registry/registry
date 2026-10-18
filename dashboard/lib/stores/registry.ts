import { create } from "zustand";
import { ApiUsageError, isApiAbortError, isApiError } from "../api/errors";
import { ERROR_STATUS } from "../api/types";
import type { ApiClient } from "../api/client";
import type { LifecycleState, OperationState, RegistryDetail } from "../api/types";
import { getDefaultClient } from "./session";

export const MIN_POLL_INTERVAL_MS = 3000;
export const MAX_POLL_INTERVAL_MS = 5000;
export const DEFAULT_POLL_INTERVAL_MS = 4000;

const UNAUTHENTICATED_STATUS = ERROR_STATUS.unauthenticated;

const TERMINAL_LIFECYCLE_STATES: ReadonlySet<LifecycleState> = new Set<LifecycleState>([
  "ready",
  "failed",
]);

const NONTERMINAL_OPERATION_STATES: ReadonlySet<OperationState> = new Set<OperationState>([
  "pending",
  "running",
]);

export function isTerminalLifecycle(state: LifecycleState): boolean {
  return TERMINAL_LIFECYCLE_STATES.has(state);
}

export function isNonterminalOperation(state: OperationState): boolean {
  return NONTERMINAL_OPERATION_STATES.has(state);
}

export function isValidPollInterval(intervalMs: number): boolean {
  return (
    Number.isInteger(intervalMs) &&
    Number.isFinite(intervalMs) &&
    intervalMs >= MIN_POLL_INTERVAL_MS &&
    intervalMs <= MAX_POLL_INTERVAL_MS
  );
}

export interface RegistryRuntime {
  setTimeout(handler: () => void, ms: number): unknown;
  clearTimeout(handle: unknown): void;
}

const defaultRuntime: RegistryRuntime = {
  setTimeout: (handler, ms) => globalThis.setTimeout(handler, ms),
  clearTimeout: (handle) =>
    globalThis.clearTimeout(handle as ReturnType<typeof globalThis.setTimeout>),
};

export interface StartRegistryPollOptions {
  readonly registryId: number;
  readonly intervalMs?: number;
  readonly client?: ApiClient;
  readonly runtime?: RegistryRuntime;
}

export type RegistryPollError = "none" | "error" | "unauthenticated";

export interface RegistryState {
  readonly registryId: number | null;
  readonly detail: RegistryDetail | null;
  readonly polling: boolean;
  readonly lastError: RegistryPollError;
  start(options: StartRegistryPollOptions): void;
  stop(): void;
  setHidden(hidden: boolean): void;
}

/**
 * A single-poller registry store. Only one poller may be active at a time;
 * starting again supersedes the previous one, and stop/visibility-loss abort
 * both the pending timer and the in-flight request. Responses from a superseded
 * generation are discarded.
 */
export function createRegistryStore() {
  let generation = 0;
  let active = false;
  let hidden = false;
  let intervalMs = DEFAULT_POLL_INTERVAL_MS;
  let handle: unknown = null;
  let controller: AbortController | null = null;
  let client: ApiClient | null = null;
  let runtime: RegistryRuntime = defaultRuntime;
  let registryId: number | null = null;

  return create<RegistryState>()((set) => {
    function clearTimer(): void {
      if (handle !== null) {
        runtime.clearTimeout(handle);
        handle = null;
      }
    }

    function abortInFlight(): void {
      if (controller !== null) {
        controller.abort();
        controller = null;
      }
    }

    function cancel(): void {
      clearTimer();
      abortInFlight();
    }

    function schedule(ms: number): void {
      clearTimer();
      const expected = generation;
      handle = runtime.setTimeout(() => {
        void tick(expected);
      }, ms);
    }

    function stopInternal(): void {
      generation += 1;
      active = false;
      cancel();
      set({ polling: false });
    }

    async function tick(expected: number): Promise<void> {
      if (expected !== generation || !active || hidden || client === null || registryId === null) {
        return;
      }
      const activeClient = client;
      const activeRegistryId = registryId;
      const activeController = new AbortController();
      controller = activeController;
      try {
        const detail = await activeClient.call("getRegistry", {
          pathParams: { registryId: activeRegistryId },
          signal: activeController.signal,
        });
        if (expected !== generation || !active || hidden) return;
        set({ detail, lastError: "none" });
        const operationActive =
          detail.operation !== null && isNonterminalOperation(detail.operation.state);
        if (isTerminalLifecycle(detail.lifecycle.state) && !operationActive) {
          stopInternal();
          return;
        }
        schedule(intervalMs);
      } catch (error) {
        if (expected !== generation || !active || hidden) return;
        if (isApiAbortError(error)) {
          if (!hidden) schedule(intervalMs);
          return;
        }
        if (isApiError(error) && error.status === UNAUTHENTICATED_STATUS) {
          set({ lastError: "unauthenticated" });
          stopInternal();
          return;
        }
        set({ lastError: "error" });
        schedule(intervalMs);
      } finally {
        if (controller === activeController) controller = null;
      }
    }

    return {
      registryId: null,
      detail: null,
      polling: false,
      lastError: "none",
      start(options) {
        const nextInterval = options.intervalMs ?? DEFAULT_POLL_INTERVAL_MS;
        if (!isValidPollInterval(nextInterval)) throw new ApiUsageError();
        cancel();
        generation += 1;
        active = true;
        hidden = false;
        registryId = options.registryId;
        intervalMs = nextInterval;
        client = options.client ?? getDefaultClient();
        runtime = options.runtime ?? defaultRuntime;
        set({
          registryId: options.registryId,
          detail: null,
          polling: true,
          lastError: "none",
        });
        schedule(0);
      },
      stop() {
        stopInternal();
      },
      setHidden(next) {
        if (hidden === next) return;
        hidden = next;
        if (next) {
          generation += 1;
          cancel();
          if (active) set({ polling: false });
        } else if (active) {
          set({ polling: true });
          schedule(0);
        }
      },
    };
  });
}

export const useRegistryStore = createRegistryStore();
