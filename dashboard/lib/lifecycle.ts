import type { LifecycleState } from "./api/types";

/**
 * Buy-progress step ordering. `failed` is deliberately absent: it is a
 * terminal state rendered as a failure with a retry action, not a progress
 * milestone.
 */
export interface BuyProgressStep {
  readonly id: string;
  readonly label: string;
}

export const BUY_PROGRESS_STEPS: readonly BuyProgressStep[] = [
  { id: "created", label: "Registry created" },
  { id: "awaiting_funds", label: "Awaiting funds" },
  { id: "funded", label: "Funds received" },
  { id: "buying", label: "Buying storage" },
  { id: "publishing", label: "Publishing policies" },
  { id: "ready", label: "Ready" },
];

/**
 * Index of the given lifecycle state in the buy-progress list, or -1 for
 * `failed` (which is terminal and rendered separately).
 */
export function lifecycleProgressIndex(state: LifecycleState): number {
  return BUY_PROGRESS_STEPS.findIndex((step) => step.id === state);
}

/** Whole remaining seconds until a quote expires, clamped to zero. */
export function remainingQuoteSeconds(expiresAt: string, now: Date | number): number {
  const nowMs = typeof now === "number" ? now : now.getTime();
  const expiryMs = Date.parse(expiresAt);
  if (!Number.isFinite(expiryMs)) return 0;
  const remaining = Math.floor((expiryMs - nowMs) / 1000);
  return remaining > 0 ? remaining : 0;
}

/** True once the quote has no remaining validity. */
export function isQuoteExpired(expiresAt: string, now: Date | number): boolean {
  return remainingQuoteSeconds(expiresAt, now) <= 0;
}

/** Formats a whole-second countdown as MM:SS for the validity display. */
export function formatCountdown(totalSeconds: number): string {
  const clamped = Math.max(0, Math.floor(totalSeconds));
  const minutes = Math.floor(clamped / 60);
  const seconds = clamped % 60;
  return `${String(minutes).padStart(2, "0")}:${String(seconds).padStart(2, "0")}`;
}

/** Lifecycle states a wizard may resume from server truth (terminal states are excluded). */
export const RESUMABLE_LIFECYCLE_STATES: ReadonlySet<LifecycleState> = new Set<LifecycleState>([
  "created",
  "awaiting_funds",
  "funded",
  "buying",
  "publishing",
]);

export function isResumableLifecycleState(state: LifecycleState): boolean {
  return RESUMABLE_LIFECYCLE_STATES.has(state);
}

/** The wizard step that owns a resumable lifecycle state, or null for terminal states. */
export type ResumeTarget = "storage" | "fund" | "progress";

export function resumeTargetForState(state: LifecycleState): ResumeTarget | null {
  switch (state) {
    case "created":
      return "storage";
    case "awaiting_funds":
      return "fund";
    case "funded":
    case "buying":
    case "publishing":
      return "progress";
    default:
      return null;
  }
}

export const CUSTODY_STATEMENT =
  "The registry key is held by the control plane. Funds sent to it are spent " +
  "only on batches whose owner is that key. A balance sitting on the key " +
  "between funding and buying, and any leftover gas, can in principle be moved " +
  "by whoever controls the control plane. The buy happens as soon as balances " +
  "suffice, so the window is short. There is no withdraw button for leftovers in v1.";

/**
 * The approved custody statement. v1 shows the same wording on the funding
 * step and in settings; the context argument leaves room for a future
 * withdrawal flow without changing the contract wording.
 */
export function custodyCopy(_context: "fund" | "settings"): string {
  return CUSTODY_STATEMENT;
}
