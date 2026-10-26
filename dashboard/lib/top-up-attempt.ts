import type { Operation, TopUpQuote } from "./api/types";
import type { WalletSendResult } from "./wallet/types";

const STORAGE_KEY = "uncloud.top-up-attempts.v1";
const VERSION = 1;

export type TopUpAttemptStatus = "funding" | "submitting" | "progress" | "retryable-failed" | "recovery" | "succeeded" | "permanent-failed";
export interface TopUpAttempt {
  readonly version: 1;
  readonly key: string;
  readonly registryId: number;
  readonly batchId: string;
  readonly days: number;
  readonly quote: TopUpQuote;
  readonly token: WalletSendResult | null;
  readonly native: WalletSendResult | null;
  readonly operation: Operation | null;
  readonly status: TopUpAttemptStatus;
}

let memory: TopUpAttempt[] = [];
let hydrated = false;
const completionListeners = new Set<() => void>();

function valid(value: unknown): value is TopUpAttempt {
  if (!value || typeof value !== "object") return false;
  const item = value as Partial<TopUpAttempt>;
  return item.version === VERSION && typeof item.key === "string" && typeof item.registryId === "number" && typeof item.batchId === "string" && typeof item.days === "number" && item.quote !== null && typeof item.quote === "object";
}

/** Only these states reserve the global top-up ownership slot. */
export function isUnfinishedTopUpAttempt(attempt: TopUpAttempt): boolean {
  return ["funding", "submitting", "progress", "retryable-failed", "recovery"].includes(attempt.status);
}

function sameBatch(a: TopUpAttempt, registryId: number, batchId: string): boolean {
  return a.registryId === registryId && a.batchId === batchId && isUnfinishedTopUpAttempt(a);
}

function hydrate(): void {
  if (hydrated) return;
  hydrated = true;
  if (typeof sessionStorage === "undefined") return;
  try {
    const parsed: unknown = JSON.parse(sessionStorage.getItem(STORAGE_KEY) ?? "[]");
    if (Array.isArray(parsed)) memory = parsed.filter(valid);
  } catch { memory = []; }

  // There must be one owner for a registry/batch. If old/corrupt storage has
  // more than one unfinished owner, preserve the evidence but fail closed:
  // neither owner may be resumed or used to send funds.
  const groups = new Map<string, TopUpAttempt[]>();
  for (const attempt of memory) {
    if (!isUnfinishedTopUpAttempt(attempt)) continue;
    const group = `${attempt.registryId}/${attempt.batchId}`;
    groups.set(group, [...(groups.get(group) ?? []), attempt]);
  }
  let changed = false;
  for (const attempts of groups.values()) {
    if (attempts.length < 2) continue;
    for (const attempt of attempts) {
      if (attempt.status !== "recovery") {
        memory = memory.map((item) => item.key === attempt.key ? { ...item, status: "recovery" } : item);
        changed = true;
      }
    }
  }
  if (changed) persist();
}
function persist(): void {
  if (typeof sessionStorage === "undefined") return;
  try { sessionStorage.setItem(STORAGE_KEY, JSON.stringify(memory)); } catch { /* storage can be unavailable; module state still protects this tab */ }
}
export function topUpAttemptKey(registryId: number, batchId: string, days: number): string { return `${registryId}/${batchId}/${days}`; }
export function getTopUpAttempt(registryId: number, batchId: string, days: number): TopUpAttempt | null { hydrate(); return memory.find((item) => item.key === topUpAttemptKey(registryId, batchId, days)) ?? null; }
export function getResumableTopUpAttempt(registryId: number, batchId: string, days?: number): TopUpAttempt | null {
  hydrate();
  return memory.find((item) => sameBatch(item, registryId, batchId) && (days === undefined || item.days === days)) ?? null;
}
export function activeTopUpAttempt(): TopUpAttempt | null { hydrate(); return memory.find(isUnfinishedTopUpAttempt) ?? null; }
export function saveTopUpAttempt(attempt: TopUpAttempt): void { hydrate(); memory = [...memory.filter((item) => item.key !== attempt.key), attempt]; persist(); }
export function updateTopUpAttempt(key: string, update: (attempt: TopUpAttempt) => TopUpAttempt): TopUpAttempt | null { hydrate(); const current = memory.find((item) => item.key === key); if (!current) return null; const next = update(current); saveTopUpAttempt(next); return next; }
export interface TopUpClaim {
  readonly accepted: boolean;
  readonly attempt: TopUpAttempt | null;
}

/**
 * The only entry point for starting a new activation. This deliberately keeps
 * hydrate, ownership validation, and persistence in one synchronous call.
 */
export function claimTopUpAttempt(proposed: TopUpAttempt): TopUpClaim {
  hydrate();
  const owners = memory.filter(isUnfinishedTopUpAttempt);
  if (owners.length > 1) return { accepted: false, attempt: null };
  const owner = owners[0] ?? null;
  if (owner && (owner.registryId !== proposed.registryId || owner.batchId !== proposed.batchId)) {
    return { accepted: false, attempt: null };
  }
  if (owner) return { accepted: true, attempt: owner };
  memory = [...memory.filter((item) => item.key !== proposed.key), proposed];
  persist();
  return { accepted: true, attempt: proposed };
}

/** Every mutation after claim must prove that the key is still the sole owner. */
export function updateOwnedTopUpAttempt(key: string, update: (attempt: TopUpAttempt) => TopUpAttempt): TopUpAttempt | null {
  hydrate();
  const owners = memory.filter(isUnfinishedTopUpAttempt);
  if (owners.length !== 1 || owners[0].key !== key) return null;
  const next = update(owners[0]);
  saveTopUpAttempt(next);
  return next;
}

export function completeTopUpAttempt(key: string, status: "succeeded" | "permanent-failed" | "recovery"): void {
  const next = updateOwnedTopUpAttempt(key, (attempt) => ({ ...attempt, status }));
  if (next && status === "succeeded") completionListeners.forEach((listener) => listener());
}
export function subscribeTopUpCompletion(listener: () => void): () => void { completionListeners.add(listener); return () => completionListeners.delete(listener); }
export function clearTopUpAttempts(): void { memory = []; hydrated = true; persist(); }
