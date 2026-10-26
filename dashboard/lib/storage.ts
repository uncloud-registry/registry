import type { Redundancy } from "./api/types";
import type { Stamp } from "./api/types";

/**
 * Approved redundancy vocabulary and size formatting for the registry quote.
 * Size, duration, and redundancy are authoritative server-returned terms — the
 * frozen `getRegistryQuote` operation accepts only a registry id, so the UI
 * renders them read-only and never offers an interactive selection.
 */
export interface RedundancyOption {
  readonly label: string;
  readonly value: Redundancy;
}

export const REDUNDANCY_OPTIONS: readonly RedundancyOption[] = [
  { label: "None", value: "none" },
  { label: "Medium", value: "medium" },
];

export function formatGiB(sizeBytes: number): string {
  const gib = sizeBytes / (1024 * 1024 * 1024);
  return `${gib} GiB`;
}

export function selectWorstStamp(_stamps: readonly Stamp[]): Stamp | null {
  return [..._stamps].sort((a, b) => {
    const statusRank = { active: 1, expiring: 2, expired: 3 } as const;
    const rank = statusRank[b.status] - statusRank[a.status];
    if (rank !== 0) return rank;
    if (a.expiresInSeconds !== b.expiresInSeconds) {
      return a.expiresInSeconds - b.expiresInSeconds;
    }
    return b.utilizationBps - a.utilizationBps;
  })[0] ?? null;
}

export function formatStampUtilization(stamp: Stamp): string {
  const percent = Math.ceil(stamp.utilizationBps / 100);
  return `at least ${percent}% of ${formatGiB(stamp.capacityBytes)}`;
}

export function stampExpiryCopy(stamp: Stamp): string {
  if (stamp.status === "expired") return "expired";
  const days = Math.max(1, Math.ceil(stamp.expiresInSeconds / 86400));
  return `about ${days} day${days === 1 ? "" : "s"} left (${stamp.status})`;
}
