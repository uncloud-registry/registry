import type { Redundancy } from "./api/types";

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
