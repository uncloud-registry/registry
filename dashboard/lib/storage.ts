import type { Redundancy } from "./api/types";

/**
 * Approved storage presets and redundancy levels. The frozen registry-quote
 * contract exposes no sizing input, so these presets are the finite set the
 * wizard offers; the authoritative itemized quote always comes from the
 * server. Shared with the repository/top-up flows (Task 5.5).
 */
export interface SizePreset {
  readonly label: string;
  readonly sizeBytes: number;
}

export interface DurationPreset {
  readonly label: string;
  readonly durationDays: number;
}

export interface RedundancyOption {
  readonly label: string;
  readonly value: Redundancy;
}

export const SIZE_PRESETS: readonly SizePreset[] = [
  { label: "1 GiB", sizeBytes: 1073741824 },
  { label: "2 GiB", sizeBytes: 2147483648 },
  { label: "4 GiB", sizeBytes: 4294967296 },
];

export const DURATION_PRESETS: readonly DurationPreset[] = [
  { label: "30 days", durationDays: 30 },
  { label: "90 days", durationDays: 90 },
  { label: "180 days", durationDays: 180 },
];

export const REDUNDANCY_OPTIONS: readonly RedundancyOption[] = [
  { label: "None", value: "none" },
  { label: "Medium", value: "medium" },
];

export function formatGiB(sizeBytes: number): string {
  const gib = sizeBytes / (1024 * 1024 * 1024);
  return `${gib} GiB`;
}
