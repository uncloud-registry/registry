// Formats an ISO timestamp as "17 Dec 2026, 11:00 UTC". UTC keeps the output
// identical for every viewer and in tests.
const FORMATTER = new Intl.DateTimeFormat("en-GB", {
  timeZone: "UTC",
  day: "numeric",
  month: "short",
  year: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  hour12: false,
});

export function formatTimestamp(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  return `${FORMATTER.format(date)} UTC`;
}
