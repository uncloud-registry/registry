"use client";

import { useEffect, useState } from "react";
import type { Redundancy, RegistryQuote } from "../../lib/api/types";
import { formatBzz, formatNative } from "../../lib/amounts";
import {
  formatCountdown,
  isQuoteExpired,
  remainingQuoteSeconds,
} from "../../lib/lifecycle";
import { DURATION_PRESETS, REDUNDANCY_OPTIONS, SIZE_PRESETS } from "../../lib/storage";
import { Button } from "../ui/Button";
import { Callout } from "../ui/Callout";

export interface StorageSelection {
  readonly sizeBytes: number;
  readonly durationDays: number;
  readonly redundancy: Redundancy;
}

export interface StorageStepProps {
  readonly quote: RegistryQuote | null;
  readonly quoteLoading: boolean;
  readonly quoteError: string | null;
  readonly selection: StorageSelection;
  readonly onSelectionChange: (selection: StorageSelection) => void;
  readonly onRefreshQuote: () => void;
  readonly onContinue: () => void;
  readonly now?: () => number;
}

function redundancyLabel(value: Redundancy): string {
  return REDUNDANCY_OPTIONS.find((option) => option.value === value)?.label ?? value;
}

function moneyLine(testId: string, label: string, base: string, formatted: string) {
  return (
    <div className="wizard-quote-line" key={label}>
      <dt>{label}</dt>
      <dd>
        <span className="wizard-quote-base" data-testid={`${testId}-base`}>
          {base}
        </span>{" "}
        <span className="wizard-quote-formatted" data-testid={`${testId}-formatted`}>
          {formatted}
        </span>
      </dd>
    </div>
  );
}

/**
 * Second wizard step: choose storage presets, request the itemized quote, and
 * review its base-unit and formatted values with a live validity countdown.
 * Continue is blocked whenever the quote is missing or expired, so an expired
 * quote is always recoverable (refresh) but can never be funded.
 */
export function StorageStep({
  quote,
  quoteLoading,
  quoteError,
  selection,
  onSelectionChange,
  onRefreshQuote,
  onContinue,
  now = Date.now,
}: StorageStepProps) {
  const [nowMs, setNowMs] = useState<number>(() => now());
  useEffect(() => {
    const timer = setInterval(() => setNowMs(now()), 1000);
    return () => clearInterval(timer);
  }, [now]);

  const expired = quote !== null && isQuoteExpired(quote.expiresAt, nowMs);
  const remaining = quote !== null ? remainingQuoteSeconds(quote.expiresAt, nowMs) : 0;

  return (
    <section data-testid="wizard-storage-step" aria-labelledby="wizard-storage-heading">
      <h2 id="wizard-storage-heading">Choose storage</h2>

      <fieldset className="wizard-fieldset">
        <legend>Size</legend>
        {SIZE_PRESETS.map((preset) => (
          <label className="wizard-choice" key={preset.sizeBytes}>
            <input
              type="radio"
              name="wizard-size"
              value={preset.sizeBytes}
              checked={selection.sizeBytes === preset.sizeBytes}
              onChange={() =>
                onSelectionChange({ ...selection, sizeBytes: preset.sizeBytes })
              }
            />
            {preset.label}
          </label>
        ))}
      </fieldset>

      <fieldset className="wizard-fieldset">
        <legend>Duration</legend>
        {DURATION_PRESETS.map((preset) => (
          <label className="wizard-choice" key={preset.durationDays}>
            <input
              type="radio"
              name="wizard-duration"
              value={preset.durationDays}
              checked={selection.durationDays === preset.durationDays}
              onChange={() =>
                onSelectionChange({ ...selection, durationDays: preset.durationDays })
              }
            />
            {preset.label}
          </label>
        ))}
      </fieldset>

      <fieldset className="wizard-fieldset">
        <legend>Redundancy</legend>
        {REDUNDANCY_OPTIONS.map((option) => (
          <label className="wizard-choice" key={option.value}>
            <input
              type="radio"
              name="wizard-redundancy"
              value={option.value}
              checked={selection.redundancy === option.value}
              onChange={() =>
                onSelectionChange({ ...selection, redundancy: option.value })
              }
            />
            {option.label}
          </label>
        ))}
      </fieldset>

      {quoteError ? (
        <Callout tone="danger" testId="wizard-quote-error">
          {quoteError}
        </Callout>
      ) : null}

      {quote !== null ? (
        <div className="wizard-quote-panel">
          <h3>Quote</h3>
          <dl className="wizard-quote" data-testid="wizard-quote">
            {moneyLine(
              "wizard-quote-total-bzz",
              "Total BZZ",
              quote.totalBzz,
              `${formatBzz(quote.totalBzz)} BZZ`,
            )}
            {moneyLine(
              "wizard-quote-native",
              "Native gas (estimated)",
              quote.nativeGasCost,
              formatNative(quote.nativeGasCost),
            )}
            {moneyLine(
              "wizard-quote-price-per-chunk",
              "Price per chunk",
              quote.pricePerChunk,
              `${formatBzz(quote.pricePerChunk)} BZZ`,
            )}
            {moneyLine(
              "wizard-quote-bzz-per-chunk",
              "BZZ per chunk",
              quote.bzzPerChunk,
              `${formatBzz(quote.bzzPerChunk)} BZZ`,
            )}
            <div className="wizard-quote-line">
              <dt>Size</dt>
              <dd>{`${quote.sizeBytes / (1024 * 1024 * 1024)} GiB`}</dd>
            </div>
            <div className="wizard-quote-line">
              <dt>Duration</dt>
              <dd>{`${quote.durationDays} days`}</dd>
            </div>
            <div className="wizard-quote-line">
              <dt>Redundancy</dt>
              <dd>{redundancyLabel(quote.redundancy)}</dd>
            </div>
            <div className="wizard-quote-line">
              <dt>Depth / bucket depth</dt>
              <dd>{`${quote.depth} / ${quote.bucketDepth}`}</dd>
            </div>
            <div className="wizard-quote-line">
              <dt>Blocks</dt>
              <dd>{quote.blocks}</dd>
            </div>
          </dl>
          <p
            className={expired ? "wizard-quote-countdown wizard-quote-expired" : "wizard-quote-countdown"}
            data-testid="wizard-quote-countdown"
            role="status"
            aria-live="polite"
          >
            {expired ? "Quote expired — refresh to continue." : `Valid for ${formatCountdown(remaining)}`}
          </p>
        </div>
      ) : null}

      <div className="wizard-actions">
        <Button
          variant="secondary"
          data-testid="wizard-quote-refresh"
          onClick={onRefreshQuote}
          disabled={quoteLoading}
          aria-busy={quoteLoading}
        >
          {quoteLoading ? "Refreshing…" : "Refresh quote"}
        </Button>
        <Button
          variant="primary"
          data-testid="wizard-storage-continue"
          onClick={onContinue}
          disabled={quote === null || expired || quoteLoading}
        >
          Continue to funding
        </Button>
      </div>
    </section>
  );
}
