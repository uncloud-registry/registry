"use client";

import { useEffect, useState } from "react";
import type { Redundancy, RegistryQuote } from "../../lib/api/types";
import { formatBzz, formatNative } from "../../lib/amounts";
import {
  formatCountdown,
  isQuoteExpired,
  remainingQuoteSeconds,
} from "../../lib/lifecycle";
import { REDUNDANCY_OPTIONS, formatGiB } from "../../lib/storage";
import { Button } from "../ui/Button";
import { Callout } from "../ui/Callout";

export interface StorageStepProps {
  readonly quote: RegistryQuote | null;
  readonly quoteLoading: boolean;
  readonly quoteError: string | null;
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
 * Second wizard step: review the itemized quote the server returned for this
 * registry. Size, duration, and redundancy are authoritative server terms and
 * are shown read-only — the frozen `getRegistryQuote` operation accepts only a
 * registry id, so there is no interactive sizing to offer. Continue is blocked
 * whenever the quote is missing or expired, so an expired quote is always
 * recoverable (refresh) but can never be funded.
 */
export function StorageStep({
  quote,
  quoteLoading,
  quoteError,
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
      <h2 id="wizard-storage-heading">Review storage quote</h2>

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
              <dd data-testid="wizard-quote-size">{formatGiB(quote.sizeBytes)}</dd>
            </div>
            <div className="wizard-quote-line">
              <dt>Duration</dt>
              <dd data-testid="wizard-quote-duration">{`${quote.durationDays} days`}</dd>
            </div>
            <div className="wizard-quote-line">
              <dt>Redundancy</dt>
              <dd data-testid="wizard-quote-redundancy">{redundancyLabel(quote.redundancy)}</dd>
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
