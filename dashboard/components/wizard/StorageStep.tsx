"use client";

import { useEffect, useState } from "react";
import type { Redundancy, RegistryQuote, RegistryStorageRequest, StorageQuote } from "../../lib/api/types";
import { formatBzz, formatNative } from "../../lib/amounts";
import {
  formatCountdown,
  isQuoteExpired,
  remainingQuoteSeconds,
} from "../../lib/lifecycle";
import { REDUNDANCY_OPTIONS, formatGiB } from "../../lib/storage";
import { Button } from "../ui/Button";
import { Callout } from "../ui/Callout";
import { SegmentedControl } from "../ui/SegmentedControl";
import { TextField } from "../ui/TextField";
import styles from "./StorageStep.module.css";

export type StorageStepProps = (
  | { readonly mode: "select"; readonly storage: RegistryStorageRequest; readonly onChange: (value: RegistryStorageRequest) => void; readonly quote: StorageQuote | null; readonly onBack: () => void; readonly onRefreshQuote?: () => void }
  | { readonly mode: "review"; readonly quote: RegistryQuote | null; readonly onRefreshQuote: () => void }
) & { readonly quoteLoading: boolean; readonly quoteError: string | null; readonly onContinue: () => void; readonly now?: () => number };

function redundancyLabel(value: Redundancy): string {
  return REDUNDANCY_OPTIONS.find((option) => option.value === value)?.label ?? value;
}

function moneyLine(testId: string, label: string, base: string, formatted: string) {
  return (
    <div className={styles.line} key={label}>
      <dt>{label}</dt>
      <dd>
        <span className={styles.base} data-testid={`${testId}-base`}>
          {base}
        </span>{" "}
        <span className={styles.formatted} data-testid={`${testId}-formatted`}>
          {formatted}
        </span>
      </dd>
    </div>
  );
}

/** Select storage before creation or review server terms after creation. */
export function StorageStep(props: StorageStepProps) {
  const { quote, quoteLoading, quoteError, onContinue, now = Date.now } = props;
  const [nowMs, setNowMs] = useState<number>(() => now());
  useEffect(() => {
    const timer = setInterval(() => setNowMs(now()), 1000);
    return () => clearInterval(timer);
  }, [now]);

  const expired = quote !== null && isQuoteExpired(quote.expiresAt, nowMs);
  const remaining = quote !== null ? remainingQuoteSeconds(quote.expiresAt, nowMs) : 0;

  return (
    <section className={styles.section} data-testid="wizard-storage-step" aria-labelledby="wizard-storage-heading">
      <h2 id="wizard-storage-heading">{props.mode === "select" ? "Choose storage" : "Review storage quote"}</h2>
      {props.mode === "select" && <div className={styles.choices}>
        <div><p>Size</p><SegmentedControl label="Storage size" value={[268435456, 1073741824, 10737418240].includes(props.storage.sizeBytes) ? String(props.storage.sizeBytes) : "custom"} options={[{value:"268435456",label:"256 MB"},{value:"1073741824",label:"1 GB"},{value:"10737418240",label:"10 GB"},{value:"custom",label:"Custom"}]} onChange={value => { if (value !== "custom") props.onChange({...props.storage,sizeBytes:Number(value)}); else props.onChange({...props.storage,sizeBytes:0}); }} />
          {![268435456,1073741824,10737418240].includes(props.storage.sizeBytes) && <TextField id="storage-size" data-testid="wizard-storage-size" label="Custom size (bytes)" type="number" min="1" value={props.storage.sizeBytes || ""} onChange={event => props.onChange({...props.storage,sizeBytes:Number(event.target.value)})} />}</div>
        <div><p>Duration</p><SegmentedControl label="Storage duration" value={[7,30,90].includes(props.storage.durationDays) ? String(props.storage.durationDays) : "custom"} options={[{value:"7",label:"7 days"},{value:"30",label:"30 days"},{value:"90",label:"90 days"},{value:"custom",label:"Custom"}]} onChange={value => { if (value !== "custom") props.onChange({...props.storage,durationDays:Number(value)}); else props.onChange({...props.storage,durationDays:0}); }} />
          {![7,30,90].includes(props.storage.durationDays) && <TextField id="storage-days" data-testid="wizard-storage-days" label="Custom duration (days)" type="number" min="1" value={props.storage.durationDays || ""} onChange={event => props.onChange({...props.storage,durationDays:Number(event.target.value)})} />}</div>
        <div><p>Redundancy</p><SegmentedControl label="Redundancy" value={props.storage.redundancy} options={[{value:"none",label:"None"},{value:"medium",label:"Medium"}]} onChange={redundancy => props.onChange({...props.storage,redundancy})} /></div>
      </div>}

      {quoteError ? (
        <Callout tone="danger" testId="wizard-quote-error">
          {quoteError}
        </Callout>
      ) : null}

      {quote !== null ? (
        <div className={styles.panel}>
          <h3>Quote</h3>
          <dl className={styles.quote} data-testid="wizard-quote">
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
            <div className={styles.line}>
              <dt>Size</dt>
              <dd data-testid="wizard-quote-size">{formatGiB(quote.sizeBytes)}</dd>
            </div>
            <div className={styles.line}>
              <dt>Duration</dt>
              <dd data-testid="wizard-quote-duration">{`${quote.durationDays} days`}</dd>
            </div>
            <div className={styles.line}>
              <dt>Redundancy</dt>
              <dd data-testid="wizard-quote-redundancy">{redundancyLabel(quote.redundancy)}</dd>
            </div>
            <div className={styles.line}>
              <dt>Depth / bucket depth</dt>
              <dd>{`${quote.depth} / ${quote.bucketDepth}`}</dd>
            </div>
            <div className={styles.line}>
              <dt>Blocks</dt>
              <dd>{quote.blocks}</dd>
            </div>
          </dl>
          <p
            className={expired ? styles.expired : styles.countdown}
            data-testid="wizard-quote-countdown"
            role="status"
            aria-live="polite"
          >
            {expired ? "Quote expired — refresh to continue." : `Valid for ${formatCountdown(remaining)}`}
          </p>
        </div>
      ) : null}

      <div className={styles.actions}>
        {props.mode === "select" && <Button variant="secondary" onClick={props.onBack}>Back</Button>}
        <Button
          variant="secondary"
          data-testid="wizard-quote-refresh"
          onClick={props.onRefreshQuote}
          disabled={quoteLoading}
          aria-busy={quoteLoading}
        >
          {quoteLoading ? "Refreshing…" : "Refresh quote"}
        </Button>
        <Button
          variant="primary"
          data-testid="wizard-storage-continue"
          onClick={onContinue}
          disabled={quote === null || expired || quoteLoading || quoteError !== null}
        >
          {props.mode === "select" ? "Create registry" : "Continue to funding"}
        </Button>
      </div>
    </section>
  );
}
