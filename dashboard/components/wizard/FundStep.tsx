"use client";

import { useEffect, useState } from "react";
import type { Chain, RegistryQuote } from "../../lib/api/types";
import { formatBzz, formatNative } from "../../lib/amounts";
import { fundRegistry } from "../../lib/funding";
import type { FundSender } from "../../lib/funding";
import { custodyCopy, isQuoteExpired } from "../../lib/lifecycle";
import { useWalletStore } from "../../lib/stores/wallet";
import { discoverDefaultWalletProvider } from "../../lib/wallet/bootstrap";
import {
  isWalletAbortError,
  isWalletError,
} from "../../lib/wallet/types";
import type { WalletErrorCategory, WalletProvider } from "../../lib/wallet/types";
import { Button } from "../ui/Button";
import { Callout } from "../ui/Callout";

export interface FundStepProps {
  readonly chain: Chain | null;
  readonly quote: RegistryQuote | null;
  readonly fundingAddress: string | null;
  readonly onFunded: () => void;
  readonly onBack: () => void;
  readonly provider?: WalletProvider | null;
  readonly now?: () => number;
}

const FUND_ERROR_MESSAGES: Record<WalletErrorCategory, string> = {
  rejected: "The transaction was rejected by your wallet. Try again.",
  "insufficient-funds": "Your wallet has insufficient funds to complete the send.",
  "wrong-chain": "Your wallet is on the wrong network.",
  unavailable: "Your wallet is unavailable. Reconnect and try again.",
  unsupported: "Your wallet does not support this action.",
  failed: "The transaction failed. Try again.",
};

/**
 * Third wizard step. Shows the custody statement before any send, requires the
 * connected wallet to be on the expected chain, and sends BZZ then native in
 * serialized order through the shared wallet store. Browser receipts are
 * advisory only: `onFunded` is signalled without inferring funding state, and
 * the subsequent progress step reads the server lifecycle.
 */
export function FundStep({
  chain,
  quote,
  fundingAddress,
  onFunded,
  onBack,
  provider,
  now = Date.now,
}: FundStepProps) {
  const status = useWalletStore((state) => state.status);
  const chainId = useWalletStore((state) => state.chainId);
  const [funding, setFunding] = useState(false);
  const [fundError, setFundError] = useState<WalletErrorCategory | null>(null);
  const [noWallet, setNoWallet] = useState(false);
  const [nowMs, setNowMs] = useState<number>(() => now());

  useEffect(() => {
    const timer = setInterval(() => setNowMs(now()), 1000);
    return () => clearInterval(timer);
  }, [now]);

  const expectedChainId = chain === null ? null : BigInt(chain.chainId);
  const quoteExpired = quote !== null && isQuoteExpired(quote.expiresAt, nowMs);
  const wrongNetwork =
    status === "connected" &&
    expectedChainId !== null &&
    chainId !== null &&
    chainId !== expectedChainId;

  async function handleConnect(): Promise<void> {
    setNoWallet(false);
    const active = provider ?? discoverDefaultWalletProvider();
    if (active === null) {
      setNoWallet(true);
      return;
    }
    try {
      await useWalletStore.getState().connect(active);
    } catch {
      // The store already surfaced a bounded category; nothing else to do.
    }
  }

  async function handleSwitch(): Promise<void> {
    if (expectedChainId === null) return;
    try {
      await useWalletStore.getState().switchChain(expectedChainId);
    } catch {
      // Bounded switch failure; the store surfaces the category.
    }
  }

  async function handleFund(): Promise<void> {
    if (
      quote === null ||
      fundingAddress === null ||
      chain === null ||
      expectedChainId === null ||
      quoteExpired
    ) {
      return;
    }
    setFunding(true);
    setFundError(null);
    try {
      const sender: FundSender = {
        sendToken: (request) => useWalletStore.getState().sendToken(request),
        sendNative: (request) => useWalletStore.getState().sendNative(request),
      };
      await fundRegistry(sender, {
        tokenAddress: chain.bzzContractAddress,
        fundingAddress,
        bzzAmount: quote.totalBzz,
        nativeAmount: quote.nativeGasCost,
        chainId: expectedChainId,
      });
      onFunded();
    } catch (error) {
      if (isWalletError(error)) setFundError(error.category);
      else if (isWalletAbortError(error)) setFundError("unavailable");
      else setFundError("failed");
    } finally {
      setFunding(false);
    }
  }

  return (
    <section data-testid="wizard-fund-step" aria-labelledby="wizard-fund-heading">
      <h2 id="wizard-fund-heading">Fund the registry</h2>

      <Callout tone="info" testId="wizard-custody">
        {custodyCopy("fund")}
      </Callout>

      {quoteExpired ? (
        <Callout tone="warning" testId="wizard-fund-expired">
          This quote has expired. Go back and refresh it before funding.
        </Callout>
      ) : null}

      {status !== "connected" ? (
        <div className="wizard-connect">
          <p>Connect your wallet to fund the registry key.</p>
          {noWallet ? (
            <Callout tone="warning" testId="wizard-wallet-unavailable">
              No wallet detected. Install a wallet to continue.
            </Callout>
          ) : null}
          <Button
            data-testid="wizard-wallet-connect"
            onClick={handleConnect}
            disabled={status === "connecting"}
            aria-busy={status === "connecting"}
          >
            {status === "connecting" ? "Connecting…" : "Connect wallet"}
          </Button>
        </div>
      ) : null}

      {wrongNetwork ? (
        <Callout tone="warning" testId="wizard-wrong-network">
          Your wallet is on the wrong network. Switch to {chain?.chainName} to fund this
          registry.
        </Callout>
      ) : null}

      {status === "connected" && !wrongNetwork && !quoteExpired && quote !== null ? (
        <div className="wizard-fund-review">
          <p data-testid="wizard-connected">Wallet connected.</p>
          <dl className="wizard-quote">
            <div className="wizard-quote-line">
              <dt>Send to</dt>
              <dd>{fundingAddress}</dd>
            </div>
            <div className="wizard-quote-line">
              <dt>BZZ</dt>
              <dd>
                <span className="wizard-quote-base" data-testid="wizard-fund-bzz-base">
                  {quote.totalBzz}
                </span>{" "}
                <span className="wizard-quote-formatted" data-testid="wizard-fund-bzz-formatted">
                  {formatBzz(quote.totalBzz)} BZZ
                </span>
              </dd>
            </div>
            <div className="wizard-quote-line">
              <dt>Native gas (estimated)</dt>
              <dd>
                <span className="wizard-quote-base" data-testid="wizard-fund-native-base">
                  {quote.nativeGasCost}
                </span>{" "}
                <span className="wizard-quote-formatted" data-testid="wizard-fund-native-formatted">
                  {formatNative(quote.nativeGasCost)}
                </span>
              </dd>
            </div>
          </dl>
          <Button
            data-testid="wizard-fund-send"
            onClick={handleFund}
            disabled={funding}
            aria-busy={funding}
          >
            {funding ? "Sending funds…" : "Send funds"}
          </Button>
        </div>
      ) : null}

      {fundError ? (
        <Callout tone="danger" testId="wizard-fund-error">
          {FUND_ERROR_MESSAGES[fundError]}
        </Callout>
      ) : null}

      {wrongNetwork ? (
        <Button
          variant="secondary"
          data-testid="wizard-switch-chain"
          onClick={handleSwitch}
        >
          Switch to {chain?.chainName}
        </Button>
      ) : null}

      {quoteExpired ? (
        <Button variant="secondary" data-testid="wizard-fund-back" onClick={onBack}>
          Back to storage
        </Button>
      ) : null}
    </section>
  );
}
