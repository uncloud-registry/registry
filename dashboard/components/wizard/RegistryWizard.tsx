"use client";

import { useCallback, useEffect, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import { isApiError } from "../../lib/api/errors";
import type { Chain, Redundancy, RegistryQuote } from "../../lib/api/types";
import { registryIdentifiers } from "../../lib/registry";
import { getDefaultClient } from "../../lib/stores/session";
import type { WalletProvider } from "../../lib/wallet/types";
import { BuyProgress } from "./BuyProgress";
import { FundStep } from "./FundStep";
import { NameStep } from "./NameStep";
import { StorageStep } from "./StorageStep";
import type { StorageSelection } from "./StorageStep";

export interface RegistryWizardProps {
  readonly client?: ApiClient;
  readonly provider?: WalletProvider | null;
  readonly onNavigate?: (path: string) => void;
  readonly now?: () => number;
}

type WizardStep = "name" | "storage" | "fund" | "progress";

const DEFAULT_SELECTION: StorageSelection = {
  sizeBytes: 1073741824,
  durationDays: 30,
  redundancy: "medium",
};

/**
 * The creation-and-funding wizard. Orchestrates Name -> Storage -> Fund ->
 * Buy-progress while keeping every money-moving decision on the server: the
 * quote is authoritative, funding sends are explicit and serialized, and the
 * progress step reads only the server lifecycle. No wizard state is persisted,
 * so a reload returns to Name and can never replay a wallet send.
 */
export function RegistryWizard({ client, provider, onNavigate, now }: RegistryWizardProps) {
  const activeClient = client ?? getDefaultClient();

  const [step, setStep] = useState<WizardStep>("name");
  const [registryId, setRegistryId] = useState<number | null>(null);
  const [fundingAddress, setFundingAddress] = useState<string | null>(null);
  const [quote, setQuote] = useState<RegistryQuote | null>(null);
  const [chain, setChain] = useState<Chain | null>(null);
  const [selection, setSelection] = useState<StorageSelection>(DEFAULT_SELECTION);
  const [nameBusy, setNameBusy] = useState(false);
  const [nameError, setNameError] = useState<string | null>(null);
  const [quoteLoading, setQuoteLoading] = useState(false);
  const [quoteError, setQuoteError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    activeClient
      .call("getChain")
      .then((value) => {
        if (!cancelled) setChain(value);
      })
      .catch(() => undefined);
    return () => {
      cancelled = true;
    };
  }, [activeClient]);

  const handleNameSubmit = useCallback(
    async (name: string) => {
      setNameBusy(true);
      setNameError(null);
      try {
        const identifiers = registryIdentifiers(name);
        const detail = await activeClient.call("createRegistry", {
          body: {
            slug: identifiers.slug,
            host: identifiers.host,
            ensName: identifiers.ensName,
          },
        });
        setRegistryId(detail.registry.id);
        setFundingAddress(detail.registry.fundingAddress);
        setQuote(detail.quote);
        setSelection({
          sizeBytes: detail.quote.sizeBytes,
          durationDays: detail.quote.durationDays,
          redundancy: detail.quote.redundancy,
        });
        setStep("storage");
      } catch (error) {
        setNameError(
          isApiError(error) && error.code === "conflict"
            ? "That name is already in use. Choose another."
            : "We couldn't create the registry. Try again.",
        );
      } finally {
        setNameBusy(false);
      }
    },
    [activeClient],
  );

  const handleRefreshQuote = useCallback(async () => {
    if (registryId === null) return;
    setQuoteLoading(true);
    setQuoteError(null);
    try {
      const next = await activeClient.call("getRegistryQuote", {
        pathParams: { registryId },
      });
      setQuote(next);
    } catch {
      setQuoteError("We couldn't refresh the quote. Try again.");
    } finally {
      setQuoteLoading(false);
    }
  }, [activeClient, registryId]);

  const handleReady = useCallback(
    (detail: { readonly registry: { readonly id: number } }) => {
      onNavigate?.(`/registries/${detail.registry.id}/repositories`);
    },
    [onNavigate],
  );

  switch (step) {
    case "storage":
      return (
        <StorageStep
          quote={quote}
          quoteLoading={quoteLoading}
          quoteError={quoteError}
          selection={selection}
          onSelectionChange={setSelection}
          onRefreshQuote={() => void handleRefreshQuote()}
          onContinue={() => setStep("fund")}
          now={now}
        />
      );
    case "fund":
      return (
        <FundStep
          chain={chain}
          quote={quote}
          fundingAddress={fundingAddress}
          onFunded={() => setStep("progress")}
          onBack={() => setStep("storage")}
          provider={provider}
          now={now}
        />
      );
    case "progress":
      return registryId !== null ? (
        <BuyProgress
          registryId={registryId}
          client={activeClient}
          onReady={handleReady}
        />
      ) : null;
    case "name":
    default:
      return (
        <NameStep
          busy={nameBusy}
          error={nameError}
          onSubmit={(name) => void handleNameSubmit(name)}
        />
      );
  }
}
