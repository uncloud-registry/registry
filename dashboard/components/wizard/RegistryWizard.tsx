"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import { isApiError } from "../../lib/api/errors";
import type { Chain, RegistryQuote, RegistrySummary } from "../../lib/api/types";
import { isResumableLifecycleState, resumeTargetForState } from "../../lib/lifecycle";
import { getDefaultClient } from "../../lib/stores/session";
import type { WalletProvider } from "../../lib/wallet/types";
import { Button } from "../ui/Button";
import { BuyProgress } from "./BuyProgress";
import { FundStep } from "./FundStep";
import type { ChainLoadState } from "./FundStep";
import { NameStep } from "./NameStep";
import type { RegistryNameFields } from "./NameStep";
import { StorageStep } from "./StorageStep";

export interface RegistryWizardProps {
  readonly client?: ApiClient;
  readonly provider?: WalletProvider | null;
  readonly onNavigate?: (path: string) => void;
  readonly now?: () => number;
}

type WizardStep = "name" | "storage" | "fund" | "progress";

type ResumeStatus = "loading" | "none" | "single" | "multiple";

/**
 * The creation-and-funding wizard. Orchestrates Name -> Storage -> Fund ->
 * Buy-progress while keeping every money-moving decision on the server: the
 * quote is authoritative, funding sends are explicit and serialized, and the
 * progress step reads only the server lifecycle. No wizard state is persisted;
 * on mount the wizard discovers any resumable nonterminal registry from
 * `listRegistries`/`getRegistry` and resumes it without replaying a wallet send.
 */
export function RegistryWizard({ client, provider, onNavigate, now }: RegistryWizardProps) {
  const activeClient = client ?? getDefaultClient();

  const [step, setStep] = useState<WizardStep>("name");
  const [registryId, setRegistryId] = useState<number | null>(null);
  const [fundingAddress, setFundingAddress] = useState<string | null>(null);
  const [quote, setQuote] = useState<RegistryQuote | null>(null);
  const [chain, setChain] = useState<Chain | null>(null);
  const [chainStatus, setChainStatus] = useState<ChainLoadState>("loading");
  const chainAttempt = useRef(0);
  const [nameBusy, setNameBusy] = useState(false);
  const [nameError, setNameError] = useState<string | null>(null);
  const [quoteLoading, setQuoteLoading] = useState(false);
  const [quoteError, setQuoteError] = useState<string | null>(null);

  const fetchChain = useCallback(
    (attempt: number) => {
      activeClient
        .call("getChain")
        .then((value) => {
          if (attempt !== chainAttempt.current) return;
          setChain(value);
          setChainStatus("ready");
        })
        .catch(() => {
          if (attempt !== chainAttempt.current) return;
          setChain(null);
          setChainStatus("error");
        });
    },
    [activeClient],
  );

  const loadChain = useCallback(() => {
    const attempt = ++chainAttempt.current;
    setChainStatus("loading");
    fetchChain(attempt);
  }, [fetchChain]);

  useEffect(() => {
    const attempt = ++chainAttempt.current;
    fetchChain(attempt);
    return () => {
      chainAttempt.current += 1;
    };
  }, [fetchChain]);

  const [resumeStatus, setResumeStatus] = useState<ResumeStatus>("loading");
  const [resumeCandidates, setResumeCandidates] = useState<RegistrySummary[]>([]);

  const resumeRegistry = useCallback(
    async (id: number) => {
      try {
        const detail = await activeClient.call("getRegistry", {
          pathParams: { registryId: id },
        });
        const target = resumeTargetForState(detail.lifecycle.state);
        if (target === null) {
          setResumeStatus("none");
          return;
        }
        setRegistryId(detail.registry.id);
        setFundingAddress(detail.registry.fundingAddress);
        setQuote(detail.quote);
        setStep(target);
        setResumeStatus("single");
      } catch {
        setResumeStatus("none");
      }
    },
    [activeClient],
  );

  useEffect(() => {
    let cancelled = false;
    activeClient
      .call("listRegistries")
      .then((list) => {
        if (cancelled) return;
        const resumable = list.registries.filter((entry) =>
          isResumableLifecycleState(entry.lifecycleState),
        );
        if (resumable.length === 0) {
          setResumeStatus("none");
          return;
        }
        if (resumable.length === 1) {
          void resumeRegistry(resumable[0].id);
          return;
        }
        setResumeCandidates(resumable);
        setResumeStatus("multiple");
      })
      .catch(() => {
        if (!cancelled) setResumeStatus("none");
      });
    return () => {
      cancelled = true;
    };
  }, [activeClient, resumeRegistry]);

  const handleNameSubmit = useCallback(
    async (fields: RegistryNameFields) => {
      setNameBusy(true);
      setNameError(null);
      try {
        const detail = await activeClient.call("createRegistry", {
          body: {
            slug: fields.slug,
            host: fields.host,
            ensName: fields.ensName,
          },
        });
        setRegistryId(detail.registry.id);
        setFundingAddress(detail.registry.fundingAddress);
        setQuote(detail.quote);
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

  if (resumeStatus === "loading") {
    return (
      <p data-testid="wizard-resume-loading" role="status">
        Checking for an in-progress registry…
      </p>
    );
  }

  if (resumeStatus === "multiple") {
    return (
      <section data-testid="wizard-resume-choice" aria-labelledby="wizard-resume-heading">
        <h2 id="wizard-resume-heading">Continue an in-progress registry</h2>
        <p>More than one registry is mid-setup. Choose one to resume.</p>
        {resumeCandidates.map((candidate) => (
          <Button
            key={candidate.id}
            data-testid="wizard-resume-select"
            onClick={() => void resumeRegistry(candidate.id)}
          >
            {candidate.slug}
          </Button>
        ))}
      </section>
    );
  }

  switch (step) {
    case "storage":
      return (
        <StorageStep
          quote={quote}
          quoteLoading={quoteLoading}
          quoteError={quoteError}
          onRefreshQuote={() => void handleRefreshQuote()}
          onContinue={() => setStep("fund")}
          now={now}
        />
      );
    case "fund":
      return (
        <FundStep
          chain={chain}
          chainState={chainStatus}
          quote={quote}
          fundingAddress={fundingAddress}
          onFunded={() => setStep("progress")}
          onBack={() => setStep("storage")}
          provider={provider}
          now={now}
          onRetryChain={loadChain}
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
          onSubmit={(fields) => void handleNameSubmit(fields)}
        />
      );
  }
}
