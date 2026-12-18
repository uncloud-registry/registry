"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import { isApiError } from "../../lib/api/errors";
import type { Chain, RegistryNaming, RegistryQuote, RegistryStorageRequest, RegistrySummary, StorageQuote } from "../../lib/api/types";
import { isResumableLifecycleState, resumeTargetForState } from "../../lib/lifecycle";
import { getDefaultClient } from "../../lib/stores/session";
import type { WalletProvider } from "../../lib/wallet/types";
import { Button } from "../ui/Button";
import { Callout } from "../ui/Callout";
import { BuyProgress } from "./BuyProgress";
import { FundStep } from "./FundStep";
import type { ChainLoadState } from "./FundStep";
import { NameStep } from "./NameStep";
import type { RegistryNameFields } from "./NameStep";
import { StorageStep } from "./StorageStep";
import styles from "./RegistryWizard.module.css";

export interface RegistryWizardProps {
  readonly client?: ApiClient;
  readonly provider?: WalletProvider | null;
  readonly onNavigate?: (path: string) => void;
  readonly now?: () => number;
  readonly resumeRegistryId?: number;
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
export function RegistryWizard({ client, provider, onNavigate, now, resumeRegistryId }: RegistryWizardProps) {
  const activeClient = client ?? getDefaultClient();

  const [step, setStep] = useState<WizardStep>("name");
  const [registryId, setRegistryId] = useState<number | null>(null);
  const [fundingAddress, setFundingAddress] = useState<string | null>(null);
  const [slug, setSlug] = useState("");
  const [storage, setStorage] = useState<RegistryStorageRequest>({ sizeBytes: 1073741824, durationDays: 30, redundancy: "medium" });
  const [storageQuote, setStorageQuote] = useState<StorageQuote | null>(null);
  const [naming, setNaming] = useState<RegistryNaming | null>(null);
  const [namingError, setNamingError] = useState(false);
  const [namingLoading, setNamingLoading] = useState(true);
  const [reviewStorage, setReviewStorage] = useState(false);
  const [quote, setQuote] = useState<RegistryQuote | null>(null);
  const [resumeQuoteLoading, setResumeQuoteLoading] = useState(false);
  const [resumeQuoteError, setResumeQuoteError] = useState(false);
  const [chain, setChain] = useState<Chain | null>(null);
  const [chainStatus, setChainStatus] = useState<ChainLoadState>("loading");
  const chainAttempt = useRef(0);
  const [nameBusy, setNameBusy] = useState(false);
  const [nameError, setNameError] = useState<string | null>(null);
  const [quoteLoading, setQuoteLoading] = useState(false);
  const [quoteError, setQuoteError] = useState<string | null>(null);
  const quoteAttempt = useRef(0);
  const namingAttempt = useRef(0);
  const [quoteRetry, setQuoteRetry] = useState(0);
  const loadNaming = useCallback(() => {
    const attempt = ++namingAttempt.current;
    setNamingLoading(true);
    setNamingError(false);
    activeClient.call("getRegistryNaming").then(value => {
      if (attempt !== namingAttempt.current) return;
      setNaming(value);
      setNamingLoading(false);
    }).catch(() => {
      if (attempt !== namingAttempt.current) return;
      setNamingError(true);
      setNamingLoading(false);
    });
  }, [activeClient]);
  useEffect(() => {
    void Promise.resolve().then(loadNaming);
    return () => { namingAttempt.current += 1; };
  }, [loadNaming]);

  useEffect(() => {
    if (step !== "storage" || reviewStorage) return;
    const attempt = ++quoteAttempt.current;
    const controller = new AbortController();
    const valid = Number.isSafeInteger(storage.sizeBytes) && storage.sizeBytes > 0 &&
      Number.isSafeInteger(storage.durationDays) && storage.durationDays > 0;
    if (!valid) {
      const timer = setTimeout(() => {
        setQuoteLoading(false);
        setQuoteError("Enter a valid size and duration.");
      }, 0);
      return () => { clearTimeout(timer); controller.abort(); };
    }
    const timer = setTimeout(() => {
      activeClient.call("getStorageQuote", { query: storage, signal: controller.signal }).then(value => {
        if (attempt !== quoteAttempt.current) return;
        setStorageQuote(value);
        setQuoteLoading(false);
      }).catch(() => {
        if (attempt !== quoteAttempt.current || controller.signal.aborted) return;
        setQuoteError("We couldn't load the quote. Try again.");
        setQuoteLoading(false);
      });
    }, 250);
    return () => { clearTimeout(timer); controller.abort(); quoteAttempt.current += 1; };
  }, [activeClient, step, reviewStorage, storage, quoteRetry]);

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

  const resumeAttempt = useRef(0);
  // Only the latest registry-quote request (resume or manual refresh) may set
  // the funding quote.
  const registryQuoteAttempt = useRef(0);
  const resumeRegistry = useCallback(
    async (id: number, explicit = false) => {
      // A newer resume supersedes this one; stale responses must not set the
      // registry, funding address or quote.
      const attempt = ++resumeAttempt.current;
      try {
        const detail = await activeClient.call("getRegistry", {
          pathParams: { registryId: id },
        });
        if (attempt !== resumeAttempt.current) return;
        const target = explicit && detail.lifecycle.state === "failed"
          ? "progress" : resumeTargetForState(detail.lifecycle.state);
        if (target === null) {
          setResumeStatus("none");
          return;
        }
        setRegistryId(detail.registry.id);
        setFundingAddress(detail.registry.fundingAddress);
        setQuote(target === "fund" ? null : detail.quote);
        setReviewStorage(false);
        setStep(target);
        if (target === "fund") {
          setResumeQuoteLoading(true);
          setResumeQuoteError(false);
          const quoteRequest = ++registryQuoteAttempt.current;
          const current = () => attempt === resumeAttempt.current && quoteRequest === registryQuoteAttempt.current;
          void activeClient.call("getRegistryQuote", { pathParams: { registryId: id } })
            .then((next) => { if (current()) setQuote(next); })
            .catch(() => { if (current()) setResumeQuoteError(true); })
            .finally(() => { if (current()) setResumeQuoteLoading(false); });
        }
        setResumeStatus("single");
      } catch {
        if (attempt === resumeAttempt.current) setResumeStatus("none");
      }
    },
    [activeClient],
  );

  useEffect(() => {
    let cancelled = false;
    if (resumeRegistryId !== undefined && Number.isSafeInteger(resumeRegistryId) && resumeRegistryId > 0) {
      void Promise.resolve().then(() => resumeRegistry(resumeRegistryId, true));
      return;
    }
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
  }, [activeClient, resumeRegistry, resumeRegistryId]);

  const handleNameSubmit = useCallback((fields: RegistryNameFields) => {
    setSlug(fields.slug);
    setNameError(null);
    setQuoteLoading(true);
    setStorageQuote(null);
    setQuoteError(null);
    setStep("storage");
  }, []);

  const handleStorageContinue = useCallback(async () => {
    if (!storageQuote || nameBusy) return;
    setNameBusy(true);
    setQuoteError(null);
    try {
      const detail = await activeClient.call("createRegistry", { body: { slug, storage } });
      setRegistryId(detail.registry.id);
      setFundingAddress(detail.registry.fundingAddress);
      setQuote(detail.quote);
      setStep("fund");
    } catch (error) {
      if (isApiError(error) && error.code === "conflict") {
        setNameError("That name is already in use. Choose another.");
        setStep("name");
      } else {
        setQuoteError("We couldn't create the registry. Try again.");
      }
    } finally { setNameBusy(false); }
  }, [activeClient, nameBusy, slug, storage, storageQuote]);

  const handleRefreshQuote = useCallback(async () => {
    if (registryId === null) return;
    const attempt = resumeAttempt.current;
    const quoteRequest = ++registryQuoteAttempt.current;
    const current = () => attempt === resumeAttempt.current && quoteRequest === registryQuoteAttempt.current;
    setQuoteLoading(true);
    setQuoteError(null);
    setResumeQuoteLoading(true);
    setResumeQuoteError(false);
    setQuote(null);
    try {
      const next = await activeClient.call("getRegistryQuote", {
        pathParams: { registryId },
      });
      if (!current()) return;
      setQuote(next);
    } catch {
      if (!current()) return;
      setQuoteError("We couldn't refresh the quote. Try again.");
      setResumeQuoteError(true);
    } finally {
      if (current()) {
        setQuoteLoading(false);
        setResumeQuoteLoading(false);
      }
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

  const stepContent = (() => {
  switch (step) {
    case "storage":
      return (
        reviewStorage ? <StorageStep mode="review" quote={quote} quoteLoading={quoteLoading}
          quoteError={quoteError} onRefreshQuote={() => void handleRefreshQuote()}
          onContinue={() => setStep("fund")} now={now} /> :
        <StorageStep mode="select" storage={storage} onChange={value => { setStorage(value); setStorageQuote(null); setQuoteError(null); setQuoteLoading(true); }}
          quote={storageQuote} quoteLoading={quoteLoading || nameBusy} quoteError={quoteError}
          onContinue={() => void handleStorageContinue()} onBack={() => setStep("name")}
          onRefreshQuote={() => { setStorageQuote(null); setQuoteLoading(true); setQuoteError(null); setQuoteRetry(value => value + 1); }} now={now} />
      );
    case "fund":
      return (
        <>
        {resumeQuoteLoading ? <p role="status">Refreshing registry quote…</p> : null}
        {resumeQuoteError ? <><Callout tone="danger" testId="wizard-resume-quote-error">
          We couldn&apos;t refresh the registry quote. Retry before funding.
        </Callout><Button data-testid="wizard-resume-quote-retry" onClick={() => void handleRefreshQuote()}>Retry quote</Button></> : null}
        <FundStep
          chain={chain}
          chainState={chainStatus}
          quote={quote}
          fundingAddress={fundingAddress}
          onFunded={() => setStep("progress")}
          onBack={() => { setReviewStorage(true); setStep("storage"); }}
          provider={provider}
          now={now}
          onRetryChain={loadChain}
        />
        </>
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
          busy={nameBusy || namingLoading || naming === null}
          error={nameError}
          registryDomain={naming?.registryDomain ?? ""}
          ensSuffix={naming?.ensSuffix ?? null}
          namingError={namingError}
          onRetryNaming={loadNaming}
          onSubmit={(fields) => void handleNameSubmit(fields)}
        />
      );
  }
  })();
  return <div className={styles.page}><header className={styles.header}><a href="/registries" onClick={event => { if (onNavigate) { event.preventDefault(); onNavigate("/registries"); } }}>← Exit setup</a><span>New registry</span></header><div className={styles.content}><nav className={styles.steps} aria-label="Setup progress">{["Name", "Storage", "Fund", "Activate"].map((label, index) => <span key={label} aria-current={index === ["name", "storage", "fund", "progress"].indexOf(step) ? "step" : undefined}>{label}</span>)}</nav>{stepContent}</div></div>;
}
