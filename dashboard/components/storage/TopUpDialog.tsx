"use client";
import { useEffect, useRef, useState } from "react";
import type { ApiClient } from "../../lib/api/client";
import { isApiError } from "../../lib/api/errors";
import type { Chain, Operation, Stamp, TopUpQuote } from "../../lib/api/types";
import { formatCountdown, isQuoteExpired, remainingQuoteSeconds } from "../../lib/lifecycle";
import { getDefaultClient } from "../../lib/stores/session";
import { useWalletStore } from "../../lib/stores/wallet";
import { discoverDefaultWalletProvider } from "../../lib/wallet/bootstrap";
import { activationCoordinator } from "../../lib/activation-coordinator";
import { isWalletError } from "../../lib/wallet/types";
import { activeTopUpAttempt, claimTopUpAttempt, completeTopUpAttempt, getResumableTopUpAttempt, topUpAttemptKey, updateOwnedTopUpAttempt, type TopUpAttempt } from "../../lib/top-up-attempt";
import { Button } from "../ui/Button";
import { Callout } from "../ui/Callout";
import { Dialog } from "../ui/Dialog";
import styles from "./TopUpDialog.module.css";

type State = "quoting" | "ready" | "funding" | "starting" | "progress" | "success" | "expired" | "error" | "poll-error" | "operation-failed" | "terminal-failed" | "recovery" | "blocked";
export interface TopUpDialogProps { readonly registryId: number; readonly stamp: Stamp; readonly chain: Chain; readonly fundingAddress: string; readonly client?: ApiClient; readonly onClose: () => void; readonly onStarted?: () => void; }
export function TopUpDialog({ registryId, stamp, chain, fundingAddress, client, onClose, onStarted }: TopUpDialogProps) {
  const api = client ?? getDefaultClient(); const existing = getResumableTopUpAttempt(registryId, stamp.batchId); const other = activeTopUpAttempt();
  const [days, setDays] = useState(existing?.days ?? 30); const [attempt, setAttempt] = useState<TopUpAttempt | null>(existing); const [quote, setQuote] = useState<TopUpQuote | null>(existing?.quote ?? null); const [operation, setOperation] = useState<Operation | null>(existing?.operation ?? null); const [now, setNow] = useState(Date.now); const [message, setMessage] = useState<string | null>(null);
  const initialState: State = other && !existing ? "blocked" : existing?.status === "recovery" || existing?.status === "submitting" ? "recovery" : existing?.status === "permanent-failed" ? "terminal-failed" : existing?.status === "retryable-failed" ? "operation-failed" : existing?.status === "progress" ? "progress" : existing ? "ready" : "quoting";
  const [state, setState] = useState<State>(initialState); const generation = useRef(0); const quoteAbort = useRef<AbortController | null>(null); const walletStatus = useWalletStore((value) => value.status); const key = attempt?.key ?? topUpAttemptKey(registryId, stamp.batchId, days);
  useEffect(() => { const id = setInterval(() => setNow(Date.now()), 1000); return () => clearInterval(id); }, []);
  const operationKey = () => attempt?.key ?? key;
  useEffect(() => {
    if (state !== "progress" || operation === null) return; const activeGeneration = ++generation.current; const controller = new AbortController(); let stopped = false;
    const poll = () => { void api.call("getRegistry", { pathParams: { registryId }, signal: controller.signal }).then((detail) => { if (stopped || activeGeneration !== generation.current || detail.operation?.id !== operation.id) return; setOperation(detail.operation); const next = updateOwnedTopUpAttempt(operationKey(), (item) => ({ ...item, operation: detail.operation, status: detail.operation?.state === "succeeded" ? "succeeded" : detail.operation?.state === "failed" ? (detail.lifecycle.retryable ? "retryable-failed" : "permanent-failed") : "progress" })); if (!next) { setState("blocked"); setMessage("This top-up is no longer the active owner; no further action is available."); return; } if (detail.operation.state === "succeeded") { setState("success"); completeTopUpAttempt(operationKey(), "succeeded"); onStarted?.(); } else if (detail.operation.state === "failed") { setState(detail.lifecycle.retryable ? "operation-failed" : "terminal-failed"); setMessage(detail.lifecycle.retryable ? "Top-up failed on the server. You can retry submission safely." : "Top-up failed permanently. Contact support before trying again."); } }).catch(() => { if (!stopped && activeGeneration === generation.current) { setState("poll-error"); setMessage("We couldn't check top-up progress. Retry checking status."); } }); };
    poll(); const id = setInterval(poll, 3000); return () => { stopped = true; generation.current += 1; clearInterval(id); controller.abort(); };
  // Operation ID is the poll identity.
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [api, operation?.id, registryId, state]);
  async function refresh(): Promise<void> { if (attempt?.token || attempt?.native) { setState("recovery"); setMessage("This quote expired after funding began. Contact support to reconcile the confirmed transfer; no further action is available."); return; } const version = ++generation.current; quoteAbort.current?.abort(); const controller = new AbortController(); quoteAbort.current = controller; setState("quoting"); setMessage(null); setQuote(null); try { const next = await api.call("getTopUpQuote", { pathParams: { registryId, batchId: stamp.batchId }, query: { days }, signal: controller.signal }); if (version !== generation.current || controller.signal.aborted || next.batchId !== stamp.batchId || next.days !== days) return; setQuote(next); setState("ready"); } catch { if (version === generation.current && !controller.signal.aborted) { setState("error"); setMessage("We couldn't load a quote. Try again."); } } }
  useEffect(() => { if (!existing && !other) void Promise.resolve().then(refresh); return () => { generation.current += 1; quoteAbort.current?.abort(); }; }, [days]); // eslint-disable-line react-hooks/exhaustive-deps
  async function activate(): Promise<void> {
    if (["blocked", "recovery", "terminal-failed"].includes(state) || quote === null || walletStatus !== "connected") return;
    const result = await activationCoordinator.run(async () => {
      const proposed: TopUpAttempt = { version: 1, key, registryId, batchId: stamp.batchId, days, quote, token: null, native: null, operation: null, status: "funding" };
      const claim = claimTopUpAttempt(proposed);
      if (!claim.accepted || !claim.attempt) { setState("blocked"); setMessage("Another top-up is in progress. Reopen that attempt before starting a different one."); return; }
      let current = claim.attempt;
      setAttempt(current); setQuote(current.quote);
      if (current.status === "recovery" || current.status === "submitting") { setState("recovery"); return; }
      const ownershipLost = (): boolean => { setState("blocked"); setMessage("This top-up is no longer the active owner; no further action is available."); return true; };
      const ownedUpdate = (update: (item: TopUpAttempt) => TopUpAttempt): boolean => {
        const next = updateOwnedTopUpAttempt(current.key, update);
        if (!next) return ownershipLost();
        current = next; setAttempt(next); return false;
      };
      const expireAfterFunding = (): boolean => {
        if (!isQuoteExpired(current.quote.expiresAt, Date.now())) return false;
        if (ownedUpdate((item) => ({ ...item, status: "recovery" }))) return true;
        setState("recovery"); setMessage("This quote expired after funding began. Contact support to reconcile the confirmed transfer; no further action is available."); return true;
      };
      try {
        if (isQuoteExpired(current.quote.expiresAt, Date.now()) && !current.token && !current.native) { setState("expired"); setMessage("This quote expired before funding. Refresh it before sending funds."); return; }
        if (isQuoteExpired(current.quote.expiresAt, Date.now()) && (current.token || current.native)) { expireAfterFunding(); return; }
        setState("funding");
        if (!current.token) {
          if (activeTopUpAttempt()?.key !== current.key) { ownershipLost(); return; }
          const sent = await useWalletStore.getState().sendToken({ token: chain.bzzContractAddress, to: fundingAddress, amount: current.quote.topUpAmount, chainId: BigInt(chain.chainId) });
          if (ownedUpdate((item) => ({ ...item, token: sent, status: "funding" }))) return;
          if (expireAfterFunding()) return;
        }
        if (!current.native) {
          if (expireAfterFunding()) return;
          if (activeTopUpAttempt()?.key !== current.key) { ownershipLost(); return; }
          const sent = await useWalletStore.getState().sendNative({ to: fundingAddress, amount: current.quote.nativeGasCost, chainId: BigInt(chain.chainId) });
          if (ownedUpdate((item) => ({ ...item, native: sent, status: "funding" }))) return;
          if (expireAfterFunding()) return;
        }
        if (expireAfterFunding() || ownedUpdate((item) => ({ ...item, status: "submitting", operation: null }))) return;
        setState("starting");
        const started = await api.call("startTopUp", { pathParams: { registryId, batchId: stamp.batchId }, body: { days: current.days } });
        if (ownedUpdate((item) => ({ ...item, operation: started, status: "progress" }))) return;
        setOperation(started); setState("progress");
      } catch (error) {
        if (isApiError(error) && error.code === "quote_expired") { setState(current.token || current.native ? "recovery" : "expired"); setMessage(current.token || current.native ? "Quote expired after funding began. Contact support to reconcile the confirmed transfer." : "This quote expired before submission. Refresh it before funding again."); if (current.token || current.native) ownedUpdate((item) => ({ ...item, status: "recovery" })); }
        else if (isWalletError(error)) { setState("error"); setMessage(error.category === "wrong-chain" ? "Wallet is on the wrong network. Switch networks and retry." : error.category === "rejected" ? "Wallet request rejected. Retry when ready." : "Wallet funding failed. Retry the incomplete funding step."); }
        else { setState("operation-failed"); setMessage("Top-up submission failed. Retry submission safely."); ownedUpdate((item) => ({ ...item, operation: null, status: "retryable-failed" })); }
      }
    });
    if (!result.accepted) { setState("blocked"); setMessage("Another activation is already in progress."); }
  }
  async function connectWallet(): Promise<void> { const provider = discoverDefaultWalletProvider(); if (!provider) { setMessage("No wallet detected. Install a wallet to continue."); return; } try { await useWalletStore.getState().connect(provider); setMessage(null); } catch { setMessage("Wallet connection failed. Try again."); } }
  function retrySubmission(): void { if (!attempt) return; const next = updateOwnedTopUpAttempt(attempt.key, (item) => ({ ...item, operation: null, status: "funding" })); if (!next) { setState("blocked"); setMessage("This top-up is no longer the active owner; no further action is available."); return; } setAttempt(next); setOperation(null); setState("ready"); void activate(); }
  const expired = quote !== null && isQuoteExpired(quote.expiresAt, now); const fundingConfirmed = Boolean(attempt?.token || attempt?.native); const retry = state === "operation-failed";
  const canActivate = state === "ready" || state === "error";
  return <Dialog labelledBy="top-up-heading" onClose={onClose} pending={state === "funding" || state === "starting"}><h2 id="top-up-heading">Top up {stamp.label}</h2>{state === "blocked" ? <Callout tone="warning">Another top-up is in progress. Reopen that attempt before starting a different one.</Callout> : null}{state === "recovery" ? <Callout tone="warning" testId="top-up-recovery">Funding was confirmed but the quote expired. Manual support/reconciliation is required; wallet and submission actions are disabled.</Callout> : null}<label htmlFor="top-up-days">Days</label><input id="top-up-days" className={styles.days} type="number" min="1" max="3650" value={days} disabled={fundingConfirmed || state === "blocked" || state === "recovery"} onChange={(event) => { if (fundingConfirmed) return; setDays(Number(event.target.value)); setQuote(null); }} />{quote ? <dl className={styles.quote}><dt>BZZ</dt><dd>{quote.topUpAmount}</dd><dt>Native gas</dt><dd>{expired ? "expired" : formatCountdown(remainingQuoteSeconds(quote.expiresAt, now))}</dd></dl> : null}{expired && !fundingConfirmed ? <Callout tone="warning" testId="top-up-expired">Quote expired. Refresh before funding.</Callout> : null}{message ? <p role="alert" data-testid="top-up-error">{message}</p> : null}{state === "progress" ? <p role="status">Top-up submitted{operation ? ` (operation ${operation.id})` : ""}; waiting for server confirmation.</p> : null}{state === "success" ? <p role="status" data-testid="top-up-success">Top-up succeeded.</p> : null}{state === "operation-failed" ? <p role="status" data-testid="top-up-failed">Top-up failed; retryable submission.</p> : null}{state === "terminal-failed" ? <p role="status" data-testid="top-up-terminal-failed">Top-up failed permanently.</p> : null}{state !== "terminal-failed" && walletStatus !== "connected" && !expired && !fundingConfirmed && state !== "blocked" && state !== "recovery" ? <><p role="status">Connect your wallet to continue.</p><Button data-testid="top-up-wallet-connect" onClick={() => void connectWallet()}>Connect wallet</Button></> : null}{state !== "terminal-failed" ? <Button onClick={() => retry ? retrySubmission() : void activate()} disabled={retry ? false : !canActivate || (expired && !fundingConfirmed)}>{retry ? "Retry submission" : fundingConfirmed ? "Continue funding" : "Fund and top up"}</Button> : null}{(!fundingConfirmed && (expired || state === "error" || state === "expired")) ? <Button variant="secondary" onClick={() => void refresh()}>Refresh quote</Button> : null}{state === "poll-error" ? <Button variant="secondary" onClick={() => { setState("progress"); setMessage(null); }}>Retry status check</Button> : null}<Button variant="secondary" onClick={onClose} disabled={state === "funding" || state === "starting" || state === "progress"}>Close</Button></Dialog>;
}
