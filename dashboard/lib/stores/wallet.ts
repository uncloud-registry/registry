import { create } from "zustand";
import { SerializedTransactionExecutor } from "../wallet/transactionExecutor";
import {
  WalletError,
  WalletUsageError,
  isWalletAbortError,
  isWalletUsageError,
  parseBaseUnits,
  toWalletError,
} from "../wallet/types";
import type {
  WalletErrorCategory,
  WalletProvider,
  WalletSendResult,
  WalletState,
} from "../wallet/types";

export type WalletStatus = "disconnected" | "connecting" | "connected";
export type WalletErrorState = "none" | WalletErrorCategory;

export interface WalletSendTokenRequest {
  readonly token: string;
  readonly to: string;
  readonly amount: string;
  readonly chainId: bigint;
}

export interface WalletSendNativeRequest {
  readonly to: string;
  readonly amount: string;
  readonly chainId: bigint;
}

export interface WalletStoreState {
  readonly status: WalletStatus;
  readonly address: string | null;
  readonly chainId: bigint | null;
  readonly error: WalletErrorState;
  readonly sending: boolean;
  connect(provider?: WalletProvider): Promise<void>;
  disconnect(): void;
  switchChain(chainId: bigint): Promise<void>;
  sendToken(request: WalletSendTokenRequest): Promise<WalletSendResult>;
  sendNative(request: WalletSendNativeRequest): Promise<WalletSendResult>;
  clearError(): void;
}

let defaultProvider: WalletProvider | null = null;

export function getDefaultWalletProvider(): WalletProvider | null {
  return defaultProvider;
}

export function setDefaultWalletProvider(provider: WalletProvider | null): void {
  defaultProvider = provider;
}

function requireExpectedChain(chainId: unknown): bigint {
  if (typeof chainId !== "bigint" || chainId <= 0n) throw new WalletUsageError();
  return chainId;
}

/**
 * In-memory wallet state. No persistence middleware is installed, so provider
 * errors, addresses, and chain state are never written to browser storage.
 *
 * A single `SerializedTransactionExecutor` spans provider replacements so only
 * one wallet transaction is ever in flight: replacement rejects queued work and
 * new work waits for the previous in-flight task to settle. Disconnect cancels
 * queued work and blocks new sends until the provider reconnects. Every awaited
 * provider operation is bound to a generation, so stale completions and shared
 * event callbacks cannot mutate current state.
 */
export function createWalletStore() {
  let provider: WalletProvider | null = null;
  let executor: SerializedTransactionExecutor | null = null;
  let unsubscribe: (() => void) | null = null;
  let generation = 0;
  let pending = 0;
  let paused = true;

  return create<WalletStoreState>()((set, get) => {
    function removeListener(): void {
      if (unsubscribe !== null) {
        unsubscribe();
        unsubscribe = null;
      }
    }

    function ensureExecutor(nextProvider: WalletProvider): void {
      if (executor === null) {
        executor = new SerializedTransactionExecutor(nextProvider);
        return;
      }
      executor.setProvider(nextProvider);
    }

    function cancelQueued(): void {
      executor?.cancelQueued();
    }

    function updateSending(): void {
      set({ sending: !paused && pending > 0 });
    }

    function bindChange(activeGeneration: number) {
      let eventGeneration = activeGeneration;
      return (state: WalletState): void => {
        if (eventGeneration !== generation) return;
        if (state.address === null) {
          generation += 1;
          eventGeneration = generation;
          paused = true;
          cancelQueued();
          set({ status: "disconnected", address: null, chainId: null, sending: false });
          return;
        }
        paused = false;
        set({ status: "connected", address: state.address, chainId: state.chainId });
      };
    }

    function unavailable(): WalletError {
      return new WalletError("unavailable", false);
    }

    function requireProvider(): WalletProvider {
      if (paused || provider === null) throw unavailable();
      return provider;
    }

    async function runTransaction<T>(
      expectedChainId: bigint,
      task: (activeProvider: WalletProvider) => Promise<T>,
    ): Promise<T> {
      requireProvider();
      const activeExecutor = executor;
      if (activeExecutor === null) throw unavailable();

      const requestGeneration = generation;
      pending += 1;
      set({ sending: true, error: "none" });
      try {
        return await activeExecutor.enqueue(async (activeProvider) => {
          const current = get();
          if (paused || current.status !== "connected" || current.chainId === null) {
            throw unavailable();
          }
          if (current.chainId !== expectedChainId) {
            throw new WalletError("wrong-chain", true);
          }
          return task(activeProvider);
        });
      } catch (error) {
        if (isWalletAbortError(error) || isWalletUsageError(error)) throw error;
        const mapped = toWalletError(error);
        if (requestGeneration === generation) set({ error: mapped.category });
        throw mapped;
      } finally {
        pending = Math.max(0, pending - 1);
        updateSending();
      }
    }

    function send(
      expectedChainId: bigint,
      task: (activeProvider: WalletProvider) => Promise<WalletSendResult>,
    ): Promise<WalletSendResult> {
      return runTransaction(expectedChainId, task);
    }

    return {
      status: "disconnected",
      address: null,
      chainId: null,
      error: "none",
      sending: false,

      async connect(nextProvider = defaultProvider ?? undefined) {
        if (nextProvider === undefined || nextProvider === null) {
          const error = unavailable();
          set({ status: "disconnected", error: error.category });
          throw error;
        }

        generation += 1;
        const activeGeneration = generation;
        removeListener();
        provider = nextProvider;
        paused = false;
        ensureExecutor(nextProvider);
        unsubscribe = nextProvider.onChange(bindChange(activeGeneration));
        set({ status: "connecting", error: "none", sending: pending > 0 });

        try {
          const { address, chainId } = await nextProvider.connect();
          if (activeGeneration !== generation) return;
          set({
            status: "connected",
            address,
            chainId,
            error: "none",
            sending: !paused && pending > 0,
          });
        } catch (error) {
          if (activeGeneration !== generation) return;
          paused = true;
          removeListener();
          provider = null;
          cancelQueued();
          const mapped = toWalletError(error);
          set({
            status: "disconnected",
            address: null,
            chainId: null,
            error: mapped.category,
            sending: false,
          });
          throw mapped;
        }
      },

      disconnect() {
        generation += 1;
        paused = true;
        removeListener();
        provider = null;
        cancelQueued();
        set({
          status: "disconnected",
          address: null,
          chainId: null,
          error: "none",
          sending: false,
        });
      },

      async switchChain(chainId) {
        if (typeof chainId !== "bigint" || chainId <= 0n) throw new WalletUsageError();
        const activeProvider = requireProvider();
        const activeGeneration = generation;
        set({ error: "none" });
        try {
          await activeProvider.switchChain(chainId);
        } catch (error) {
          if (activeGeneration !== generation) return;
          const mapped = toWalletError(error);
          set({ error: mapped.category });
          throw mapped;
        }
      },

      async sendToken(request) {
        const amount = parseBaseUnits(request.amount);
        const expectedChainId = requireExpectedChain(request.chainId);
        return send(expectedChainId, async (activeProvider) => {
          const handle = await activeProvider.sendToken(request.token, request.to, amount);
          const receipt = await handle.wait();
          if (receipt.status === "reverted") throw new WalletError("failed", true);
          return { hash: handle.hash, receipt };
        });
      },

      async sendNative(request) {
        const amount = parseBaseUnits(request.amount);
        const expectedChainId = requireExpectedChain(request.chainId);
        return send(expectedChainId, async (activeProvider) => {
          const handle = await activeProvider.sendNative(request.to, amount);
          const receipt = await handle.wait();
          if (receipt.status === "reverted") throw new WalletError("failed", true);
          return { hash: handle.hash, receipt };
        });
      },

      clearError() {
        set({ error: "none" });
      },
    };
  });
}

export const useWalletStore = createWalletStore();
