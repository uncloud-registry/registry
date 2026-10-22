import { create } from "zustand";
import { SerializedTransactionExecutor } from "../wallet/transactionExecutor";
import {
  WalletError,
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
  readonly chainId?: bigint;
}

export interface WalletSendNativeRequest {
  readonly to: string;
  readonly amount: string;
  readonly chainId?: bigint;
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

/**
 * In-memory wallet state. No persistence middleware is installed, so provider
 * errors, addresses, and chain state are never written to browser storage.
 * Every transaction goes through one FIFO executor bound to the current
 * provider; logout and provider replacement reject work that has not started.
 */
export function createWalletStore() {
  let provider: WalletProvider | null = null;
  let executor: SerializedTransactionExecutor | null = null;
  let unsubscribe: (() => void) | null = null;
  let generation = 0;
  let pending = 0;

  return create<WalletStoreState>()((set, get) => {
    function detach(): void {
      generation += 1;
      pending = 0;
      if (unsubscribe !== null) {
        unsubscribe();
        unsubscribe = null;
      }
      if (executor !== null) {
        executor.dispose();
        executor = null;
      }
      provider = null;
    }

    function handleChange(state: WalletState): void {
      if (state.address === null) {
        set({ status: "disconnected", address: null, chainId: null });
        return;
      }
      set({ status: "connected", address: state.address, chainId: state.chainId });
    }

    function requireProvider(): WalletProvider {
      if (provider === null) throw new WalletError("unavailable", false);
      return provider;
    }

    function requireChain(chainId: bigint | undefined): void {
      if (chainId === undefined) return;
      if (get().chainId === chainId) return;
      const error = new WalletError("wrong-chain", true);
      set({ error: error.category });
      throw error;
    }

    async function runTransaction<T>(task: (p: WalletProvider) => Promise<T>): Promise<T> {
      const activeExecutor = executor;
      if (activeExecutor === null) throw new WalletError("unavailable", false);
      const activeGeneration = generation;
      pending += 1;
      set({ sending: true, error: "none" });
      try {
        return await activeExecutor.enqueue(task);
      } catch (error) {
        if (isWalletAbortError(error) || isWalletUsageError(error)) throw error;
        const mapped = toWalletError(error);
        if (activeGeneration === generation) set({ error: mapped.category });
        throw mapped;
      } finally {
        if (activeGeneration === generation) {
          pending -= 1;
          set({ sending: pending > 0 });
        }
      }
    }

    async function send(
      task: (p: WalletProvider) => Promise<WalletSendResult>,
      chainId: bigint | undefined,
    ): Promise<WalletSendResult> {
      requireProvider();
      requireChain(chainId);
      return runTransaction(task);
    }

    return {
      status: "disconnected",
      address: null,
      chainId: null,
      error: "none",
      sending: false,

      async connect(nextProvider = defaultProvider ?? undefined) {
        if (nextProvider === undefined || nextProvider === null) {
          const error = new WalletError("unavailable", false);
          set({ status: "disconnected", error: error.category });
          throw error;
        }

        detach();
        provider = nextProvider;
        const activeGeneration = generation;
        executor = new SerializedTransactionExecutor(nextProvider);
        unsubscribe = nextProvider.onChange(handleChange);
        set({ status: "connecting", error: "none", sending: false });

        try {
          const { address, chainId } = await nextProvider.connect();
          if (activeGeneration !== generation) return;
          set({ status: "connected", address, chainId, error: "none" });
        } catch (error) {
          if (activeGeneration !== generation) return;
          detach();
          const mapped = toWalletError(error);
          set({ status: "disconnected", address: null, chainId: null, error: mapped.category });
          throw mapped;
        }
      },

      disconnect() {
        detach();
        set({
          status: "disconnected",
          address: null,
          chainId: null,
          error: "none",
          sending: false,
        });
      },

      async switchChain(chainId) {
        const activeProvider = requireProvider();
        set({ error: "none" });
        try {
          await activeProvider.switchChain(chainId);
        } catch (error) {
          const mapped = toWalletError(error);
          set({ error: mapped.category });
          throw mapped;
        }
      },

      async sendToken(request) {
        const amount = parseBaseUnits(request.amount);
        return send(async (activeProvider) => {
          const handle = await activeProvider.sendToken(request.token, request.to, amount);
          const receipt = await handle.wait();
          if (receipt.status === "reverted") throw new WalletError("failed", true);
          return { hash: handle.hash, receipt };
        }, request.chainId);
      },

      async sendNative(request) {
        const amount = parseBaseUnits(request.amount);
        return send(async (activeProvider) => {
          const handle = await activeProvider.sendNative(request.to, amount);
          const receipt = await handle.wait();
          if (receipt.status === "reverted") throw new WalletError("failed", true);
          return { hash: handle.hash, receipt };
        }, request.chainId);
      },

      clearError() {
        set({ error: "none" });
      },
    };
  });
}

export const useWalletStore = createWalletStore();
