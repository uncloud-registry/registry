import { WalletAbortError } from "./types";
import type { WalletProvider } from "./types";

type Task<T> = (provider: WalletProvider) => Promise<T>;

interface QueueEntry {
  readonly task: Task<unknown>;
  readonly resolve: (value: unknown) => void;
  readonly reject: (reason: unknown) => void;
}

/**
 * FIFO wallet transaction queue. Exactly one task runs at a time, a rejected or
 * failed task never blocks later work, and disposing or replacing the provider
 * rejects everything still queued. In-flight work is allowed to settle against
 * the provider it started with.
 */
export class SerializedTransactionExecutor {
  private provider: WalletProvider;
  private readonly queue: QueueEntry[] = [];
  private running = false;
  private disposed = false;

  constructor(provider: WalletProvider) {
    this.provider = provider;
  }

  enqueue<T>(task: Task<T>): Promise<T> {
    if (this.disposed) return Promise.reject(new WalletAbortError());
    return new Promise<T>((resolve, reject) => {
      this.queue.push({
        task: task as Task<unknown>,
        resolve: resolve as (value: unknown) => void,
        reject,
      });
      void this.pump();
    });
  }

  setProvider(provider: WalletProvider): void {
    this.provider = provider;
    this.rejectQueued();
  }

  /**
   * Rejects everything still queued without disposing the executor or
   * disturbing the single in-flight task. The boundary survives, so work
   * enqueued afterwards still waits for any current task to settle.
   */
  cancelQueued(): void {
    this.rejectQueued();
  }

  dispose(): void {
    this.disposed = true;
    this.rejectQueued();
  }

  private rejectQueued(): void {
    while (this.queue.length > 0) {
      this.queue.shift()?.reject(new WalletAbortError());
    }
  }

  private async pump(): Promise<void> {
    if (this.running) return;
    this.running = true;
    try {
      for (;;) {
        const entry = this.queue.shift();
        if (entry === undefined) break;
        const provider = this.provider;
        try {
          entry.resolve(await entry.task(provider));
        } catch (error) {
          entry.reject(error);
        }
      }
    } finally {
      this.running = false;
    }
  }
}
