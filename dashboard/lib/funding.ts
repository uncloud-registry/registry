import type { WalletSendResult } from "./wallet/types";
import type { WalletSendNativeRequest, WalletSendTokenRequest } from "./stores/wallet";

/**
 * The wallet-send boundary the funding flow depends on. Screens never touch a
 * provider or ethers; they hand this abstraction to the orchestration
 * primitive, which the wallet store satisfies with its serialized executor.
 */
export interface FundSender {
  sendToken(request: WalletSendTokenRequest): Promise<WalletSendResult>;
  sendNative(request: WalletSendNativeRequest): Promise<WalletSendResult>;
}

export interface FundInstruction {
  readonly tokenAddress: string;
  readonly fundingAddress: string;
  /** Canonical base-unit decimal string (BZZ). */
  readonly bzzAmount: string;
  /** Canonical base-unit decimal string (native). */
  readonly nativeAmount: string;
  readonly chainId: bigint;
}

export interface FundResult {
  readonly bzz: WalletSendResult;
  readonly native: WalletSendResult;
}

/**
 * Sends BZZ first, then native, strictly in serialized order. Each send is
 * awaited to completion before the next starts, and both are dispatched
 * through the caller's `FundSender` so a single wallet-store executor can
 * still serialize them against any other in-flight transaction.
 *
 * Receipts here are advisory: the server confirms funds on chain before
 * buying, so callers must poll the registry lifecycle for authority and never
 * infer funding success from these results.
 */
export async function fundRegistry(
  sender: FundSender,
  instruction: FundInstruction,
): Promise<FundResult> {
  const bzz = await sender.sendToken({
    token: instruction.tokenAddress,
    to: instruction.fundingAddress,
    amount: instruction.bzzAmount,
    chainId: instruction.chainId,
  });
  const native = await sender.sendNative({
    to: instruction.fundingAddress,
    amount: instruction.nativeAmount,
    chainId: instruction.chainId,
  });
  return { bzz, native };
}
