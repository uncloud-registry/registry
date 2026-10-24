import { describe, expect, it, vi } from "vitest";
import { fundRegistry } from "../lib/funding";
import type { FundInstruction, FundSender } from "../lib/funding";
import type { WalletSendResult } from "../lib/wallet/types";

const TOKEN = "0xdbf3ea6f5bee45c02255b2c26a16f300502f68da";
const FUNDING = "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd";

const receipt = (hash: string): WalletSendResult => ({
  hash,
  receipt: { hash, status: "success", blockNumber: 1 },
});

function instruction(overrides: Partial<FundInstruction> = {}): FundInstruction {
  return {
    tokenAddress: TOKEN,
    fundingAddress: FUNDING,
    bzzAmount: "3400000000000000000000",
    nativeAmount: "4200000000000000",
    chainId: 100n,
    ...overrides,
  };
}

describe("fundRegistry", () => {
  it("sends BZZ first, then native, in serialized order", async () => {
    const order: string[] = [];
    const sender: FundSender = {
      sendToken: vi.fn(async () => {
        order.push("bzz");
        return receipt("0xbzz");
      }),
      sendNative: vi.fn(async () => {
        order.push("native");
        return receipt("0xnat");
      }),
    };

    const result = await fundRegistry(sender, instruction());

    expect(order).toEqual(["bzz", "native"]);
    expect(sender.sendToken).toHaveBeenCalledWith({
      token: TOKEN,
      to: FUNDING,
      amount: "3400000000000000000000",
      chainId: 100n,
    });
    expect(sender.sendNative).toHaveBeenCalledWith({
      to: FUNDING,
      amount: "4200000000000000",
      chainId: 100n,
    });
    expect(result.bzz.hash).toBe("0xbzz");
    expect(result.native.hash).toBe("0xnat");
  });

  it("waits for the BZZ send before starting native", async () => {
    let resolveBzz!: (value: WalletSendResult) => void;
    const native = vi.fn(async () => receipt("0xnat"));
    const sender: FundSender = {
      sendToken: vi.fn(
        () => new Promise<WalletSendResult>((resolve) => (resolveBzz = resolve)),
      ),
      sendNative: native,
    };

    const pending = fundRegistry(sender, instruction());
    expect(native).not.toHaveBeenCalled();
    resolveBzz(receipt("0xbzz"));
    await pending;
    expect(native).toHaveBeenCalledTimes(1);
  });

  it("does not send native when the BZZ send fails", async () => {
    const sender: FundSender = {
      sendToken: vi.fn(async () => {
        throw new Error("rejected");
      }),
      sendNative: vi.fn(async () => receipt("0xnat")),
    };

    await expect(fundRegistry(sender, instruction())).rejects.toThrow("rejected");
    expect(sender.sendNative).not.toHaveBeenCalled();
  });
});
