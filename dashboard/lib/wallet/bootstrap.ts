import { getDefaultWalletProvider, setDefaultWalletProvider } from "../stores/wallet";
import { createInjectedWalletProvider, createProviderDiscovery } from "./injected";
import type { WalletProvider } from "./types";

let discovery: ReturnType<typeof createProviderDiscovery> | null = null;

/**
 * The single wiring point between EIP-6963/EIP-1193 discovery and the wallet
 * store. Screens call this to obtain a provider; ethers stays confined to
 * `injected.ts`. A provider installed once (or by a test) is reused.
 */
export function discoverDefaultWalletProvider(): WalletProvider | null {
  const existing = getDefaultWalletProvider();
  if (existing !== null) return existing;
  if (discovery === null) discovery = createProviderDiscovery();
  const detail = discovery.providers()[0];
  if (detail === undefined) return null;
  const provider = createInjectedWalletProvider(detail);
  setDefaultWalletProvider(provider);
  return provider;
}
