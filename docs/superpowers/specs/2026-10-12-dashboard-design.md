# Subsystem 5: Dashboard (Next.js app)

Status: approved for contract-first parallel implementation on 2026-10-17. Calls the API in subsystem 4. Layouts follow the approved mockups in
`.superpowers/brainstorm/` (gitignored): dashboard layout C, funding flow A, roles A, invite flow.

Implementation plan: `docs/superpowers/plans/2026-10-17-phase-5-dashboard.md`. Phase 5 Tasks 5.0
through 5.7 consume `api/openapi-v1.json` and canonical fixtures after Phase 4.0a; they do not wait
for the server implementation. Final integration and old-UI removal wait for Phase 4.9.

## Goal

Replace the server-rendered control plane UI (`internal/controlplane/ui.go`, 1,240 lines, Go
templates) with a single-page app: sign in, create and fund a registry, see storage health and top
up, manage repositories, members and invites.

## Non-goals

- Swarm ID login, wallet login, social login. Email and password stay.
- A WalletConnect modal (the wallet layer is an interface; only injected wallets are built).
- Any storage logic in the browser. The browser signs and sends two token transfers and reads
  state; the server buys batches and stamps.

## Stack (matches Mendikot, `~/dev/mendikot/ui`)

Next.js 16.2 with `output: "export"` in production (static files), React 19, Tailwind 4, zustand 5,
ethers 6, TypeScript 5. Tests with `tsx --test` on `lib/*.test.mjs`; `playwright` for e2e. The
control plane serves the exported files and the API from one origin, so the session cookie and CSRF
token need no cross-origin handling.

Reuse from Mendikot, as patterns rather than copied code, because that app is a game:
- `lib/runtimeConfig.ts` style validated config. Here the values come from `GET /api/v1/chain` at
  load, not build-time env, because testnet and mainnet differ per deployment.
- `lib/transactionExecutor.ts` (`SerializedTransactionExecutor`): one wallet transaction at a time.
- `lib/apiClient.ts` and the store layout in `lib/stores.ts`.
- Not reusable: `lib/walletService.ts` generates a client-side wallet and backs it up to a server.
  I found no injected-wallet (EIP-1193 or EIP-6963) code in its exports. That layer is new here.

## Wallet layer

```ts
interface WalletProvider {
  id: string; name: string;
  connect(): Promise<{ address: string; chainId: bigint }>;
  switchChain(chainId: bigint): Promise<void>;
  sendToken(token: string, to: string, amount: bigint): Promise<TxHandle>;
  sendNative(to: string, amount: bigint): Promise<TxHandle>;
  onChange(cb: (s: WalletState) => void): () => void;
}
```

- First implementation: injected providers, discovered via EIP-6963 events, with `window.ethereum`
  as a fallback, wrapped in an ethers `BrowserProvider`. A WalletConnect implementation can be
  added later without changing screens.
- The screens never import ethers directly; they use the interface and a `useWallet()` store.
- Wrong network: the Fund step is disabled with a "Switch to {chain}" button (`switchChain`).
- The browser's view of balances is advisory. The server confirms funds on chain before buying.
- Rejected or failed wallet transactions surface as retryable errors; the user can resend. A user
  who sends from the wrong address still funds the key correctly, since only the recipient matters.

## Routes (static export, client-side routing)

| Route | Screen |
|---|---|
| `/login`, `/register` | Email and password (existing endpoints) |
| `/registries` | List of the user's registries with state badges, "New registry" |
| `/registries/new` | Wizard: Name, Storage, Fund, Buy stamp (funding flow A) |
| `/registries/[id]/repositories` | Repositories tab (default) |
| `/registries/[id]/members` | Members tab, invite form |
| `/registries/[id]/storage` | Storage tab, top-up |
| `/registries/[id]/settings` | Anonymous pull, redundancy (read only after creation), danger zone |
| `/accept` | Invite accept page (token in query string) |

Static export and dynamic IDs: `[id]` routes cannot be pre-rendered per registry. Use one shell
page and read the ID client-side from the URL (query string or a catch-all fallback served by the
control plane). The exported dashboard contains one shell entry; the control plane serves that
entry for known client-side dashboard paths, and the shell parses the pathname. Direct navigation
therefore keeps the human-readable routes above without asking Next.js to pre-render registry IDs.

## Screens

- **Banner (all registry tabs):** the worst stamp by time to expiry or utilization, with a Top up
  action. Thresholds come from the server (`status: expiring`), not hard-coded in the UI.
- **Repositories:** table of repo, stamp (own with days left, or management), tag count, last
  push; "New repository" opens a dialog (name; use management stamp or buy its own, which starts
  a second quote and fund cycle). Data from the repo index through the control plane.
- **Storage:** one row per stamp with a utilization bar, "N% of X GB", and expiry; "Top up" opens
  the quote for N more days and the same fund-and-confirm steps as the wizard. Utilization is the
  conservative fullest-bucket figure, labelled as such.
- **Members:** table with role, status (owner, active, invited with days left, delivery failed),
  Edit and Resend actions; invite dialog with email and a four-role picker.
- **Wizard:** Name, Storage (size and duration presets plus the redundancy choice, with an itemised
  quote that refreshes and a visible "valid for" countdown), Fund (connect, network check, two
  sends), Buy stamp (progress list driven by the lifecycle state; safe to leave and resume).
- **Custody note:** shown on the Fund step and in Settings, using the wording in the subsystem 4
  spec.

## State and data fetching

- zustand stores: `session`, `wallet`, `registry` (current registry and its lifecycle state).
- Server state by simple fetch with polling where a lifecycle is in progress (every 3 to 5 seconds
  on the wizard progress screen and while a top-up is pending). No SSE in v1. Mendikot uses SSE, but
  the control plane has no event channel and adding one is not needed for these flows.
- All amounts are `bigint` in base units and formatted only at the edge. Quote fields arrive as
  decimal strings from the API (JSON numbers cannot hold token amounts).
- Optimistic UI only for role edits. Everything that moves money waits for the server.

## Security and conventions

- Same-origin cookie session, CSRF token header on every state-changing request (scheme chosen in
  subsystem 4's plan). The client never stores the registry key or any secret; it never sees one.
- No token or invite link in the URL after load: the accept page reads the token from the query
  string, posts it, then replaces the URL.
- Content security policy and no inline scripts, since the static files are served by the control
  plane. Rendering email addresses and repo names goes through React escaping only.
- Accessibility basics: keyboard reachable dialogs, focus return, status text not conveyed by
  colour alone (the mockups use colour plus text for expiry state).

## Delivery

- The exported files are embedded in the control plane binary. This preserves one deployable
  artifact and lockstep releases. The Docker build gets a pinned Node build stage; the repo has none
  today.
- The old Go templates and their handlers (`ui.go` and the `/ui/*` routes) are removed once the
  SPA covers login, registries, settings, invites and accept. Their tests (`ui_provisioning_test.go`
  and others) move to API-level tests. Until then, both can run side by side on different paths.

## Testing

- Unit (`tsx --test`): quote formatting and bigint math, wallet store transitions with a fake
  provider, lifecycle-to-progress mapping, role-to-permission helpers, API client error mapping.
- Component and e2e (Playwright): login, create registry with a mocked wallet provider and a
  stubbed API, invite and accept, top-up, role edit, wrong-network block, quote expiry.
- One manual run against Sepolia with a real injected wallet before the first release (the same
  spike that validates the gateway). Browser wallets are not scriptable in CI here.

## Resolved implementation decisions

1. Static dynamic routes use one exported shell served as the fallback for the known dashboard
   route namespace. The client parses registry ID and tab from `window.location.pathname`.
2. Mendikot is a pattern reference only. No Phase 5 task depends on copying its source or its game
   assumptions.
3. Dashboard files are embedded in the control-plane binary after the production build.
4. The injected-provider unit suite uses a provider-agnostic fake. MetaMask and Rabby are the manual
   Phase 6 browsers; no browser wallet is automated with stored credentials.
5. Empty, loading, retryable error, terminal error, wrong-network, quote-expired and no-wallet
   states are first-class acceptance cases in Task 5.7, not a post-build polish pass.
