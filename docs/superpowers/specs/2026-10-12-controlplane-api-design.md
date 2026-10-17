# Subsystem 4: Control plane API (registries, funding, batches, roles, invites)

Status: approved for implementation on 2026-10-17. Depends on subsystems 1 to 3. UI behaviour follows the approved mockups
(`.superpowers/brainstorm/`, gitignored): dashboard layout C, funding flow A (presets), roles A.

Implementation plan: `docs/superpowers/plans/2026-10-17-phase-4-control-plane.md`.

Live Sepolia, funded Bee, deployment and spending checks are Phase 6 work. Phase 4 uses pinned
contract ABIs, scripted JSON-RPC, a simulated backend and a local Bee-compatible chunk HTTP
harness. None of those local tests are evidence of real postage economics, propagation or routing.

## Goal

Let a user create a registry, fund its key from their own wallet, have the control plane buy the
batches with that key, manage roles and invites, and see storage health. The operator never pays
for storage. Existing email and password login stays.

## Non-goals

- Swarm ID login or wallet-based login (deferred; email login stays).
- Per-repository permission overrides (roles are per registry only).
- The Next.js app (subsystem 5). This spec defines the API it calls.

## What exists today (this repo)

- `Service.CreateRegistry` (`internal/controlplane/service.go:179`) generates a secp256k1 key,
  encrypts it into the store, creates the owner membership and two outbox jobs (auth and stamp
  policy publication), and returns state `provisioning`. `Registry` has `DefaultStampBatchID`,
  `AnonymousPull` and `ProvisioningState` (`store.go:199`).
- `Membership` has `Role`, `CanPull`, `CanPush` (`store.go:218`). Invites carry `canPull` and
  `canPush`, role always `member`.
- No SMTP code. Invite links are shown once and shared by hand.
- Mendikot has a reusable sender: `backend/pkg/api/smtp_sender.go` (STARTTLS mandatory, TLS 1.2
  minimum, PlainAuth, context-bounded dialing, no secret logging) configured by `SMTP_HOST`,
  `SMTP_PORT`, `SMTP_USER`, `SMTP_FROM`, `SMTP_PASS` or `SMTP_PASS_FILE`.

## Registry lifecycle (state machine)

`provisioning` is replaced by explicit steps, since creation now waits on the user's money:

`created -> awaiting_funds -> funded -> buying -> publishing -> ready`, and `failed` (with a reason
and a retry action) from any step after `created`.

1. `created`: the key exists, nothing is published. The API returns the registry key address and the
   quote (below). No outbox jobs are queued yet (today they are queued at creation; that moves).
2. `awaiting_funds`: the control plane watches the key's BZZ and ETH balances.
3. `funded`: balances cover the quote. Moves on immediately.
4. `buying`: approve and `createBatch` for the management stamp (immutable, owner = registry key).
5. `publishing`: records the batch in the stamper (subsystem 2), then publishes the auth policy,
   stamp policy and repo index feeds (subsystem 3), stamped from the management batch.
6. `ready`.

Each step is persisted before it runs and is idempotent on retry. The buy step records the
signed raw transaction, transaction hash and nonce before broadcast. A retry rebroadcasts the
identical transaction and checks its receipt, so a crash never allocates a second nonce or buys
twice.

The existing encrypted feed-owner key is also the registry wallet and postage-batch owner. Phase 4
does not introduce a second private key.

## Chain access

- Config served to the UI (`GET /api/v1/chain`): chain ID, chain name, RPC URL for read calls,
  BZZ token address, postage stamp contract address, explorer URL. Set per deployment.
- Server-side chain client uses go-ethereum (already a dependency, `ethcrypto`) for balance reads,
  receipts and contract calls. Bee's `postagecontract` package is tied to a node's transaction
  service, so we port its call shapes rather than import it:
  - `approve(postageStampContract, totalAmount)` on the BZZ token.
  - `createBatch(owner, initialBalance, depth, bucketDepth=16, nonce, immutable)`.
  - `topUp(batchId, topUpAmount)`.
  - Reads: `lastPrice`, `minimumValidityBlocks` (as used in Bee's `getMinInitialBalance`).
- The batch ID comes from the `BatchCreated` event in the receipt. We never compute it ourselves.

## Quote (what the funding screen shows)

Inputs: size preset, duration preset, redundancy level (NONE or MEDIUM for v1).

- `depth`: smallest depth whose usable capacity covers the size, using the conservative capacity
  rule from subsystem 2 (fullest-bucket utilization, not 2^depth) and the redundancy overhead.
  The capacity rule needs a number the plan must fix: usable chunks per depth as a fraction of
  2^depth. It is not 100%, because buckets fill unevenly. I have not computed that fraction here.
- `initialBalance` (per chunk) = `lastPrice * blocksForDuration`, and must be strictly greater than
  the contract minimum (`lastPrice * minimumValidityBlocks`), matching Bee v2.8.2's create-batch
  guard. `blocksForDuration = ceil(seconds / configuredBlockTime)`.
- `totalBZZ = initialBalance * 2^depth`. Gas: two transactions (approve and createBatch); estimate
  with `eth_estimateGas` and a margin, quoted in the chain's native token.
- The quote is valid for a short window, since `lastPrice` changes. The server recomputes before
  buying and uses what the contract requires at that moment.
- Overfunding stays on the key and is shown to the user. Underfunding keeps the registry in
  `awaiting_funds` and the UI shows how much more is needed. The control plane never spends a
  registry key's funds on anything but its own batches.

## Custody statement (also shown in the UI)

The registry key is held by the control plane. Funds sent to it are spent only on batches whose owner
is that key. A balance sitting on the key between funding and buying, and any leftover gas, can in
principle be moved by whoever controls the control plane. The buy happens as soon as balances
suffice, so the window is short. There is no withdraw button for leftovers in v1.

## Storage endpoints

- `GET /api/v1/registries/{id}/stamps`: per batch: id, label (management or repo name), depth,
  utilization (subsystem 2), remaining balance, estimated expiry time, status (`active`,
  `expiring` below a configured threshold, `expired`).
- Expiry estimate = `remainingBalance / lastPrice * blockTime` from now. It moves with the network
  price, so the UI says "about" and the API returns the inputs.
- `GET /api/v1/registries/{id}/stamps/{batch}/topup-quote?days=N`: BZZ and gas for N more days.
- `POST /api/v1/registries/{id}/stamps/{batch}/topup`: after the key is funded, runs approve and
  `topUp`. Same persistence and idempotence rules as the buy step.
- `POST /api/v1/registries/{id}/repos`: create a repository, optionally with its own stamp (a
  second quote, funding and buy cycle on the same key). Without a stamp it uses the management
  stamp. The repo index (subsystem 3) records which.
- Dilute is not offered in v1. A user who needs more capacity buys another batch.

## Roles

Four roles per registry: `admin`, `maintainer`, `writer`, `reader`.

| Role | Pull | Push | Create repo | Invite and roles | Fund and top up |
|---|---|---|---|---|---|
| admin | yes | yes | yes | yes | yes |
| maintainer | yes | yes | yes | no | no |
| writer | yes | yes (existing repos) | no | no | no |
| reader | yes | no | no | no | no |

- The owner is the first admin and cannot be demoted or removed. An admin cannot demote the owner.
- The role is the source of truth in the database. Registry tokens use the stable `user:<id>`
  subject. The signed auth and stamp policy documents list those user subjects according to their
  current role and are republished on every membership or role change through the existing durable
  single-writer publication path.
- The existing `can_pull` and `can_push` columns map to roles for migration. `Create repo` is new
  and has no equivalent today.
- A policy publish failure leaves the database role changed and the policy stale. The UI shows
  the registry as "policy update pending" and a retry runs automatically. Pushes and pulls are
  judged against the published policy, so a revoked user can still act until it lands.

## Invites and email

- `POST /api/v1/registries/{id}/invites` with `{email, role}`: creates the invite and sends the
  email. The one-time token is no longer returned in the response; it exists only in the email and
  in the stored digest.
- Token rules stay as they are today: stored only as a SHA-256 digest, 7-day default expiry, 30-day
  cap, accepting account's email must match the invite.
- Email body: inviter, registry host, role in plain words, an "Open registry" link
  (`{external_url}/accept?token=...`), expiry and the sentence that the link only works for that
  address. No password or secret is ever mailed.
- `POST .../invites/{id}/resend` issues a fresh token, invalidating the previous one.
- Sender: port Mendikot's STARTTLS sender behind an interface
  (`InviteMailer.SendInvite(ctx, InviteMail)`), same env names, same fail-closed config check.
  If SMTP is not configured, the invite is still created and the API response includes the link
  (the current behaviour), with a `delivery: "manual"` flag so the UI says so.
- Delivery failure is not silent: the invite is stored with `delivery_status` (`sent`, `failed`,
  `manual`) and the Members tab shows it with a Resend action.

## Auth and API conventions

- Dashboard API under `/api/v1` with the existing session cookie. CSRF protection on state
  changes uses the existing session-bound CSRF claim and `X-CSRF-Token` header. A session bootstrap
  endpoint returns the current public user and CSRF token to the same-origin SPA.
- The registry-to-controlplane internal API (`/internal/v1`, subsystem 2) stays on its own
  credential and is never served on the public listener.
- Authorization checks run server-side per endpoint against the role table above.

## Failure handling

- Chain RPC down: balance and quote endpoints return a clear `chain_unavailable`; no state moves.
- Buy transaction reverts or runs out of gas: registry moves to `failed` with the revert reason and
  a retry action. Funds stay on the key.
- Receipt never arrives: a timeout leaves the step `buying` with the recorded transaction hash; the
  reconciler checks the hash on the next pass instead of sending a new transaction.
- Wrong network in the browser: the UI blocks the send step; the server only trusts on-chain
  balances, never the browser's claim.

## Testing

- State machine: every step, crash between steps, double-run of each step, failure and retry.
- Chain client against a local dev chain or recorded responses; the real Sepolia run is the spike
  and the integration test, not unit tests.
- Role matrix: each endpoint against each role, owner protection, policy derivation from roles.
- Invites: email match, expiry, resend invalidates the old token, delivery status transitions, a
  mailer test double and a TLS-required check mirroring Mendikot's tests.
- Quote: depth and balance math against hand-computed cases, minimum-validity floor, stale quote.

## Resolved implementation decisions

1. The pinned postage ABI exposes `batches(bytes32)`, returning owner, depth, bucket depth,
   immutable flag, normalised balance and last-updated block. Remaining balance is calculated from
   that result, current block and current price using Bee's event-state arithmetic.
2. Gas is estimated separately for approve and create/top-up, then a configured basis-point margin
   is applied. The estimate and margin are returned separately. Real-network adequacy is a Phase 6
   acceptance check.
3. Block time is required deployment configuration in seconds; it is never inferred from a chain
   name or compiled as a network constant.
4. One durable chain operation may be active per registry. Its nonce and signed raw transaction are
   persisted before broadcast, serializing buys and top-ups and making retries byte-identical.
5. Phase 4 performs no live Sepolia probe. Contract-address and RPC compatibility, real gas margins,
   funded purchase/top-up and receipt behavior are verified in Phase 6 with explicit approval.
