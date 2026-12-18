# Dashboard redesign and postage gas evidence

Date: 2026-12-18 (Asia/Kolkata)

Covers the dashboard redesign (plan
`docs/superpowers/plans/2026-12-17-dashboard-redesign.md`, spec
`docs/superpowers/specs/2026-12-17-dashboard-redesign-design.md`) and the
postage gas fix it uncovered: `createBatch` and `topUp` gas is estimated after
the BZZ approval instead of using a fixed limit. Contract changes are listed in
`docs/compatibility.md` under 1.1.0.

## Commands and results

Run on the merged tree:

| Gate | Result |
|---|---|
| `gofmt -l internal cmd`, `go vet ./...` | clean |
| `go test ./... -count=1` | all packages ok |
| `cd dashboard && npm run check:api && npm run typecheck && npm run lint` | passed |
| `cd dashboard && npm test` | 430 passed, 2 skipped |
| `cd dashboard && npm run build:embedded && npm run check:embedded` | export matches the embedded tree |
| `cd dashboard && npx playwright test` (mocked suite) | 78 passed, 1 skipped (the live-only production spec) |
| `RUN_PRODUCTION_PLAYWRIGHT=1 go test ./cmd/controlplane -run TestProductionPlaywrightFullJourney -count=1` | 10/10 runs on the redesign, 3/3 with the gas fix merged |

The production gate failed on every run of the previous `main` (5/5, at the
repository table). It now asserts native funding equal to each server quote's
`nativeGasCost` rather than a pinned amount, ignores responses to requests the
browser aborted, and reloads the members page until a newly joined member's
policy publication settles before changing their role.

## Live testbed run

Local testbed (`scripts/e2e/testbed.sh`: localchain, bootnode plus 3 Bee nodes,
control plane, registry, Caddy), built from the merged code:

1. A throwaway user created registry `p2full` through the dashboard: Name (live
   host preview `p2full.localhost`), Storage (live quote), Create, Fund.
2. `testbed.sh fund <registry funding address> 1 20` funded the registry key.
   The registry went `awaiting_funds` → `publishing` → `ready` in about four
   minutes with no manual step.
3. The `createBatch` transaction succeeded (receipt status 1) with a gas limit
   of 487,397 (estimate plus margin) and 381,570 gas used.
4. `docker login p2full.localhost` and
   `docker push p2full.localhost/org/app:latest` succeeded.
5. The repositories list showed `org/app`, 1 tag, the real push time and
   "about 31 days left"; the repository page showed the tag, digest, size
   (16.8 MB), "Last push" at the push time, and the pull/login/push commands.

Before the gas fix, the same flow failed: registry `p2demo`'s `createBatch` was
sent with the fixed 400,000 limit and reverted out of gas (gas used 400,000;
`eth_estimateGas` for the same call returned 406,164).

## Screenshots

`dashboard/e2e/screenshots.spec.ts` captures the registries home, the setup
wizard and a repository page at 1440, 1024 and 768 px into
`docs/evidence/screenshots/dashboard-{registries,wizard,repository}-{1440,1024,768}.png`.
It runs on a fixed clock (the wizard quote reads "Valid for 15:00"), checks for
horizontal overflow, and scans each capture's DOM for secrets before saving.

## Known limitation

When the server refuses a role change because the member's policy is still
being published, the members page neither retries nor refreshes; the row keeps
the old role with "Policy update pending" until the user reloads and tries
again.
