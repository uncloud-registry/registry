#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT/dashboard"

say() { printf '\n== %s ==\n' "$*"; }

say "npm ci"
npm ci

say "check:api"
npm run check:api

say "frontend unit tests"
npm test

say "frontend lint"
npm run lint

say "frontend typecheck"
npm run typecheck

say "deterministic embedded build and freshness"
npm run build:embedded
npm run check:embedded

say "checked-in embedded dashboard freshness"
git diff --exit-code -- ../internal/controlplane/dashboard_dist

say "ordinary Playwright"
npm run test:e2e

cd "$REPO_ROOT"
say "generated-client HTTP conformance"
RUN_TS_HTTP_CONFORMANCE=1 go test ./internal/controlplane -run '^TestGeneratedFetchClientAgainstRealHTTPServer$' -count=1

say "production Playwright journey"
RUN_PRODUCTION_PLAYWRIGHT=1 go test ./cmd/controlplane -run '^TestProductionPlaywrightFullJourney$' -count=1
