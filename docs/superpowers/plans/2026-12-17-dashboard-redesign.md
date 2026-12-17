# Dashboard Redesign Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship the approved dark dashboard, repository tags page, and Name → Storage → Fund → Activate wizard, while reporting real repository push times and exposing naming configuration for the live preview.

**Architecture:**
- The Go API reads committed feed-signer operations for repository timestamps and serves authenticated registry naming configuration. OpenAPI 1.1.0, fixtures, contract tests, and the generated client move together.
- The existing client router and session boundary remain in `app/page.tsx`. An app shell wraps authenticated registry screens; auth, accept-invite, and wizard remain outside it.
- Tokens and reset stay global. Each component owns a CSS Module. Existing wallet, funding, activation, and dialog behavior remain intact.

**Tech Stack:** Go 1.27, SQLite, OpenAPI 3.1 JSON, Next.js 16 static export, React, TypeScript, Vitest 4/jsdom, Playwright. No new runtime or dev dependencies.

**Spec:** `docs/superpowers/specs/2026-12-17-dashboard-redesign-design.md` Parts 3–4, Delivery M3–M5 and Testing; Parts 1–2 are complete in `docs/superpowers/plans/2026-12-17-registry-naming-and-api-1.1.md`. Visual choices: `.superpowers/mockups/layout.html` option A, `repo-page.html` option B, `create-flow.html` option A.

## Global Constraints

- **Contract:** `/api/v1` remains `1.1.0` and is amended in place. Update handler, `api/openapi-v1.json`, fixture, contract manifest/test, generated `dashboard/lib/api/types.ts`, and client/mock in the same API task. Append a line under 1.1.0 in `docs/compatibility.md`.
- **Colour:** dark only. Existing palette: canvas `#0a0d13`, surface `#141a24`, raised surface `#1b2431`, border `#33415a`, strong border `#55688a`, text `#eef2f8`, muted text `#b7c2d4`, focus `#8ad4ff`, accent `#7cb0ff`, accent strong `#a9c8ff`, accent text `#04121f`, success `#5be08a`, warning `#ffcf5c`, danger `#ff8a8a`, info `#9cc8ff`. Keep existing semantic surfaces `#0d2717`, `#2b2107`, `#2c1113`, `#10202e`. Panel and table row levels use surface and raised surface. Text contrast ≥ 4.5:1.
- **Spacing/type:** 4px scale `4, 8, 12, 16, 24, 32, 48`; system UI and system monospace; sizes `12, 13, 14` (body), `16, 20, 24` (page title) with fixed line heights. Controls are 32px compact or 40px default, including command boxes.
- **Layout:** top bar 56px, sidebar 232px, content maximum 1200px with 24px gutters; sidebar collapses behind a menu button below 900px. Maintain 320px CSS viewport reflow and visible focus rings. Keep the skip link.
- **Components:** `components/<area>/<Name>.tsx` beside `<Name>.module.css`; inline SVG copy, check, chevron, external, menu, alert, spinner. Keep Dialog's focus trap unchanged. End state of `app/globals.css`: tokens, reset, global focus/skip-link rules only.
- **Routing/security:** Preserve `app/page.tsx` bootstrap, protected-route gating, `safeReturnPath`, invite token capture and URL redaction before effects, popstate handling, serial auth transitions, and logout uncertainty semantics. Add the repository route to both protected kinds and `registryIdForRoute`. Repo names may contain `/`; the browser path and tags API preserve unescaped slashes.
- **Verification after each task:** `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`; Go tasks additionally `go test ./internal/controlplane/... -count=1`. Existing Vitest and Playwright tests retain their guarantees. Keep equivalent `data-testid`s; update a test in the same task when its interaction changes.
- **Controller (outside sandbox):** Run `cd dashboard && npm run build:embedded`, `npm run check:embedded`, and `npx playwright test` at each reviewable milestone requiring a browser or Next build. Implementers' sandbox cannot run Next build, Playwright browsers, Docker, or git commits. Controller runs each listed commit step after review. `scripts/postprocess-export.mjs` extracts inline script/style; `scripts/sync-embedded.mjs` rejects remaining inline content and non-root asset references, then checks exact source/embedded digest.
- **Embedded export per task:** every task that changes `dashboard/` source ends with the Controller running `npm run build:embedded && npm run check:embedded` and adding `internal/controlplane/dashboard_dist` to that task's commit, so every commit on the branch serves the UI it contains. Playwright rewrites `docs/evidence/screenshots/*.png`; restore them (`git checkout -- docs/evidence/screenshots`) in every task except Task 13.
- **Testbed safety:** never run `testbed.sh down` (or `down -v`): the user's testbed holds live registries. To run branch code on it, copy the main checkout's `.testbed/` into the worktree first (it holds the master key that decrypts stored feed keys), then `bash scripts/e2e/testbed.sh up --build` from the worktree; only controlplane/registry/caddy are rebuilt.

---

### Task 1: Real repository last-push time (B1)

**Files:** Modify `internal/controlplane/feed_signer_store.go`, `internal/controlplane/api_v1.go`, `internal/controlplane/feed_signer_store_test.go`, `internal/controlplane/repository_tags_test.go`, `internal/controlplane/api_v1_test.go`, `internal/controlplane/openapi_contract_test.go`, `api/openapi-v1.json`, generated `dashboard/lib/api/types.ts`; inspect `internal/controlplane/feed_signer.go`, `internal/controlplane/repo_index.go`, `internal/publish/commit.go`. Timestamp field shapes stay unchanged: `Repository.lastPushAt` and `TagPage.repoUpdatedAt` are already nullable `date-time`. Declare 503 for `listRepositories` because a signer-store read can fail and the existing handler currently maps that failure to 404.

**Interfaces:** Consumes `feed_signer_operations(registry_id, topic, state, updated_at)` and `spec.RepoIndexEntry.StateFeed`; produces `(*Store).LastRepoPushTimes(ctx context.Context, registryID int64) (map[string]time.Time, error)` keyed by canonical feed topic.

- [ ] **Step 1: Add real SQLite tests.** Create a registry and rows through the existing store test helpers. Insert two `succeeded` operations on the same repo state feed with distinct nanosecond `updated_at` values, one `pending` newer row, and a `succeeded` row for a different registry. Assert the map contains only the maximum succeeded time for the requested registry, UTC at nanosecond precision. Add service tests with a state document whose `UpdatedAt` is deliberately different; assert list and tags use the operation time, and a dedicated repo without an operation yields JSON `null` even if it has tags. Retain tag count and pagination assertions.

```go
times, err := store.LastRepoPushTimes(ctx, registryID)
if err != nil { t.Fatal(err) }
if got := times[repoStateFeed]; !got.Equal(secondCommittedAt.UTC()) {
  t.Fatalf("last push = %s, want %s", got, secondCommittedAt.UTC())
}
if _, ok := times[otherRegistryFeed]; ok { t.Fatal("cross-registry signer operation leaked") }
```
- [ ] **Step 2: Confirm red.** Run `go test ./internal/controlplane/... -run 'TestLastRepoPushTimes|TestListRepositories|TestListRepositoryTags' -count=1`; expect missing helper or timestamp assertion failure.
- [ ] **Step 3: Implement query and service use.** Add this query to `feed_signer_store.go` (use its existing `nanosToTime` converter):

```go
rows, err := s.DB.QueryContext(ctx, `SELECT topic, MAX(updated_at)
  FROM feed_signer_operations
  WHERE registry_id = ? AND state = 'succeeded'
  GROUP BY topic`, registryID)
if err != nil { return nil, err }
defer rows.Close()
times := make(map[string]time.Time)
for rows.Next() {
  var topic string
  var ns int64
  if err := rows.Scan(&topic, &ns); err != nil { return nil, err }
  times[topic] = nanosToTime(ns).UTC()
}
return times, rows.Err()
```

  Verify the stored `topic` is exactly `entry.StateFeed`'s canonical `feed://<owner>/<topic>` spelling; the active table's identity constraints require canonical topics, so compare directly. If an actual test row proves a different stored form, normalize inside this helper and document the normalization. Call once per service request after authorization, then look up each entry's `StateFeed`. Do not parse or show `state.UpdatedAt`. Preserve state document reads for tags and tag counts. Map query failures to `ErrStorageUnavailable` and allow 503 in `handleV1ListRepositories`' `writeV1ServiceError` call.
- [ ] **Step 4: Green/contract.** Add 503 `ServiceUnavailable` response to OpenAPI `listRepositories` and contract endpoint matrix, run `cd dashboard && npm run generate:api && npm run check:api && npm run typecheck && npm run lint && npm test`; run `go test ./internal/controlplane/... -count=1`. Confirm timestamp field schemas unchanged and 503 is declared. Expected: PASS.
- [ ] **Step 5: Commit (Controller).** `git add internal/controlplane/feed_signer_store.go internal/controlplane/api_v1.go internal/controlplane/feed_signer_store_test.go internal/controlplane/repository_tags_test.go internal/controlplane/api_v1_test.go internal/controlplane/openapi_contract_test.go api/openapi-v1.json dashboard/lib/api/types.ts && git commit -m "fix(api): report committed repository push times"`

---

### Task 2: Authenticated registry-naming endpoint (B2)

**Files:** Modify `internal/controlplane/api_v1.go`, `internal/controlplane/api_v1_test.go`, `internal/controlplane/openapi_contract_test.go`, `api/openapi-v1.json`, `dashboard/lib/api/types.ts` (generated), `dashboard/lib/api/mock.ts`, `dashboard/lib/api/fixtures.ts`, `dashboard/tests/api-client.test.ts`, `dashboard/tests/mock.test.ts`, `docs/compatibility.md`; add `api/fixtures/registry-naming.json`; inspect `dashboard/scripts/generate-api.ts`.

**Interfaces:** Produces `GET /api/v1/registry-naming` (session required) and `RegistryNaming { registryDomain: string; ensSuffix: string | null }`, operation ID `getRegistryNaming`; consumes `Service.RegistryDomain`, `Service.ENSSuffix`. `ApiClient.call("getRegistryNaming")` has no path/body/query options.

- [ ] **Step 1: Add red handler/contract tests.** Test unauthenticated 401, configured suffix, empty suffix → `null`, and unavailable naming configuration → 503 `service_unavailable`. Add `RegistryNaming` fixture cases `withEns` and `withoutEns` to the contract fixture manifest and endpoint matrix. Assert exactly two response keys and no secret. Add client/mock test for `getRegistryNaming`.
- [ ] **Step 2: Confirm red.** `go test ./internal/controlplane -run 'Test.*RegistryNaming|TestOpenAPIV1Contract' -count=1`; `cd dashboard && npm test -- --run tests/api-client.test.ts tests/mock.test.ts`.
- [ ] **Step 3: Implement Go route and error.** In the top-level `/api/v1` switch beside `chain` and `quote`, require GET and call `handleV1RegistryNaming`. Handler calls `v1RequireUser`; if `s.Service.RegistryDomain == ""`, call `s.writeV1ServiceError(w, ErrStorageNotConfigured, http.StatusServiceUnavailable)`; otherwise write `{registryDomain, ensSuffix}` with `*string` or `nil`. Include 503 in error mapping, never pass only 404.

```go
func (s *HTTPServer) handleV1RegistryNaming(w http.ResponseWriter, r *http.Request) {
  if _, _, ok := s.v1RequireUser(w, r); !ok { return }
  if s.Service.RegistryDomain == "" {
    s.writeV1ServiceError(w, ErrStorageNotConfigured, http.StatusServiceUnavailable)
    return
  }
  var suffix *string
  if s.Service.ENSSuffix != "" { value := s.Service.ENSSuffix; suffix = &value }
  writeJSON(w, http.StatusOK, struct {
    RegistryDomain string `json:"registryDomain"`
    ENSSuffix *string `json:"ensSuffix"`
  }{s.Service.RegistryDomain, suffix})
}
```
- [ ] **Step 4: Update contract and client together.** Add path, response schema, 200/401/503 responses and fixture. Run `cd dashboard && npm run generate:api`; add a mock response using the validated fixture in `lib/api/mock.ts`. Append under compatibility 1.1.0: `GET /api/v1/registry-naming exposes authenticated host/ENS suffix preview configuration.`
- [ ] **Step 5: Green.** `go test ./internal/controlplane/... -count=1`; `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`. Expected: PASS.
- [ ] **Step 6: Commit (Controller).** `git add internal/controlplane/api_v1.go internal/controlplane/api_v1_test.go internal/controlplane/openapi_contract_test.go api/openapi-v1.json api/fixtures/registry-naming.json dashboard/lib/api/types.ts dashboard/lib/api/mock.ts dashboard/lib/api/fixtures.ts dashboard/tests/api-client.test.ts dashboard/tests/mock.test.ts docs/compatibility.md && git commit -m "feat(api): expose registry naming configuration"`

---

### Task 3: Foundations and core components (M3)

**Files:** Modify `dashboard/app/globals.css`, `dashboard/components/ui/Button.tsx`, `TextField.tsx`, `Dialog.tsx`, `Callout.tsx`, `EmptyState.tsx`, `ErrorState.tsx`, `ErrorSummary.tsx`, `LoadingState.tsx`, `LifecycleState.tsx`, `dashboard/vitest.config.ts`, `dashboard/tests/dialog.test.ts`, `dashboard/tests/contract.test.ts`; add paired `.module.css` files for those ten existing UI components; add `dashboard/components/ui/{Panel,Banner,DataTable,Badge,CapacityBar,DetailList,SegmentedControl,Stepper,CommandBox,Icon}.tsx` and paired `.module.css` files, plus `dashboard/tests/design-system.test.ts`.

**Interfaces:** `ButtonProps` preserves existing native button attributes and variants `primary|secondary|ghost|danger|link`, adds `size?: "compact"|"default"`; `DataTable<T>({columns,rows,loading,error,emptyMessage,rowKey})`; `CommandBox({value,label})`; `Stepper({steps,current})`; `Badge({state: LifecycleState | RepositoryMode})`; `CapacityBar({used,total})`; `DetailList({items: readonly {label:string;value:string}[]})`; `Panel({children})`; `Banner({tone,children,action?})`. Existing `Dialog` props, keyboard trap and opener restoration stay unchanged.

- [ ] **Step 1: Test CSS Modules in Vitest 4/jsdom.** Add a test importing `Button.module.css` and rendering a Button: `expect(styles.button).toBeTruthy(); expect(button.className).toContain(styles.button);`. If Vitest returns a proxy class map, keep default config; only add `css: { modules: { classNameStrategy: "non-scoped" } }` to `vitest.config.ts` if the test demonstrates a need. `cd dashboard && npm test -- --run tests/design-system.test.ts` must first fail for the missing module/component.
- [ ] **Step 2: Establish token/reset CSS.** Keep current palette; add `--control-compact:32px; --control-default:40px; --topbar-height:56px; --sidebar-width:232px; --content-max:1200px; --type-body:14px; --line-body:20px;`. Use the existing `--space-1` through `--space-7` 4px scale. Keep `box-sizing:border-box`, body background/text, `:focus-visible { outline:3px solid var(--color-focus); outline-offset:2px }`, reduced-motion rule, and `.skip-link`. Remove `.btn`, `.field`, `.dialog` and other moved selectors as each paired module takes ownership.
- [ ] **Step 3: Build primitives.** `Button.module.css` includes `.button{min-height:var(--control-default);padding:0 var(--space-4);border-radius:var(--radius-sm);font:600 14px/20px var(--font-sans)}` and `.compact{min-height:var(--control-compact)}`; `.primary{background:var(--color-accent);color:var(--color-accent-text)}`. `DataTable` renders `<table>` with `colSpan={columns.length}` state rows, including `role="status"` for loading and `role="alert"` for error. `CommandBox` uses `navigator.clipboard.writeText(value)`, a 40px monospace line with `overflow:hidden;text-overflow:ellipsis`, `title={value}`, and `<span aria-live="polite">{copied ? "Copied" : ""}</span>`; reset copied state on value change. `Stepper` marks current with `aria-current="step"`. `Icon` uses inline SVG, `aria-hidden`, and typed names `copy|check|chevron|external|menu|alert|spinner`.

```tsx
export interface DataColumn<T> { key: string; heading: string; cell: (row: T) => React.ReactNode }
export interface DataTableProps<T> {
  columns: readonly DataColumn<T>[]; rows: readonly T[]; rowKey: (row: T) => string;
  loading?: boolean; error?: string | null; emptyMessage: string;
}
export function DataTable<T>({ columns, rows, rowKey, loading, error, emptyMessage }: DataTableProps<T>) {
  const message = loading ? "Loading…" : error ?? (rows.length === 0 ? emptyMessage : null);
  return <table><thead><tr>{columns.map(c => <th key={c.key} scope="col">{c.heading}</th>)}</tr></thead>
    <tbody>{message ? <tr><td colSpan={columns.length} role={error ? "alert" : "status"}>{message}</td></tr>
      : rows.map(row => <tr key={rowKey(row)}>{columns.map(c => <td key={c.key}>{c.cell(row)}</td>)}</tr>)}</tbody></table>;
}
```

```css
/* CommandBox.module.css */
.box { display:flex; align-items:center; gap:var(--space-2); height:var(--control-default); padding:0 var(--space-3); background:var(--color-surface-raised); border:1px solid var(--color-border-strong); }
.value { min-width:0; overflow:hidden; white-space:nowrap; text-overflow:ellipsis; font:13px/20px var(--font-mono); color:var(--color-text); }
.announcement { position:absolute; width:1px; height:1px; overflow:hidden; clip-path:inset(50%); }
```
- [ ] **Step 4: Add behavior tests.** Test DataTable empty/loading/error cell states, Stepper `aria-current`, CommandBox full title, clipboard call and announced `Copied`; preserve `tests/dialog.test.ts` focus trap checks. Keep existing `data-testid`s on restyled primitives' consumers.

```ts
expect(container.querySelector('td[role="status"]')?.textContent).toBe("No repositories yet.");
expect(container.querySelector('[aria-current="step"]')?.textContent).toContain("Storage");
expect(clipboard.writeText).toHaveBeenCalledWith("docker pull example.registry/app:latest");
expect(container.querySelector('[aria-live="polite"]')?.textContent).toBe("Copied");
```
- [ ] **Step 5: Green.** `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`; Controller (outside sandbox): `npm run build:embedded && npm run check:embedded` to catch CSS chunk/export/CSP changes. Expected: no inline styles/scripts in exported `index.html`, no external asset references, tests PASS.
- [ ] **Step 6: Commit (Controller).** `git add dashboard/app/globals.css dashboard/components/ui dashboard/vitest.config.ts dashboard/tests/design-system.test.ts dashboard/tests/dialog.test.ts dashboard/tests/contract.test.ts && git commit -m "feat(dashboard): add dark design system primitives"`

---

### Task 4: AppShell, navigation, and route integration (M3)

**Files:** Add `dashboard/components/layout/{AppShell,TopBar,Sidebar,PageHeader,RegistrySwitcher}.tsx` and paired `.module.css` files; modify `dashboard/components/registry/RegistryShell.tsx` and add `RegistryShell.module.css`; modify `dashboard/app/page.tsx`, `dashboard/lib/routing.ts`, `dashboard/tests/routing.test.ts`, `dashboard/tests/home.test.ts`, `dashboard/tests/registry-lifecycle.test.ts`, `dashboard/e2e/session-routing.spec.ts`, `dashboard/e2e/accessibility.spec.ts`, `internal/controlplane/dashboard.go`, `internal/controlplane/dashboard_test.go`.

**Interfaces:** `AppShell({registryId?:number,section?:RegistrySection,children,onNavigate,onLogout,userEmail})`; `RegistrySwitcher({registries,selectedId,onNavigate})`; `PageHeader({breadcrumbs,title,actions})`; `RegistrySection` remains `repositories|members|storage|settings`. New route `{kind:"registry-repository";registryId:number;repositoryName:string}`.

- [ ] **Step 1: Route tests first.** Assert `parseRoute('/registries/42/repositories/org/app')` yields full `repositoryName:'org/app'`; reject empty name, double slash, unsafe encoded slash/backslash and service prefixes. Add `registryIdForRoute` coverage and protected-route `returnTo` coverage for the new route. Extend `dashboardRegistryRoute` in `internal/controlplane/dashboard.go` to accept the same validated repository name suffix, including literal `/`, for direct refresh/share; add 200 and malformed/unsafe 404 cases in `dashboard_test.go`. Preserve invite token redaction, logout and session tests.
- [ ] **Step 2: Implement shell.** `AppShell` wraps only `/registries` and registry section/repository pages. `TopBar` owns account/logout controls and `RegistrySwitcher`; `Sidebar` renders default Repositories, Storage, Members, Settings links with `aria-current="page"`, and a menu button below 900px. Use `.frame{min-height:100vh;display:grid;grid-template-columns:var(--sidebar-width) minmax(0,1fr)}` and `@media(max-width:899px){.frame{grid-template-columns:minmax(0,1fr)}}`; top bar `height:var(--topbar-height)`. Content uses `max-width:var(--content-max);padding:var(--space-5);margin-inline:auto`.
- [ ] **Step 3: Implement WAI-ARIA switcher.** Button has `aria-haspopup="menu"`, `aria-expanded`, `aria-controls`; list has `role="menu"`, entries `role="menuitem"`. On open focus selected item; ArrowDown/ArrowUp wrap, Home/End jump, Enter/Space navigate, Escape closes and restores trigger focus, outside click closes. Test with key events in `dashboard/tests/home.test.ts` and Playwright `e2e/accessibility.spec.ts`.

```tsx
<button ref={triggerRef} aria-haspopup="menu" aria-expanded={open} aria-controls="registry-switcher-menu" onClick={() => setOpen(v => !v)}>Registries <Icon name="chevron" /></button>
{open && <div id="registry-switcher-menu" role="menu" onKeyDown={handleMenuKeyDown}>
  {registries.map((registry, index) => <button key={registry.id} role="menuitem" ref={node => { itemRefs.current[index] = node; }}
    onClick={() => onNavigate(`/registries/${registry.id}/repositories`)}>{registry.slug}</button>)}
</div>}
```

```css
/* AppShell.module.css */
.frame { min-height:100vh; display:grid; grid-template-columns:var(--sidebar-width) minmax(0,1fr); background:var(--color-canvas); }
.content { width:100%; max-width:var(--content-max); margin-inline:auto; padding:var(--space-5); }
@media (max-width:899px) { .frame { grid-template-columns:minmax(0,1fr); } }
```
- [ ] **Step 4: Integrate without changing boundary logic.** Add new kind to `PROTECTED_ROUTE_KINDS` in `page.tsx`; for the repository route render `RegistryShell` with the repository name in a `PageHeader` and a link back to the repositories table until Task 8 adds tags. Preserve `captureInviteTokenAtRouteBoundary`, bootstrap effects, `safeReturnPath`, `handleAuth`, `handleLogout`, and existing `data-testid`s `skip-link`, `main-content`, `session-state`, `session-logout`, `route-*`, `registry-shell`. Move visible session chrome into TopBar while preserving logout error Callout and focus. `RegistryShell` retains fetch, identity reset, heading focus, `StorageBanner`, and `TopUpDialog`, but delegates navigation chrome to AppShell. On every registry section page, show a `Banner` when `detail.lifecycle.state !== "ready"`: `created`/`awaiting_funds` → Continue setup, `failed` → Retry, `funded`/`buying`/`publishing` → View progress. Link actions to the wizard with `?resume=${registryId}`; keep the existing storage-health banner separately.
- [ ] **Step 5: Green.** `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`; `go test ./internal/controlplane/... -count=1`; Controller (outside sandbox): `npx playwright test e2e/session-routing.spec.ts e2e/accessibility.spec.ts`. Expected: direct repository URL serves the shell, session/invite guarantees and keyboard trap PASS.
- [ ] **Step 6: Commit (Controller).** `git add dashboard/components/layout dashboard/components/registry/RegistryShell.tsx dashboard/components/registry/RegistryShell.module.css dashboard/app/page.tsx dashboard/lib/routing.ts dashboard/tests/routing.test.ts dashboard/tests/home.test.ts dashboard/tests/registry-lifecycle.test.ts dashboard/e2e/session-routing.spec.ts dashboard/e2e/accessibility.spec.ts internal/controlplane/dashboard.go internal/controlplane/dashboard_test.go && git commit -m "feat(dashboard): add app shell and repository route"`

---

### Task 5: Registries home table (M4.1)

**Files:** Modify `dashboard/components/registries/RegistryList.tsx`, `RegistryCard.tsx`, `dashboard/tests/registry-list.test.ts`, `dashboard/tests/home.test.ts`, `dashboard/e2e/auth-registries.spec.ts`; add `RegistryList.module.css`, `RegistryCard.module.css`; modify `dashboard/app/globals.css` to remove old registry-card/list/toolbar selectors.

**Interfaces:** `RegistryList({client?,onNavigate})` unchanged; consumes `RegistrySummary`, `listRepositories`, and `isResumableLifecycleState`; produces `/registries/new` or `/registries/{id}/repositories`, and `Continue setup` → `/registries/new?resume={id}`. `RegistrySummary` has no repository count: fetch each ready registry's `listRepositories` and render `repositories.length`; show `—` while unavailable or for non-ready registries, without blocking the table.

- [ ] **Step 1: Replace cards with DataTable.** Columns are Name, Host, Status `Badge`, Repositories; row link navigates to repositories. After `listRegistries`, fetch counts for ready rows with `Promise.allSettled` and `listRepositories`; abort/ignore stale requests when the list reloads. For resumable states show `Continue setup` with the numeric id in query. The wizard parses this explicit id in Task 6; retain current auto-resume when no id. Keep `registries-loading`, `registries-error`, `registries-retry`, `registries-unauthenticated`, `registries-empty`, `registries-create`, `registry-list` on equivalent elements. The empty state has a Create registry action.
- [ ] **Step 2: Style and test.** `.table{width:100%;border-collapse:collapse}`; `.row{background:var(--color-surface)}`; `.row:nth-child(even){background:var(--color-surface-raised)}`; `.cell{padding:var(--space-3) var(--space-4);border-bottom:1px solid var(--color-border)}`. Test name/host/status/count, continue path, empty/error/retry/401 behavior. Update Playwright selectors from card to row while retaining each behavior.

```tsx
const countCell = (registry: RegistrySummary) => counts[registry.id] ?? "—";
const setupPath = (registry: RegistrySummary) => `/registries/new?resume=${registry.id}`;
<DataTable columns={[{key:"name",heading:"Name",cell:r => r.slug},
  {key:"host",heading:"Host",cell:r => r.host},
  {key:"status",heading:"Status",cell:r => <Badge state={r.lifecycleState} />},
  {key:"count",heading:"Repositories",cell:countCell}]}
  rows={registries} rowKey={r => String(r.id)} emptyMessage="No registries yet." />
```

```ts
expect(query(container, '[data-testid="registry-list"]').textContent).toContain("team-docs.registry.example");
expect(navigate).toHaveBeenCalledWith("/registries/new?resume=42");
```
- [ ] **Step 3: Green.** `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`; Controller (outside sandbox): `npx playwright test e2e/auth-registries.spec.ts`. Expected: PASS.
- [ ] **Step 4: Commit (Controller).** `git add dashboard/components/registries dashboard/app/globals.css dashboard/tests/registry-list.test.ts dashboard/tests/home.test.ts dashboard/e2e/auth-registries.spec.ts && git commit -m "feat(dashboard): show registries in a status table"`

---

### Task 6: Full-screen Name → Storage → Fund → Activate wizard (M4.2)

**Files:** Modify `dashboard/components/wizard/{RegistryWizard,NameStep,StorageStep,FundStep,BuyProgress}.tsx`, `dashboard/lib/lifecycle.ts`, `dashboard/app/page.tsx`, `dashboard/lib/api/mock.ts`, `dashboard/tests/{wizard-flow,wizard-name-step,wizard-storage-step,wizard-fund-step,wizard-buy-progress,funding,registry-lifecycle}.test.ts`, `dashboard/e2e/{wizard,full-flow,resilience}.spec.ts`, `dashboard/e2e/support/fixture-mocks.ts`; add paired modules for five wizard components; remove wizard selectors from `dashboard/app/globals.css`.

**Interfaces:** `RegistryWizardProps` keeps `client/provider/onNavigate/now`, adds `resumeRegistryId?:number`. `NameStep({busy,error,registryDomain:string,ensSuffix:string|null,onSubmit})` emits `RegistryNameFields {slug:string}`. `StorageStepProps` is a discriminated union: selection `{mode:"select",storage:RegistryStorageRequest,onChange:(value:RegistryStorageRequest)=>void,quote:StorageQuote|null,quoteLoading:boolean,quoteError:string|null,onContinue:()=>void,onBack:()=>void,now?:()=>number}` and post-create review `{mode:"review",quote:RegistryQuote|null,quoteLoading:boolean,quoteError:string|null,onRefreshQuote:()=>void,onContinue:()=>void,now?:()=>number}`. `FundStep.quote` and `BuyProgress` retain `RegistryQuote` and their existing money/lifecycle interfaces. `StorageQuote` is pre-create; `RegistryQuote` is authoritative after POST.

- [ ] **Step 1: Red tests for new order.** Assert no `createRegistry` call on Name submit; Storage selection calls `getStorageQuote` with `sizeBytes`, `durationDays`, `redundancy`; Continue sends `createRegistry` body `{slug,storage}`. A 409 returns to Name and sets inline `wizard-name-error`. Quote error/expiry disables Continue; request racing uses an AbortController or request sequence so stale quotes cannot overwrite latest. Verify server's create response quote supersedes pre-create quote for funding.
- [ ] **Step 2: Live naming and storage controls.** Fetch `getRegistryNaming` once on Name mount and show `<slug>.<registryDomain>` and optional `<slug>.<ensSuffix>` as text, never editable inputs. On naming API failure show an inline retry and disable Continue until configuration is available. Keep `validateRegistryName`. Name CSS `.preview{padding:var(--space-3);background:var(--color-surface);font:13px/20px var(--font-mono)}`. Storage selection offers size 256 MB/1 GB/10 GB/custom, days 7/30/90/custom, redundancy none/medium through `SegmentedControl` and `TextField`. Default storage is `{sizeBytes:1073741824,durationDays:30,redundancy:"medium"}`. Debounce valid changes 250ms, abort prior quote, show live quote and expiry; `getStorageQuote` is the pre-create endpoint, while `getRegistryQuote` remains for refresh after creation.

```tsx
<p className={styles.preview}>Host {slug ? `${slug}.${registryDomain}` : ""}</p>
{ensSuffix && <p className={styles.preview}>ENS {slug ? `${slug}.${ensSuffix}` : ""}</p>}
<SegmentedControl value={storage.redundancy} options={[{value:"none",label:"None"},{value:"medium",label:"Medium"}]}
  onChange={redundancy => onChange({...storage,redundancy})} />
```

```css
/* StorageStep.module.css */
.choices { display:grid; gap:var(--space-4); padding:var(--space-5); background:var(--color-surface); border:1px solid var(--color-border); }
.quote { padding:var(--space-4); background:var(--color-surface-raised); font:14px/20px var(--font-sans); }
```
- [ ] **Step 3: Preserve money flow.** After POST create, set `registryId`, `fundingAddress`, and authoritative `detail.quote`, then show Fund. Fund's Back action opens `StorageStep` in `review` mode: only the server quote is visible, with `getRegistryQuote` refresh; selections cannot change an already-created registry. On resume, `created`/`awaiting_funds` → Fund with `getRegistryQuote`; `funded`/`buying`/`publishing` → Activate; failed state offers retry through existing lifecycle action. Explicit `resumeRegistryId` from home wins over auto-discovery; validate positive safe integer. Keep `activationCoordinator`, wallet/manual send serialization, chain mismatch, quote expiry, funds checks, and `BuyProgress` polling. Map old `progress` state to displayed `Activate` label. Keep wizard testids `wizard-name-*`, `wizard-storage-step`, `wizard-quote-*`, `wizard-storage-continue`, `wizard-wallet-*`, `wizard-wrong-network`, `wizard-resume-*`.

```ts
const detail = await activeClient.call("createRegistry", { body: { slug, storage } });
setRegistryId(detail.registry.id);
setFundingAddress(detail.registry.fundingAddress);
setQuote(detail.quote); // authoritative post-create quote
setStep("fund");
```
- [ ] **Step 4: Test the new UI with old guarantees.** Update old storage tests that asserted read-only controls: they now assert editable pre-create inputs and server-authoritative post-create quote. Keep funding and activation safety tests unchanged except selectors/layout. Mock quote, naming and create in `fixture-mocks.ts`; assert no external requests. Wizard CSS `.page{min-height:100vh;background:var(--color-canvas);padding:var(--space-5)}` and `.content{max-width:800px;margin:auto}`.
- [ ] **Step 5: Green.** `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`; Controller (outside sandbox): `npx playwright test e2e/wizard.spec.ts e2e/full-flow.spec.ts e2e/resilience.spec.ts`. Expected: PASS, including wallet safety.
- [ ] **Step 6: Commit (Controller).** `git add dashboard/components/wizard dashboard/lib/lifecycle.ts dashboard/app/page.tsx dashboard/lib/api/mock.ts dashboard/app/globals.css dashboard/tests/wizard-flow.test.ts dashboard/tests/wizard-name-step.test.ts dashboard/tests/wizard-storage-step.test.ts dashboard/tests/wizard-fund-step.test.ts dashboard/tests/wizard-buy-progress.test.ts dashboard/tests/funding.test.ts dashboard/tests/registry-lifecycle.test.ts dashboard/e2e/wizard.spec.ts dashboard/e2e/full-flow.spec.ts dashboard/e2e/resilience.spec.ts dashboard/e2e/support/fixture-mocks.ts && git commit -m "feat(dashboard): move storage selection before registry creation"`

---

### Task 7: Repositories section (M4.3)

**Files:** Modify `dashboard/components/repositories/{RepositoryTable,CreateRepositoryDialog}.tsx`, `dashboard/lib/api/mock.ts`, `dashboard/tests/repositories-storage.test.ts`, `dashboard/e2e/repositories-storage.spec.ts`; add paired modules; remove corresponding selectors from `dashboard/app/globals.css`.

**Interfaces:** `RepositoryTable({registryId,client?,canCreateRepo?,onNavigate})`; consumes `RepositoryList.repositories`, member capabilities, stamps; links to `/registries/${registryId}/repositories/${repo.name}` with slash-containing names intact.

- [ ] **Step 1: Add filter and links.** Client-side case-insensitive name filter, table columns Repository, Tags, Last pushed (`lastPushAt ?? "Never"`), Storage mode. Keep capability-gated `repository-create`, `repository-table`, `repositories-loading/error/empty` and CreateRepositoryDialog behavior. Use `PageHeader` for title/action. For slash names, build the route from validated repo name segments without encoding the slash.
- [ ] **Step 2: CSS/tests.** `.filter{height:var(--control-default);background:var(--color-surface);border:1px solid var(--color-border-strong);color:var(--color-text);padding:0 var(--space-3)}`; `.scroll{overflow-x:auto;max-width:100%}`. Test filter, link navigation, real/null push time, create capability, dialog and retry. Mock repository list with `lastPushAt` and tags. Move existing Playwright guarantees to table rows.

```tsx
const visible = repositories.filter(repo => repo.name.toLowerCase().includes(filter.trim().toLowerCase()));
const repoPath = (repo: Repository) => `/registries/${registryId}/repositories/${repo.name}`;
<a href={repoPath(repo)} onClick={event => { event.preventDefault(); onNavigate(repoPath(repo)); }}>{repo.name}</a>
```

```ts
expect(navigate).toHaveBeenCalledWith("/registries/42/repositories/org/app");
expect(container.textContent).toContain("Never");
```
- [ ] **Step 3: Green.** `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`; Controller (outside sandbox): `cd dashboard && npx playwright test e2e/repositories-storage.spec.ts`. Expected: PASS.
- [ ] **Step 4: Commit (Controller).** `git add dashboard/components/repositories dashboard/lib/api/mock.ts dashboard/app/globals.css dashboard/tests/repositories-storage.test.ts dashboard/e2e/repositories-storage.spec.ts && git commit -m "feat(dashboard): add filterable repositories table"`

---

### Task 8: Repository tags and command page (M4.4)

**Files:** Add `dashboard/components/repositories/RepositoryPage.tsx`, `RepositoryPage.module.css`, `dashboard/tests/repository-page.test.ts`; modify `dashboard/app/page.tsx`, `dashboard/lib/api/client.ts`, `dashboard/lib/api/mock.ts`, `dashboard/e2e/repositories-storage.spec.ts`, `dashboard/e2e/accessibility.spec.ts`, `dashboard/e2e/support/fixture-mocks.ts`.

**Interfaces:** `RepositoryPage({registryId,repositoryName,client?})`; consumes `listRepositoryTags` (`TagPage`) plus `listRepositories`/`getRegistry`; uses `CommandBox({value,label})`. Add `PathParamsMap.listRepositoryTags: {registryId:number; repoName:string}`; OpenAPI path placeholder is `repoName`.

- [ ] **Step 1: Test route and API.** Assert a repo `org/app` calls `GET /api/v1/registries/42/repos/org/app/tags` with unescaped slash, pages via `nextCursor`, and displays `repoUpdatedAt`/`lastPushAt` or Never. Check loading/error/empty and `latest` command even without tags. Add a test that copy-pull uses selected tag and no external request. In `client.ts`, extend `canonicalPathParam`: for `name === "repoName"`, require a string matching `^[a-z0-9._-]+(/[a-z0-9._-]+)*$`, at most 200 characters, and reject `.` or `..` segments; return the validated string with `/` intact. Assert malformed values throw `ApiUsageError` before fetch.

```ts
const tags = await api.call("listRepositoryTags", {
  pathParams: { registryId, repoName: repositoryName }, query: { limit: 50 },
});
expect(fetchMock).toHaveBeenCalledWith(expect.stringContaining("/repos/org/app/tags?limit=50"), expect.anything());
```
- [ ] **Step 2: Build approved no-tabs page.** Header breadcrumb Registries → Repositories → `org/app`, storage Badge, tag count and last push. Tags table: tag, short digest, size (`sizeBytes` formatted) or `multi` Badge, copy-pull. Persistent side panel titled `Use this repository`: `docker pull <host>/<repo>:latest`, `docker login <host>`, `docker push <host>/<repo>:TAG`. No tags makes panel the primary CTA. Use `.layout{display:grid;grid-template-columns:minmax(0,1fr) 320px;gap:var(--space-5)}` and `@media(max-width:899px){.layout{grid-template-columns:1fr}}`; `.panel{background:var(--color-surface);padding:var(--space-4);border:1px solid var(--color-border)}`.

```tsx
<aside className={styles.panel} aria-label="Use this repository">
  <h2>Use this repository</h2>
  <CommandBox label="Pull" value={`docker pull ${host}/${repositoryName}:latest`} />
  <CommandBox label="Login" value={`docker login ${host}`} />
  <CommandBox label="Push" value={`docker push ${host}/${repositoryName}:TAG`} />
</aside>
```

```css
/* RepositoryPage.module.css */
.layout { display:grid; grid-template-columns:minmax(0,1fr) 320px; gap:var(--space-5); }
.panel { padding:var(--space-4); background:var(--color-surface); border:1px solid var(--color-border); }
@media (max-width:899px) { .layout { grid-template-columns:1fr; } }
```
- [ ] **Step 3: Integrate.** Replace Task 4's repository overview in `page.tsx` with `RepositoryPage`; keep `route-registry-repository` and shell. Mock tags including single, multi, pagination and empty. Extend `e2e/accessibility.spec.ts` to focus CommandBox, copy its value, assert `aria-live="polite"` says `Copied`, and verify visible focus and 320px reflow. Extend repository Playwright journey to navigate from a row and assert commands.
- [ ] **Step 4: Green.** `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`; Controller (outside sandbox): `cd dashboard && npx playwright test e2e/repositories-storage.spec.ts e2e/accessibility.spec.ts`. Expected: PASS.
- [ ] **Step 5: Commit (Controller).** `git add dashboard/components/repositories/RepositoryPage.tsx dashboard/components/repositories/RepositoryPage.module.css dashboard/tests/repository-page.test.ts dashboard/app/page.tsx dashboard/lib/api/client.ts dashboard/lib/api/mock.ts dashboard/e2e/repositories-storage.spec.ts dashboard/e2e/accessibility.spec.ts dashboard/e2e/support/fixture-mocks.ts && git commit -m "feat(dashboard): add repository tags and commands page"`

---

### Task 9: Storage cards (M4.5)

**Files:** Modify `dashboard/components/storage/{StorageView,StampTable,TopUpDialog}.tsx`, `dashboard/components/registry/StorageBanner.tsx`, `dashboard/tests/repositories-storage.test.ts`, `dashboard/e2e/repositories-storage.spec.ts`; add paired modules; remove storage/banner styles from `dashboard/app/globals.css`.

**Interfaces:** `StorageView({registryId,client?})` unchanged; each `Stamp` card renders `CapacityBar({used,total})`, expiry, and Top up. `TopUpDialog` and `StorageBanner` retain existing callbacks and testids.

- [ ] **Step 1: Cards and test.** Replace stamp rows with one Panel per batch. Preserve batch label/id, capacity, expiry, status, Top up authorization and dialog callback. `.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,280px),1fr));gap:var(--space-4)}`; `.meta{color:var(--color-text-muted);font:13px/20px var(--font-sans)}`. Test zero/full capacity, expired stamp, top-up quote and retry, and funding safety. Keep `stamp-table` on the cards container, `storage-banner` status, dialog/funding testids.

```tsx
<div className={styles.grid} data-testid="stamp-table">{stamps.map(stamp =>
  <Panel key={stamp.batchId}><h3>{stamp.label}</h3>
    <CapacityBar used={Math.round(stamp.capacityBytes * stamp.utilizationBps / 10000)} total={stamp.capacityBytes} />
    <p className={styles.meta}>Expires {stamp.estimatedExpiryAt}</p>
    {onTopUp && canTopUp ? <Button onClick={() => onTopUp(stamp)}>Top up</Button> : null}
  </Panel>)}</div>
```

```css
/* StorageView.module.css */
.grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(min(100%,280px),1fr)); gap:var(--space-4); }
.meta { color:var(--color-text-muted); font:13px/20px var(--font-sans); }
```
- [ ] **Step 2: Green.** `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`; Controller (outside sandbox): `cd dashboard && npx playwright test e2e/repositories-storage.spec.ts e2e/accessibility.spec.ts`. Expected: PASS.
- [ ] **Step 3: Commit (Controller).** `git add dashboard/components/storage dashboard/components/registry/StorageBanner.tsx dashboard/components/registry/StorageBanner.module.css dashboard/app/globals.css dashboard/tests/repositories-storage.test.ts dashboard/e2e/repositories-storage.spec.ts && git commit -m "feat(dashboard): show postage batches as capacity cards"`

---

### Task 10: Members and pending invites (M4.6)

**Files:** Modify `dashboard/components/members/{MemberTable,InviteDialog,RoleDialog}.tsx`, `dashboard/lib/api/mock.ts`, `dashboard/tests/members-settings.test.ts`, `dashboard/e2e/members-settings.spec.ts`, `dashboard/e2e/accessibility.spec.ts`; add paired modules; remove member/dialog styles from `dashboard/app/globals.css` while retaining Dialog's own module.

**Interfaces:** `MemberTable({registryId,client?})` consumes `listMembers` and `listInvites`; pending invite rows use `{id,email,role,createdAt,expiresAt}` only. `InviteDialog` retains one-time `InviteManual` accept link and copy action.

- [ ] **Step 1: Pending list.** Load members and pending invites for users with `canManageMembers`; show role controls and a separate Pending invites DataTable. Do not render token or link from list response. When create/resend returns manual delivery, show `Copy invite link` only in dialog; clear link when dialog closes. Preserve capability gating and role-conflict/error behavior. CSS `.sections{display:grid;gap:var(--space-5)}`; `.pending{background:var(--color-surface);padding:var(--space-4)}`.

```tsx
<section className={styles.pending} aria-labelledby="pending-invites-heading">
  <h2 id="pending-invites-heading">Pending invites</h2>
  <DataTable columns={[{key:"email",heading:"Email",cell:invite => invite.email},
    {key:"role",heading:"Role",cell:invite => invite.role},
    {key:"expires",heading:"Expires",cell:invite => invite.expiresAt}]}
    rows={invites} rowKey={invite => String(invite.id)} emptyMessage="No pending invites." />
</section>
```

```css
/* MemberTable.module.css */
.sections { display:grid; gap:var(--space-5); }
.pending { padding:var(--space-4); background:var(--color-surface); border:1px solid var(--color-border); }
```
- [ ] **Step 2: Tests.** Mock listInvites; assert pending only, role control, manual link only from create/resend, no token in DOM after close, and unchanged focus trap/opener restoration. Keep `member-table` and dialog testids. Update Playwright to check pending section and no secret leakage.
- [ ] **Step 3: Green.** `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`; Controller (outside sandbox): `cd dashboard && npx playwright test e2e/members-settings.spec.ts e2e/accessibility.spec.ts`. Expected: PASS.
- [ ] **Step 4: Commit (Controller).** `git add dashboard/components/members dashboard/lib/api/mock.ts dashboard/app/globals.css dashboard/tests/members-settings.test.ts dashboard/e2e/members-settings.spec.ts dashboard/e2e/accessibility.spec.ts && git commit -m "feat(dashboard): show members and pending invites"`

---

### Task 11: Settings details (M4.7)

**Files:** Modify `dashboard/components/settings/RegistrySettings.tsx`, `dashboard/tests/members-settings.test.ts`, `dashboard/e2e/members-settings.spec.ts`; add `dashboard/components/settings/RegistrySettings.module.css`; remove settings styles from `dashboard/app/globals.css`.

**Interfaces:** `RegistrySettings({registryId,client?})` unchanged; consumes `RegistryDetail` and `Chain`; renders `DetailList` items Host, ENS name, Feed owner address, Chain, each copyable through `CommandBox` or compact copy Button.

- [ ] **Step 1: DetailList and toggle.** Display `ensName ?? "Not configured"`; do not imply on-chain registration. Preserve anonymous-pull toggle's permission, optimistic/update/error behavior and custody copy. `.details{display:grid;gap:var(--space-4)}`; `.toggle{min-height:var(--control-default);accent-color:var(--color-accent)}`.

```tsx
<DetailList items={[{label:"Host",value:detail.registry.host},
  {label:"ENS name",value:detail.registry.ensName ?? "Not configured"},
  {label:"Feed owner address",value:detail.registry.feedOwnerAddress},
  {label:"Chain",value:chain.chainName}]} />
<label><input className={styles.toggle} type="checkbox" checked={anonymousPull}
  onChange={event => void saveAnonymousPull(event.target.checked)} /> Anonymous pulls</label>
```

```css
/* RegistrySettings.module.css */
.details { display:grid; gap:var(--space-4); }
.toggle { min-height:var(--control-default); accent-color:var(--color-accent); }
```
- [ ] **Step 2: Tests.** Assert copied exact host/address/chain, null ENS, toggle persistence and rejected update rollback. Keep `route-registry-settings` and settings/testids equivalent. Update Playwright assertions.
- [ ] **Step 3: Green.** `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`; Controller (outside sandbox): `cd dashboard && npx playwright test e2e/members-settings.spec.ts`. Expected: PASS.
- [ ] **Step 4: Commit (Controller).** `git add dashboard/components/settings/RegistrySettings.tsx dashboard/components/settings/RegistrySettings.module.css dashboard/app/globals.css dashboard/tests/members-settings.test.ts dashboard/e2e/members-settings.spec.ts && git commit -m "feat(dashboard): add copyable registry settings details"`

---

### Task 12: Auth and accept-invite styling (M4.8)

**Files:** Modify `dashboard/components/auth/AuthForm.tsx`, `dashboard/components/invites/AcceptInvite.tsx`, `dashboard/tests/{auth-form,auth-gateway,home}.test.ts`, `dashboard/e2e/{auth-registries,session-routing,accessibility}.spec.ts`; add `dashboard/components/auth/AuthForm.module.css`, `dashboard/components/invites/AcceptInvite.module.css`; remove auth/invite styles from `dashboard/app/globals.css`.

**Interfaces:** `AuthForm` and `AcceptInvite` public props unchanged. `app/page.tsx` auth/accept boundaries unchanged. Use `Panel`, `Button`, `TextField`, `Banner`.

- [ ] **Step 1: Restyle standalone routes.** Center auth and accept cards outside AppShell; `.page{min-height:100vh;display:grid;place-items:center;padding:var(--space-5)}` and `.card{width:min(100%,440px);background:var(--color-surface);border:1px solid var(--color-border);padding:var(--space-5)}`. Preserve password-manager attributes, generic credential errors, error-summary focus, no duplicate submit, returnTo routing, and accept token one-time consumption/redaction.

```tsx
<div className={styles.page}><section className={styles.card} aria-labelledby={`${mode}-heading`}>
  <h1 id={`${mode}-heading`}>{isLogin ? "Sign in" : "Create an account"}</h1>
  <ErrorSummary id={summaryId} message={formError} focusKey={focusKey} />
  <form data-testid="auth-form" data-mode={mode} onSubmit={handleSubmit} noValidate>
    <TextField ref={emailRef} id={emailId} label="Email" type="email" name="email" autoComplete={isLogin ? "username" : "email"} required error={fieldErrors.email} />
    <TextField ref={passwordRef} id={passwordId} label="Password" type="password" name="password" autoComplete={isLogin ? "current-password" : "new-password"} required error={fieldErrors.password} />
    <Button type="submit" data-testid="auth-submit" disabled={pending}>{isLogin ? "Sign in" : "Create an account"}</Button>
  </form>
</section></div>
```

```css
/* AuthForm.module.css */
.page { min-height:100vh; display:grid; place-items:center; padding:var(--space-5); }
.card { width:min(100%,440px); padding:var(--space-5); background:var(--color-surface); border:1px solid var(--color-border); }
```

```css
/* AcceptInvite.module.css */
.page { min-height:100vh; display:grid; place-items:center; padding:var(--space-5); }
.card { width:min(100%,440px); padding:var(--space-5); background:var(--color-surface); border:1px solid var(--color-border); }
```
- [ ] **Step 2: Tests.** Keep `auth-form`, `auth-submit`, `auth-error-summary`, `auth-switch`, `route-accept`, `skip-link`. Assert no token in URL, DOM or screenshot after capture/consumption; test expired session and logout uncertainty. Update style class Playwright selectors to roles/testids while preserving keyboard checks.
- [ ] **Step 3: Green.** `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`; Controller (outside sandbox): `cd dashboard && npx playwright test e2e/auth-registries.spec.ts e2e/session-routing.spec.ts e2e/accessibility.spec.ts`. Expected: PASS.
- [ ] **Step 4: Commit (Controller).** `git add dashboard/components/auth dashboard/components/invites dashboard/app/globals.css dashboard/tests/auth-form.test.ts dashboard/tests/auth-gateway.test.ts dashboard/tests/home.test.ts dashboard/e2e/auth-registries.spec.ts dashboard/e2e/session-routing.spec.ts dashboard/e2e/accessibility.spec.ts && git commit -m "feat(dashboard): restyle auth and invite routes"`

---

### Task 13: Embedded export, full browser suite, screenshots, and testbed (M5)

**Files:** Modify `dashboard/e2e/screenshots.spec.ts`, `dashboard/e2e/support/fixture-mocks.ts`, `dashboard/e2e/production-full-flow.spec.ts`, `dashboard/e2e/export.spec.ts`; add generated `docs/evidence/screenshots/dashboard-registries-1440.png`, `dashboard-registries-1024.png`, `dashboard-registries-768.png`, `dashboard-repository-1440.png`, `dashboard-repository-1024.png`, `dashboard-repository-768.png`, `dashboard-wizard-1440.png`, `dashboard-wizard-1024.png`, `dashboard-wizard-768.png`; update `internal/controlplane/dashboard_dist/index.html` and generated files under `internal/controlplane/dashboard_dist/_next/static/` via sync only. Inspect `dashboard/scripts/postprocess-export.mjs`, `dashboard/scripts/sync-embedded.mjs`, `dashboard/next.config.ts`, `dashboard/package.json`, `scripts/e2e/testbed.sh`.

**Interfaces:** Screenshot names/viewport widths fixed at 1440, 1024, 768; production flow uses real testbed with no mocked API. Embedded export remains origin-root assets without inline script/style.

- [ ] **Step 1: Complete mocked coverage.** `fixture-mocks.ts` handles authenticated naming, pre-create quote, tags (including `org/app`), pending invites and `lastPushAt`. Update `screenshots.spec.ts` to assert ready UI state before capture at each width for home, repository and wizard; retain secret scan and zero unexpected external requests. Keep prior error/loading/wrong-network/dialog screenshots or their equivalent state assertions. Add screenshot checks for no horizontal document overflow at 768 and 320.

```ts
for (const width of [1440, 1024, 768] as const) {
  await page.setViewportSize({ width, height: 900 });
  await expect(page.getByTestId("registry-list")).toBeVisible();
  await expect(page.locator("html")).toHaveJSProperty("scrollWidth", width);
  await assertScreenshotStateHasNoSecrets(page);
  await page.screenshot({ path: screenshotPath(`dashboard-registries-${width}.png`), fullPage: true });
}
```
- [ ] **Step 2: Controller (outside sandbox): build and embed.** Run `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test && npm run build:embedded && npm run check:embedded`; then `go test ./internal/controlplane/... -count=1`. `build:embedded` runs static Next export, postprocess and sync; `check:embedded` verifies exact digest and rejects inline script/style or non-root asset references. Do not bypass CSP/export checks for CSS Modules.
- [ ] **Step 3: Controller (outside sandbox): browser suite.** Run `cd dashboard && npx playwright test`; expected all mocked journeys, accessibility (switcher, CommandBox, focus trap, reduced motion, 320px reflow), export, resilience, and screenshot specs PASS. Inspect generated PNGs at 1440, 1024, 768 for clipping, contrast and approved layout. Use Playwright screenshot output in `docs/evidence/screenshots/`.
- [ ] **Step 4: Controller (outside sandbox): real testbed.** Copy the main checkout's `.testbed/` into this worktree (`cp -a ../../.testbed .` unless already present), then `bash scripts/e2e/testbed.sh up --build` to rebuild controlplane/registry/caddy from this branch on the running stack. Create a registry via Name → Storage in the browser, note its funding address, run `bash scripts/e2e/testbed.sh fund <addr> 1 20`, wait for Activate ready (the dashboard may return 503 for a few minutes while the new registry's first feed publications retry; wait it out), `docker login <host>` and `docker push <host>/org/app:latest`, then open `/registries/{id}/repositories/org/app` and assert tag `latest`, digest and a real last-push time (within minutes of now). Run `cd dashboard && npx playwright test e2e/production-full-flow.spec.ts` with the testbed environment documented by that spec. Leave the testbed running; never run `testbed.sh down`. Do not put funding address or secrets in screenshots.
- [ ] **Step 5: Commit (Controller).** `git add dashboard/e2e/screenshots.spec.ts dashboard/e2e/support/fixture-mocks.ts dashboard/e2e/production-full-flow.spec.ts dashboard/e2e/export.spec.ts docs/evidence/screenshots internal/controlplane/dashboard_dist && git commit -m "test(dashboard): verify embedded redesign and testbed flow"`

---

## Self-Review

| Spec item | Task |
|---|---|
| Real last push from succeeded feed signer rows; nullable contract | 1 |
| Authenticated naming configuration, OpenAPI 1.1.0, fixture, client | 2 |
| Dark tokens, 4px scale, typography, controls, CSS Modules, core components, copy announcement | 3 |
| 56px/232px/1200px layout, mobile collapse, switcher, routing, session/invite boundary | 4 |
| Registries table and Continue setup | 5 |
| Name → Storage → Fund → Activate, live naming/quote, 409 and resume, wallet safety | 6 |
| Repositories filter/table/last push/create | 7 |
| Slash-containing repo route, tags, no-tab command panel | 8 |
| Postage batch cards, capacity, expiry, top-up | 9 |
| Members, roles, pending invites, manual link | 10 |
| Settings DetailList, copy, anonymous pulls | 11 |
| Auth and accept-invite standalone styling and token safety | 12 |
| Embedded export, full Playwright, screenshots, real testbed | 13 |

**Placeholder scan result:** No `TBD`, `TODO`, ellipsis instructions, or “similar to Task N” in this plan. The literal `<addr>`, `<host>`, and `{id}` in Task 13 are testbed values supplied by the registry created during that step.

**Type-consistency check:** `RegistryNaming` is generated from OpenAPI; `RegistryStorageRequest` is already generated; `RegistryWizardProps.resumeRegistryId` is a positive numeric id parsed by `page.tsx`; `NameStep` emits `{slug}`; `StorageStep` emits `RegistryStorageRequest`; `RepositoryPage.repositoryName` is the slash-preserving route string; `TagPage.repoUpdatedAt` and `Repository.lastPushAt` remain nullable strings on the client; backend `LastRepoPushTimes` returns UTC `time.Time` keyed by canonical `StateFeed`.
