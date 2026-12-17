# Dashboard redesign and registry naming

Date: 2026-12-17
Status: Draft for review

## Goal

Make the control-plane dashboard look and work like a finished product, close to
Docker Hub, and remove the redundant host/ENS inputs from registry creation.

Two sub-projects, delivered in order:

1. **Registry naming**: one registry name drives the host and the ENS name.
2. **Dashboard redesign**: a Docker Hub-style app shell, a new repository page
   with tags and copyable commands, and a rebuilt design system.

## Decisions

| Topic | Decision |
|---|---|
| Scope | Full Docker Hub-style information architecture, including a repository page with tags. |
| Theme | Dark only. Keep the existing high-contrast palette. |
| App shell | Top bar (logo, registry switcher, account) plus a section sidebar. |
| Repository page | Single page: tags table beside a persistent "Use this repository" command panel. No tabs. |
| Create flow | Full-screen stepper: Name → Storage → Fund → Activate. |
| Implementation | In-house design system with CSS Modules. No new runtime dependencies. |

The browser mockups for these choices are local only, under
`.superpowers/brainstorm/` (gitignored): `layout.html`, `repo-page.html`,
`create-flow.html`.

## Current state

- `POST /api/v1/registries` takes free-text `slug`, `host` and `ensName`
  (`internal/controlplane/api_v1.go`, `handleV1CreateRegistry`). The older
  create path already derives the host as `slug + "." + CONTROLPLANE_REGISTRY_DOMAIN`
  (`internal/controlplane/lifecycle.go`, `CreateRegistryWithQuote`).
- The stored ENS name is never used for resolution.
  - The testbed runs `REGISTRY_RESOLUTION_MODE=controlplane`, which resolves
    host → registry through the control plane.
  - `ens` mode (`internal/resolve/ens.go`) derives the ENS name from the request
    host's first label plus `REGISTRY_ENS_SUFFIX`.
- The registry serves only the hosts in the strict static allowlist
  `REGISTRY_TOKEN_AUDIENCE` (`cmd/registry/main.go`, `buildAuthenticator`). A
  registry created with any other host is accepted by the control plane but can
  never be pushed to.
- `CreateV1Registry` always quotes 1 GiB / 30 days / medium, whatever the
  wizard collects.
- The dashboard is a static Next.js export embedded in the Go binary.
  - Five runtime dependencies.
  - One 609-line `app/globals.css` holds all styling.
  - About 30 components, 2,110 lines.
  - Hand-rolled dialog focus trap, covered by Playwright accessibility tests.

## Part 1: Registry naming

1. **One input.** The user supplies only the registry name; the existing slug
   rules apply (`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`).
   - Host = `<slug>.<CONTROLPLANE_REGISTRY_DOMAIN>`.
   - ENS name = `<slug>.<CONTROLPLANE_ENS_SUFFIX>` when the new
     `CONTROLPLANE_ENS_SUFFIX` is set. Otherwise it is stored as an empty
     string and returned as `null`.
2. **Old fields rejected.** A create request carrying `host` or `ensName`
   returns `400 validation_failed` with a message naming the removed field.
3. **Storage on create.** The create request carries
   `storage: {sizeBytes, durationDays, redundancy}`. These inputs are quoted,
   persisted, and later purchased. Today's hard-coded defaults remain the
   defaults when `storage` is omitted.
4. **Token audience follows resolution.**
   - When the registry runs with `REGISTRY_RESOLUTION_MODE=controlplane`, the
     verifier no longer needs `REGISTRY_TOKEN_AUDIENCE`. Setting it in that
     mode fails startup, so a stale allowlist cannot silently look
     authoritative. A request host is accepted only if the control-plane
     resolver maps it to a registry; unknown hosts are rejected before any
     token verification.
   - A token must still carry exactly the request host as its service claim and
     single audience. A token for one registry can never be used on another.
   - `static` and `ens` modes keep the strict allowlist unchanged.
5. **ENS is display-only.** The derived ENS name is shown. Nothing registers it
   on-chain.
6. **Existing registries** keep their stored host and ENS values. There is no
   schema migration.

The testbed already routes `*.localhost` through Caddy, so a newly created
registry is pushable without a restart. `testbed.sh` stops setting
`REGISTRY_TOKEN_AUDIENCE` in controlplane mode.

## Part 2: API additions

**Contract revision.** `/api/v1` was frozen at OpenAPI `1.0.0`. This work
amends it in place to `1.1.0`, including the breaking change to the create
request. This is acceptable because nothing has been released: there are no
release tags, and the dashboard is the only client, shipped in the same
binary. The revision and its reason are recorded in `docs/compatibility.md`.
`api/openapi-v1.json`, the Go handlers, the canonical fixtures and the
generated TypeScript client change together.

1. **Create registry:** as described in Part 1.
   - The response includes the derived `host` and a nullable `ensName`.
   - A duplicate name returns `409`, and the wizard returns to the Name step
     with the error inline.
2. **Pre-create quote:** `GET /api/v1/quote?sizeBytes=&durationDays=&redundancy=`.
   - Requires a session.
   - Prices with a fixed placeholder owner address; the approve gas estimate
     does not depend on the owner.
   - Creation still re-quotes with the registry's own key, and that quote is
     the one funding is checked against.
3. **Tags:** `GET /api/v1/registries/{id}/repos/{name}/tags?cursor=&limit=`.
   - `limit` defaults to 50, maximum 100. Tags are sorted by name.
   - Response:
     `{tags: [{tag, digest, mediaType, sizeBytes, platform}], repoUpdatedAt, nextCursor}`.
   - `sizeBytes` is config plus layer sizes, read from the manifest document on
     Swarm. Tags sharing a digest reuse one manifest fetch.
   - Image indexes report `platform: "multi"` and `sizeBytes: null`.
     Single-platform images report `platform: "single"`.
   - Authorization is the same membership check as the repository list.
   - No cache in the first version.
4. **Invite list:** `GET /api/v1/registries/{id}/invites` returns pending
   invites: `{invites: [{id, email, role, createdAt, expiresAt}]}`.
   - Requires the manage-members capability.
   - Never returns tokens or accept links. The one-time link is still shown
     only on create or resend.
5. The OpenAPI document and generated TypeScript client change together.
   `check:api` and the Go conformance test guard drift.

Per-tag push timestamps are not recorded. The repository page shows the
repository-level last push time.

## Part 3: Design system

### Foundations

`app/globals.css` keeps tokens and a reset only.

- **Colour:** the existing palette, plus two surface levels for panels and
  table rows.
- **Spacing:** 4px scale: 4, 8, 12, 16, 24, 32, 48. All spacing uses it.
- **Type:**
  - System UI and system monospace stacks.
  - Sizes 12, 13, 14 (body), 16, 20, 24 (page title), with fixed line heights.
- **Control heights:** 32px (compact) and 40px (default) only. Every button,
  input, segmented control and command box uses one of the two.
- **Layout:**
  - Top bar 56px, sidebar 232px.
  - Content up to 1200px wide with 24px gutters.
  - Below 900px the sidebar collapses behind a menu button.
- **Icons:** hand-written inline SVGs: copy, check, chevron, external, menu,
  alert, spinner.

### Components

Each component is `components/<area>/<Name>.tsx` plus `<Name>.module.css`.

| Group | Components |
|---|---|
| Layout | AppShell, TopBar, Sidebar, PageHeader (breadcrumb, title, actions), Panel, Banner |
| Data | DataTable (built-in empty, loading and error rows), Badge (lifecycle state → colour), CapacityBar, DetailList |
| Inputs | Button (primary, secondary, ghost, danger × 32/40), TextField, SegmentedControl, Stepper |
| Copy | CommandBox: monospace, single line, truncated with the full text in a title, copy → check with an `aria-live` "Copied" |
| Overlays | RegistrySwitcher (WAI-ARIA menu button), Dialog (existing, kept) |

### Accessibility

- Visible focus ring on every interactive element.
- The skip link stays.
- Text contrast is at least 4.5:1.
- The existing Playwright accessibility checks extend to the switcher and
  CommandBox.

## Part 4: Screens

The app shell wraps registry screens. Auth, accept-invite and the create wizard
render without it.

1. **Registries home** (`/registries`).
   - Table: name, host, status badge, repository count.
   - "Create registry" button.
   - Empty state leads to the wizard.
2. **Create wizard** (`/registries/new`).
   - Stepper: Name → Storage → Fund → Activate.
   - **Name:** one field with live derived host and ENS preview.
   - **Storage:** size and duration presets plus custom, redundancy, and a
     live quote from the pre-create quote endpoint.
   - **Fund:** the existing wallet and manual flows, restyled.
   - **Activate:** live lifecycle progress.
   - A registry left mid-flow shows "Continue setup" on the home table, which
     reopens the wizard at the right step.
3. **Repositories** (default section).
   - Table: name, tags, last pushed, storage mode.
   - Client-side filter and a "Create repository" button.
   - Rows link to the repository page.
4. **Repository page** (`/registries/{id}/repositories/{name}`, new route).
   - Breadcrumb and header: name, storage badge, tag count, last pushed.
   - Tags table: tag, short digest, size or multi-platform badge, copy-pull.
   - "Use this repository" panel:
     - Pull: `docker pull <host>/<repo>:latest`.
     - Push: `docker login <host>` and `docker push <host>/<repo>:TAG`.
   - With no tags, the panel is the primary call to action.
5. **Storage:** one card per postage batch with a CapacityBar, expiry and a
   Top up action.
6. **Members:**
   - Members table with role controls.
   - Pending invites section.
   - When SMTP is not configured, invites show "Copy invite link".
7. **Settings:**
   - DetailList with copy buttons: host, ENS name, feed owner address, chain.
   - Anonymous-pull toggle.

A registry that is not `ready` shows a Banner on every section page with its
state and next action: continue setup, retry, or view progress. Routes stay
path-based and shareable; `lib/routing.ts` gains the repository route.

## Delivery

Each milestone leaves `go test`, `npm run lint`, `npm run typecheck`,
`npm test` and the Playwright suite green.

1. **M1:** naming and token audience (Go).
2. **M2:** API additions, OpenAPI document and generated client.
3. **M3:** foundations, core components and AppShell. Old component styles are
   deleted.
4. **M4:** screens, in order: registries home, wizard, repositories,
   repository page, storage, members, settings, auth and accept-invite.
5. **M5:** rebuild the embedded export. Then run the testbed end to end:
   1. Create a registry through the wizard.
   2. Fund it.
   3. `docker push`.
   4. Check the tags on the repository page.
   5. Review screenshots.

## Testing

### Go

- Name derivation with and without an ENS suffix.
- `400` on `host` or `ensName`, and `409` on a duplicate name.
- Storage inputs are persisted and quoted.
- The pre-create quote endpoint.
- The tags endpoint against faked Swarm documents:
  - a single-platform manifest
  - an image index
  - tags sharing a digest
  - pagination and the limit bound
  - a non-member is rejected
- The invite list:
  - only pending invites are returned
  - the response contains no token or accept link
  - members without manage-members are rejected
- Audience:
  - a cross-host token is rejected
  - an unknown host is rejected before verification
  - `static` and `ens` modes are unchanged

### Vitest

- CommandBox copy and announcement.
- Stepper state.
- DataTable empty, loading and error states.
- RegistrySwitcher keyboard navigation.

### Playwright

- The existing mocked journeys, updated to the new screens.
- Accessibility checks extended.
- The screenshot spec at 1440, 1024 and 768px.

## Out of scope

- Per-tag push timestamps.
- On-chain ENS registration.
- A light theme.
- Search across registries.
- SMTP or Resend configuration in the testbed. This is a separate small task:
  `SMTP_HOST=smtp.resend.com`, `SMTP_PORT=587`, `SMTP_USER=resend`, API key via
  `SMTP_PASS_FILE`.
