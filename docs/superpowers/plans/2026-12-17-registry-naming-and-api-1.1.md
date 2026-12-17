# Registry Naming and API 1.1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Derive registry host and ENS name from the slug, let the registry
accept any control-plane-resolved host, and add the API operations the
dashboard redesign needs: pre-create quote, tag list, and invite list.

**Architecture:**
- The control plane stops accepting `host`/`ensName`. `CreateV1Registry`
  derives the host from `CONTROLPLANE_REGISTRY_DOMAIN` and the ENS name from a
  new optional `CONTROLPLANE_ENS_SUFFIX`.
- The registry gains a token verifier for `REGISTRY_RESOLUTION_MODE=controlplane`.
  It binds a token to the exact, already-resolved request host instead of a
  static allowlist.
- Three read endpoints are added to `/api/v1`. The OpenAPI contract is amended
  in place to `1.1.0`.

**Tech Stack:**
- Go 1.27 (`net/http`, `database/sql` on SQLite)
- OpenAPI 3.1 JSON in `api/openapi-v1.json`
- Next.js 16 / TypeScript dashboard with a generated API client

**Spec:** `docs/superpowers/specs/2026-12-17-dashboard-redesign-design.md`
(Parts 1 and 2). The dashboard redesign (Parts 3 to 4) is a separate plan,
written after this one lands.

## Global Constraints

- **Contract:** `/api/v1` amends in place from `1.0.0` to `1.1.0`. The OpenAPI
  document, Go handlers, `api/fixtures`, `internal/controlplane/openapi_contract_test.go`
  and the generated TypeScript client change in the same task as the
  behaviour they describe.
- **Slug rule** (unchanged): `^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`.
- **Host:** `<slug>.<CONTROLPLANE_REGISTRY_DOMAIN>`.
- **ENS name:**
  - `<slug>.<CONTROLPLANE_ENS_SUFFIX>` when the suffix is set.
  - Otherwise stored as `""` and returned as JSON `null`.
- **Storage defaults** when `storage` is omitted: `sizeBytes` 1073741824,
  `durationDays` 30, `redundancy` `"medium"`.
- **Redundancy values:** `"none"`, `"medium"`.
- **Tags page size:** default 50, maximum 100.
- **Error envelopes:** reuse `writeV1Error` / `writeV1ServiceError`. Public
  messages never include raw internal error text.
- **No new Go or npm dependencies.**
- **Testbed (`scripts/e2e/testbed.sh`):**
  - `REGISTRY_TOKEN_AUDIENCE` is not set when the registry runs in
    controlplane mode.
  - Setting it in that mode fails startup.
- **Commits:** repository rule. Run each task's commit step only after the user
  has approved committing for this work.
  - The working tree currently carries unrelated uncommitted changes (chunk
    stream migration, gas fixes). Stage only the files each task lists.
- **Verification commands:**
  - Go: `go test ./internal/controlplane/... ./internal/config/... ./internal/auth/... ./internal/registry/... ./cmd/... -count=1`
  - Dashboard: `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test`

---

### Task 1: `CONTROLPLANE_ENS_SUFFIX` configuration

**Files:**
- Modify: `internal/config/controlplane.go`
  - `ControlPlaneConfig` struct (field list near `RegistryDomain`, line ~74)
  - env constants (line ~187)
  - load (line ~263)
  - validate (line ~611)
  - add `validateENSSuffix`
- Modify: `internal/controlplane/service.go:27`: add `ENSSuffix string` next to `RegistryDomain`.
- Modify: `cmd/controlplane/main.go:587`: wire `ENSSuffix: cfg.ENSSuffix`.
- Test: `internal/config/controlplane_test.go`

**Interfaces:**
- Produces:
  - `config.ControlPlaneConfig.ENSSuffix string`: lowercased, `""` means ENS disabled.
  - `controlplane.Service.ENSSuffix string`.

- [ ] **Step 1: Write the failing test.** Append to `internal/config/controlplane_test.go`:

```go
func TestENSSuffixValidation(t *testing.T) {
	cfg, err := loadValidated(t, prodEnv(map[string]string{}))
	if err != nil {
		t.Fatalf("default config: %v", err)
	}
	if cfg.ENSSuffix != "" {
		t.Fatalf("ENS suffix must default to empty (disabled), got %q", cfg.ENSSuffix)
	}
	for raw, want := range map[string]string{
		"uncloud.eth":          "uncloud.eth",
		"Registry.Uncloud.ETH": "registry.uncloud.eth",
	} {
		cfg, err := loadValidated(t, prodEnv(map[string]string{envENSSuffix: raw}))
		if err != nil {
			t.Fatalf("%q must validate: %v", raw, err)
		}
		if cfg.ENSSuffix != want {
			t.Fatalf("%q canonical = %q, want %q", raw, cfg.ENSSuffix, want)
		}
	}
	for _, bad := range []string{"eth", ".uncloud.eth", "uncloud.eth.", "un cloud.eth", "*.eth", "uncloud..eth", " uncloud.eth", "-a.eth"} {
		if _, err := loadValidated(t, prodEnv(map[string]string{envENSSuffix: bad})); err == nil {
			t.Errorf("CONTROLPLANE_ENS_SUFFIX=%q must fail validation", bad)
		}
	}
}
```

- [ ] **Step 2: Run the test and confirm it fails.**

Run: `go test ./internal/config -run TestENSSuffixValidation -count=1`
Expected: build failure, `undefined: envENSSuffix`.

- [ ] **Step 3: Implement.** In `internal/config/controlplane.go`:
  1. Add `ENSSuffix string` to `ControlPlaneConfig` directly after `RegistryDomain`.
  2. Add `envENSSuffix = "CONTROLPLANE_ENS_SUFFIX"` to the env constant block next to `envRegistryDomain`.
  3. In the load function, next to the `RegistryDomain:` line, add `ENSSuffix: envOr(envENSSuffix, ""),`.
  4. In the validate method, directly after the `validateRegistryDomain()` call, add:

```go
	if err := c.validateENSSuffix(); err != nil {
		return err
	}
```

  5. Add the function. Add `"regexp"` to the imports if it is not already there.

```go
var ensSuffixPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?(\.[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?)+$`)

// validateENSSuffix accepts an empty suffix (ENS names disabled) or a
// dotted lowercase name such as "uncloud.eth"; the canonical lowercase value
// is stored so derived ENS names are unambiguous.
func (c *ControlPlaneConfig) validateENSSuffix() error {
	raw := c.ENSSuffix
	if raw == "" {
		return nil
	}
	suffix := strings.ToLower(raw)
	if raw != strings.TrimSpace(raw) || len(suffix) > 253 || !ensSuffixPattern.MatchString(suffix) {
		return fmt.Errorf("CONTROLPLANE_ENS_SUFFIX must be a dotted name such as uncloud.eth")
	}
	c.ENSSuffix = suffix
	return nil
}
```

  6. In `internal/controlplane/service.go`, add `ENSSuffix string` directly after `RegistryDomain string`.
  7. In `cmd/controlplane/main.go`, add `ENSSuffix: cfg.ENSSuffix,` directly after `RegistryDomain: cfg.RegistryDomain,`.

- [ ] **Step 4: Run the tests and confirm they pass.**

Run: `go test ./internal/config ./cmd/controlplane -count=1`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/config/controlplane.go internal/config/controlplane_test.go internal/controlplane/service.go cmd/controlplane/main.go
git commit -m "feat(config): add optional CONTROLPLANE_ENS_SUFFIX"
```

---

### Task 2: Derived naming and storage choice on create

**Files:**
- Modify: `internal/controlplane/api_v1.go`
  - `v1RegistryCreateRequest` (:821)
  - `handleV1CreateRegistry` (:830)
  - `v1RegistrySummary.ENSName` (:539)
  - `v1RegistrySummaryFrom` (:664)
  - `CreateV1Registry` (:1304)
- Modify: `api/openapi-v1.json`
  - `RegistryCreateRequest`
  - new `RegistryStorageRequest`
  - `RegistrySummary.ensName`
- Modify: `internal/controlplane/openapi_contract_test.go`, `oapiExpectedRequired`:
  - `RegistryCreateRequest` → `{"slug"}`
  - add `RegistryStorageRequest`
- Modify: `api/fixtures/*.json`. Any request fixture carrying `host`/`ensName`.
- Modify: existing tests that send `host`/`ensName`. Find them with
  `grep -rln '\\"ensName\\"' internal/controlplane/*_test.go`:
  `api_v1_test.go`, `security_test.go`, `phase4_integration_test.go`,
  `response_security_test.go`, `openapi_contract_test.go`.
- Create: `internal/controlplane/registry_naming_test.go`

**Interfaces:**
- Consumes: `Service.RegistryDomain`, `Service.ENSSuffix` (Task 1).
- Produces:
  - `func (s *Service) CreateV1Registry(ctx context.Context, ownerUserID int64, slug string, anonymousPull bool, inputs RegistryQuoteInputs) (v1CreatedRegistry, error)`
  - `v1RegistrySummary.ENSName *string` (JSON `ensName`, nullable)
  - `var v1DefaultRegistryStorage = RegistryQuoteInputs{SizeBytes: 1 << 30, DurationDays: 30, Redundancy: "medium"}`

- [ ] **Step 1: Write the failing tests.** Create `internal/controlplane/registry_naming_test.go`:

```go
package controlplane

import (
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/controlplane/quote"
)

func newV1CreateHarness(t *testing.T) (*v1Harness, *lifecycleQuotes) {
	t.Helper()
	h := newV1Harness(t)
	q := &lifecycleQuotes{quote: quote.Quote{Depth: 20, UsableBytes: 1 << 20, InitialBalancePerChunk: big.NewInt(10), TotalBZZ: big.NewInt(100), NativeGasCost: big.NewInt(7), ValidUntil: time.Now().Add(time.Hour)}}
	h.service.Quotes = q
	h.service.Postage = &storageChain{economics: chainpkg.Economics{LastPrice: 10, BlockNumber: 100}}
	h.service.BlockTime = 12 * time.Second
	return h, q
}

func (h *v1Harness) createRegistry(t *testing.T, session, body string) (int, map[string]any) {
	t.Helper()
	return h.do(t, v1Req{method: http.MethodPost, path: "/api/v1/registries", session: session, csrf: h.csrf(t, session), body: body})
}

func TestV1CreateDerivesHostAndENSName(t *testing.T) {
	for _, tc := range []struct {
		name    string
		suffix  string
		wantENS any
	}{
		{name: "ens disabled", suffix: "", wantENS: nil},
		{name: "ens suffix", suffix: "uncloud.eth", wantENS: "acme.uncloud.eth"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newV1CreateHarness(t)
			h.service.ENSSuffix = tc.suffix
			_, session := h.register(t, "naming@example.com")
			status, body := h.createRegistry(t, session, `{"slug":"acme"}`)
			if status != http.StatusCreated {
				t.Fatalf("create = %d %v, want 201", status, body)
			}
			assertV1Schema(t, "RegistryDetail", body)
			reg := body["registry"].(map[string]any)
			if reg["host"] != "acme.uncloud-registry.com" {
				t.Fatalf("host = %v, want acme.uncloud-registry.com", reg["host"])
			}
			if reg["ensName"] != tc.wantENS {
				t.Fatalf("ensName = %v, want %v", reg["ensName"], tc.wantENS)
			}
		})
	}
}

func TestV1CreateRejectsRemovedNamingFields(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "removed@example.com")
	for field, body := range map[string]string{
		"host":    `{"slug":"acme","host":"acme.example.com"}`,
		"ensName": `{"slug":"acme","ensName":"acme.eth"}`,
	} {
		status, resp := h.createRegistry(t, session, body)
		if status != http.StatusBadRequest {
			t.Fatalf("%s: status = %d %v, want 400", field, status, resp)
		}
		assertV1Error(t, resp, "validation_failed", false)
		msg := resp["error"].(map[string]any)["message"].(string)
		if !strings.Contains(msg, field) {
			t.Fatalf("%s: message %q must name the removed field", field, msg)
		}
	}
	if q.calls != 0 {
		t.Fatalf("rejected requests must not quote, got %d calls", q.calls)
	}
}

func TestV1CreateQuotesRequestedStorage(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "storage@example.com")
	status, body := h.createRegistry(t, session, `{"slug":"sized","storage":{"sizeBytes":268435456,"durationDays":7,"redundancy":"none"}}`)
	if status != http.StatusCreated {
		t.Fatalf("create = %d %v, want 201", status, body)
	}
	want := RegistryQuoteInputs{SizeBytes: 268435456, DurationDays: 7, Redundancy: "none"}
	if q.inputs != want {
		t.Fatalf("quoted inputs = %+v, want %+v", q.inputs, want)
	}
	id := int64(body["registry"].(map[string]any)["id"].(float64))
	stored, err := h.store.FindRegistryByID(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	_, persisted, err := lifecycleOwnerAndInputs(stored)
	if err != nil || persisted != want {
		t.Fatalf("persisted inputs = %+v (%v), want %+v", persisted, err, want)
	}
}

func TestV1CreateDefaultsStorage(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "defaults@example.com")
	if status, body := h.createRegistry(t, session, `{"slug":"defaults"}`); status != http.StatusCreated {
		t.Fatalf("create = %d %v, want 201", status, body)
	}
	if q.inputs != v1DefaultRegistryStorage {
		t.Fatalf("quoted inputs = %+v, want defaults %+v", q.inputs, v1DefaultRegistryStorage)
	}
}

func TestV1CreateRejectsInvalidStorage(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "badstorage@example.com")
	for _, storage := range []string{
		`{"sizeBytes":0,"durationDays":7,"redundancy":"none"}`,
		`{"sizeBytes":1,"durationDays":0,"redundancy":"none"}`,
		`{"sizeBytes":1,"durationDays":7,"redundancy":"high"}`,
		`{"sizeBytes":1,"durationDays":7}`,
		`{"sizeBytes":1,"durationDays":7,"redundancy":"none","extra":1}`,
	} {
		status, body := h.createRegistry(t, session, `{"slug":"bad","storage":`+storage+`}`)
		if status != http.StatusBadRequest {
			t.Fatalf("storage %s: status = %d %v, want 400", storage, status, body)
		}
		assertV1Error(t, body, "validation_failed", false)
	}
	if q.calls != 0 {
		t.Fatalf("invalid storage must not quote, got %d calls", q.calls)
	}
}

func TestV1CreateDuplicateSlugConflicts(t *testing.T) {
	h, _ := newV1CreateHarness(t)
	_, session := h.register(t, "dupe@example.com")
	if status, body := h.createRegistry(t, session, `{"slug":"dupe"}`); status != http.StatusCreated {
		t.Fatalf("first create = %d %v", status, body)
	}
	status, body := h.createRegistry(t, session, `{"slug":"dupe"}`)
	if status != http.StatusConflict {
		t.Fatalf("duplicate create = %d %v, want 409", status, body)
	}
	assertV1Error(t, body, "conflict", false)
}
```

- [ ] **Step 2: Run the tests and confirm they fail.**

Run: `go test ./internal/controlplane -run 'TestV1Create(DerivesHost|RejectsRemoved|QuotesRequested|DefaultsStorage|RejectsInvalidStorage|DuplicateSlug)' -count=1`
Expected: build failure, `undefined: v1DefaultRegistryStorage`.

- [ ] **Step 3: Implement the request shape and derivation** in `internal/controlplane/api_v1.go`.

Replace `v1RegistryCreateRequest`:

```go
type v1RegistryStorageRequest struct {
	SizeBytes    int64  `json:"sizeBytes"`
	DurationDays int64  `json:"durationDays"`
	Redundancy   string `json:"redundancy"`
}

type v1RegistryCreateRequest struct {
	Slug          string                    `json:"slug"`
	AnonymousPull *bool                     `json:"anonymousPull"`
	Storage       *v1RegistryStorageRequest `json:"storage"`
}

// v1DefaultRegistryStorage is quoted when a create request omits storage.
var v1DefaultRegistryStorage = RegistryQuoteInputs{SizeBytes: 1 << 30, DurationDays: 30, Redundancy: "medium"}

// v1RemovedCreateField names a pre-1.1 create field present in body, or "".
// host and ensName are derived from slug since contract 1.1.0.
func v1RemovedCreateField(body []byte) string {
	var object map[string]json.RawMessage
	if json.Unmarshal(body, &object) != nil {
		return ""
	}
	for _, name := range []string{"host", "ensName"} {
		if _, ok := object[name]; ok {
			return name
		}
	}
	return ""
}

// v1StorageInputs validates a storage request; nil selects the defaults.
func v1StorageInputs(req *v1RegistryStorageRequest) (RegistryQuoteInputs, bool) {
	if req == nil {
		return v1DefaultRegistryStorage, true
	}
	if req.SizeBytes < 1 || req.DurationDays < 1 || (req.Redundancy != "none" && req.Redundancy != "medium") {
		return RegistryQuoteInputs{}, false
	}
	return RegistryQuoteInputs{SizeBytes: uint64(req.SizeBytes), DurationDays: uint64(req.DurationDays), Redundancy: req.Redundancy}, true
}
```

In `handleV1CreateRegistry`, replace everything from `var req v1RegistryCreateRequest` down to the `CreateV1Registry` call with:

```go
	if removed := v1RemovedCreateField(requestBodyFromContext(r.Context())); removed != "" {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", removed+" is no longer accepted; host and ENS name are derived from slug", false)
		return
	}
	var req v1RegistryCreateRequest
	if !s.readV1JSON(w, r, &req, 4<<10) {
		return
	}
	if !v1RegistrySlugPattern.MatchString(req.Slug) {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "slug must match ^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$", false)
		return
	}
	inputs, ok := v1StorageInputs(req.Storage)
	if !ok {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "storage requires sizeBytes >= 1, durationDays >= 1 and redundancy none or medium", false)
		return
	}
	anonymousPull := false
	if req.AnonymousPull != nil {
		anonymousPull = *req.AnonymousPull
	}
	created, err := s.Service.CreateV1Registry(r.Context(), userID, req.Slug, anonymousPull, inputs)
```

Note: a `storage` object that is missing a key decodes to a zero value and fails
`v1StorageInputs`. An extra key fails `DisallowUnknownFields` inside `readV1JSON`.

Replace `CreateV1Registry`:

```go
func (s *Service) CreateV1Registry(ctx context.Context, ownerUserID int64, slug string, anonymousPull bool, inputs RegistryQuoteInputs) (v1CreatedRegistry, error) {
	if !s.v1Available() || !s.LifecycleProvisioningAvailable || isNilDependency(s.Quotes) || isNilDependency(s.Postage) || s.BlockTime <= 0 {
		return v1CreatedRegistry{}, ErrStorageNotConfigured
	}
	domain := strings.TrimSpace(s.RegistryDomain)
	if domain == "" {
		return v1CreatedRegistry{}, ErrStorageNotConfigured
	}
	host := slug + "." + domain
	ensName := ""
	if s.ENSSuffix != "" {
		ensName = slug + "." + s.ENSSuffix
	}
	var priced v1RegistryQuote
	created, err := s.createRegistryWithQuote(ctx, ownerUserID, slug, host, ensName, anonymousPull, inputs, func(reg *Registry) error {
		var err error
		priced, err = s.registryQuote(ctx, *reg)
		if err != nil {
			return err
		}
		reg.QuoteSnapshotJSON, err = json.Marshal(priced)
		return err
	})
	if err != nil {
		if isUniqueConstraintViolation(err) {
			return v1CreatedRegistry{}, ErrStorageConflict
		}
		return v1CreatedRegistry{}, err
	}
	priced.RegistryID = created.Registry.ID
	return v1CreatedRegistry{CreatedRegistry: created, Quote: priced}, nil
}
```

Make `ensName` nullable in the response. Change the field to `ENSName *string \`json:"ensName"\``, and in `v1RegistrySummaryFrom`:

```go
	var ensName *string
	if reg.ENSName != "" {
		name := reg.ENSName
		ensName = &name
	}
```

Then use `ENSName: ensName` in the struct literal.

- [ ] **Step 4: Update the contract.** In `api/openapi-v1.json`, `components.schemas`:

```json
"RegistryCreateRequest": {
  "type": "object",
  "properties": {
    "slug": {"type": "string", "pattern": "^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$", "maxLength": 63},
    "anonymousPull": {"type": "boolean"},
    "storage": {"$ref": "#/components/schemas/RegistryStorageRequest"}
  },
  "required": ["slug"],
  "additionalProperties": false,
  "description": "Host and ENS name are derived from slug (contract 1.1.0); host and ensName are rejected."
},
"RegistryStorageRequest": {
  "type": "object",
  "properties": {
    "sizeBytes": {"type": "integer", "format": "int64", "minimum": 1},
    "durationDays": {"type": "integer", "minimum": 1},
    "redundancy": {"$ref": "#/components/schemas/Redundancy"}
  },
  "required": ["sizeBytes", "durationDays", "redundancy"],
  "additionalProperties": false
}
```

In `RegistrySummary.properties`, replace `ensName` with
`{"type": ["string", "null"], "minLength": 1, "maxLength": 253}`. It stays
listed in `required`.

In `internal/controlplane/openapi_contract_test.go` `oapiExpectedRequired`, set
`"RegistryCreateRequest": {"slug"}` and add
`"RegistryStorageRequest": {"sizeBytes", "durationDays", "redundancy"}`.

- [ ] **Step 5: Update existing callers.**
  1. Run `grep -rn '\"ensName\"' internal/controlplane/*_test.go api/fixtures`.
  2. For every create-request body, drop the `"host":…` and `"ensName":…`
     members and keep `slug` and `anonymousPull`. Response fixtures keep their
     `ensName` string, which is still valid.
  3. Replace `TestV1CreatePersistsSchemaValidCustomHost` in `api_v1_test.go`
     with `TestV1CreatePersistsDerivedHost`. Same body as before, but send
     `{"slug":"team-docs"}`, and assert both the response and the stored host
     are `"team-docs.uncloud-registry.com"`.
  4. In `phase4_integration_test.go`, the create body
     `{"slug":"phase4","host":"phase4.phase4.test","ensName":"phase4.eth","anonymousPull":false}`
     becomes `{"slug":"phase4","anonymousPull":false}`. Set
     `service.RegistryDomain = "phase4.test"` before the call so the derived
     host is still `phase4.phase4.test`.

- [ ] **Step 6: Run the tests and confirm they pass.**

Run: `go test ./internal/controlplane/... -count=1`
Expected: PASS, including `TestOpenAPIV1Contract`.

- [ ] **Step 7: Commit**

```bash
git add internal/controlplane/api_v1.go internal/controlplane/registry_naming_test.go internal/controlplane/*_test.go api/openapi-v1.json api/fixtures
git commit -m "feat(controlplane): derive registry host and ENS name from slug"
```

---

### Task 3: Pre-create quote endpoint

**Files:**
- Modify: `internal/controlplane/api_v1.go`
  - `registryQuote` (:1419): split out `quoteView`
  - add `v1StorageQuote`, `PreCreateQuote`, `parseV1StorageQuery`, `handleV1PreCreateQuote`
  - top-level router (`switch segs[0]`, :350): add `case "quote":`
- Modify: `api/openapi-v1.json`: path `/api/v1/quote` and schema `StorageQuote`.
- Modify: `internal/controlplane/openapi_contract_test.go`:
  - add `{"GET", "/api/v1/quote", "getStorageQuote", "", "200", "StorageQuote"}` to `oapiExpectedOperations`
  - add the `StorageQuote` required set
- Create: `internal/controlplane/precreate_quote_test.go`

**Interfaces:**
- Consumes: `lifecycleQuotes` test double; `normalizeQuoteInputs`.
- Produces:
  - `func (s *Service) PreCreateQuote(ctx context.Context, userID int64, inputs RegistryQuoteInputs) (v1StorageQuote, error)`
  - `GET /api/v1/quote?sizeBytes=&durationDays=&redundancy=` → `StorageQuote`

- [ ] **Step 1: Write the failing tests.** Create `internal/controlplane/precreate_quote_test.go`:

```go
package controlplane

import (
	"net/http"
	"testing"
)

func TestV1PreCreateQuote(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "quote@example.com")
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/quote?sizeBytes=268435456&durationDays=7&redundancy=none", session: session})
	if status != http.StatusOK {
		t.Fatalf("quote = %d %v, want 200", status, body)
	}
	assertV1Schema(t, "StorageQuote", body)
	if body["totalBzz"] != "100" || body["nativeGasCost"] != "7" {
		t.Fatalf("quote amounts = %v", body)
	}
	if q.owner != precreateQuoteOwner {
		t.Fatalf("pre-create quote owner = %s, want placeholder %s", q.owner, precreateQuoteOwner)
	}
	if q.inputs != (RegistryQuoteInputs{SizeBytes: 268435456, DurationDays: 7, Redundancy: "none"}) {
		t.Fatalf("quoted inputs = %+v", q.inputs)
	}
	var count int
	if err := h.store.DB.QueryRowContext(t.Context(), `select count(*) from registries`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("pre-create quote must not persist a registry: count=%d err=%v", count, err)
	}
}

func TestV1PreCreateQuoteRejectsBadQuery(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "badquote@example.com")
	for _, query := range []string{
		"",
		"?sizeBytes=1&durationDays=7",
		"?sizeBytes=0&durationDays=7&redundancy=none",
		"?sizeBytes=1&durationDays=7&redundancy=high",
		"?sizeBytes=01&durationDays=7&redundancy=none",
		"?sizeBytes=1&durationDays=7&redundancy=none&extra=1",
		"?sizeBytes=1&sizeBytes=2&durationDays=7&redundancy=none",
	} {
		status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/quote" + query, session: session})
		if status != http.StatusBadRequest {
			t.Fatalf("query %q: status = %d %v, want 400", query, status, body)
		}
		assertV1Error(t, body, "validation_failed", false)
	}
	if q.calls != 0 {
		t.Fatalf("bad queries must not quote, got %d", q.calls)
	}
}

func TestV1PreCreateQuoteRequiresSession(t *testing.T) {
	h, _ := newV1CreateHarness(t)
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/quote?sizeBytes=1&durationDays=7&redundancy=none"})
	if status != http.StatusUnauthorized {
		t.Fatalf("anonymous quote = %d %v, want 401", status, body)
	}
}
```

- [ ] **Step 2: Run the tests and confirm they fail.**

Run: `go test ./internal/controlplane -run TestV1PreCreateQuote -count=1`
Expected: build failure, `undefined: precreateQuoteOwner`.

- [ ] **Step 3: Implement.** In `internal/controlplane/api_v1.go`:

```go
// precreateQuoteOwner is the fixed placeholder owner used to price storage
// before a registry (and its key) exists. Approve gas does not depend on the
// owner, and creation re-quotes with the registry's own key before anything
// is persisted; funding is always checked against that quote.
var precreateQuoteOwner = common.HexToAddress("0x000000000000000000000000000000000000dEaD")

type v1StorageQuote struct {
	SizeBytes       int64     `json:"sizeBytes"`
	DurationDays    int64     `json:"durationDays"`
	Redundancy      string    `json:"redundancy"`
	Depth           int       `json:"depth"`
	BucketDepth     int       `json:"bucketDepth"`
	Blocks          int64     `json:"blocks"`
	PricePerChunk   string    `json:"pricePerChunk"`
	BZZPerChunk     string    `json:"bzzPerChunk"`
	TotalBZZ        string    `json:"totalBzz"`
	NativeGasCost   string    `json:"nativeGasCost"`
	ValidForSeconds int64     `json:"validForSeconds"`
	ExpiresAt       time.Time `json:"expiresAt"`
}

func v1StorageQuoteFrom(q v1RegistryQuote) v1StorageQuote {
	return v1StorageQuote{
		SizeBytes: q.SizeBytes, DurationDays: q.DurationDays, Redundancy: q.Redundancy,
		Depth: q.Depth, BucketDepth: q.BucketDepth, Blocks: q.Blocks,
		PricePerChunk: q.PricePerChunk, BZZPerChunk: q.BZZPerChunk, TotalBZZ: q.TotalBZZ,
		NativeGasCost: q.NativeGasCost, ValidForSeconds: q.ValidForSeconds, ExpiresAt: q.ExpiresAt,
	}
}

func (s *Service) PreCreateQuote(ctx context.Context, userID int64, inputs RegistryQuoteInputs) (v1StorageQuote, error) {
	if userID <= 0 {
		return v1StorageQuote{}, sql.ErrNoRows
	}
	if !s.v1Available() || isNilDependency(s.Quotes) || isNilDependency(s.Postage) || s.BlockTime <= 0 {
		return v1StorageQuote{}, ErrStorageNotConfigured
	}
	if _, _, err := normalizeQuoteInputs(inputs); err != nil {
		return v1StorageQuote{}, ErrStorageInvalid
	}
	q, err := s.quoteView(ctx, precreateQuoteOwner, inputs)
	if err != nil {
		return v1StorageQuote{}, err
	}
	return v1StorageQuoteFrom(q), nil
}

// parseV1StorageQuery accepts exactly sizeBytes, durationDays and redundancy,
// each once; numbers use the canonical positive-integer form.
func parseV1StorageQuery(values url.Values) (RegistryQuoteInputs, bool) {
	if len(values) != 3 {
		return RegistryQuoteInputs{}, false
	}
	for _, key := range []string{"sizeBytes", "durationDays", "redundancy"} {
		if len(values[key]) != 1 {
			return RegistryQuoteInputs{}, false
		}
	}
	size, ok := parseV1ID(values.Get("sizeBytes"))
	if !ok {
		return RegistryQuoteInputs{}, false
	}
	days, ok := parseV1ID(values.Get("durationDays"))
	if !ok {
		return RegistryQuoteInputs{}, false
	}
	redundancy := values.Get("redundancy")
	if redundancy != "none" && redundancy != "medium" {
		return RegistryQuoteInputs{}, false
	}
	return RegistryQuoteInputs{SizeBytes: uint64(size), DurationDays: uint64(days), Redundancy: redundancy}, true
}

func (s *HTTPServer) handleV1PreCreateQuote(w http.ResponseWriter, r *http.Request) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	inputs, ok := parseV1StorageQuery(r.URL.Query())
	if !ok {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "sizeBytes, durationDays and redundancy (none or medium) are required exactly once", false)
		return
	}
	q, err := s.Service.PreCreateQuote(r.Context(), userID, inputs)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusServiceUnavailable, http.StatusBadRequest)
		return
	}
	writeJSON(w, http.StatusOK, q)
}
```

Split `registryQuote`:
1. Rename its body from `if isNilDependency(s.Quotes) {` to the final return into
   `func (s *Service) quoteView(ctx context.Context, owner common.Address, inputs RegistryQuoteInputs) (v1RegistryQuote, error)`,
   with `RegistryID` left zero.
2. Make `registryQuote` become:

```go
func (s *Service) registryQuote(ctx context.Context, reg Registry) (v1RegistryQuote, error) {
	owner, inputs, err := lifecycleOwnerAndInputs(reg)
	if err != nil {
		return v1RegistryQuote{}, ErrLifecyclePurchase
	}
	q, err := s.quoteView(ctx, owner, inputs)
	if err != nil {
		return v1RegistryQuote{}, err
	}
	q.RegistryID = reg.ID
	return q, nil
}
```

Route it. In the top-level `switch segs[0]`, add:

```go
	case "quote":
		if len(segs) == 1 && r.Method == http.MethodGet {
			s.handleV1PreCreateQuote(w, r)
			return
		}
```

- [ ] **Step 4: Update the contract.**
  1. Add path `/api/v1/quote`, `get`, `operationId: getStorageQuote`.
     - Tags: `["registries"]`, security `[{"CookieSession": []}]`.
     - Query parameters `sizeBytes` (integer, int64, minimum 1),
       `durationDays` (integer, minimum 1), `redundancy`
       (`$ref Redundancy`), all `required: true`.
     - Responses:
       - `200` → `StorageQuote`
       - `400` → `#/components/responses/BadRequest`
       - `401` → `Unauthenticated`
       - `503` → `ServiceUnavailable`
  2. Add schema `StorageQuote`: copy `RegistryQuote` exactly, minus the
     `registryId` property and its `required` entry.
  3. Add `"StorageQuote"` to `oapiExpectedRequired`: the `RegistryQuote` list
     without `registryId`.
  4. Add the `oapiExpectedOperations` row from the Files list above.

- [ ] **Step 5: Run the tests and confirm they pass.**

Run: `go test ./internal/controlplane/... -count=1`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add internal/controlplane/api_v1.go internal/controlplane/precreate_quote_test.go internal/controlplane/openapi_contract_test.go api/openapi-v1.json
git commit -m "feat(controlplane): add pre-create storage quote endpoint"
```

---

### Task 4: Repository tags endpoint

**Files:**
- Modify: `internal/controlplane/api_v1.go`
  - recognised-route switch in `serveV1Registries` (:390–411)
  - `case "repos":` dispatch (:468)
  - add `v1Tag`, `v1TagPage`, `ListRepositoryTags`, `describeManifest`, `handleV1ListRepositoryTags`
- Modify: `api/openapi-v1.json`
  - path `/api/v1/registries/{registryId}/repos/{repoName}/tags`
  - schemas `Tag`, `TagPage`
- Modify: `internal/controlplane/openapi_contract_test.go`
- Create: `internal/controlplane/repository_tags_test.go`

**Interfaces:**
- Consumes: `Service.RepoIndex` (`ListRepos`, `Resolve.ResolveFeed`, `Documents.Get`), `spec.DecodeRepoStateDocument`, `storageRepoHarness`.
- Produces:
  - `func (s *Service) ListRepositoryTags(ctx context.Context, userID, registryID int64, repo, cursor string, limit int) (v1TagPage, error)`
  - `GET /api/v1/registries/{registryId}/repos/{repoName}/tags?cursor=&limit=` → `TagPage`

- [ ] **Step 1: Write the failing tests.** Create `internal/controlplane/repository_tags_test.go`:

```go
package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/spec"
)

type countingDocuments struct {
	ObjectStore
	gets map[string]int
}

func (c *countingDocuments) Get(ctx context.Context, ref string) ([]byte, error) {
	c.gets[ref]++
	return c.ObjectStore.Get(ctx, ref)
}

func sha256Digest(body []byte) string {
	sum := sha256.Sum256(body)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// tagsWorld creates repo "site" with tags latest and v1 (one single-platform
// manifest, 7.0 KB total) and multi (an image index).
func tagsWorld(t *testing.T) (*v1Harness, string, string, *countingDocuments, string) {
	t.Helper()
	service, harness, objects, feeds, management, _ := storageRepoHarness(t)
	tokens := newTestSessionManager(t)
	service.Tokens = tokens
	session, err := tokens.Issue("user:"+strconv.FormatInt(harness.reg.OwnerUserID, 10), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	h := &v1Harness{handler: NewHTTPServer(service, auth.SubjectResolver{Tokens: tokens}), service: service, store: harness.store, tokens: tokens}
	base := "/api/v1/registries/" + strconv.FormatInt(harness.reg.ID, 10) + "/repos"
	if status, body := h.do(t, v1Req{method: http.MethodPost, path: base, session: session, csrf: h.csrf(t, session), body: `{"name":"site","mode":"management"}`}); status != 201 {
		t.Fatalf("create repo = %d %v", status, body)
	}
	single := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:c","size":1000},"layers":[{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","digest":"sha256:l1","size":2000},{"mediaType":"application/vnd.oci.image.layer.v1.tar+gzip","digest":"sha256:l2","size":4000}]}`)
	index := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":"sha256:x","size":1}]}`)
	singleRef, err := objects.Put(t.Context(), single, "")
	if err != nil {
		t.Fatal(err)
	}
	indexRef, err := objects.Put(t.Context(), index, "")
	if err != nil {
		t.Fatal(err)
	}
	singleDigest, indexDigest := sha256Digest(single), sha256Digest(index)
	entries, err := service.RepoIndex.ListRepos(t.Context(), harness.reg)
	if err != nil {
		t.Fatal(err)
	}
	stateBody, err := json.Marshal(spec.RepoStateDocument{
		Version: 1, Repo: "site", Generation: 1, UpdatedAt: "2026-12-17T10:00:00Z",
		Tags: map[string]string{"latest": singleDigest, "v1": singleDigest, "multi": indexDigest},
		Manifests: map[string]spec.ManifestDescriptor{
			singleDigest: {SwarmRef: singleRef, MediaType: "application/vnd.oci.image.manifest.v1+json", Size: int64(len(single))},
			indexDigest:  {SwarmRef: indexRef, MediaType: "application/vnd.oci.image.index.v1+json", Size: int64(len(index))},
		},
		Blobs: map[string]spec.BlobDescriptor{},
	})
	if err != nil {
		t.Fatal(err)
	}
	stateRef, err := objects.Put(t.Context(), stateBody, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := feeds.UpdateRegistryFeed(t.Context(), harness.reg, entries["site"].StateFeed, stateRef, hex.EncodeToString(management[:]), false); err != nil {
		t.Fatal(err)
	}
	counting := &countingDocuments{ObjectStore: service.RepoIndex.Documents, gets: map[string]int{}}
	service.RepoIndex.Documents = counting
	return h, session, base + "/site/tags", counting, singleRef
}

func TestV1ListRepositoryTags(t *testing.T) {
	h, session, path, counting, singleRef := tagsWorld(t)
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusOK {
		t.Fatalf("tags = %d %v", status, body)
	}
	assertV1Schema(t, "TagPage", body)
	tags := body["tags"].([]any)
	if len(tags) != 3 || body["nextCursor"] != nil || body["repoUpdatedAt"] != "2026-12-17T10:00:00Z" {
		t.Fatalf("page = %v", body)
	}
	byName := map[string]map[string]any{}
	for _, raw := range tags {
		tag := raw.(map[string]any)
		byName[tag["tag"].(string)] = tag
	}
	if byName["latest"]["sizeBytes"] != float64(7000) || byName["latest"]["platform"] != "single" {
		t.Fatalf("latest = %v, want 7000 bytes single-platform", byName["latest"])
	}
	if byName["multi"]["sizeBytes"] != nil || byName["multi"]["platform"] != "multi" {
		t.Fatalf("multi = %v, want null size multi-platform", byName["multi"])
	}
	if counting.gets[singleRef] != 1 {
		t.Fatalf("shared digest fetched %d times, want 1", counting.gets[singleRef])
	}
}

func TestV1ListRepositoryTagsPaginates(t *testing.T) {
	h, session, path, _, _ := tagsWorld(t)
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path + "?limit=2", session: session})
	if status != http.StatusOK || len(body["tags"].([]any)) != 2 || body["nextCursor"] != "multi" {
		t.Fatalf("first page = %d %v, want latest,multi + cursor multi", status, body)
	}
	status, body = h.do(t, v1Req{method: http.MethodGet, path: path + "?limit=2&cursor=multi", session: session})
	tags := body["tags"].([]any)
	if status != http.StatusOK || len(tags) != 1 || tags[0].(map[string]any)["tag"] != "v1" || body["nextCursor"] != nil {
		t.Fatalf("second page = %d %v, want v1 only", status, body)
	}
	for _, q := range []string{"?limit=0", "?limit=101", "?limit=x", "?cursor=bad%20tag"} {
		if status, body := h.do(t, v1Req{method: http.MethodGet, path: path + q, session: session}); status != http.StatusBadRequest {
			t.Fatalf("query %s = %d %v, want 400", q, status, body)
		}
	}
}

func TestV1ListRepositoryTagsAccess(t *testing.T) {
	h, _, path, _, _ := tagsWorld(t)
	_, stranger := h.register(t, "stranger@example.com")
	if status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: stranger}); status != http.StatusNotFound {
		t.Fatalf("non-member = %d %v, want 404", status, body)
	}
}
```

- [ ] **Step 2: Run the tests and confirm they fail.**

Run: `go test ./internal/controlplane -run TestV1ListRepositoryTags -count=1`
Expected: FAIL, 404 from an unrecognised route.

- [ ] **Step 3: Implement.** In `internal/controlplane/api_v1.go`:

```go
type v1Tag struct {
	Tag       string `json:"tag"`
	Digest    string `json:"digest"`
	MediaType string `json:"mediaType"`
	SizeBytes *int64 `json:"sizeBytes"`
	Platform  string `json:"platform"`
}

type v1TagPage struct {
	RegistryID    int64      `json:"registryId"`
	Repository    string     `json:"repository"`
	Tags          []v1Tag    `json:"tags"`
	RepoUpdatedAt *time.Time `json:"repoUpdatedAt"`
	NextCursor    *string    `json:"nextCursor"`
}

const (
	v1TagPageDefault = 50
	v1TagPageMax     = 100
)

var (
	v1RepoNamePattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}$`)
	v1TagPattern      = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$`)
)

// ListRepositoryTags pages a repository's tags in name order (any member).
func (s *Service) ListRepositoryTags(ctx context.Context, userID, registryID int64, repo, cursor string, limit int) (v1TagPage, error) {
	reg, err := s.v1MemberRegistry(ctx, userID, registryID)
	if err != nil {
		return v1TagPage{}, err
	}
	if isNilDependency(s.RepoIndex) {
		return v1TagPage{}, ErrStorageNotConfigured
	}
	entries, err := s.RepoIndex.ListRepos(ctx, reg)
	if err != nil {
		return v1TagPage{}, ErrStorageUnavailable
	}
	entry, ok := entries[repo]
	if !ok {
		return v1TagPage{}, sql.ErrNoRows
	}
	page := v1TagPage{RegistryID: registryID, Repository: repo, Tags: []v1Tag{}}
	stateRef, err := s.RepoIndex.Resolve.ResolveFeed(ctx, entry.StateFeed)
	if errors.Is(err, resolver.ErrFeedNotFound) {
		return page, nil
	}
	if err != nil {
		return v1TagPage{}, ErrStorageUnavailable
	}
	stateBody, err := s.RepoIndex.Documents.Get(ctx, stateRef)
	if err != nil {
		return v1TagPage{}, ErrStorageUnavailable
	}
	state, err := spec.DecodeRepoStateDocument(stateBody)
	if err != nil || state.Repo != repo {
		return v1TagPage{}, ErrStorageUnavailable
	}
	if len(state.Tags) > 0 {
		if updated, err := time.Parse(time.RFC3339, state.UpdatedAt); err == nil {
			u := updated.UTC()
			page.RepoUpdatedAt = &u
		}
	}
	names := make([]string, 0, len(state.Tags))
	for name := range state.Tags {
		if name > cursor {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	if len(names) > limit {
		next := names[limit-1]
		page.NextCursor = &next
		names = names[:limit]
	}
	described := map[string]v1Tag{}
	for _, name := range names {
		digest := state.Tags[name]
		tag, ok := described[digest]
		if !ok {
			tag, err = s.describeManifest(ctx, digest, state.Manifests[digest])
			if err != nil {
				return v1TagPage{}, ErrStorageUnavailable
			}
			described[digest] = tag
		}
		tag.Tag = name
		page.Tags = append(page.Tags, tag)
	}
	return page, nil
}

// describeManifest reads a manifest body (verified against its digest) and
// reports single-platform image size (config + layers) or marks an index.
func (s *Service) describeManifest(ctx context.Context, digest string, desc spec.ManifestDescriptor) (v1Tag, error) {
	body, err := s.RepoIndex.Documents.Get(ctx, desc.SwarmRef)
	if err != nil {
		return v1Tag{}, err
	}
	sum := sha256.Sum256(body)
	if "sha256:"+hex.EncodeToString(sum[:]) != digest {
		return v1Tag{}, errors.New("manifest body does not match its digest")
	}
	var m struct {
		MediaType string            `json:"mediaType"`
		Config    *struct{ Size int64 `json:"size"` } `json:"config"`
		Layers    []struct{ Size int64 `json:"size"` } `json:"layers"`
		Manifests []json.RawMessage `json:"manifests"`
	}
	if err := json.Unmarshal(body, &m); err != nil {
		return v1Tag{}, err
	}
	mediaType := desc.MediaType
	if mediaType == "" {
		mediaType = m.MediaType
	}
	tag := v1Tag{Digest: digest, MediaType: mediaType, Platform: "single"}
	if m.Manifests != nil {
		tag.Platform = "multi"
		return tag, nil
	}
	if m.Config == nil || m.Config.Size < 0 {
		return v1Tag{}, errors.New("manifest has no valid config")
	}
	total := m.Config.Size
	for _, layer := range m.Layers {
		if layer.Size < 0 {
			return v1Tag{}, errors.New("manifest layer size is negative")
		}
		total += layer.Size
	}
	tag.SizeBytes = &total
	return tag, nil
}

func (s *HTTPServer) handleV1ListRepositoryTags(w http.ResponseWriter, r *http.Request, registryID int64, repo string) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	query := r.URL.Query()
	for key := range query {
		if key != "cursor" && key != "limit" {
			writeV1Error(w, http.StatusBadRequest, "validation_failed", "only cursor and limit are accepted", false)
			return
		}
	}
	limit := v1TagPageDefault
	if raw := query.Get("limit"); raw != "" {
		n, ok := parseV1ID(raw)
		if !ok || n > v1TagPageMax {
			writeV1Error(w, http.StatusBadRequest, "validation_failed", "limit must be between 1 and 100", false)
			return
		}
		limit = int(n)
	}
	cursor := query.Get("cursor")
	if cursor != "" && !v1TagPattern.MatchString(cursor) {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "cursor must be a tag name", false)
		return
	}
	page, err := s.Service.ListRepositoryTags(r.Context(), userID, registryID, repo, cursor, limit)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, page)
}
```

Add imports `crypto/sha256`, `encoding/hex`, `regexp` and `sort` if they are
missing. Note that `regexp` is already used by `v1RegistrySlugPattern`.

Routing:
1. In the recognised-route switch, add
   `case len(sub) == 3 && sub[0] == "repos" && sub[2] == "tags" && r.Method == http.MethodGet: recognized = true`.
2. In `case "repos":`, before the closing of the case, add:

```go
		if len(sub) == 3 && sub[2] == "tags" && r.Method == http.MethodGet {
			if !v1RepoNamePattern.MatchString(sub[1]) {
				writeV1Error(w, http.StatusBadRequest, "validation_failed", "repository name must match ^[A-Za-z0-9._-]{1,100}$", false)
				return
			}
			s.handleV1ListRepositoryTags(w, r, registryID, sub[1])
			return
		}
```

- [ ] **Step 4: Update the contract.**
  1. Add the path with `get` and `operationId: listRepositoryTags`.
     - Tags `["repositories"]`, security `CookieSession`.
     - Parameters: `RegistryId`, plus path `repoName` (pattern
       `^[A-Za-z0-9._-]{1,100}$`).
     - Optional query `cursor` (pattern `^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$`)
       and `limit` (integer 1..100).
     - Responses: `200` → `TagPage`, plus `400`, `401` and `404` refs.
  2. Add the schemas:

```json
"Tag": {
  "type": "object",
  "properties": {
    "tag": {"type": "string", "pattern": "^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$"},
    "digest": {"type": "string", "pattern": "^sha256:[0-9a-f]{64}$"},
    "mediaType": {"type": "string"},
    "sizeBytes": {"type": ["integer", "null"], "format": "int64", "minimum": 0},
    "platform": {"type": "string", "enum": ["single", "multi"]}
  },
  "required": ["tag", "digest", "mediaType", "sizeBytes", "platform"],
  "additionalProperties": false
},
"TagPage": {
  "type": "object",
  "properties": {
    "registryId": {"type": "integer", "format": "int64", "minimum": 1},
    "repository": {"type": "string", "pattern": "^[A-Za-z0-9._-]{1,100}$"},
    "tags": {"type": "array", "items": {"$ref": "#/components/schemas/Tag"}},
    "repoUpdatedAt": {"type": ["string", "null"], "format": "date-time"},
    "nextCursor": {"type": ["string", "null"]}
  },
  "required": ["registryId", "repository", "tags", "repoUpdatedAt", "nextCursor"],
  "additionalProperties": false
}
```

  3. Add both to `oapiExpectedRequired`, and add
     `{"GET", "/api/v1/registries/{registryId}/repos/{repoName}/tags", "listRepositoryTags", "", "200", "TagPage"}`
     to `oapiExpectedOperations`.
  4. Add a `tagPage` example to `api/fixtures/repositories.json` using the
     single and multi shapes from the test. Use real 64-hex digests so the
     schema validates.

- [ ] **Step 5: Run the tests and confirm they pass.**

Run: `go test ./internal/controlplane/... -count=1`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add internal/controlplane/api_v1.go internal/controlplane/repository_tags_test.go internal/controlplane/openapi_contract_test.go api/openapi-v1.json api/fixtures/repositories.json
git commit -m "feat(controlplane): list repository tags with image size"
```

---

### Task 5: Pending invite list endpoint

**Files:**
- Modify: `internal/controlplane/api_v1.go`
  - recognised-route switch (the `invites` POST entry)
  - `case "invites":` dispatch (:494)
  - add `v1PendingInvite`, `v1PendingInviteList`, `ListPendingInvites`, `handleV1ListInvites`
- Modify: `api/openapi-v1.json`: `get` on `/api/v1/registries/{registryId}/invites`, schemas `PendingInvite`, `PendingInviteList`.
- Modify: `internal/controlplane/openapi_contract_test.go`
- Create: `internal/controlplane/invite_list_test.go`

**Interfaces:**
- Consumes: `Store.ListInvitesForRegistry`, `Service.requireCapability(ctx, userID, registryID, CapManageMembers)`, `Service.CreateInvite`, `Store.RevokeInvite`, `Store.AcceptInvite`.
- Produces: `GET /api/v1/registries/{registryId}/invites` → `PendingInviteList`.

- [ ] **Step 1: Write the failing tests.** Create `internal/controlplane/invite_list_test.go`:

```go
package controlplane

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

func TestV1ListPendingInvites(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "invites", "invites.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	id := reg.Registry.ID
	pending, _, err := h.service.CreateInvite(t.Context(), id, owner.ID, "pending@example.com", RoleReader)
	if err != nil {
		t.Fatal(err)
	}
	revoked, _, err := h.service.CreateInvite(t.Context(), id, owner.ID, "revoked@example.com", RoleReader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.RevokeInvite(t.Context(), id, revoked.ID); err != nil {
		t.Fatal(err)
	}
	expired, _, err := h.service.CreateInvite(t.Context(), id, owner.ID, "expired@example.com", RoleReader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.DB.ExecContext(t.Context(), `update registry_invites set expires_at = ? where id = ?`, "2000-01-01T00:00:00Z", expired.ID); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/registries/" + strconv.FormatInt(id, 10) + "/invites"
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusOK {
		t.Fatalf("list = %d %v", status, body)
	}
	assertV1Schema(t, "PendingInviteList", body)
	invites := body["invites"].([]any)
	if len(invites) != 1 || invites[0].(map[string]any)["email"] != "pending@example.com" || int64(invites[0].(map[string]any)["id"].(float64)) != pending.ID {
		t.Fatalf("invites = %v, want only the pending one", invites)
	}
	raw, _ := json.Marshal(body)
	for _, forbidden := range []string{"token", "manual_url", "accept"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("invite list leaked %q: %s", forbidden, raw)
		}
	}
}

func TestV1ListPendingInvitesRequiresManageMembers(t *testing.T) {
	h := newV1Harness(t)
	owner, _ := h.register(t, "owner2@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "invites2", "invites2.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	_, token, err := h.service.CreateInvite(t.Context(), reg.Registry.ID, owner.ID, "reader@example.com", RoleReader)
	if err != nil {
		t.Fatal(err)
	}
	reader, readerSession := h.register(t, "reader@example.com")
	if _, err := h.store.AcceptInvite(t.Context(), token, reader); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/invites"
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: readerSession})
	if status == http.StatusOK {
		t.Fatalf("reader must not list invites, got 200 %v", body)
	}
}
```

- [ ] **Step 2: Run the tests and confirm they fail.**

Run: `go test ./internal/controlplane -run TestV1ListPendingInvites -count=1`
Expected: FAIL, 404 from an unrecognised route.

- [ ] **Step 3: Implement.** In `internal/controlplane/api_v1.go`:

```go
type v1PendingInvite struct {
	ID        int64     `json:"id"`
	Email     string    `json:"email"`
	Role      string    `json:"role"`
	CreatedAt time.Time `json:"createdAt"`
	ExpiresAt time.Time `json:"expiresAt"`
}

type v1PendingInviteList struct {
	RegistryID int64             `json:"registryId"`
	Invites    []v1PendingInvite `json:"invites"`
}

// ListPendingInvites returns unexpired pending invites. It never exposes a
// token or accept link; those are shown only on create/resend.
func (s *Service) ListPendingInvites(ctx context.Context, userID, registryID int64) ([]v1PendingInvite, error) {
	if _, err := s.requireCapability(ctx, userID, registryID, CapManageMembers); err != nil {
		return nil, err
	}
	invites, err := s.Store.ListInvitesForRegistry(ctx, registryID)
	if err != nil {
		return nil, err
	}
	now := s.storageNow()
	out := []v1PendingInvite{}
	for _, invite := range invites {
		if invite.Status != "pending" || !invite.ExpiresAt.After(now) {
			continue
		}
		out = append(out, v1PendingInvite{ID: invite.ID, Email: invite.Email, Role: invite.Role, CreatedAt: invite.CreatedAt.UTC(), ExpiresAt: invite.ExpiresAt.UTC()})
	}
	return out, nil
}

func (s *HTTPServer) handleV1ListInvites(w http.ResponseWriter, r *http.Request, registryID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	invites, err := s.Service.ListPendingInvites(r.Context(), userID, registryID)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, v1PendingInviteList{RegistryID: registryID, Invites: invites})
}
```

Routing:
1. Change the recognised-route entry
   `case len(sub) == 1 && sub[0] == "invites" && r.Method == http.MethodPost:`
   to match both methods:

```go
	case len(sub) == 1 && sub[0] == "invites" && (r.Method == http.MethodPost || r.Method == http.MethodGet):
		recognized, allowBadRegistryID = true, r.Method == http.MethodPost
```

2. In `case "invites":`, add before the POST branch:

```go
		if len(sub) == 1 && r.Method == http.MethodGet {
			s.handleV1ListInvites(w, r, registryID)
			return
		}
```

- [ ] **Step 4: Update the contract.**
  1. Add `get` to `/api/v1/registries/{registryId}/invites` with
     `operationId: listInvites`.
     - Tags `["members"]`, security `CookieSession`.
     - Responses: `200` → `PendingInviteList`, plus `401` and `404` refs.
  2. Add the schemas:

```json
"PendingInvite": {
  "type": "object",
  "properties": {
    "id": {"type": "integer", "format": "int64", "minimum": 1},
    "email": {"type": "string", "format": "email"},
    "role": {"$ref": "#/components/schemas/Role"},
    "createdAt": {"type": "string", "format": "date-time"},
    "expiresAt": {"type": "string", "format": "date-time"}
  },
  "required": ["id", "email", "role", "createdAt", "expiresAt"],
  "additionalProperties": false
},
"PendingInviteList": {
  "type": "object",
  "properties": {
    "registryId": {"type": "integer", "format": "int64", "minimum": 1},
    "invites": {"type": "array", "items": {"$ref": "#/components/schemas/PendingInvite"}}
  },
  "required": ["registryId", "invites"],
  "additionalProperties": false
}
```

  3. Add both to `oapiExpectedRequired`, and add
     `{"GET", "/api/v1/registries/{registryId}/invites", "listInvites", "", "200", "PendingInviteList"}`
     to `oapiExpectedOperations`.
  4. Add a `pendingInviteList` example to `api/fixtures/members-invites.json`.
     The `fixtures contain no secrets` subtest guards it.

- [ ] **Step 5: Run the tests and confirm they pass.**

Run: `go test ./internal/controlplane/... -count=1`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add internal/controlplane/api_v1.go internal/controlplane/invite_list_test.go internal/controlplane/openapi_contract_test.go api/openapi-v1.json api/fixtures/members-invites.json
git commit -m "feat(controlplane): list pending invites without secrets"
```

---

### Task 6: Contract version 1.1.0 and dashboard compatibility

**Files:**
- Modify: `api/openapi-v1.json`: `info.version` → `"1.1.0"`.
- Modify: `docs/compatibility.md`: add a "Contract revisions" section.
- Regenerate: `dashboard/lib/api/types.ts` (`npm run generate:api`).
- Modify:
  - `dashboard/components/wizard/NameStep.tsx`
  - `dashboard/components/wizard/RegistryWizard.tsx:143-148`
  - `dashboard/components/registries/RegistryCard.tsx:31`
  - `dashboard/lib/registry.ts`: remove `validateRegistryHost` and `validateRegistryEnsName`.
- Modify the tests that reference the removed fields (from
  `grep -rln 'validateRegistryHost\|validateRegistryEnsName\|ensName' dashboard/tests dashboard/e2e`):
  - `tests/wizard-name-step.test.ts`
  - `tests/registry.test.ts`
  - `tests/wizard-flow.test.ts`
  - `tests/api-client.test.ts`
  - `tests/contract-validation.test.ts`
  - `tests/generated-client-go-conformance.test.ts`
  - `e2e/full-flow.spec.ts`
  - `e2e/auth-registries.spec.ts`

**Interfaces:**
- Consumes: the generated `createRegistry` body type `{ slug: string; anonymousPull?: boolean; storage?: RegistryStorageRequest }` and `RegistrySummary.ensName: string | null`.
- Produces: a dashboard that compiles, passes its tests, and creates registries
  with `{ slug }` only. The visual redesign is Plan 2.

- [ ] **Step 1: Bump the version and document it.** Set
  `"version": "1.1.0"` in `api/openapi-v1.json`. Append to `docs/compatibility.md`:

```markdown
## Contract revisions

### 1.1.0 (pre-release, amended in place)

`/api/v1` was frozen at 1.0.0 and is amended in place because nothing has
been released: there are no release tags and the dashboard, embedded in the
same binary, is the only client.

- `POST /api/v1/registries` takes `slug`, optional `anonymousPull` and
  optional `storage {sizeBytes, durationDays, redundancy}`. `host` and
  `ensName` are rejected with 400; the host is `<slug>.<CONTROLPLANE_REGISTRY_DOMAIN>`
  and the ENS name `<slug>.<CONTROLPLANE_ENS_SUFFIX>` (null when unset).
- `RegistrySummary.ensName` is nullable.
- New: `GET /api/v1/quote`, `GET /api/v1/registries/{id}/repos/{name}/tags`,
  `GET /api/v1/registries/{id}/invites`.
```

- [ ] **Step 2: Regenerate the client and observe the breakage.**

Run: `cd dashboard && npm run generate:api && npm run typecheck`
Expected: FAIL in `RegistryWizard.tsx` (`host`/`ensName` not in the body type).

- [ ] **Step 3: Make the minimal compatibility edits.**

`NameStep.tsx`:
1. Delete the `host`/`ensName` state, their two `TextField`s, and their
   validators and imports.
2. `RegistryNameFields` becomes `{ readonly slug: string }`, and `handleSubmit`
   calls `onSubmit({ slug })` after `validateRegistryName`.
3. Replace the doc comment with: "First wizard step. Collects the registry
   name; the server derives host and ENS name (contract 1.1.0)."

`RegistryWizard.tsx`: the request body becomes `body: { slug: fields.slug },`.

`RegistryCard.tsx`: replace line 31 with

```tsx
      {registry.ensName !== null ? <p className="registry-card__meta">{registry.ensName}</p> : null}
```

`lib/registry.ts`:
1. Delete `validateRegistryHost` and `validateRegistryEnsName`.
2. Update the header comment to say the create request requires only `slug`.

Tests:
1. Delete the host/ENS validator cases in `tests/registry.test.ts`, and the
   host/ENS input interactions in `tests/wizard-name-step.test.ts` and
   `tests/wizard-flow.test.ts`.
2. Change asserted create bodies to `{ slug: … }` in `tests/api-client.test.ts`,
   `e2e/full-flow.spec.ts` and `e2e/auth-registries.spec.ts`. Remove the
   `wizard-host-input`/`wizard-ens-input` fills.
3. Update create-request fixtures in `tests/contract-validation.test.ts` and
   `tests/generated-client-go-conformance.test.ts` to the 1.1.0 shape.

- [ ] **Step 4: Run all checks and confirm they pass.**

Run: `cd dashboard && npm run check:api && npm run typecheck && npm run lint && npm test && npx playwright test`
Expected: all PASS.

Run: `npm run build:embedded && cd .. && go test ./internal/controlplane -run Dashboard -count=1`
Expected: PASS. The embedded export is in sync.

- [ ] **Step 5: Commit**

```bash
git add api/openapi-v1.json docs/compatibility.md dashboard
git commit -m "feat(api): publish contract 1.1.0 and adapt dashboard"
```

---

### Task 7: Registry accepts any control-plane-resolved host

**Files:**
- Create: `internal/auth/resolved_service.go`
- Modify: `cmd/registry/main.go`, `buildAuthenticator` (:950) and its doc comment (:925–948).
- Test:
  - `cmd/registry/main_test.go`
  - `internal/registry/resolved_host_auth_test.go` (create)

**Interfaces:**
- Consumes: `verifyRegistryToken(keys, issuer, service, raw, repository, action)`, `verifyRegistryTokenClaims(keys, issuer, service, raw)`, `identityPrincipal(claims)` (all in `internal/auth`).
- Produces:
  - `func NewResolvedServiceVerifier(keys PublicKeySet, issuer string) (*ResolvedServiceVerifier, error)`
  - its `Verify`/`VerifyIdentity` methods, which satisfy `registry.TokenVerifier` and `registry.IdentityVerifier`.

- [ ] **Step 1: Write the failing tests.** Append to `cmd/registry/main_test.go`:

```go
func TestBuildAuthenticatorControlplaneModeBindsResolvedHost(t *testing.T) {
	key := newConfigTestKey(t)
	t.Setenv("REGISTRY_RESOLUTION_MODE", "controlplane")
	t.Setenv("REGISTRY_TOKEN_PUBLIC_KEYS_FILE", writeConfigJWKS(t, key))
	t.Setenv("REGISTRY_TOKEN_ISSUER", configIssuer)
	t.Setenv("REGISTRY_TOKEN_AUDIENCE", "")
	authen, err := buildAuthenticator()
	if err != nil {
		t.Fatalf("controlplane mode must build without an audience allowlist: %v", err)
	}
	bearer := authen.(registry.BearerAuthenticator)
	issuer, err := auth.NewRegistryTokenIssuer(key.priv, configIssuer, configKeyID)
	if err != nil {
		t.Fatal(err)
	}
	token := func(service string) string {
		raw, err := issuer.Issue(context.Background(), auth.RegistryTokenRequest{Subject: configSubject, Service: service, Repository: configRepo, Actions: []auth.Action{auth.ActionPull}, TTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	alice := token("alice.localhost")
	if _, err := bearer.Authenticate(context.Background(), "Bearer "+alice, "alice.localhost", configRepo, auth.ActionPull); err != nil {
		t.Fatalf("token for the resolved host must verify: %v", err)
	}
	if _, err := bearer.Authenticate(context.Background(), "Bearer "+alice, "bob.localhost", configRepo, auth.ActionPull); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("a token for another registry host must fail closed, got %v", err)
	}
	if _, err := bearer.Authenticate(context.Background(), "Bearer "+token("bob.localhost"), "bob.localhost", configRepo, auth.ActionPull); err != nil {
		t.Fatalf("each resolved host verifies its own token: %v", err)
	}
	if _, err := bearer.Authenticate(context.Background(), "Bearer "+alice, "", configRepo, auth.ActionPull); !errors.Is(err, auth.ErrInvalidToken) {
		t.Fatalf("an empty service must fail closed, got %v", err)
	}
}

func TestBuildAuthenticatorControlplaneModeRejectsAudienceAllowlist(t *testing.T) {
	key := newConfigTestKey(t)
	t.Setenv("REGISTRY_RESOLUTION_MODE", "controlplane")
	t.Setenv("REGISTRY_TOKEN_PUBLIC_KEYS_FILE", writeConfigJWKS(t, key))
	t.Setenv("REGISTRY_TOKEN_ISSUER", configIssuer)
	t.Setenv("REGISTRY_TOKEN_AUDIENCE", "alice.localhost")
	if _, err := buildAuthenticator(); err == nil {
		t.Fatal("REGISTRY_TOKEN_AUDIENCE in controlplane mode must fail startup")
	}
}
```

Create `internal/registry/resolved_host_auth_test.go`. It proves an unresolved
host never reaches token verification:

```go
package registry

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/uncloud-registry/registry/internal/auth"
)

type countingAuthenticator struct{ calls int }

func (c *countingAuthenticator) Authenticate(context.Context, string, string, string, auth.Action) (auth.Principal, error) {
	c.calls++
	return auth.Principal{}, auth.ErrInvalidToken
}

func TestUnresolvedHostNeverReachesAuthenticator(t *testing.T) {
	h, _, _, _, serverURL := task14World(t)
	h.Resolver.Registries = failingRegistryResolver{err: errors.New("unknown registry host")}
	counter := &countingAuthenticator{}
	h.Authenticator = counter
	req, err := http.NewRequest(http.MethodGet, serverURL+"/v2/backend/api/tags/list", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer anything")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode < 400 {
		t.Fatalf("unresolved host status = %d, want an error", resp.StatusCode)
	}
	if counter.calls != 0 {
		t.Fatalf("authenticator called %d times for an unresolved host", counter.calls)
	}
}
```

- [ ] **Step 2: Run the tests and confirm they fail.**

Run: `go test ./cmd/registry -run ControlplaneMode -count=1 && go test ./internal/registry -run TestUnresolvedHostNeverReachesAuthenticator -count=1`
Expected:
- The `cmd/registry` tests FAIL, because building with an empty audience errors.
- The handler test PASSES already. It is a regression guard for the invariant
  the new verifier relies on.

- [ ] **Step 3: Implement.** Create `internal/auth/resolved_service.go`:

```go
package auth

import (
	"errors"
	"strings"
)

// ResolvedServiceVerifier validates registry tokens for a registry process
// whose hosts are resolved dynamically (REGISTRY_RESOLUTION_MODE=controlplane).
// The handler resolves the request host to a registry BEFORE authentication
// and passes only that resolved host as service; unknown hosts never reach
// this verifier. A token's service claim and single audience must equal the
// service exactly, so a token minted for one registry never verifies on
// another.
type ResolvedServiceVerifier struct {
	keys   PublicKeySet
	issuer string
}

func NewResolvedServiceVerifier(keys PublicKeySet, issuer string) (*ResolvedServiceVerifier, error) {
	if keys == nil {
		return nil, errors.New("registry token verifier requires a public key set")
	}
	if strings.TrimSpace(issuer) == "" {
		return nil, errors.New("registry token issuer is required")
	}
	return &ResolvedServiceVerifier{keys: keys, issuer: issuer}, nil
}

func validResolvedService(service string) bool {
	return service != "" && service == strings.TrimSpace(service)
}

func (v *ResolvedServiceVerifier) Verify(raw, service, repository string, action Action) (Principal, error) {
	if !validResolvedService(service) {
		return Principal{}, ErrServiceNotAllowed
	}
	return verifyRegistryToken(v.keys, v.issuer, service, raw, repository, action)
}

func (v *ResolvedServiceVerifier) VerifyIdentity(raw, service string) (Principal, error) {
	if !validResolvedService(service) {
		return Principal{}, ErrServiceNotAllowed
	}
	claims, err := verifyRegistryTokenClaims(v.keys, v.issuer, service, raw)
	if err != nil {
		return Principal{}, err
	}
	return identityPrincipal(claims)
}
```

In `cmd/registry/main.go`, `buildAuthenticator`: after loading `issuer`,
replace the audience parse and `NewMultiServiceVerifier` block with:

```go
	if envOrDefault("REGISTRY_RESOLUTION_MODE", "static") == "controlplane" {
		if os.Getenv("REGISTRY_TOKEN_AUDIENCE") != "" {
			return nil, fmt.Errorf("registry token verification configuration: REGISTRY_TOKEN_AUDIENCE must be unset when REGISTRY_RESOLUTION_MODE=controlplane (hosts come from the control plane)")
		}
		keys, err := auth.LoadJWKSFromFile(jwksPath)
		if err != nil {
			return nil, err
		}
		verifier, err := auth.NewResolvedServiceVerifier(keys, issuer)
		if err != nil {
			return nil, fmt.Errorf("registry token verification configuration: %w", err)
		}
		return registry.BearerAuthenticator{Tokens: verifier}, nil
	}
	// Read the RAW value: envRequired would trim surrounding whitespace, which
	// must instead reach ParseAudienceAllowlist so it can be rejected (the
	// strict list contract also covers the empty/blank cases).
	audiences, err := auth.ParseAudienceAllowlist(os.Getenv("REGISTRY_TOKEN_AUDIENCE"))
```

The rest of the function, from `audiences` onwards, is unchanged.

Update the doc comment's `REGISTRY_TOKEN_AUDIENCE` bullet to add: "Must be
unset in `REGISTRY_RESOLUTION_MODE=controlplane`, where the verifier binds
each token to the exact host the control plane resolved for the request."

- [ ] **Step 4: Run the tests and confirm they pass.**

Run: `go test ./internal/auth/... ./internal/registry/... ./cmd/registry/... -count=1`
Expected: PASS. The existing static-mode audience tests are unchanged and green.

- [ ] **Step 5: Commit**

```bash
git add internal/auth/resolved_service.go cmd/registry/main.go cmd/registry/main_test.go internal/registry/resolved_host_auth_test.go
git commit -m "feat(registry): bind tokens to control-plane-resolved hosts"
```

---

### Task 8: Testbed wiring and end-to-end check

**Files:**
- Modify: `scripts/e2e/testbed.sh`. Stop writing `REGISTRY_TOKEN_AUDIENCE=…` (line ~84) and strip it from an existing `stack.env`.
- Modify: `compose.testbed.yaml`. Remove the `REGISTRY_TOKEN_AUDIENCE` line from the registry service; `CONTROLPLANE_REGISTRY_DOMAIN` already defaults to `localhost`.

**Interfaces:**
- Consumes: Tasks 1 to 7.
- Produces: a testbed where any newly created registry is pushable at
  `<slug>.localhost` with no restart.

- [ ] **Step 1: Edit the testbed.**
  1. In `init_env`, remove the line that writes `REGISTRY_TOKEN_AUDIENCE`.
  2. Right after the existing `stack.env` is ensured, add:

```bash
  # Controlplane resolution binds tokens to resolved hosts; a static audience
  # allowlist must not be set (the registry refuses to start with one).
  if grep -q '^REGISTRY_TOKEN_AUDIENCE=' "$E2E_ENV_FILE"; then
    python3 - "$E2E_ENV_FILE" <<'PY'
import sys
p = sys.argv[1]
lines = [l for l in open(p).read().splitlines() if not l.startswith("REGISTRY_TOKEN_AUDIENCE=")]
open(p, "w").write("\n".join(lines) + "\n")
PY
  fi
```

  3. In `compose.testbed.yaml`, delete
     `REGISTRY_TOKEN_AUDIENCE: ${REGISTRY_TOKEN_AUDIENCE:-}`.

- [ ] **Step 2: Rebuild and bring the stack up.**

Run: `bash -n scripts/e2e/testbed.sh && docker compose -f compose.testbed.yaml config -q && bash scripts/e2e/testbed.sh up --build`
Expected: the stack starts, and `bash scripts/e2e/testbed.sh status` shows
controlplane `readyz: 200` and the registry running.

- [ ] **Step 3: Create a registry through the API and push to its derived host.**
  1. Sign in on the dashboard and create registry `e2eslug` with the default
     storage. Its host must read `e2eslug.localhost`.
  2. Fund it with
     `bash scripts/e2e/testbed.sh fund <funding address> 1 10`.
  3. Wait for `ready`.
  4. Push and pull:

```bash
docker login e2eslug.localhost        # dashboard email + password
docker pull alpine:3.20 && docker tag alpine:3.20 e2eslug.localhost/app:v1
docker push e2eslug.localhost/app:v1
curl -sk -b "<session cookie>" https://controlplane.localhost/api/v1/registries/<id>/repos/app/tags
```

Expected:
- The push succeeds with no registry restart.
- The tags response lists `v1` with `platform: "single"` and a non-null
  `sizeBytes`.
- `docker pull e2eslug.localhost/app:v1` from another registry's token scope
  is rejected.

- [ ] **Step 4: Commit**

```bash
git add scripts/e2e/testbed.sh compose.testbed.yaml
git commit -m "chore(testbed): resolve registry hosts dynamically"
```
