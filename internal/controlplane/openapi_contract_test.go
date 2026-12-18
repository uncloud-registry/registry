package controlplane

// TestOpenAPIV1Contract freezes the sole Phase 4/5 wire contract in
// api/openapi-v1.json. It is intentionally standard-library-only: it parses the
// OpenAPI 3.1 document, enforces the frozen route/operationId/security surface,
// recursively resolves every local $ref, pins enums and per-operation
// request/response refs, rejects JSON number/integer declarations for token
// amounts, and validates every canonical fixture against its named component
// schema. It fails before api/openapi-v1.json exists so the contract is authored
// against a real RED.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	oapiV1DocRelPath = "../../api/openapi-v1.json"
	oapiFixtureRel   = "../../api/fixtures"
	// oapiDecimalAmount is the canonical base-unit decimal string pattern.
	oapiDecimalAmount = `^(0|[1-9][0-9]*)$`
	// oapiIntegerSyntax is the only accepted JSON integer syntax (no leading
	// zeros, no decimal point, no exponent, optional minus).
	oapiIntegerSyntax = `^-?(0|[1-9][0-9]*)$`
	// Field-scoped placeholder values. No other placeholder form is allowed.
	oapiCSRFPlaceholder      = "csrfToken-placeholder"
	oapiManualURLPlaceholder = "https://registry.example.com/accept?token=manual_url-placeholder"
)

// oapiOperation is one frozen method/path/operationId plus the pinned request
// and success response schema component names.
type oapiOperation struct {
	Method        string
	Path          string
	ID            string
	Request       string // "" means the operation must not declare a request body
	SuccessStatus string
	SuccessSchema string
}

// oapiExpectedOperations is the exact Task 4.0a route and operation ID freeze.
var oapiExpectedOperations = []oapiOperation{
	{"GET", "/api/v1/session", "getSession", "", "200", "Session"},
	{"GET", "/api/v1/chain", "getChain", "", "200", "Chain"},
	{"GET", "/api/v1/registry-naming", "getRegistryNaming", "", "200", "RegistryNaming"},
	{"GET", "/api/v1/quote", "getStorageQuote", "", "200", "StorageQuote"},
	{"GET", "/api/v1/registries", "listRegistries", "", "200", "RegistryList"},
	{"POST", "/api/v1/registries", "createRegistry", "RegistryCreateRequest", "201", "RegistryDetail"},
	{"GET", "/api/v1/registries/{registryId}", "getRegistry", "", "200", "RegistryDetail"},
	{"PATCH", "/api/v1/registries/{registryId}", "updateRegistrySettings", "RegistrySettingsUpdate", "200", "RegistrySummary"},
	{"GET", "/api/v1/registries/{registryId}/quote", "getRegistryQuote", "", "200", "RegistryQuote"},
	{"POST", "/api/v1/registries/{registryId}/retry", "retryRegistry", "", "202", "RegistryRetryResult"},
	{"GET", "/api/v1/registries/{registryId}/stamps", "listStamps", "", "200", "StampList"},
	{"GET", "/api/v1/registries/{registryId}/stamps/{batchId}/topup-quote", "getTopUpQuote", "", "200", "TopUpQuote"},
	{"POST", "/api/v1/registries/{registryId}/stamps/{batchId}/topup", "startTopUp", "TopUpStartRequest", "202", "Operation"},
	{"GET", "/api/v1/registries/{registryId}/repos", "listRepositories", "", "200", "RepositoryList"},
	{"POST", "/api/v1/registries/{registryId}/repos", "createRepository", "RepositoryCreateRequest", "201", "Repository"},
	{"GET", "/api/v1/registries/{registryId}/repos/{repoName}/tags", "listRepositoryTags", "", "200", "TagPage"},
	{"GET", "/api/v1/registries/{registryId}/members", "listMembers", "", "200", "MemberList"},
	{"PATCH", "/api/v1/registries/{registryId}/members/{memberId}", "updateMemberRole", "MemberRoleUpdateRequest", "200", "Member"},
	{"GET", "/api/v1/registries/{registryId}/invites", "listInvites", "", "200", "PendingInviteList"},
	{"POST", "/api/v1/registries/{registryId}/invites", "createInvite", "InviteCreateRequest", "201", "Invite"},
	{"POST", "/api/v1/registries/{registryId}/invites/{inviteId}/resend", "resendInvite", "", "200", "Invite"},
	{"POST", "/api/v1/invites/accept", "acceptInvite", "InviteAcceptRequest", "200", "InviteAcceptResult"},
}

// oapiExpectedResponses pins each reusable error response to its HTTP status, its
// fixed error code, its canonical retryable value, and the dedicated closed
// response schema that normatively constrains both.
var oapiExpectedResponses = []struct {
	Name      string
	Status    string
	Code      string
	Schema    string
	Retryable bool
}{
	{"BadRequest", "400", "validation_failed", "BadRequestError", false},
	{"Unauthenticated", "401", "unauthenticated", "UnauthenticatedError", false},
	{"PaymentRequired", "402", "insufficient_funds", "PaymentRequiredError", true},
	{"Forbidden", "403", "csrf_invalid", "ForbiddenError", false},
	{"NotFound", "404", "not_found", "NotFoundError", false},
	{"Conflict", "409", "conflict", "ConflictError", false},
	{"QuoteExpired", "410", "quote_expired", "QuoteExpiredError", true},
	{"Locked", "423", "operation_in_progress", "LockedError", true},
	{"BadGateway", "502", "transaction_failed", "BadGatewayError", true},
	{"ServiceUnavailable", "503", "chain_unavailable", "ServiceUnavailableError", true},
}

// oapiExpectedRequired pins the EXACT required-property set of every named
// component object schema (any schema that declares properties). Adding or
// removing a required member fails the test.
var oapiExpectedRequired = map[string][]string{
	"User":                       {"id", "email", "createdAt"},
	"Session":                    {"user", "csrfToken"},
	"Chain":                      {"chainId", "chainName", "rpcUrl", "bzzContractAddress", "postageContractAddress", "blockTimeSeconds"},
	"RegistryNaming":             {"registryDomain", "ensSuffix"},
	"Capabilities":               {"canPull", "canPush", "canCreateRepo", "canManageMembers", "canTopUp"},
	"Member":                     {"id", "userId", "email", "role", "isOwner", "capabilities", "policyState", "createdAt"},
	"MemberList":                 {"registryId", "members"},
	"PendingInvite":              {"id", "email", "role", "createdAt", "expiresAt"},
	"PendingInviteList":          {"registryId", "invites"},
	"MemberRoleUpdateRequest":    {"role"},
	"InviteCreateRequest":        {"email", "role"},
	"InviteAcceptRequest":        {"token"},
	"InviteAcceptResult":         {"registryId", "memberId", "role", "accepted"},
	"RegistrySummary":            {"id", "slug", "host", "ensName", "feedOwnerAddress", "fundingAddress", "anonymousPull", "lifecycleState", "defaultBatchId", "createdAt"},
	"RegistryQuote":              {"registryId", "sizeBytes", "durationDays", "redundancy", "depth", "bucketDepth", "blocks", "pricePerChunk", "bzzPerChunk", "totalBzz", "nativeGasCost", "validForSeconds", "expiresAt"},
	"StorageQuote":               {"sizeBytes", "durationDays", "redundancy", "depth", "bucketDepth", "blocks", "pricePerChunk", "bzzPerChunk", "totalBzz", "nativeGasCost", "validForSeconds", "expiresAt"},
	"RegistryDetail":             {"registry", "quote", "lifecycle", "operation"},
	"RegistryList":               {"registries"},
	"RegistryCreateRequest":      {"slug"},
	"RegistryStorageRequest":     {"sizeBytes", "durationDays", "redundancy"},
	"RegistrySettingsUpdate":     {"anonymousPull"},
	"Operation":                  {"id", "registryId", "kind", "state", "createdAt", "updatedAt"},
	"RegistryLifecycle":          {"registryId", "state", "operationState", "retryable", "updatedAt"},
	"RegistryRetryResult":        {"registryId", "accepted", "state", "operation"},
	"Stamp":                      {"batchId", "label", "management", "depth", "bucketDepth", "utilizationBps", "capacityBytes", "remainingBalance", "lastPrice", "estimatedExpiryAt", "expiresInSeconds", "status"},
	"StampList":                  {"registryId", "stamps"},
	"TopUpQuote":                 {"batchId", "days", "topUpAmount", "nativeGasCost", "lastPrice", "validForSeconds", "expiresAt"},
	"TopUpStartRequest":          {"days"},
	"Repository":                 {"name", "mode", "batchId", "tagCount", "lastPushAt", "createdAt"},
	"RepositoryList":             {"registryId", "repositories"},
	"Tag":                        {"tag", "digest", "mediaType", "sizeBytes", "platform"},
	"TagPage":                    {"registryId", "repository", "tags", "repoUpdatedAt", "nextCursor"},
	"Error":                      {"code", "message", "retryable"},
	"ErrorEnvelope":              {"error"},
	"InviteSent":                 {"id", "registryId", "email", "role", "delivery", "invitedBy", "expiresAt", "createdAt"},
	"InviteFailed":               {"id", "registryId", "email", "role", "delivery", "invitedBy", "expiresAt", "createdAt"},
	"InviteManual":               {"id", "registryId", "email", "role", "delivery", "manual_url", "invitedBy", "expiresAt", "createdAt"},
	"RepositoryCreateManagement": {"name", "mode"},
	"RepositoryCreateDedicated":  {"name", "mode", "sizeBytes", "durationDays", "redundancy"},
	"BadRequestError":            {"error"},
	"UnauthenticatedError":       {"error"},
	"PaymentRequiredError":       {"error"},
	"ForbiddenError":             {"error"},
	"NotFoundError":              {"error"},
	"ConflictError":              {"error"},
	"QuoteExpiredError":          {"error"},
	"LockedError":                {"error"},
	"BadGatewayError":            {"error"},
	"ServiceUnavailableError":    {"error"},
}

// oapiExpectedErrorStatuses pins the EXACT set of 4xx/5xx statuses declared by
// every operation, so deleting or adding an error response fails the test.
var oapiExpectedErrorStatuses = map[string][]string{
	"getSession":             {"401"},
	"getChain":               {"401", "503"},
	"getRegistryNaming":      {"401", "503"},
	"getStorageQuote":        {"400", "401", "503"},
	"listRegistries":         {"401"},
	"createRegistry":         {"400", "401", "403", "409", "503"},
	"getRegistry":            {"401", "404"},
	"updateRegistrySettings": {"400", "401", "403", "404"},
	"getRegistryQuote":       {"401", "404", "503"},
	"retryRegistry":          {"400", "401", "403", "404", "409", "503"},
	"listStamps":             {"401", "404"},
	"getTopUpQuote":          {"400", "401", "404", "503"},
	"startTopUp":             {"400", "401", "402", "403", "404", "409", "410", "423", "503"},
	"listRepositories":       {"401", "404", "503"},
	"createRepository":       {"400", "401", "403", "404", "409", "503"},
	"listRepositoryTags":     {"400", "401", "404", "503"},
	"listMembers":            {"401", "404"},
	"updateMemberRole":       {"400", "401", "403", "404", "409"},
	"listInvites":            {"401", "404", "503"},
	"createInvite":           {"400", "401", "403", "404", "409", "502"},
	"resendInvite":           {"400", "401", "403", "404", "409", "502"},
	"acceptInvite":           {"400", "401", "403", "404", "409"},
}

// oapiExpectedEnums pins the exact enum sets.
var oapiExpectedEnums = map[string][]string{
	"LifecycleState": {"created", "awaiting_funds", "funded", "buying", "publishing", "ready", "failed"},
	"OperationState": {"pending", "running", "succeeded", "failed"},
	"Role":           {"admin", "maintainer", "writer", "reader"},
	"DeliveryState":  {"sent", "failed", "manual"},
	"StampStatus":    {"active", "expiring", "expired"},
	"Redundancy":     {"none", "medium"},
	"PolicyState":    {"current", "pending"},
	"RepositoryMode": {"management", "dedicated"},
	"Error":          {"validation_failed", "unauthenticated", "csrf_invalid", "not_found", "conflict", "chain_unavailable", "quote_expired", "operation_in_progress", "insufficient_funds", "transaction_failed"},
}

// oapiImplementedFormats is every string/integer format the validator supports;
// the contract must not use a format outside this set.
var oapiImplementedFormats = map[string]bool{
	"date-time": true,
	"email":     true,
	"uri":       true,
	"int64":     true,
}

// oapiFixtureFiles is the complete set of canonical fixture files.
var oapiFixtureFiles = []string{
	"session-authenticated.json",
	"chain.json",
	"registry-naming.json",
	"registries.json",
	"registry-lifecycle.json",
	"quote.json",
	"stamps.json",
	"repositories.json",
	"members-invites.json",
	"errors.json",
}

// oapiFixtureEntry maps one named fixture example to one component schema. Every
// named entry in every fixture file must appear here, and every entry here must
// exist in its file (both directions are enforced).
type oapiFixtureEntry struct {
	File   string
	Entry  string
	Schema string
}

var oapiFixtureManifest = []oapiFixtureEntry{
	{"session-authenticated.json", "authenticatedSession", "Session"},
	{"session-authenticated.json", "sessionUser", "User"},

	{"chain.json", "mainnetChain", "Chain"},
	{"chain.json", "sepoliaChain", "Chain"},
	{"registry-naming.json", "withEns", "RegistryNaming"},
	{"registry-naming.json", "withoutEns", "RegistryNaming"},

	{"registries.json", "registrySummary", "RegistrySummary"},
	{"registries.json", "registryDetail", "RegistryDetail"},
	{"registries.json", "registryList", "RegistryList"},
	{"registries.json", "registryCreateRequest", "RegistryCreateRequest"},

	{"registry-lifecycle.json", "lifecycleCreated", "RegistryLifecycle"},
	{"registry-lifecycle.json", "lifecycleReady", "RegistryLifecycle"},
	{"registry-lifecycle.json", "lifecycleFailed", "RegistryLifecycle"},
	{"registry-lifecycle.json", "updateSettingsRequest", "RegistrySettingsUpdate"},
	{"registry-lifecycle.json", "retryResult", "RegistryRetryResult"},

	{"quote.json", "registryQuote", "RegistryQuote"},
	{"quote.json", "topUpQuote", "TopUpQuote"},

	{"stamps.json", "managementStamp", "Stamp"},
	{"stamps.json", "expiringStamp", "Stamp"},
	{"stamps.json", "stampList", "StampList"},
	{"stamps.json", "topUpStartRequest", "TopUpStartRequest"},
	{"stamps.json", "topUpOperation", "Operation"},

	{"repositories.json", "managementRepository", "Repository"},
	{"repositories.json", "dedicatedRepository", "Repository"},
	{"repositories.json", "repositoryList", "RepositoryList"},
	{"repositories.json", "repositoryCreateManagementRequest", "RepositoryCreateRequest"},
	{"repositories.json", "repositoryCreateRequest", "RepositoryCreateRequest"},
	{"repositories.json", "tagPage", "TagPage"},

	{"members-invites.json", "adminMember", "Member"},
	{"members-invites.json", "writerMember", "Member"},
	{"members-invites.json", "memberList", "MemberList"},
	{"members-invites.json", "pendingInviteList", "PendingInviteList"},
	{"members-invites.json", "updateMemberRoleRequest", "MemberRoleUpdateRequest"},
	{"members-invites.json", "sentInvite", "Invite"},
	{"members-invites.json", "failedInvite", "Invite"},
	{"members-invites.json", "manualInvite", "Invite"},
	{"members-invites.json", "inviteCreateRequest", "InviteCreateRequest"},
	{"members-invites.json", "inviteAcceptRequest", "InviteAcceptRequest"},
	{"members-invites.json", "inviteAcceptResult", "InviteAcceptResult"},

	{"errors.json", "validationFailed", "BadRequestError"},
	{"errors.json", "unauthenticated", "UnauthenticatedError"},
	{"errors.json", "csrfInvalid", "ForbiddenError"},
	{"errors.json", "notFound", "NotFoundError"},
	{"errors.json", "conflict", "ConflictError"},
	{"errors.json", "chainUnavailable", "ServiceUnavailableError"},
	{"errors.json", "quoteExpired", "QuoteExpiredError"},
	{"errors.json", "operationInProgress", "LockedError"},
	{"errors.json", "insufficientFunds", "PaymentRequiredError"},
	{"errors.json", "transactionFailed", "BadGatewayError"},
}

func TestOpenAPIV1Contract(t *testing.T) {
	doc := oapiLoadDoc(t)
	fixtures := oapiLoadFixtures(t)

	t.Run("openapi version", func(t *testing.T) {
		if got, _ := doc["openapi"].(string); got != "3.1.0" {
			t.Fatalf("openapi = %q, want 3.1.0", got)
		}
	})

	t.Run("description documents coexistence", func(t *testing.T) {
		info, _ := doc["info"].(map[string]any)
		desc, _ := info["description"].(string)
		if !strings.Contains(desc, "/api/v1") {
			t.Fatalf("info.description must reference /api/v1")
		}
		if !strings.Contains(strings.ToLower(desc), "coexist") {
			t.Fatalf("info.description must record that legacy surfaces coexist outside /api/v1")
		}
	})

	t.Run("security schemes", func(t *testing.T) {
		schemes := oapiComponentMap(t, doc, "securitySchemes")
		cookie, ok := schemes["CookieSession"].(map[string]any)
		if !ok {
			t.Fatalf("missing CookieSession security scheme")
		}
		if cookie["type"] != "apiKey" || cookie["in"] != "cookie" || cookie["name"] == nil {
			t.Fatalf("CookieSession must be an apiKey cookie scheme, got %v", cookie)
		}
		csrf, ok := schemes["CSRFToken"].(map[string]any)
		if !ok {
			t.Fatalf("missing CSRFToken security scheme")
		}
		if csrf["type"] != "apiKey" || csrf["in"] != "header" || csrf["name"] != "X-CSRF-Token" {
			t.Fatalf("CSRFToken must be apiKey header X-CSRF-Token, got %v", csrf)
		}
	})

	routes := oapiRouteIndex(t, doc)

	t.Run("routes and operation ids", func(t *testing.T) {
		want := map[string]string{}
		ids := map[string]string{}
		for _, e := range oapiExpectedOperations {
			key := e.Method + " " + e.Path
			want[key] = e.ID
			if prev, dup := ids[e.ID]; dup {
				t.Fatalf("duplicate expected operationId %q on %s and %s", e.ID, prev, key)
			}
			ids[e.ID] = key
		}
		for key, id := range want {
			got, ok := routes[key]
			if !ok {
				t.Errorf("declared contract is missing %s", key)
				continue
			}
			if got != id {
				t.Errorf("%s operationId = %q, want %q", key, got, id)
			}
		}
		for key := range routes {
			if _, ok := want[key]; !ok {
				t.Errorf("contract declares unexpected operation %s", key)
			}
		}
	})

	t.Run("exact error status set per operation", func(t *testing.T) {
		ops := oapiOperationsByID(doc)
		for _, spec := range oapiExpectedOperations {
			op, ok := ops[spec.ID]
			if !ok {
				t.Errorf("operation %s not found", spec.ID)
				continue
			}
			var got []string
			responses, _ := op["responses"].(map[string]any)
			for status := range responses {
				if status[0] == '4' || status[0] == '5' {
					got = append(got, status)
				}
			}
			sort.Strings(got)
			want, pinned := oapiExpectedErrorStatuses[spec.ID]
			if !pinned {
				t.Errorf("operation %s has no pinned error status set", spec.ID)
				continue
			}
			if !oapiSameSet(got, want) {
				t.Errorf("%s error statuses = %v, want exactly %v", spec.ID, got, want)
			}
		}
		for id := range oapiExpectedErrorStatuses {
			if _, ok := ops[id]; !ok {
				t.Errorf("oapiExpectedErrorStatuses lists unknown operation %s", id)
			}
		}
	})

	t.Run("explicit responses", func(t *testing.T) {
		paths, _ := doc["paths"].(map[string]any)
		for path, item := range paths {
			opMap, _ := item.(map[string]any)
			for method, raw := range opMap {
				m := strings.ToLower(method)
				if !oapiIsMethod(m) {
					continue
				}
				op, _ := raw.(map[string]any)
				responses, ok := op["responses"].(map[string]any)
				if !ok || len(responses) == 0 {
					t.Errorf("%s %s: missing responses", strings.ToUpper(m), path)
					continue
				}
				success, errResp := false, false
				for status := range responses {
					switch status[0] {
					case '2':
						success = true
					case '4', '5':
						errResp = true
					}
				}
				if !success {
					t.Errorf("%s %s: no explicit success response", strings.ToUpper(m), path)
				}
				if !errResp {
					t.Errorf("%s %s: no explicit error response", strings.ToUpper(m), path)
				}
			}
		}
	})

	t.Run("security requirements", func(t *testing.T) {
		paths, _ := doc["paths"].(map[string]any)
		for path, item := range paths {
			opMap, _ := item.(map[string]any)
			for method, raw := range opMap {
				m := strings.ToLower(method)
				if !oapiIsMethod(m) {
					continue
				}
				op, _ := raw.(map[string]any)
				secs, _ := op["security"].([]any)
				if len(secs) != 1 {
					t.Errorf("%s %s: must declare exactly one security requirement object, got %d", strings.ToUpper(m), path, len(secs))
					continue
				}
				req, _ := secs[0].(map[string]any)
				wantKeys := map[string]bool{"CookieSession": true}
				if m == "post" || m == "patch" {
					wantKeys = map[string]bool{"CookieSession": true, "CSRFToken": true}
				}
				if len(req) != len(wantKeys) {
					t.Errorf("%s %s: security requirement keys = %v, want exactly %v", strings.ToUpper(m), path, oapiKeys(req), wantKeys)
				}
				for k := range wantKeys {
					if _, ok := req[k]; !ok {
						t.Errorf("%s %s: security requirement missing %s", strings.ToUpper(m), path, k)
					}
				}
				for k := range req {
					if !wantKeys[k] {
						t.Errorf("%s %s: security requirement has unexpected scheme %s", strings.ToUpper(m), path, k)
					}
				}
			}
		}
	})

	t.Run("legacy surfaces are not declared", func(t *testing.T) {
		paths, _ := doc["paths"].(map[string]any)
		for path := range paths {
			if !strings.HasPrefix(path, "/api/v1/") {
				t.Errorf("path %q is outside the frozen /api/v1 surface", path)
			}
			for _, legacy := range []string{"/ui", "/token", "/internal"} {
				if path == legacy || strings.HasPrefix(path, legacy+"/") {
					t.Errorf("legacy path %q must not be declared as an alias", path)
				}
			}
		}
	})

	t.Run("refs are local and resolvable", func(t *testing.T) {
		refs := oapiCollectRefs(doc)
		v := &oapiValidator{root: doc}
		for _, site := range refs {
			if !strings.HasPrefix(site.Ref, "#/") {
				t.Errorf("%s: external $ref %q is not allowed", site.Path, site.Ref)
				continue
			}
			if _, err := v.resolve(site.Ref); err != nil {
				t.Errorf("%s: dangling $ref: %v", site.Path, err)
			}
		}
	})

	t.Run("operation media and schema refs", func(t *testing.T) {
		ops := oapiOperationsByID(doc)
		schemas := oapiComponentMap(t, doc, "schemas")
		errResponses := oapiResponseIndex()
		for _, spec := range oapiExpectedOperations {
			op, ok := ops[spec.ID]
			if !ok {
				t.Errorf("operation %s not found", spec.ID)
				continue
			}
			rb, hasBody := op["requestBody"].(map[string]any)
			if spec.Request == "" {
				if hasBody {
					t.Errorf("%s: must not declare a request body", spec.ID)
				}
			} else {
				if !hasBody {
					t.Errorf("%s: missing request body", spec.ID)
				} else if got := oapiMediaSchemaRef(t, spec.ID+" request", rb); got != "#/components/schemas/"+spec.Request {
					t.Errorf("%s request schema = %q, want %q", spec.ID, got, "#/components/schemas/"+spec.Request)
				}
			}
			responses, _ := op["responses"].(map[string]any)
			success, ok := responses[spec.SuccessStatus].(map[string]any)
			if !ok {
				t.Errorf("%s: missing %s success response", spec.ID, spec.SuccessStatus)
			} else if got := oapiMediaSchemaRef(t, spec.ID+" "+spec.SuccessStatus, success); got != "#/components/schemas/"+spec.SuccessSchema {
				t.Errorf("%s %s schema = %q, want %q", spec.ID, spec.SuccessStatus, got, "#/components/schemas/"+spec.SuccessSchema)
			}
			for status, raw := range responses {
				if status[0] != '4' && status[0] != '5' {
					continue
				}
				refResp, ok := raw.(map[string]any)
				if !ok {
					t.Errorf("%s %s: error response must be a $ref", spec.ID, status)
					continue
				}
				ref, _ := refResp["$ref"].(string)
				name, ok := errResponses[ref]
				if !ok {
					t.Errorf("%s %s: error response ref %q is not a reusable component response", spec.ID, status, ref)
					continue
				}
				if name != status {
					t.Errorf("%s: error response %s references component for status %s", spec.ID, status, name)
				}
			}
			if !oapiKeyPresent(schemas, spec.SuccessSchema) {
				t.Errorf("%s: success schema %q is not a declared component schema", spec.ID, spec.SuccessSchema)
			}
		}
		if !oapiHasStatus(ops["acceptInvite"], "403") {
			t.Errorf("acceptInvite: missing reusable 403 csrf_invalid response")
		}
	})

	t.Run("enum sets", func(t *testing.T) {
		schemas := oapiComponentMap(t, doc, "schemas")
		for name, want := range oapiExpectedEnums {
			var enumRaw any
			if name == "Error" {
				errSchema, _ := schemas["Error"].(map[string]any)
				props, _ := errSchema["properties"].(map[string]any)
				if code, ok := props["code"].(map[string]any); ok {
					enumRaw = code["enum"]
				}
			} else if schema, ok := schemas[name].(map[string]any); ok {
				enumRaw = schema["enum"]
			} else {
				t.Errorf("enum schema %s missing", name)
				continue
			}
			got := oapiStringSet(enumRaw)
			if !oapiSameSet(got, want) {
				t.Errorf("%s enum = %v, want exactly %v", name, got, want)
			}
		}
	})

	t.Run("closed and required object schemas", func(t *testing.T) {
		schemas := oapiComponentMap(t, doc, "schemas")
		seen := map[string]bool{}
		names := make([]string, 0, len(schemas))
		for name := range schemas {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			schema, _ := schemas[name].(map[string]any)
			if _, hasProps := schema["properties"].(map[string]any); !hasProps {
				continue
			}
			seen[name] = true
			if ap, ok := schema["additionalProperties"].(bool); !ok || ap {
				t.Errorf("%s: object schema must set additionalProperties:false", name)
			}
			want, pinned := oapiExpectedRequired[name]
			if !pinned {
				t.Errorf("%s: object schema is not pinned in oapiExpectedRequired", name)
				continue
			}
			if got := oapiStringSet(schema["required"]); !oapiSameSet(got, want) {
				t.Errorf("%s required = %v, want exactly %v", name, got, want)
			}
		}
		for name := range oapiExpectedRequired {
			if !seen[name] {
				t.Errorf("oapiExpectedRequired lists %s but it declares no object properties", name)
			}
		}
	})

	t.Run("known string and integer formats", func(t *testing.T) {
		schemas := oapiComponentMap(t, doc, "schemas")
		var walk func(any, string)
		walk = func(node any, path string) {
			switch n := node.(type) {
			case map[string]any:
				if f, ok := n["format"].(string); ok {
					if !oapiImplementedFormats[f] {
						t.Errorf("%s: format %q has no validator", path, f)
					}
				}
				keys := make([]string, 0, len(n))
				for k := range n {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				for _, k := range keys {
					walk(n[k], path+"/"+k)
				}
			case []any:
				for i, item := range n {
					walk(item, fmt.Sprintf("%s/%d", path, i))
				}
			}
		}
		walk(schemas, "#/components/schemas")
	})

	t.Run("per-status error code mapping", func(t *testing.T) {
		schemas := oapiComponentMap(t, doc, "schemas")
		responses := oapiComponentMap(t, doc, "responses")
		for _, want := range oapiExpectedResponses {
			resp, ok := responses[want.Name].(map[string]any)
			if !ok {
				t.Errorf("missing reusable response %s", want.Name)
				continue
			}
			if got := oapiMediaSchemaRef(t, want.Name, resp); got != "#/components/schemas/"+want.Schema {
				t.Errorf("%s (%s) schema = %q, want dedicated %q", want.Name, want.Status, got, want.Schema)
			}
			env, _ := resp["content"].(map[string]any)
			media, _ := env["application/json"].(map[string]any)
			example, _ := media["example"].(map[string]any)
			errObj, _ := example["error"].(map[string]any)
			if code, _ := errObj["code"].(string); code != want.Code {
				t.Errorf("%s (%s) example error code = %q, want %q", want.Name, want.Status, code, want.Code)
			}
			if retry, _ := errObj["retryable"].(bool); retry != want.Retryable {
				t.Errorf("%s (%s) example retryable = %v, want %v", want.Name, want.Status, errObj["retryable"], want.Retryable)
			}
			schema, _ := schemas[want.Schema].(map[string]any)
			if schema == nil {
				t.Errorf("missing dedicated error schema %s", want.Schema)
				continue
			}
			props, _ := schema["properties"].(map[string]any)
			errProp, _ := props["error"].(map[string]any)
			errProps, _ := errProp["properties"].(map[string]any)
			if codeProp, _ := errProps["code"].(map[string]any); codeProp == nil || codeProp["const"] != want.Code {
				t.Errorf("%s (%s) dedicated schema code const = %v, want %q", want.Name, want.Status, codeProp["const"], want.Code)
			}
			if retryProp, _ := errProps["retryable"].(map[string]any); retryProp == nil || retryProp["const"] != want.Retryable {
				t.Errorf("%s (%s) dedicated schema retryable const = %v, want %v", want.Name, want.Status, retryProp["const"], want.Retryable)
			}
		}
	})

	t.Run("chain_unavailable fixture is exact", func(t *testing.T) {
		got := fixtures["errors.json"]["chainUnavailable"]
		want := map[string]any{
			"error": map[string]any{
				"code":      "chain_unavailable",
				"message":   "chain service is unavailable",
				"retryable": true,
			},
		}
		if !oapiEqual(got, want) {
			t.Errorf("chainUnavailable fixture = %v, want %v", got, want)
		}
	})

	t.Run("monetary fields are decimal strings", func(t *testing.T) {
		v := &oapiValidator{root: doc}
		var problems []string
		v.scanMonetary(doc["components"], "#/components", &problems)
		sort.Strings(problems)
		for _, p := range problems {
			t.Error(p)
		}
	})

	t.Run("fixtures validate against schemas", func(t *testing.T) {
		schemas := oapiComponentMap(t, doc, "schemas")
		used := map[string]map[string]bool{}
		for _, entry := range oapiFixtureManifest {
			file, ok := fixtures[entry.File]
			if !ok {
				t.Errorf("fixture %s not loaded", entry.File)
				continue
			}
			value, ok := file[entry.Entry]
			if !ok {
				t.Errorf("manifest expects %s#%s but the file has no such entry", entry.File, entry.Entry)
				continue
			}
			schema, ok := schemas[entry.Schema]
			if !ok {
				t.Errorf("manifest references unknown schema %q", entry.Schema)
				continue
			}
			v := &oapiValidator{root: doc}
			v.validate(schema, value, entry.File+"#"+entry.Entry)
			sort.Strings(v.errs)
			for _, e := range v.errs {
				t.Error(e)
			}
			if used[entry.File] == nil {
				used[entry.File] = map[string]bool{}
			}
			used[entry.File][entry.Entry] = true
		}
		for file, entries := range fixtures {
			for entry := range entries {
				if !used[file][entry] {
					t.Errorf("fixture entry %s#%s is not listed in the manifest", file, entry)
				}
			}
		}
	})

	t.Run("closed variant unions and registry detail", func(t *testing.T) {
		schemas := oapiComponentMap(t, doc, "schemas")
		union := func(name string) []string {
			s, _ := schemas[name].(map[string]any)
			var refs []string
			for _, branch := range oapiSlice(s["oneOf"]) {
				if m, ok := branch.(map[string]any); ok {
					if ref, ok := m["$ref"].(string); ok {
						refs = append(refs, strings.TrimPrefix(ref, "#/components/schemas/"))
					}
				}
			}
			sort.Strings(refs)
			return refs
		}
		if got := union("Invite"); !oapiSameSet(got, []string{"InviteFailed", "InviteManual", "InviteSent"}) {
			t.Errorf("Invite oneOf = %v, want exactly [InviteFailed InviteManual InviteSent]", got)
		}
		if got := union("RepositoryCreateRequest"); !oapiSameSet(got, []string{"RepositoryCreateDedicated", "RepositoryCreateManagement"}) {
			t.Errorf("RepositoryCreateRequest oneOf = %v, want exactly [RepositoryCreateDedicated RepositoryCreateManagement]", got)
		}
		detail, _ := schemas["RegistryDetail"].(map[string]any)
		if req := oapiStringSet(detail["required"]); !oapiSameSet(req, []string{"lifecycle", "operation", "quote", "registry"}) {
			t.Errorf("RegistryDetail required = %v, want exactly [lifecycle operation quote registry]", req)
		}
		props, _ := detail["properties"].(map[string]any)
		if lc, ok := props["lifecycle"].(map[string]any); !ok || lc["$ref"] != "#/components/schemas/RegistryLifecycle" {
			t.Errorf("RegistryDetail.lifecycle must $ref RegistryLifecycle, got %v", props["lifecycle"])
		}
		if op, ok := props["operation"].(map[string]any); !ok || op["$ref"] != "#/components/schemas/Operation" {
			if _, has := op["anyOf"]; !has {
				t.Errorf("RegistryDetail.operation must be a nullable Operation, got %v", props["operation"])
			}
		}
	})

	t.Run("invite manual_url exposure", func(t *testing.T) {
		file := fixtures["members-invites.json"]
		for name, raw := range file {
			if _, hasCamel := raw.(map[string]any); hasCamel {
				if inv, ok := raw.(map[string]any); ok {
					if _, bad := inv["manualUrl"]; bad {
						t.Errorf("members-invites.json#%s: wire field is manual_url, not manualUrl", name)
					}
				}
			}
		}
		for _, entry := range oapiFixtureManifest {
			if entry.Schema != "Invite" {
				continue
			}
			inv, ok := file[entry.Entry].(map[string]any)
			if !ok {
				continue
			}
			_, hasManual := inv["manual_url"]
			isManual := inv["delivery"] == "manual"
			if isManual && (!hasManual || inv["manual_url"] == nil) {
				t.Errorf("%s#%s: manual delivery must expose manual_url", entry.File, entry.Entry)
			}
			if !isManual && hasManual && inv["manual_url"] != nil {
				t.Errorf("%s#%s: %v delivery must not expose manual_url", entry.File, entry.Entry, inv["delivery"])
			}
		}
	})

	t.Run("fixtures contain no secrets", func(t *testing.T) {
		var problems []string
		for _, name := range oapiFixtureFiles {
			oapiScanSecrets(fixtures[name], name, &problems)
		}
		sort.Strings(problems)
		for _, p := range problems {
			t.Error(p)
		}
	})
}

func oapiLoadDoc(t *testing.T) map[string]any {
	t.Helper()
	abs, err := filepath.Abs(oapiV1DocRelPath)
	if err != nil {
		t.Fatalf("resolve contract path: %v", err)
	}
	raw, err := os.ReadFile(abs)
	if err != nil {
		t.Fatalf("api/openapi-v1.json is not readable (contract not yet authored): %v", err)
	}
	return oapiDecode(t, raw, "api/openapi-v1.json")
}

func oapiLoadFixtures(t *testing.T) map[string]map[string]any {
	t.Helper()
	dir, err := filepath.Abs(oapiFixtureRel)
	if err != nil {
		t.Fatalf("resolve fixture dir: %v", err)
	}
	out := map[string]map[string]any{}
	for _, name := range oapiFixtureFiles {
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("fixture %s is not readable: %v", name, err)
		}
		var obj map[string]any
		if err := oapiDecoder(bytes.NewReader(raw)).Decode(&obj); err != nil {
			t.Fatalf("parse fixture %s: %v", name, err)
		}
		out[name] = obj
	}
	return out
}

func oapiDecode(t *testing.T, raw []byte, label string) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := oapiDecoder(bytes.NewReader(raw)).Decode(&doc); err != nil {
		t.Fatalf("parse %s: %v", label, err)
	}
	return doc
}

// oapiDecoder is the ONE decoder shape used for the contract and fixtures:
// UseNumber preserves exact integer syntax and int64 range checking.
func oapiDecoder(r *bytes.Reader) *json.Decoder {
	dec := json.NewDecoder(r)
	dec.UseNumber()
	return dec
}

func oapiComponentMap(t *testing.T, doc map[string]any, key string) map[string]any {
	t.Helper()
	components, _ := doc["components"].(map[string]any)
	m, ok := components[key].(map[string]any)
	if !ok {
		t.Fatalf("components.%s missing or not an object", key)
	}
	return m
}

// oapiRouteIndex returns "METHOD /path" -> operationId for every declared
// operation and fails the test on a missing or duplicate operationId.
func oapiRouteIndex(t *testing.T, doc map[string]any) map[string]string {
	t.Helper()
	out := map[string]string{}
	ids := map[string]string{}
	paths, _ := doc["paths"].(map[string]any)
	for path, item := range paths {
		opMap, _ := item.(map[string]any)
		for method, raw := range opMap {
			m := strings.ToLower(method)
			if !oapiIsMethod(m) {
				continue
			}
			op, _ := raw.(map[string]any)
			id, _ := op["operationId"].(string)
			if id == "" {
				t.Errorf("%s %s: missing operationId", strings.ToUpper(m), path)
				continue
			}
			key := strings.ToUpper(m) + " " + path
			if prev, dup := ids[id]; dup {
				t.Errorf("operationId %q reused by %s and %s", id, prev, key)
			}
			ids[id] = key
			out[key] = id
		}
	}
	return out
}

// oapiOperationsByID indexes every declared operation by its operationId.
func oapiOperationsByID(doc map[string]any) map[string]map[string]any {
	out := map[string]map[string]any{}
	paths, _ := doc["paths"].(map[string]any)
	for _, item := range paths {
		opMap, _ := item.(map[string]any)
		for method, raw := range opMap {
			if !oapiIsMethod(strings.ToLower(method)) {
				continue
			}
			op, _ := raw.(map[string]any)
			if id, _ := op["operationId"].(string); id != "" {
				out[id] = op
			}
		}
	}
	return out
}

// oapiResponseIndex maps "#/components/responses/<Name>" to the HTTP status that
// reusable response is pinned to.
func oapiResponseIndex() map[string]string {
	out := map[string]string{}
	for _, r := range oapiExpectedResponses {
		out["#/components/responses/"+r.Name] = r.Status
	}
	return out
}

func oapiMediaSchemaRef(t *testing.T, label string, node map[string]any) string {
	t.Helper()
	content, ok := node["content"].(map[string]any)
	if !ok {
		t.Errorf("%s: missing content", label)
		return ""
	}
	if len(content) != 1 {
		t.Errorf("%s: content must be exactly application/json, got %v", label, oapiKeys(content))
	}
	media, ok := content["application/json"].(map[string]any)
	if !ok {
		t.Errorf("%s: missing application/json media type", label)
		return ""
	}
	schema, ok := media["schema"].(map[string]any)
	if !ok {
		t.Errorf("%s: missing schema", label)
		return ""
	}
	ref, _ := schema["$ref"].(string)
	return ref
}

func oapiHasStatus(op map[string]any, status string) bool {
	responses, _ := op["responses"].(map[string]any)
	_, ok := responses[status]
	return ok
}

func oapiKeyPresent(m map[string]any, key string) bool {
	_, ok := m[key]
	return ok
}

// oapiRefSite is one $ref occurrence and its document path.
type oapiRefSite struct {
	Path string
	Ref  string
}

func oapiCollectRefs(node any) []oapiRefSite {
	var out []oapiRefSite
	var walk func(any, string)
	walk = func(n any, path string) {
		switch v := n.(type) {
		case map[string]any:
			if ref, ok := v["$ref"].(string); ok {
				out = append(out, oapiRefSite{Path: path, Ref: ref})
			}
			keys := make([]string, 0, len(v))
			for k := range v {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				walk(v[k], path+"/"+k)
			}
		case []any:
			for i, item := range v {
				walk(item, fmt.Sprintf("%s/%d", path, i))
			}
		}
	}
	walk(node, "#")
	return out
}

func oapiIsMethod(m string) bool {
	switch m {
	case "get", "post", "put", "patch", "delete", "head", "options", "trace":
		return true
	}
	return false
}

func oapiKeys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ---------------------------------------------------------------------------
// Schema validator (JSON Schema 2020-12 subset used by this contract)
// ---------------------------------------------------------------------------

type oapiValidator struct {
	root     map[string]any
	errs     []string
	refStack map[string]bool
}

func (v *oapiValidator) addf(format string, args ...any) {
	v.errs = append(v.errs, fmt.Sprintf(format, args...))
}

func (v *oapiValidator) resolve(ref string) (any, error) {
	if !strings.HasPrefix(ref, "#/") {
		return nil, fmt.Errorf("non-local $ref %q", ref)
	}
	var cur any = v.root
	for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
		part = strings.ReplaceAll(part, "~1", "/")
		part = strings.ReplaceAll(part, "~0", "~")
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("$ref %q is not an object at %q", ref, part)
		}
		cur, ok = m[part]
		if !ok {
			return nil, fmt.Errorf("$ref %q has no member %q", ref, part)
		}
	}
	return cur, nil
}

// resolveSchema follows a local $ref chain and fails on an unresolved or cyclic
// ref rather than silently returning the ref node.
func (v *oapiValidator) resolveSchema(schema any) (any, error) {
	seen := map[string]bool{}
	for i := 0; i < 32; i++ {
		m, ok := schema.(map[string]any)
		if !ok {
			return schema, nil
		}
		ref, ok := m["$ref"].(string)
		if !ok {
			return schema, nil
		}
		if seen[ref] {
			return nil, fmt.Errorf("cyclic $ref %q", ref)
		}
		seen[ref] = true
		next, err := v.resolve(ref)
		if err != nil {
			return nil, err
		}
		schema = next
	}
	return nil, fmt.Errorf("$ref chain too deep")
}

func (v *oapiValidator) validate(schema any, value any, path string) {
	switch s := schema.(type) {
	case bool:
		if !s {
			v.addf("%s: value rejected by false schema", path)
		}
	case map[string]any:
		v.validateMap(s, value, path)
	default:
		v.addf("%s: unsupported schema node %T", path, schema)
	}
}

func (v *oapiValidator) validateMap(s map[string]any, value any, path string) {
	if ref, ok := s["$ref"].(string); ok {
		if v.refStack == nil {
			v.refStack = map[string]bool{}
		}
		if v.refStack[ref] {
			return
		}
		target, err := v.resolve(ref)
		if err != nil {
			v.addf("%s: %v", path, err)
			return
		}
		v.refStack[ref] = true
		v.validate(target, value, path)
		delete(v.refStack, ref)
		return
	}
	if enum, ok := s["enum"].([]any); ok {
		if !oapiContains(enum, value) {
			v.addf("%s: value %v not in enum", path, value)
		}
	}
	if c, ok := s["const"]; ok {
		if !oapiEqual(c, value) {
			v.addf("%s: value %v != const %v", path, value, c)
		}
	}
	if all, ok := s["allOf"].([]any); ok {
		for _, sub := range all {
			v.validate(sub, value, path)
		}
	}
	if anyOf, ok := s["anyOf"].([]any); ok {
		if !v.anyBranchOK(anyOf, value, path) {
			v.addf("%s: no anyOf branch matched", path)
		}
	}
	if oneOf, ok := s["oneOf"].([]any); ok {
		if n := v.countBranchesOK(oneOf, value, path); n != 1 {
			v.addf("%s: oneOf matched %d branches, want 1", path, n)
		}
	}
	types := oapiSchemaTypes(s["type"])
	if len(types) > 0 && !oapiTypeMatches(types, value) {
		v.addf("%s: type mismatch (want %v, got %T)", path, types, value)
		return
	}
	if oapiHasType(types, "integer") {
		if n, ok := value.(json.Number); ok && !oapiIntegerOK(n) {
			v.addf("%s: %q is not a valid int64 integer", path, n.String())
			return
		}
	}

	switch val := value.(type) {
	case map[string]any:
		if req, ok := s["required"].([]any); ok {
			for _, r := range req {
				name, _ := r.(string)
				if _, present := val[name]; !present {
					v.addf("%s: missing required property %q", path, name)
				}
			}
		}
		props, _ := s["properties"].(map[string]any)
		for name, pv := range val {
			if props != nil {
				if ps, ok := props[name]; ok {
					v.validate(ps, pv, path+"/"+name)
					continue
				}
			}
			switch ap := s["additionalProperties"].(type) {
			case bool:
				if !ap {
					v.addf("%s: unexpected property %q", path, name)
				}
			case map[string]any:
				v.validate(ap, pv, path+"/"+name)
			}
		}
	case []any:
		if items, ok := s["items"]; ok {
			for i, elem := range val {
				v.validate(items, elem, fmt.Sprintf("%s/%d", path, i))
			}
		}
		if mn, ok := oapiNumber(s["minItems"]); ok && float64(len(val)) < mn {
			v.addf("%s: array shorter than minItems %v", path, mn)
		}
		if mx, ok := oapiNumber(s["maxItems"]); ok && float64(len(val)) > mx {
			v.addf("%s: array longer than maxItems %v", path, mx)
		}
	case string:
		if pat, ok := s["pattern"].(string); ok {
			re, err := regexp.Compile(pat)
			if err != nil {
				v.addf("%s: invalid schema pattern %q", path, pat)
			} else if !re.MatchString(val) {
				v.addf("%s: %q does not match pattern %q", path, val, pat)
			}
		}
		if mn, ok := oapiNumber(s["minLength"]); ok && float64(len([]rune(val))) < mn {
			v.addf("%s: shorter than minLength %v", path, mn)
		}
		if mx, ok := oapiNumber(s["maxLength"]); ok && float64(len([]rune(val))) > mx {
			v.addf("%s: longer than maxLength %v", path, mx)
		}
		if f, ok := s["format"].(string); ok {
			v.checkFormat(f, val, path)
		}
	case json.Number:
		if f, err := val.Float64(); err == nil {
			if mn, ok := oapiNumber(s["minimum"]); ok && f < mn {
				v.addf("%s: %v below minimum %v", path, val, mn)
			}
			if mx, ok := oapiNumber(s["maximum"]); ok && f > mx {
				v.addf("%s: %v above maximum %v", path, val, mx)
			}
		}
	}
}

func (v *oapiValidator) anyBranchOK(branches []any, value any, path string) bool {
	for _, b := range branches {
		if v.branchOK(b, value, path) {
			return true
		}
	}
	return false
}

func (v *oapiValidator) countBranchesOK(branches []any, value any, path string) int {
	n := 0
	for _, b := range branches {
		if v.branchOK(b, value, path) {
			n++
		}
	}
	return n
}

func (v *oapiValidator) branchOK(schema any, value any, path string) bool {
	sub := &oapiValidator{root: v.root, refStack: map[string]bool{}}
	sub.validate(schema, value, path)
	return len(sub.errs) == 0
}

func (v *oapiValidator) checkFormat(format, val, path string) {
	switch format {
	case "date-time":
		if _, err := time.Parse(time.RFC3339, val); err != nil {
			v.addf("%s: %q is not RFC3339 date-time", path, val)
		}
	case "email":
		if !strings.Contains(val, "@") || strings.HasPrefix(val, "@") || strings.HasSuffix(val, "@") {
			v.addf("%s: %q is not an email", path, val)
		}
	case "uri":
		u, err := url.Parse(val)
		if err != nil || !u.IsAbs() || u.Scheme == "" {
			v.addf("%s: %q is not an absolute URI", path, val)
		}
	}
}

// scanMonetary walks every schema and rejects number/integer/invalid declarations
// for token/native/price/balance/monetary-gas fields; those must be exactly a
// string carrying the canonical decimal pattern.
func (v *oapiValidator) scanMonetary(schema any, path string, out *[]string) {
	switch s := schema.(type) {
	case map[string]any:
		if props, ok := s["properties"].(map[string]any); ok {
			names := make([]string, 0, len(props))
			for name := range props {
				names = append(names, name)
			}
			sort.Strings(names)
			for _, name := range names {
				if oapiIsMonetaryName(name) {
					v.checkMonetaryField(name, props[name], path+"/properties/"+name, out)
				}
			}
		}
		keys := make([]string, 0, len(s))
		for k := range s {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			v.scanMonetary(s[k], path+"/"+k, out)
		}
	case []any:
		for i, item := range s {
			v.scanMonetary(item, fmt.Sprintf("%s/%d", path, i), out)
		}
	}
}

func (v *oapiValidator) checkMonetaryField(name string, schema any, path string, out *[]string) {
	resolved, err := v.resolveSchema(schema)
	if err != nil {
		*out = append(*out, fmt.Sprintf("%s: token/native field %q has an unresolved $ref: %v", path, name, err))
		return
	}
	m, ok := resolved.(map[string]any)
	if !ok {
		*out = append(*out, fmt.Sprintf("%s: token/native field %q must be a string schema, got %T", path, name, resolved))
		return
	}
	types := oapiSchemaTypes(m["type"])
	if len(types) != 1 || types[0] != "string" {
		*out = append(*out, fmt.Sprintf("%s: token/native field %q must be exactly type string, got type %v", path, name, m["type"]))
		return
	}
	if pat, _ := m["pattern"].(string); pat != oapiDecimalAmount {
		*out = append(*out, fmt.Sprintf("%s: token/native field %q must use decimal pattern %q, got %q", path, name, oapiDecimalAmount, pat))
	}
}

func oapiIsMonetaryName(name string) bool {
	n := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(name, "_", ""), "-", ""))
	// Timestamp and identifier suffixes are never monetary values.
	for _, suffix := range []string{"at", "id", "url"} {
		if strings.HasSuffix(n, suffix) {
			return false
		}
	}
	for _, ex := range []string{
		"address", "contract", "symbol", "hash", "status", "state",
		"count", "limit", "days", "blocks", "bytes", "seconds", "name", "unit",
		"type", "rate", "bps", "depth", "nonce", "seq", "index", "version",
	} {
		if strings.Contains(n, ex) {
			return false
		}
	}
	for _, tok := range []string{"bzz", "native", "price", "balance", "amount", "cost", "fund"} {
		if strings.Contains(n, tok) {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Secret scanning
// ---------------------------------------------------------------------------

var (
	oapiJWTRE     = regexp.MustCompile(`^eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$`)
	oapiHexRunRE  = regexp.MustCompile(`0x[0-9a-fA-F]{130,}`)
	oapiCredRE    = regexp.MustCompile(`(?i)://[^/@\s:]+:[^/@\s]+@`)
	oapiIntegerRE = regexp.MustCompile(oapiIntegerSyntax)
)

func oapiScanSecrets(value any, path string, problems *[]string) {
	oapiScanSecretsKey(value, "", path, problems)
}

func oapiScanSecretsKey(value any, key, path string, problems *[]string) {
	switch val := value.(type) {
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if oapiForbiddenKey(k) {
				*problems = append(*problems, fmt.Sprintf("%s/%s: suspicious secret-bearing field name", path, k))
			}
			oapiScanSecretsKey(val[k], k, path+"/"+k, problems)
		}
	case []any:
		for i, elem := range val {
			oapiScanSecretsKey(elem, key, fmt.Sprintf("%s/%d", path, i), problems)
		}
	case string:
		if oapiForbiddenValue(key, val) {
			*problems = append(*problems, fmt.Sprintf("%s: value looks like a secret, raw transaction, or credential", path))
		}
	}
}

func oapiForbiddenKey(key string) bool {
	n := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(key, "_", ""), "-", ""))
	if n == "csrftoken" || n == "manualurl" {
		return false // intentionally public bootstrap / manual-link fields
	}
	for _, bad := range []string{
		"privatekey", "keyenvelope", "feedkey", "signingkey", "secret", "password",
		"passwd", "tokendigest", "invitedigest", "rawtransaction", "rawtx",
		"signedtransaction", "sessiontoken", "sessionjwt", "jwt", "bearertoken",
		"accesstoken", "refreshtoken", "mnemonic", "seedphrase", "chunkref",
		"chunkaddress", "feedref", "feedaddress", "socaddress",
	} {
		if strings.Contains(n, bad) {
			return true
		}
	}
	return false
}

// oapiForbiddenValue runs every shape check first, then allows only the exact
// field-scoped placeholder forms.
func oapiForbiddenValue(key, s string) bool {
	low := strings.ToLower(s)
	shape := oapiJWTRE.MatchString(s) ||
		oapiHexRunRE.MatchString(s) ||
		oapiCredRE.MatchString(s) ||
		strings.Contains(low, "apikey=") ||
		strings.Contains(low, "api_key=") ||
		strings.Contains(low, "token=") ||
		strings.Contains(low, "secret=") ||
		strings.Contains(low, "password=")
	scoped := (key == "csrfToken" && s == oapiCSRFPlaceholder) ||
		(key == "manual_url" && s == oapiManualURLPlaceholder)
	if scoped {
		return false
	}
	if shape {
		return true
	}
	return strings.Contains(low, "placeholder")
}

// ---------------------------------------------------------------------------
// small helpers
// ---------------------------------------------------------------------------

func oapiSchemaTypes(raw any) []string {
	switch t := raw.(type) {
	case string:
		return []string{t}
	case []any:
		out := make([]string, 0, len(t))
		for _, item := range t {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

func oapiHasType(types []string, want string) bool {
	for _, t := range types {
		if t == want {
			return true
		}
	}
	return false
}

func oapiIntegerOK(n json.Number) bool {
	s := n.String()
	if !oapiIntegerRE.MatchString(s) {
		return false
	}
	_, err := strconv.ParseInt(s, 10, 64)
	return err == nil
}

func oapiTypeMatches(types []string, value any) bool {
	for _, t := range types {
		switch t {
		case "object":
			if _, ok := value.(map[string]any); ok {
				return true
			}
		case "array":
			if _, ok := value.([]any); ok {
				return true
			}
		case "string":
			if _, ok := value.(string); ok {
				return true
			}
		case "boolean":
			if _, ok := value.(bool); ok {
				return true
			}
		case "null":
			if value == nil {
				return true
			}
		case "number":
			if n, ok := value.(json.Number); ok {
				if _, err := n.Float64(); err == nil {
					return true
				}
			}
		case "integer":
			if n, ok := value.(json.Number); ok && oapiIntegerOK(n) {
				return true
			}
		}
	}
	return false
}

func oapiNumber(raw any) (float64, bool) {
	if n, ok := raw.(json.Number); ok {
		f, err := n.Float64()
		return f, err == nil
	}
	return 0, false
}

func oapiEqual(a, b any) bool {
	ab, err1 := json.Marshal(a)
	bb, err2 := json.Marshal(b)
	if err1 != nil || err2 != nil {
		return false
	}
	return string(ab) == string(bb)
}

func oapiContains(list []any, value any) bool {
	for _, item := range list {
		if oapiEqual(item, value) {
			return true
		}
	}
	return false
}

func oapiSlice(raw any) []any {
	list, _ := raw.([]any)
	return list
}

func oapiStringSet(raw any) []string {
	list, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(list))
	for _, item := range list {
		if s, ok := item.(string); ok {
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func oapiSameSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	as := append([]string(nil), a...)
	bs := append([]string(nil), b...)
	sort.Strings(as)
	sort.Strings(bs)
	for i := range as {
		if as[i] != bs[i] {
			return false
		}
	}
	return true
}
