package controlplane

// TestOpenAPIV1Contract freezes the sole Phase 4/5 wire contract in
// api/openapi-v1.json. It is intentionally standard-library-only: it parses the
// OpenAPI 3.1 document, enforces the frozen route/operationId/security surface,
// rejects JSON number/integer declarations for token amounts, and validates
// every canonical fixture against its named component schema. It fails before
// api/openapi-v1.json exists so the contract is authored against a real RED.

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"
)

const (
	oapiV1DocRelPath = "../../api/openapi-v1.json"
	oapiFixtureRel   = "../../api/fixtures"
	// oapiDecimalAmount is the canonical base-unit decimal string pattern.
	oapiDecimalAmount = `^(0|[1-9][0-9]*)$`
)

// oapiOperation is one frozen method/path/operationId triple.
type oapiOperation struct {
	Method string
	Path   string
	ID     string
}

// oapiExpectedOperations is the exact Task 4.0a route and operation ID freeze.
var oapiExpectedOperations = []oapiOperation{
	{"GET", "/api/v1/session", "getSession"},
	{"GET", "/api/v1/chain", "getChain"},
	{"GET", "/api/v1/registries", "listRegistries"},
	{"POST", "/api/v1/registries", "createRegistry"},
	{"GET", "/api/v1/registries/{registryId}", "getRegistry"},
	{"PATCH", "/api/v1/registries/{registryId}", "updateRegistrySettings"},
	{"GET", "/api/v1/registries/{registryId}/quote", "getRegistryQuote"},
	{"POST", "/api/v1/registries/{registryId}/retry", "retryRegistry"},
	{"GET", "/api/v1/registries/{registryId}/stamps", "listStamps"},
	{"GET", "/api/v1/registries/{registryId}/stamps/{batchId}/topup-quote", "getTopUpQuote"},
	{"POST", "/api/v1/registries/{registryId}/stamps/{batchId}/topup", "startTopUp"},
	{"GET", "/api/v1/registries/{registryId}/repos", "listRepositories"},
	{"POST", "/api/v1/registries/{registryId}/repos", "createRepository"},
	{"GET", "/api/v1/registries/{registryId}/members", "listMembers"},
	{"PATCH", "/api/v1/registries/{registryId}/members/{memberId}", "updateMemberRole"},
	{"POST", "/api/v1/registries/{registryId}/invites", "createInvite"},
	{"POST", "/api/v1/registries/{registryId}/invites/{inviteId}/resend", "resendInvite"},
	{"POST", "/api/v1/invites/accept", "acceptInvite"},
}

// oapiFixtureFiles is the complete set of canonical fixture files.
var oapiFixtureFiles = []string{
	"session-authenticated.json",
	"chain.json",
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
	{"repositories.json", "repositoryCreateRequest", "RepositoryCreateRequest"},

	{"members-invites.json", "adminMember", "Member"},
	{"members-invites.json", "writerMember", "Member"},
	{"members-invites.json", "memberList", "MemberList"},
	{"members-invites.json", "updateMemberRoleRequest", "MemberRoleUpdateRequest"},
	{"members-invites.json", "sentInvite", "Invite"},
	{"members-invites.json", "manualInvite", "Invite"},
	{"members-invites.json", "inviteCreateRequest", "InviteCreateRequest"},
	{"members-invites.json", "inviteAcceptRequest", "InviteAcceptRequest"},
	{"members-invites.json", "inviteAcceptResult", "InviteAcceptResult"},

	{"errors.json", "validationFailed", "ErrorEnvelope"},
	{"errors.json", "unauthenticated", "ErrorEnvelope"},
	{"errors.json", "csrfInvalid", "ErrorEnvelope"},
	{"errors.json", "notFound", "ErrorEnvelope"},
	{"errors.json", "conflict", "ErrorEnvelope"},
	{"errors.json", "chainUnavailable", "ErrorEnvelope"},
	{"errors.json", "quoteExpired", "ErrorEnvelope"},
	{"errors.json", "operationInProgress", "ErrorEnvelope"},
	{"errors.json", "insufficientFunds", "ErrorEnvelope"},
	{"errors.json", "transactionFailed", "ErrorEnvelope"},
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
				if len(secs) == 0 {
					t.Errorf("%s %s: missing security requirement", strings.ToUpper(m), path)
					continue
				}
				var hasCookie, csrfWithCookie, csrfAnywhere bool
				for _, s := range secs {
					req, _ := s.(map[string]any)
					_, cookie := req["CookieSession"]
					_, csrf := req["CSRFToken"]
					hasCookie = hasCookie || cookie
					csrfAnywhere = csrfAnywhere || csrf
					csrfWithCookie = csrfWithCookie || (cookie && csrf)
				}
				if !hasCookie {
					t.Errorf("%s %s: must require CookieSession", strings.ToUpper(m), path)
				}
				switch m {
				case "post", "patch":
					if !csrfWithCookie {
						t.Errorf("%s %s: mutation must require CookieSession AND CSRFToken together", strings.ToUpper(m), path)
					}
				case "get":
					if csrfAnywhere {
						t.Errorf("%s %s: GET must not require CSRFToken", strings.ToUpper(m), path)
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

	t.Run("monetary fields are decimal strings", func(t *testing.T) {
		v := &oapiValidator{root: doc, refStack: map[string]bool{}}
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
			v := &oapiValidator{root: doc, refStack: map[string]bool{}}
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

	t.Run("invite manual link exposure", func(t *testing.T) {
		file := fixtures["members-invites.json"]
		for _, entry := range oapiFixtureManifest {
			if entry.Schema != "Invite" {
				continue
			}
			inv, ok := file[entry.Entry].(map[string]any)
			if !ok {
				continue
			}
			_, hasManual := inv["manualUrl"]
			isManual := inv["delivery"] == "manual"
			if isManual && (!hasManual || inv["manualUrl"] == nil) {
				t.Errorf("%s#%s: manual delivery must expose manualUrl", entry.File, entry.Entry)
			}
			if !isManual && hasManual && inv["manualUrl"] != nil {
				t.Errorf("%s#%s: %v delivery must not expose manualUrl", entry.File, entry.Entry, inv["delivery"])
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
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse api/openapi-v1.json: %v", err)
	}
	return doc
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
		if err := json.Unmarshal(raw, &obj); err != nil {
			t.Fatalf("parse fixture %s: %v", name, err)
		}
		out[name] = obj
	}
	return out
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

func oapiIsMethod(m string) bool {
	switch m {
	case "get", "post", "put", "patch", "delete", "head", "options", "trace":
		return true
	}
	return false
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

func (v *oapiValidator) deref(schema any) any {
	for i := 0; i < 32; i++ {
		m, ok := schema.(map[string]any)
		if !ok {
			return schema
		}
		ref, ok := m["$ref"].(string)
		if !ok {
			return schema
		}
		next, err := v.resolve(ref)
		if err != nil {
			return schema
		}
		schema = next
	}
	return schema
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
	case float64:
		if mn, ok := oapiNumber(s["minimum"]); ok && val < mn {
			v.addf("%s: %v below minimum %v", path, val, mn)
		}
		if mx, ok := oapiNumber(s["maximum"]); ok && val > mx {
			v.addf("%s: %v above maximum %v", path, val, mx)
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
	}
}

// scanMonetary walks every schema and rejects number/integer declarations for
// token/native/price/balance/monetary-gas fields; those must be decimal strings.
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
	resolved, _ := v.deref(schema).(map[string]any)
	if resolved == nil {
		return
	}
	types := oapiSchemaTypes(resolved["type"])
	for _, ty := range types {
		if ty == "number" || ty == "integer" {
			*out = append(*out, fmt.Sprintf("%s: token/native field %q must be a decimal string, not %s", path, name, ty))
		}
	}
	if len(types) == 1 && types[0] == "string" {
		if pat, _ := resolved["pattern"].(string); pat != oapiDecimalAmount {
			*out = append(*out, fmt.Sprintf("%s: token/native field %q must use decimal pattern %q, got %q", path, name, oapiDecimalAmount, pat))
		}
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
	oapiJWTRE    = regexp.MustCompile(`^eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$`)
	oapiHexRunRE = regexp.MustCompile(`0x[0-9a-fA-F]{130,}`)
	oapiCredRE   = regexp.MustCompile(`(?i)://[^/@\s:]+:[^/@\s]+@`)
)

func oapiScanSecrets(value any, path string, problems *[]string) {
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
			oapiScanSecrets(val[k], path+"/"+k, problems)
		}
	case []any:
		for i, elem := range val {
			oapiScanSecrets(elem, fmt.Sprintf("%s/%d", path, i), problems)
		}
	case string:
		if oapiForbiddenValue(val) {
			*problems = append(*problems, fmt.Sprintf("%s: value looks like a secret, raw transaction, or credential", path))
		}
	}
}

func oapiForbiddenKey(key string) bool {
	n := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(key, "_", ""), "-", ""))
	if n == "csrftoken" {
		return false // the intentionally public CSRF bootstrap field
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

func oapiForbiddenValue(s string) bool {
	low := strings.ToLower(s)
	if strings.Contains(low, "placeholder") {
		return false // explicit illustrative placeholder, never a real credential
	}
	if oapiJWTRE.MatchString(s) {
		return true
	}
	if oapiHexRunRE.MatchString(s) {
		return true
	}
	if oapiCredRE.MatchString(s) {
		return true
	}
	for _, bad := range []string{"apikey=", "api_key=", "token=", "secret=", "password="} {
		if strings.Contains(low, bad) {
			return true
		}
	}
	return false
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
			if _, ok := value.(float64); ok {
				return true
			}
		case "integer":
			if f, ok := value.(float64); ok && f == math.Trunc(f) {
				return true
			}
		}
	}
	return false
}

func oapiNumber(raw any) (float64, bool) {
	f, ok := raw.(float64)
	return f, ok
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
