package controlplane

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/config"
	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/controlplane/quote"
	"github.com/uncloud-registry/registry/internal/spec"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// v1Harness is a full production-shaped test server for the frozen /api/v1
// surface: a real SQLite store, session manager, and the real NewHTTPServer
// router (so the tests exercise the actual handler boundaries, never a mock).
type v1Harness struct {
	handler http.Handler
	service *Service
	store   *Store
	tokens  *auth.SessionTokenManager
}

func newV1Harness(t *testing.T) *v1Harness {
	t.Helper()
	store, err := OpenSQLite("file:v1_" + sanitizeDSN(t.Name()) + "?mode=memory&cache=shared")
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	tokens := newTestSessionManager(t)
	service := &Service{
		Store:                          store,
		Tokens:                         tokens,
		RegistryDomain:                 "uncloud-registry.com",
		ExternalURL:                    mustParseURL("https://controlplane.example.test"),
		FeedKeys:                       newTestFeedKeyCipher(t),
		LifecycleProvisioningAvailable: true,
	}
	return &v1Harness{handler: NewHTTPServer(service, auth.SubjectResolver{Tokens: tokens}), service: service, store: store, tokens: tokens}
}

// register returns a fresh registered user and their signed session token.
func (h *v1Harness) register(t *testing.T, email string) (User, string) {
	t.Helper()
	user, token, err := h.service.RegisterUser(t.Context(), email, "password123")
	if err != nil {
		t.Fatalf("register %s: %v", email, err)
	}
	return user, token
}

// csrf derives the session-bound CSRF claim for a raw session token.
func (h *v1Harness) csrf(t *testing.T, session string) string {
	t.Helper()
	claims, err := h.tokens.Verify(session)
	if err != nil {
		t.Fatalf("verify session: %v", err)
	}
	if claims.CSRF == "" {
		t.Fatal("issued session must carry a CSRF claim")
	}
	return claims.CSRF
}

type v1Req struct {
	method  string
	path    string
	session string // cookie session token
	bearer  string // Authorization bearer token
	csrf    string // X-CSRF-Token header
	body    string
	ctype   string
	cookies []string // raw Cookie header values, for parser-boundary tests
}

func (h *v1Harness) do(t *testing.T, r v1Req) (int, map[string]any) {
	t.Helper()
	var body *strings.Reader
	if r.body != "" {
		body = strings.NewReader(r.body)
	}
	var rd io.Reader
	if body != nil {
		rd = body
	}
	req, err := http.NewRequest(r.method, "http://localhost"+r.path, rd)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.RemoteAddr = "127.0.0.1:12345"
	if r.session != "" {
		req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: r.session})
	}
	for _, cookieHeader := range r.cookies {
		req.Header.Add("Cookie", cookieHeader)
	}
	if r.bearer != "" {
		req.Header.Set("Authorization", "Bearer "+r.bearer)
	}
	if r.csrf != "" {
		req.Header.Set("X-CSRF-Token", r.csrf)
	}
	ct := r.ctype
	if ct == "" && r.body != "" {
		ct = "application/json"
	}
	if ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	recorder := httptest.NewRecorder()
	h.handler.ServeHTTP(recorder, req)
	resp := recorder.Result()
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("%s %s: decode body (status %d): %v", r.method, r.path, resp.StatusCode, err)
	}
	return resp.StatusCode, out
}

func TestV1SessionRejectsMalformedRawCookiePairs(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "raw-cookie@example.com")
	cases := []struct {
		name    string
		headers []string
	}{
		{name: "malformed sole cookie", headers: []string{sessionCookieName + `="unterminated`}},
		{name: "valid then malformed duplicate", headers: []string{sessionCookieName + "=" + session + `; ` + sessionCookieName + `="unterminated`}},
		{name: "malformed duplicate in repeated headers", headers: []string{sessionCookieName + "=" + session, sessionCookieName + `="unterminated`}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/session", cookies: tc.headers})
			if status != http.StatusUnauthorized {
				t.Fatalf("status = %d, body %v; want 401", status, body)
			}
			assertV1Error(t, body, "unauthenticated", false)
		})
	}
}

func TestV1SessionAcceptsOneRawCookieAndQuotedValidSyntax(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "raw-cookie-valid@example.com")
	for _, header := range []string{
		sessionCookieName + "=" + session,
		sessionCookieName + `="` + session + `"`,
	} {
		status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/session", cookies: []string{header}})
		if status != http.StatusOK {
			t.Fatalf("Cookie %q status = %d, body %v; want 200", header, status, body)
		}
	}
}

func TestV1RegistryNaming(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "naming@example.com")
	path := "/api/v1/registry-naming"

	status, body := h.do(t, v1Req{method: http.MethodGet, path: path})
	if status != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, body %v", status, body)
	}
	assertV1Error(t, body, "unauthenticated", false)

	h.service.ENSSuffix = "eth"
	status, body = h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusOK || len(body) != 2 || body["registryDomain"] != "uncloud-registry.com" || body["ensSuffix"] != "eth" {
		t.Fatalf("configured naming = %d %v", status, body)
	}

	h.service.ENSSuffix = ""
	status, body = h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusOK || len(body) != 2 || body["registryDomain"] != "uncloud-registry.com" || body["ensSuffix"] != nil {
		t.Fatalf("no ENS suffix = %d %v", status, body)
	}

	h.service.RegistryDomain = ""
	status, body = h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("unavailable naming = %d %v", status, body)
	}
	assertV1Error(t, body, "chain_unavailable", true)
}

// ---------------------------------------------------------------------------
// Slice 1: routing, namespace rejection, session bootstrap, chain, error
// envelope shapes.
// ---------------------------------------------------------------------------

func TestV1SessionBootstrap(t *testing.T) {
	h := newV1Harness(t)
	user, session := h.register(t, "alice@example.com")

	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/session", session: session})
	if status != http.StatusOK {
		t.Fatalf("GET /api/v1/session status = %d, body %v", status, body)
	}
	u, _ := body["user"].(map[string]any)
	if u == nil {
		t.Fatalf("session response missing user: %v", body)
	}
	if got, _ := u["id"].(float64); int64(got) != user.ID {
		t.Fatalf("session user id = %v, want %d", u["id"], user.ID)
	}
	if got, _ := u["email"].(string); got != "alice@example.com" {
		t.Fatalf("session user email = %q", got)
	}
	if _, ok := u["passwordHash"]; ok {
		t.Fatalf("session user must never expose passwordHash: %v", u)
	}
	csrf, _ := body["csrfToken"].(string)
	if csrf != h.csrf(t, session) {
		t.Fatalf("session csrfToken = %q, want the session-bound claim %q", csrf, h.csrf(t, session))
	}
	if len(csrf) != 64 {
		t.Fatalf("session csrfToken must be canonical 64-hex, got len %d", len(csrf))
	}
	if len(body) != 2 || strings.Contains(fmt.Sprint(body), session) {
		t.Fatalf("session response exposed extra fields or JWT: %v", body)
	}
}

func TestV1SessionRequiresAuth(t *testing.T) {
	h := newV1Harness(t)
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/session"})
	if status != http.StatusUnauthorized {
		t.Fatalf("unauthenticated session status = %d, want 401", status)
	}
	assertV1Error(t, body, "unauthenticated", false)
}

func TestV1SessionRequiresCanonicalSignedCSRFClaim(t *testing.T) {
	h := newV1Harness(t)
	_, issued := h.register(t, "canonical-claim@example.com")
	valid := h.csrf(t, issued)
	for _, tc := range []struct {
		name  string
		claim string
	}{
		{name: "missing", claim: ""},
		{name: "malformed", claim: "not-hex"},
		{name: "uppercase", claim: strings.ToUpper(strings.Repeat("a", 64))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			signed := issueSessionWithCSRF(t, tc.claim)
			status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/session", session: signed})
			if status != http.StatusUnauthorized {
				t.Fatalf("noncanonical signed claim status = %d, body %v; want 401", status, body)
			}
			assertV1Error(t, body, "unauthenticated", false)
		})
	}

	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/session", session: issueSessionWithCSRF(t, valid)})
	if status != http.StatusOK {
		t.Fatalf("canonical signed claim status = %d, body %v; want 200", status, body)
	}
}

func TestV1ManualInviteRequiresExternalOriginBeforeMutation(t *testing.T) {
	h := newV1Harness(t)
	h.service.ExternalURL = nil
	owner, session := h.register(t, "manual-origin-owner@example.com")
	recipient, _ := h.register(t, "manual-origin-recipient@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "manual-origin", "manual-origin.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/invites"
	status, body := h.do(t, v1Req{method: http.MethodPost, path: path, session: session, csrf: h.csrf(t, session), body: `{"email":"manual-origin-recipient@example.com","role":"reader"}`})
	if status != http.StatusBadRequest {
		t.Fatalf("manual create without external origin = %d %v, want 400", status, body)
	}
	assertV1Error(t, body, "validation_failed", false)
	invites, err := h.store.ListInvitesForRegistry(t.Context(), reg.Registry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(invites) != 0 {
		t.Fatalf("manual create without external origin persisted %d invites", len(invites))
	}

	// Seed one manual invite through the service, then prove resend is also
	// preflighted before its atomic token replacement.
	invite, _, err := h.service.CreateInvite(t.Context(), reg.Registry.ID, owner.ID, recipient.Email, RoleReader)
	if err != nil {
		t.Fatal(err)
	}
	before, err := h.store.FindInviteByID(t.Context(), invite.ID)
	if err != nil {
		t.Fatal(err)
	}
	resendPath := path + "/" + strconv.FormatInt(invite.ID, 10) + "/resend"
	status, body = h.do(t, v1Req{method: http.MethodPost, path: resendPath, session: session, csrf: h.csrf(t, session)})
	if status != http.StatusBadRequest {
		t.Fatalf("manual resend without external origin = %d %v, want 400", status, body)
	}
	assertV1Error(t, body, "validation_failed", false)
	after, err := h.store.FindInviteByID(t.Context(), invite.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before.TokenDigest, after.TokenDigest) || after.DeliveryStatus != before.DeliveryStatus {
		t.Fatalf("manual resend mutated invite before origin preflight: before=%+v after=%+v", before, after)
	}
}

func TestV1TypedNilMailerUsesManualModeSafely(t *testing.T) {
	h := newV1Harness(t)
	var typedNil *recordingMailer
	h.service.Mailer = typedNil
	h.service.ExternalURL = nil
	owner, session := h.register(t, "typednil-mailer-owner@example.com")
	recipient, _ := h.register(t, "typednil-mailer-recipient@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "typednil-mailer", "typednil-mailer.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/invites"
	status, body := h.do(t, v1Req{method: http.MethodPost, path: path, session: session, csrf: h.csrf(t, session), body: `{"email":"typednil-mailer-recipient@example.com","role":"reader"}`})
	if status != http.StatusBadRequest {
		t.Fatalf("typed-nil manual create without origin = %d %v, want 400", status, body)
	}
	invites, err := h.store.ListInvitesForRegistry(t.Context(), reg.Registry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(invites) != 0 {
		t.Fatalf("typed-nil manual create persisted %d invites", len(invites))
	}

	h.service.Mailer = nil
	invite, _, err := h.service.CreateInvite(t.Context(), reg.Registry.ID, owner.ID, recipient.Email, RoleReader)
	if err != nil {
		t.Fatal(err)
	}
	before, err := h.store.FindInviteByID(t.Context(), invite.ID)
	if err != nil {
		t.Fatal(err)
	}
	h.service.Mailer = typedNil
	resendPath := path + "/" + strconv.FormatInt(invite.ID, 10) + "/resend"
	status, body = h.do(t, v1Req{method: http.MethodPost, path: resendPath, session: session, csrf: h.csrf(t, session)})
	if status != http.StatusBadRequest {
		t.Fatalf("typed-nil manual resend without origin = %d %v, want 400", status, body)
	}
	after, err := h.store.FindInviteByID(t.Context(), invite.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before.TokenDigest, after.TokenDigest) || after.DeliveryStatus != before.DeliveryStatus {
		t.Fatalf("typed-nil resend mutated invite: before=%+v after=%+v", before, after)
	}

	h.service.ExternalURL = mustParseURL("https://controlplane.example.test")
	status, body = h.do(t, v1Req{method: http.MethodPost, path: path + "/" + strconv.FormatInt(invite.ID, 10) + "/resend", session: session, csrf: h.csrf(t, session)})
	if status != http.StatusOK || body["manual_url"] == nil {
		t.Fatalf("typed-nil manual resend with origin = %d %v, want 200 with URL", status, body)
	}
}

func TestV1RetryRequiresLifecycleWorkerBeforeMutation(t *testing.T) {
	h := newV1Harness(t)
	h.service.LifecycleProvisioningAvailable = false
	owner, session := h.register(t, "retry-worker-owner@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "retry-worker", "retry-worker.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.DB.ExecContext(t.Context(), `update registries set provisioning_state = 'failed', retryable = 1, retry_from_state = 'awaiting_funds', failure_reason = 'hidden' where id = ?`, reg.Registry.ID); err != nil {
		t.Fatal(err)
	}
	status, body := h.do(t, v1Req{method: http.MethodPost, path: "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/retry", session: session, csrf: h.csrf(t, session)})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("retry without lifecycle worker = %d %v, want 503", status, body)
	}
	assertV1Error(t, body, "chain_unavailable", true)
	unchanged, err := h.store.FindRegistryByID(t.Context(), reg.Registry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if unchanged.ProvisioningState != LifecycleStateFailed || !unchanged.Retryable || unchanged.RetryFromState == nil {
		t.Fatalf("retry without lifecycle worker mutated lifecycle state: %+v", unchanged)
	}
}

func TestV1ChainNotConfiguredReturnsServiceUnavailable(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/chain", session: session})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("chain status = %d, want 503 (no chain configured)", status)
	}
	assertV1Error(t, body, "chain_unavailable", true)
}

func TestV1ChainDoesNotExposeServerRPCURL(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	cfg := &config.ControlPlaneConfig{
		ChainID: 11155111, ChainName: "sepolia", ChainRPCURL: "https://rpc.example.test/private-provider-key",
		ChainExplorerURL: "https://explorer.sepolia.example.org", ChainBZZToken: common.HexToAddress("0x1234567890abcdef1234567890abcdef12345678"),
		ChainPostageContract: common.HexToAddress("0xabcdefabcdefabcdefabcdefabcdefabcdefabcd"), ChainBlockTime: 12 * time.Second,
	}
	h.handler = NewHTTPServerWithConfig(h.service, auth.SubjectResolver{Tokens: h.tokens}, cfg)
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/chain", session: session})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("chain = %d %v, want fail-closed 503 without a public RPC URL", status, body)
	}
	if strings.Contains(fmt.Sprint(body), "private-provider-key") {
		t.Fatalf("chain response exposed server RPC credential: %v", body)
	}
}

func TestV1ChainNeverEmitsQueryBearingPublicRPCURL(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "query-public-rpc@example.com")
	cfg := &config.ControlPlaneConfig{
		ChainID: 11155111, ChainName: "sepolia", ChainPublicRPCURL: "https://public-rpc.example.test?api_key=secret",
		ChainExplorerURL: "https://explorer.sepolia.example.org", ChainBZZToken: common.HexToAddress("0x1234567890abcdef1234567890abcdef12345678"),
		ChainPostageContract: common.HexToAddress("0xabcdefabcdefabcdefabcdefabcdefabcdefabcd"), ChainBlockTime: 12 * time.Second,
	}
	h.handler = NewHTTPServerWithConfig(h.service, auth.SubjectResolver{Tokens: h.tokens}, cfg)
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/chain", session: session})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("query-bearing public RPC chain = %d %v, want 503", status, body)
	}
	if strings.Contains(fmt.Sprint(body), "api_key") || strings.Contains(fmt.Sprint(body), "secret") {
		t.Fatalf("query-bearing public RPC leaked in response: %v", body)
	}
}

func TestV1RouteNamespaceRejection(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")

	// Namespace-prefix suffixes and unknown paths must all 404 (or 401 where
	// the router never recognizes the route), never a partial match.
	for _, path := range []string{
		"/api/v1/sessionextra",
		"/api/v1/sessions",
		"/api/v1/registrations",
		"/api/v1/registries/",
		"/api/v1/registries/42/unknown",
		"/api/v1/registries/42/members/",
		"/api/v1/nope",
	} {
		status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
		if status != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404 (body %v)", path, status, body)
		}
	}
}

func TestV1MethodRejection(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")

	// A POST to a GET-only route must not dispatch a different handler: with a
	// valid session and CSRF the middleware passes and the v1 router rejects
	// the method (404).
	status, _ := h.do(t, v1Req{
		method: http.MethodPost, path: "/api/v1/session", session: session,
		csrf: h.csrf(t, session), body: "{}",
	})
	if status != http.StatusNotFound {
		t.Fatalf("POST /api/v1/session status = %d, want 404", status)
	}
}

func TestV1ErrorEnvelopeShape(t *testing.T) {
	h := newV1Harness(t)

	// Unauthenticated is the closed data-free envelope.
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/registries"})
	if status != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", status)
	}
	assertV1Error(t, body, "unauthenticated", false)

	// The envelope must contain exactly the error object with exactly three
	// fields; no dependency detail may leak.
	errObj, _ := body["error"].(map[string]any)
	if len(errObj) != 3 {
		t.Fatalf("error object has %d fields, want exactly code/message/retryable: %v", len(errObj), errObj)
	}
	if len(body) != 1 {
		t.Fatalf("envelope has %d top-level fields, want exactly 1 (error): %v", len(body), body)
	}
}

func TestV1ServiceErrorMappingStaysWithinRouteContracts(t *testing.T) {
	server := &HTTPServer{}
	errorsToMap := []error{
		sql.ErrNoRows, errMemberManagementForbidden, errOwnerMembershipImmutable,
		ErrStorageConflict, ErrStorageQuoteStale, ErrChainOperationActive,
		ErrStorageInsufficientFunds, ErrChainTransactionReverted, ErrStorageInvalid,
		ErrStorageUnavailable, errors.New("unclassified dependency failure"),
	}
	routes := []struct {
		name    string
		allowed []int
	}{
		{"create registry", []int{503, 400, 403, 409}},
		{"registry detail", []int{404}},
		{"patch registry", []int{409, 400, 403, 404}},
		{"registry quote", []int{503, 404}},
		{"retry registry", []int{503, 400, 403, 404, 409}},
		{"list stamps", []int{404}},
		{"topup quote", []int{503, 400, 404}},
		{"start topup", []int{409, 400, 402, 403, 404, 410, 423, 503}},
		{"list repositories", []int{404}},
		{"create repository", []int{409, 400, 403, 404, 503}},
		{"members", []int{404}},
		{"update member", []int{409, 400, 403, 404}},
		{"invite write", []int{502, 400, 403, 404, 409}},
	}
	for _, route := range routes {
		allowed := map[int]bool{}
		for _, status := range route.allowed {
			allowed[status] = true
		}
		for _, mappedErr := range errorsToMap {
			w := httptest.NewRecorder()
			server.writeV1ServiceError(w, mappedErr, route.allowed...)
			if !allowed[w.Code] {
				t.Fatalf("%s mapped %v to undeclared status %d", route.name, mappedErr, w.Code)
			}
			var body map[string]map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			want := v1CanonicalError(w.Code)
			got := body["error"]
			if got["code"] != want.code || got["message"] != want.message || got["retryable"] != want.retryable {
				t.Fatalf("%s mapped %v to non-canonical tuple for status %d: %v", route.name, mappedErr, w.Code, got)
			}
		}
	}
	for _, tc := range []struct {
		err     error
		status  int
		code    string
		message string
	}{
		{sql.ErrNoRows, 404, "not_found", "registry not found"},
		{ErrStorageConflict, 409, "conflict", "repository already exists"},
	} {
		w := httptest.NewRecorder()
		server.writeV1ServiceError(w, tc.err)
		var body map[string]map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		got := body["error"]
		if w.Code != tc.status || got["code"] != tc.code || got["message"] != tc.message || got["retryable"] != false {
			t.Fatalf("canonical error for %v = %d %v", tc.err, w.Code, body)
		}
	}
}

func TestV1ChainBackedRoutesDocumentFrozenDependencyMappings(t *testing.T) {
	// Dependency failures use 503 where declared. Other routes and undeclared
	// 502 responses use their first declared status and canonical tuple.
	for _, tc := range []struct {
		name          string
		allowed       []int
		err           error
		wantStatus    int
		wantCode      string
		wantRetryable bool
	}{
		{"getRegistry legacy live quote", []int{http.StatusNotFound}, ErrStorageUnavailable, http.StatusNotFound, "not_found", false},
		{"listStamps chain read", []int{http.StatusNotFound}, ErrStorageUnavailable, http.StatusNotFound, "not_found", false},
		{"startTopUp dependency", []int{http.StatusConflict, http.StatusBadRequest, http.StatusPaymentRequired, http.StatusForbidden, http.StatusNotFound, http.StatusGone, http.StatusLocked, http.StatusServiceUnavailable}, ErrStorageUnavailable, http.StatusServiceUnavailable, "chain_unavailable", true},
		{"startTopUp reverted", []int{http.StatusConflict, http.StatusBadRequest, http.StatusPaymentRequired, http.StatusForbidden, http.StatusNotFound, http.StatusGone, http.StatusLocked, http.StatusServiceUnavailable}, ErrChainTransactionReverted, http.StatusConflict, "conflict", false},
		{"createRepository dependency", []int{http.StatusConflict, http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound, http.StatusServiceUnavailable}, ErrStorageUnavailable, http.StatusServiceUnavailable, "chain_unavailable", true},
		{"createRepository reverted", []int{http.StatusConflict, http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound, http.StatusServiceUnavailable}, ErrChainTransactionReverted, http.StatusConflict, "conflict", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			(&HTTPServer{}).writeV1ServiceError(w, tc.err, tc.allowed...)
			if w.Code != tc.wantStatus {
				t.Fatalf("status = %d, want frozen fallback %d", w.Code, tc.wantStatus)
			}
			var body map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			assertV1Error(t, body, tc.wantCode, tc.wantRetryable)
		})
	}
}

type canonicalV1Error struct {
	code, message string
	retryable     bool
}

func v1CanonicalError(status int) canonicalV1Error {
	switch status {
	case http.StatusBadRequest:
		return canonicalV1Error{"validation_failed", "request did not validate", false}
	case http.StatusUnauthorized:
		return canonicalV1Error{"unauthenticated", "a valid session is required", false}
	case http.StatusForbidden:
		return canonicalV1Error{"csrf_invalid", "missing or invalid CSRF token", false}
	case http.StatusNotFound:
		return canonicalV1Error{"not_found", "registry not found", false}
	case http.StatusConflict:
		return canonicalV1Error{"conflict", "repository already exists", false}
	case http.StatusBadGateway:
		return canonicalV1Error{"transaction_failed", "the chain transaction reverted", true}
	case http.StatusServiceUnavailable:
		return canonicalV1Error{"chain_unavailable", "chain service is unavailable", true}
	case http.StatusPaymentRequired:
		return canonicalV1Error{"insufficient_funds", "the funding address does not cover the quoted amount", true}
	case http.StatusGone:
		return canonicalV1Error{"quote_expired", "the quote has expired; recompute and retry", true}
	case http.StatusLocked:
		return canonicalV1Error{"operation_in_progress", "another operation is already in progress", true}
	default:
		return canonicalV1Error{"validation_failed", "request did not validate", false}
	}
}

func TestV1RouterMatchesCompleteRouteBeforeIdentifierValidation(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "route@example.com")
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{http.MethodGet, "/api/v1/registries/abc/unknown", http.StatusNotFound},
		{http.MethodPost, "/api/v1/registries/abc", http.StatusNotFound},
		{http.MethodGet, "/api/v1/registries/abc", http.StatusNotFound},
		{http.MethodPatch, "/api/v1/registries/abc", http.StatusBadRequest},
		{http.MethodGet, "/api/v1/registries/abc/quote", http.StatusNotFound},
		{http.MethodGet, "/api/v1/registries/abc/repos", http.StatusNotFound},
	} {
		req := v1Req{method: tc.method, path: tc.path, session: session}
		if tc.method == http.MethodPost || tc.method == http.MethodPatch {
			req.csrf = h.csrf(t, session)
		}
		status, _ := h.do(t, req)
		if status != tc.want {
			t.Fatalf("%s %s = %d, want %d", tc.method, tc.path, status, tc.want)
		}
	}
}

// assertV1Error asserts the frozen closed error envelope shape.
func assertV1Error(t *testing.T, body map[string]any, code string, retryable bool) {
	t.Helper()
	errObj, _ := body["error"].(map[string]any)
	if errObj == nil {
		t.Fatalf("missing error object in %v", body)
	}
	if got, _ := errObj["code"].(string); got != code {
		t.Fatalf("error code = %q, want %q (body %v)", got, code, body)
	}
	if got, _ := errObj["retryable"].(bool); got != retryable {
		t.Fatalf("error retryable = %v, want %v (body %v)", got, retryable, body)
	}
	if msg, _ := errObj["message"].(string); msg == "" {
		t.Fatalf("error message must be non-empty: %v", body)
	}
}

// TestV1CanonicalIDRejection pins the canonical-positive-decimal ID rule.
func TestV1CanonicalIDRejection(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	for _, path := range []string{
		"/api/v1/registries/0",
		"/api/v1/registries/042",
		"/api/v1/registries/+42",
		"/api/v1/registries/-1",
		"/api/v1/registries/1.5",
		"/api/v1/registries/abc",
		"/api/v1/registries/42x",
	} {
		status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
		if status != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404 (body %v)", path, status, body)
		}
	}

	csrf := h.csrf(t, session)
	for _, path := range []string{
		"/api/v1/registries/0",
		"/api/v1/registries/042",
		"/api/v1/registries/+42",
		"/api/v1/registries/-1",
		"/api/v1/registries/1.5",
		"/api/v1/registries/abc",
		"/api/v1/registries/42x",
	} {
		status, body := h.do(t, v1Req{method: http.MethodPatch, path: path, session: session, csrf: csrf})
		if status != http.StatusBadRequest {
			t.Fatalf("PATCH %s status = %d, want 400 (body %v)", path, status, body)
		}
		assertV1Error(t, body, "validation_failed", false)
	}
}

func TestV1BodylessMutationsRejectPayloadsBeforeLookup(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	csrf := h.csrf(t, session)
	for _, path := range []string{
		"/api/v1/registries/999/retry",
		"/api/v1/registries/999/invites/999/resend",
	} {
		status, body := h.do(t, v1Req{method: http.MethodPost, path: path, session: session, csrf: csrf, body: `{}`})
		if status != http.StatusBadRequest {
			t.Fatalf("POST %s with body status = %d, want 400 (body %v)", path, status, body)
		}
		assertV1Error(t, body, "validation_failed", false)
	}
}

// TestV1CSRFRequiredOnMutations proves the security
// boundary applies to /api/v1 before any handler runs: a cookie-authenticated
// POST without a CSRF token is rejected 403 with the frozen envelope.
func TestV1CSRFRequiredOnMutations(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")

	status, body := h.do(t, v1Req{
		method: http.MethodPost, path: "/api/v1/registries", session: session,
		body: `{"slug":"acme","anonymousPull":true}`,
	})
	if status != http.StatusForbidden {
		t.Fatalf("POST without CSRF status = %d, want 403 (body %v)", status, body)
	}
	assertV1Error(t, body, "csrf_invalid", false)
}

func TestV1CSRFInvalidEnvelope(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")

	status, body := h.do(t, v1Req{
		method: http.MethodPost, path: "/api/v1/registries", session: session,
		csrf: "not-64-hex",
		body: `{"slug":"acme","anonymousPull":true}`,
	})
	if status != http.StatusForbidden {
		t.Fatalf("POST with malformed CSRF status = %d, want 403 (body %v)", status, body)
	}
	assertV1Error(t, body, "csrf_invalid", false)
}

// TestV1InvalidBearerIsNotAnonymous pins that a syntactically-bearer but
// unverifiable Authorization never collapses into anonymous/session behavior.
func TestV1InvalidBearerIsNotAnonymous(t *testing.T) {
	h := newV1Harness(t)
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/registries", bearer: "forged-token"})
	if status != http.StatusUnauthorized {
		t.Fatalf("invalid bearer status = %d, want 401 (body %v)", status, body)
	}
	assertV1Error(t, body, "unauthenticated", false)
}

func TestV1AuthorizationHeaderNeverFallsBackToCookie(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	for _, values := range [][]string{{""}, {"  "}, {"Bearer forged"}, {"Basic abc"}, {"Bearer "}, {"Bearer forged", "Bearer forged"}} {
		req, err := http.NewRequest(http.MethodGet, "http://localhost/api/v1/session", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.RemoteAddr = "127.0.0.1:12345"
		req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: session})
		for _, value := range values {
			req.Header.Add("Authorization", value)
		}
		recorder := httptest.NewRecorder()
		h.handler.ServeHTTP(recorder, req)
		resp := recorder.Result()
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("Authorization %q: got %d, want 401", values, resp.StatusCode)
		}
	}
}

func TestV1JSONRequiresExactMediaTypeAndClosedObject(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	for _, tc := range []struct{ body, contentType string }{
		{`{"slug":"x"}`, "application/json; charset=utf-8"},
		{`{"slug":"x"}`, "text/plain"},
		{`{"slug":"x","surprise":1}`, "application/json"},
		{`{"slug":"x"} {}`, "application/json"},
		{`[]`, "application/json"},
		{`{"slug":"x","anonymousPull":null}`, "application/json"},
		{`{"slug":"x","slug":"y"}`, "application/json"},
	} {
		status, body := h.do(t, v1Req{method: http.MethodPost, path: "/api/v1/registries", session: session, csrf: h.csrf(t, session), body: tc.body, ctype: tc.contentType})
		if status != 400 {
			t.Fatalf("body %q type %q: got %d %v, want 400", tc.body, tc.contentType, status, body)
		}
		assertV1Error(t, body, "validation_failed", false)
	}
}

func TestV1NilServiceFailsClosed(t *testing.T) {
	h := NewHTTPServerWithConfig(nil, auth.SubjectResolver{}, nil)
	r := httptest.NewRecorder()
	h.ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/api/v1/registries", nil))
	if r.Code != http.StatusUnauthorized && r.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil service: got %d %s", r.Code, r.Body.String())
	}
}

func TestV1InvalidBearerCannotMutateWithCookie(t *testing.T) {
	h := newV1Harness(t)
	user, session := h.register(t, "alice@example.com")
	request := httptest.NewRequest(http.MethodPost, "/api/v1/registries", strings.NewReader(`{"slug":"acme"}`))
	request.RemoteAddr = "127.0.0.1:12345"
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer forged")
	request.Header.Set("X-CSRF-Token", h.csrf(t, session))
	request.AddCookie(&http.Cookie{Name: sessionCookieName, Value: session})
	w := httptest.NewRecorder()
	h.handler.ServeHTTP(w, request)
	if w.Code != 401 {
		t.Fatalf("invalid bearer mutation: %d %s", w.Code, w.Body.String())
	}
	rows, err := h.store.ListRegistriesForUser(t.Context(), user.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("invalid bearer created %d registries", len(rows))
	}
}

func TestV1DuplicateSessionCookiesFailClosed(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "duplicate-cookie@example.com")
	request := httptest.NewRequest(http.MethodGet, "/api/v1/session", nil)
	request.AddCookie(&http.Cookie{Name: sessionCookieName, Value: session})
	request.AddCookie(&http.Cookie{Name: sessionCookieName, Value: session})
	w := httptest.NewRecorder()
	h.handler.ServeHTTP(w, request)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("duplicate session cookies = %d %s, want 401", w.Code, w.Body.String())
	}
}

func TestV1FrozenRouteTableRequiresSessionAndCookieCSRF(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	batch := strings.Repeat("a", 64)
	paths := map[string]string{"{registryId}": "42", "{memberId}": "43", "{inviteId}": "44", "{batchId}": batch}
	for _, op := range oapiExpectedOperations {
		path := op.Path
		for old, replacement := range paths {
			path = strings.ReplaceAll(path, old, replacement)
		}
		status, body := h.do(t, v1Req{method: op.Method, path: path})
		if status != 401 {
			t.Errorf("%s %s: unauthenticated = %d %v", op.Method, path, status, body)
		}
		if op.Method == http.MethodPost || op.Method == http.MethodPatch {
			status, body = h.do(t, v1Req{method: op.Method, path: path, session: session})
			if status != 403 {
				t.Errorf("%s %s: missing CSRF = %d %v", op.Method, path, status, body)
			}
		}
	}
}

func TestV1InviteRouteDoesNotUseLegacyUndeclaredRateLimitResponse(t *testing.T) {
	if got := classifyRoute(http.MethodPost, "/api/v1/registries/42/invites"); got != routeNone {
		t.Fatalf("v1 invite route class = %q, want no legacy limiter", got)
	}
	if got := classifyRoute(http.MethodPost, "/api/registries/42/invites"); got != routeInvite {
		t.Fatalf("legacy invite route class = %q, want invite", got)
	}
}

func TestV1MemberPathUsesMembershipIDAndProtectsOwner(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner@example.com")
	target, _ := h.register(t, "target@example.com")
	created, err := h.service.CreateRegistry(t.Context(), owner.ID, "owner", "owner.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.DB.ExecContext(t.Context(), `update registries set default_stamp_batch_id = ? where id = ?`, strings.Repeat("a", 64), created.Registry.ID); err != nil {
		t.Fatal(err)
	}
	// Add a second registry membership first to ensure target user and
	// membership identifiers differ.
	other, err := h.service.CreateRegistry(t.Context(), owner.ID, "other", "other.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := h.store.CreateMembership(t.Context(), Membership{RegistryID: other.Registry.ID, UserID: target.ID, Role: RoleReader})
	if err != nil {
		t.Fatal(err)
	}
	member, err := h.store.CreateMembership(t.Context(), Membership{RegistryID: created.Registry.ID, UserID: target.ID, Role: RoleWriter})
	if err != nil {
		t.Fatal(err)
	}
	if member.ID == target.ID {
		t.Fatal("fixture requires distinct IDs")
	}
	path := "/api/v1/registries/" + strconv.FormatInt(created.Registry.ID, 10) + "/members/"
	for _, id := range []int64{foreign.ID, target.ID} {
		status, response := h.do(t, v1Req{method: http.MethodPatch, path: path + strconv.FormatInt(id, 10), session: session, csrf: h.csrf(t, session), body: `{"role":"reader"}`})
		if status != 404 {
			t.Fatalf("foreign/user ID %d: got %d %v, want 404", id, status, response)
		}
	}
	status, body := h.do(t, v1Req{method: http.MethodPatch, path: path + strconv.FormatInt(member.ID, 10), session: session, csrf: h.csrf(t, session), body: `{"role":"reader"}`})
	if status != 200 {
		t.Fatalf("membership ID %d: got %d %v", member.ID, status, body)
	}
	if body["id"] != float64(member.ID) || body["role"] != "reader" {
		t.Fatalf("wrong member response: %v", body)
	}
	ownerMember, err := h.store.FindMembership(t.Context(), created.Registry.ID, owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	status, _ = h.do(t, v1Req{method: http.MethodPatch, path: path + strconv.FormatInt(ownerMember.ID, 10), session: session, csrf: h.csrf(t, session), body: `{"role":"reader"}`})
	if status != 409 {
		t.Fatalf("owner demotion: got %d, want 409", status)
	}
}

func TestV1RequestKeysAreCaseSensitiveBeforeMutation(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner-case@example.com")
	target, _ := h.register(t, "target-case@example.com")
	created, err := h.service.CreateRegistry(t.Context(), owner.ID, "case-keys", "case-keys.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.DB.ExecContext(t.Context(), `update registries set default_stamp_batch_id = ?, provisioning_state = 'ready' where id = ?`, strings.Repeat("a", 64), created.Registry.ID); err != nil {
		t.Fatal(err)
	}
	member, err := h.store.CreateMembership(t.Context(), Membership{RegistryID: created.Registry.ID, UserID: target.ID, Role: RoleWriter})
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/registries/" + strconv.FormatInt(created.Registry.ID, 10) + "/members/" + strconv.FormatInt(member.ID, 10)
	status, body := h.do(t, v1Req{
		method:  http.MethodPatch,
		path:    path,
		session: session,
		csrf:    h.csrf(t, session),
		body:    `{"role":"reader","Role":"admin"}`,
	})
	if status != http.StatusBadRequest {
		t.Fatalf("case-variant key = %d %v, want 400", status, body)
	}
	unchanged, err := h.store.FindMembership(t.Context(), created.Registry.ID, target.ID)
	if err != nil {
		t.Fatal(err)
	}
	if unchanged.Role != RoleWriter {
		t.Fatalf("case-variant key changed role to %q", unchanged.Role)
	}
}

func TestV1RuntimeSerializersValidateCanonicalFixtureVariants(t *testing.T) {
	doc, fixtures := oapiLoadDoc(t), oapiLoadFixtures(t)
	schemas := oapiComponentMap(t, doc, "schemas")
	cases := []struct {
		file, entry, schema string
		target              any
	}{
		{"session-authenticated.json", "authenticatedSession", "Session", &v1Session{}},
		{"chain.json", "mainnetChain", "Chain", &V1ChainInfo{}},
		{"chain.json", "sepoliaChain", "Chain", &V1ChainInfo{}},
		{"registries.json", "registrySummary", "RegistrySummary", &v1RegistrySummary{}},
		{"registries.json", "registryDetail", "RegistryDetail", &v1RegistryDetail{}},
		{"registries.json", "registryList", "RegistryList", &v1RegistryList{}},
		{"registry-lifecycle.json", "lifecycleCreated", "RegistryLifecycle", &v1RegistryLifecycle{}},
		{"registry-lifecycle.json", "lifecycleReady", "RegistryLifecycle", &v1RegistryLifecycle{}},
		{"registry-lifecycle.json", "lifecycleFailed", "RegistryLifecycle", &v1RegistryLifecycle{}},
		{"registry-lifecycle.json", "retryResult", "RegistryRetryResult", &v1RegistryRetryResult{}},
		{"quote.json", "registryQuote", "RegistryQuote", &v1RegistryQuote{}},
		{"quote.json", "topUpQuote", "TopUpQuote", &TopUpQuote{}},
		{"stamps.json", "managementStamp", "Stamp", &Stamp{}},
		{"stamps.json", "expiringStamp", "Stamp", &Stamp{}},
		{"stamps.json", "stampList", "StampList", &StampList{}},
		{"stamps.json", "topUpOperation", "Operation", &v1Operation{}},
		{"repositories.json", "managementRepository", "Repository", &v1Repository{}},
		{"repositories.json", "dedicatedRepository", "Repository", &v1Repository{}},
		{"repositories.json", "repositoryList", "RepositoryList", &v1RepositoryList{}},
		{"members-invites.json", "adminMember", "Member", &v1Member{}},
		{"members-invites.json", "writerMember", "Member", &v1Member{}},
		{"members-invites.json", "memberList", "MemberList", &v1MemberList{}},
		{"members-invites.json", "pendingInviteList", "PendingInviteList", &v1PendingInviteList{}},
		{"members-invites.json", "sentInvite", "Invite", &v1Invite{}},
		{"members-invites.json", "failedInvite", "Invite", &v1Invite{}},
		{"members-invites.json", "manualInvite", "Invite", &v1Invite{}},
		{"members-invites.json", "inviteAcceptResult", "InviteAcceptResult", &v1InviteAcceptResult{}},
	}
	for _, tc := range cases {
		t.Run(tc.file+"#"+tc.entry, func(t *testing.T) {
			input, err := json.Marshal(fixtures[tc.file][tc.entry])
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(input, tc.target); err != nil {
				t.Fatal(err)
			}
			output, err := json.Marshal(tc.target)
			if err != nil {
				t.Fatal(err)
			}
			var runtime any
			if err := oapiDecoder(bytes.NewReader(output)).Decode(&runtime); err != nil {
				t.Fatal(err)
			}
			v := &oapiValidator{root: doc}
			v.validate(schemas[tc.schema], runtime, tc.entry)
			if len(v.errs) != 0 {
				t.Fatalf("runtime JSON %s invalid: %v", output, v.errs)
			}
		})
	}
}

func TestV1ErrorStatusVariantsMatchFrozenContract(t *testing.T) {
	for _, tc := range []struct {
		name         string
		err          error
		status       int
		code, schema string
	}{
		{"not found", ErrStorageNotFound, 404, "not_found", "NotFoundError"},
		{"owner", errOwnerMembershipImmutable, 409, "conflict", "ConflictError"},
		{"conflict", ErrStorageConflict, 409, "conflict", "ConflictError"},
		{"stale quote", ErrStorageQuoteStale, 410, "quote_expired", "QuoteExpiredError"},
		{"active operation", ErrChainOperationActive, 423, "operation_in_progress", "LockedError"},
		{"insufficient funds", ErrStorageInsufficientFunds, 402, "insufficient_funds", "PaymentRequiredError"},
		{"reverted", ErrChainTransactionReverted, 502, "transaction_failed", "BadGatewayError"},
		{"validation", ErrStorageInvalid, 400, "validation_failed", "BadRequestError"},
		{"chain", ErrStorageUnavailable, 503, "chain_unavailable", "ServiceUnavailableError"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			(&HTTPServer{}).writeV1ServiceError(w, errors.Join(tc.err, errors.New("sensitive rpc://secret")))
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.status, w.Body.String())
			}
			var body map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			assertV1Error(t, body, tc.code, tc.status == 402 || tc.status == 410 || tc.status == 423 || tc.status == 502 || tc.status == 503)
			assertV1Schema(t, tc.schema, body)
			if strings.Contains(w.Body.String(), "secret") {
				t.Fatal("dependency text leaked")
			}
		})
	}
}

func TestV1MembershipLookupFailureUsesDeclaredNonEnumeratingStatus(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner@example.com")
	created, err := h.service.CreateRegistry(t.Context(), owner.ID, "lookup-failure", "lookup-failure.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Close(); err != nil {
		t.Fatal(err)
	}

	status, body := h.do(t, v1Req{
		method:  http.MethodGet,
		path:    "/api/v1/registries/" + strconv.FormatInt(created.Registry.ID, 10),
		session: session,
	})
	if status != http.StatusNotFound {
		t.Fatalf("membership dependency failure = %d %v, want declared 404", status, body)
	}
	assertV1Error(t, body, "not_found", false)
}

func TestV1LifecycleHidesRawDependencyFailure(t *testing.T) {
	h := newV1Harness(t)
	secret := "rpc https://user:password@example.invalid and signed transaction 0xdeadbeef"
	reg := Registry{ID: 1, ProvisioningState: LifecycleStateFailed, CreatedAt: time.Now(), FailureReason: &secret}
	lifecycle, _, err := h.service.registryLifecycle(t.Context(), reg)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(lifecycle)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "password") || strings.Contains(string(data), "0xdeadbeef") {
		t.Fatalf("raw failure leaked: %s", data)
	}
	if lifecycle.FailureReason == nil || *lifecycle.FailureReason != "registry operation failed" {
		t.Fatalf("generic failure reason = %v", lifecycle.FailureReason)
	}
}

func TestV1RegistryRoleMatrix(t *testing.T) {
	h := newV1Harness(t)
	owner, ownerSession := h.register(t, "owner@example.com")
	created, err := h.service.CreateRegistry(t.Context(), owner.ID, "roles", "roles.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	id := created.Registry.ID
	if _, err := h.store.DB.ExecContext(t.Context(), `update registries set default_stamp_batch_id = ?, provisioning_state = 'ready' where id = ?`, strings.Repeat("a", 64), id); err != nil {
		t.Fatal(err)
	}
	h.service.Postage = &storageChain{economics: chainpkg.Economics{LastPrice: 10, BlockNumber: 100}, batches: map[[32]byte]chainpkg.BatchState{}}
	h.service.Stamps = stamper.NewService(h.store.DB, stamper.Options{})
	h.service.BlockTime = 12 * time.Second
	h.service.Quotes = &lifecycleQuotes{quote: quote.Quote{Depth: 20, UsableBytes: 1 << 20, InitialBalancePerChunk: big.NewInt(10), TotalBZZ: big.NewInt(100), NativeGasCost: big.NewInt(7), ValidUntil: time.Now().Add(time.Hour)}}
	target, _ := h.register(t, "target@example.com")
	targetMember, err := h.store.CreateMembership(t.Context(), Membership{RegistryID: id, UserID: target.ID, Role: RoleReader})
	if err != nil {
		t.Fatal(err)
	}
	actors := []struct{ role, session string }{{RoleAdmin, ownerSession}}
	for _, role := range []string{RoleAdmin, RoleMaintainer, RoleWriter, RoleReader} {
		user, session := h.register(t, role+"@example.com")
		if _, err := h.store.CreateMembership(t.Context(), Membership{RegistryID: id, UserID: user.ID, Role: role}); err != nil {
			t.Fatal(err)
		}
		actors = append(actors, struct{ role, session string }{role, session})
	}
	base := "/api/v1/registries/" + strconv.FormatInt(id, 10)
	for _, actor := range actors {
		t.Run(actor.role, func(t *testing.T) {
			for _, path := range []string{"/api/v1/session", "/api/v1/registries", base, base + "/quote", base + "/stamps", base + "/members"} {
				status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: actor.session})
				if status != 200 {
					t.Errorf("GET %s: %d %v", path, status, body)
				}
			}
			status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/chain", session: actor.session})
			if status != 503 {
				t.Errorf("GET /api/v1/chain: %d %v, want dependency 503", status, body)
			}
			status, body = h.do(t, v1Req{method: http.MethodGet, path: base + "/repos", session: actor.session})
			if status != http.StatusServiceUnavailable {
				t.Errorf("GET %s/repos: %d %v, want declared 503", base, status, body)
			}
			batch := strings.Repeat("a", 64)
			for _, path := range []string{base + "/stamps/" + batch + "/topup-quote?days=30"} {
				status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: actor.session})
				if status != 404 {
					t.Errorf("GET %s as %s: %d %v", path, actor.role, status, body)
				}
			}
			mutations := []v1Req{
				{method: http.MethodPatch, path: base, body: `{"anonymousPull":true}`},
				{method: http.MethodPatch, path: base + "/members/" + strconv.FormatInt(targetMember.ID, 10), body: `{"role":"reader"}`},
				{method: http.MethodPost, path: base + "/invites", body: `{"email":"new-` + actor.role + `@example.com","role":"reader"}`},
				{method: http.MethodPost, path: base + "/retry"},
			}
			if actor.role != RoleAdmin {
				mutations[0].body = `{"anonymousPull":false}`
			}
			for i, mutation := range mutations {
				mutation.session, mutation.csrf = actor.session, h.csrf(t, actor.session)
				status, body := h.do(t, mutation)
				if actor.role != RoleAdmin && status != 404 {
					t.Errorf("%s %s as %s: %d %v, want 404", mutation.method, mutation.path, actor.role, status, body)
				}
				if actor.role == RoleAdmin && status != []int{200, 200, 201, 409}[i] {
					t.Errorf("admin %s %s: %d %v, want %d", mutation.method, mutation.path, status, body, []int{200, 200, 201, 409}[i])
				}
			}
			for _, mutation := range []v1Req{
				{method: http.MethodPost, path: base + "/stamps/" + batch + "/topup", body: `{"days":30}`},
				{method: http.MethodPost, path: base + "/repos", body: `{"name":"site-` + actor.role + `","mode":"management"}`},
				{method: http.MethodPost, path: base + "/invites/999/resend"},
				{method: http.MethodPost, path: "/api/v1/invites/accept", body: `{"token":"unknown-invite-token"}`},
			} {
				mutation.session, mutation.csrf = actor.session, h.csrf(t, actor.session)
				status, body := h.do(t, mutation)
				if mutation.path == base+"/repos" && (actor.role == RoleAdmin || actor.role == RoleMaintainer) {
					if status != http.StatusServiceUnavailable {
						t.Errorf("%s %s as %s: %d %v, want declared dependency failure", mutation.method, mutation.path, actor.role, status, body)
					}
				} else if status != 404 {
					t.Errorf("%s %s as %s: %d %v, want 404", mutation.method, mutation.path, actor.role, status, body)
				}
			}
		})
	}
	invites, err := h.store.ListInvitesForRegistry(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if len(invites) != 2 {
		t.Fatalf("denied roles changed invite count: %d, want two admin invites", len(invites))
	}
	updated, err := h.store.FindRegistryByID(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if !updated.AnonymousPull {
		t.Fatal("denied role changed anonymous pull setting")
	}
	member, err := h.store.FindMembership(t.Context(), id, target.ID)
	if err != nil {
		t.Fatal(err)
	}
	if member.Role != RoleReader {
		t.Fatalf("denied role changed target role: %s", member.Role)
	}
	ops, err := h.store.ListChainOperationsForRegistry(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if len(ops) != 0 {
		t.Fatalf("denied role created %d chain operations", len(ops))
	}
}

func TestV1CSRFRequiresExactlyOneHeaderValue(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	for _, values := range [][]string{{""}, {" "}, {h.csrf(t, session), ""}, {h.csrf(t, session), h.csrf(t, session)}} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/registries", strings.NewReader(`{"slug":"acme"}`))
		req.RemoteAddr = "127.0.0.1:12345"
		req.Header.Set("Content-Type", "application/json")
		req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: session})
		for _, value := range values {
			req.Header.Add("X-CSRF-Token", value)
		}
		w := httptest.NewRecorder()
		h.handler.ServeHTTP(w, req)
		if w.Code != 403 {
			t.Errorf("CSRF values %q: %d %s, want 403", values, w.Code, w.Body.String())
		}
	}
}

func TestV1BodyLimitAndAmbiguousMediaTypeUseClosedValidationError(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	for _, tc := range []struct {
		name, body   string
		contentTypes []string
	}{
		{"oversize", strings.Repeat("x", controlPlaneBodyLimit+1), []string{"application/json"}},
		{"whitespace", " 	\n", []string{"application/json"}},
		{"ambiguous", `{}`, []string{"application/json", "application/json"}},
		{"malformed", `{}`, []string{`application/json; charset="`}},
		{"malformed-form", `%zz`, []string{"application/x-www-form-urlencoded"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/registries", strings.NewReader(tc.body))
			req.RemoteAddr = "127.0.0.1:12345"
			req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: session})
			req.Header.Set("X-CSRF-Token", h.csrf(t, session))
			for _, contentType := range tc.contentTypes {
				req.Header.Add("Content-Type", contentType)
			}
			w := httptest.NewRecorder()
			h.handler.ServeHTTP(w, req)
			if w.Code != 400 {
				t.Fatalf("got %d %s, want 400", w.Code, w.Body.String())
			}
			var body map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			assertV1Error(t, body, "validation_failed", false)
		})
	}
}

func TestV1RepeatedAndMalformedTopUpDaysRejectedBeforeService(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	path := "/api/v1/registries/42/stamps/" + strings.Repeat("a", 64) + "/topup-quote?"
	for _, query := range []string{"days=1&days=2", "days=", "days=01", "days=1.0", "days=-1", "days=999999999999999999999"} {
		status, body := h.do(t, v1Req{method: http.MethodGet, path: path + query, session: session})
		if status != 400 {
			t.Errorf("%s: got %d %v, want 400", query, status, body)
		}
	}
}

func TestV1RequestSchemaRequiredAndModeSpecificFields(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	for _, tc := range []v1Req{
		{method: http.MethodPatch, path: "/api/v1/registries/42", body: `{}`},
		{method: http.MethodPost, path: "/api/v1/registries/42/repos", body: `{"name":"site","mode":"management","sizeBytes":1}`},
		{method: http.MethodPost, path: "/api/v1/registries", body: `{"slug":"Bad"}`},
		{method: http.MethodPost, path: "/api/v1/invites/accept", body: `{"token":"` + strings.Repeat("a", 513) + `"}`},
	} {
		tc.session, tc.csrf = session, h.csrf(t, session)
		status, body := h.do(t, tc)
		if status != 400 {
			t.Errorf("%s %s %s: %d %v, want 400", tc.method, tc.path, tc.body, status, body)
		}
	}
}

func TestV1CreateListDetailAndQuoteRuntimeSchemas(t *testing.T) {
	h := newV1Harness(t)
	h.service.Quotes = &lifecycleQuotes{quote: quote.Quote{Depth: 20, UsableBytes: 1 << 20, InitialBalancePerChunk: big.NewInt(10), TotalBZZ: big.NewInt(100), NativeGasCost: big.NewInt(7), ValidUntil: time.Now().Add(time.Hour)}}
	h.service.Postage = &storageChain{economics: chainpkg.Economics{LastPrice: 10, BlockNumber: 100}}
	h.service.BlockTime = 12 * time.Second
	_, session := h.register(t, "alice@example.com")
	status, body := h.do(t, v1Req{method: http.MethodPost, path: "/api/v1/registries", session: session, csrf: h.csrf(t, session), body: `{"slug":"acme"}`})
	if status != 201 {
		t.Fatalf("create = %d %v", status, body)
	}
	assertV1Schema(t, "RegistryDetail", body)
	reg := body["registry"].(map[string]any)
	id := strconv.FormatInt(int64(reg["id"].(float64)), 10)
	status, body = h.do(t, v1Req{method: http.MethodPost, path: "/api/v1/registries", session: session, csrf: h.csrf(t, session), body: `{"slug":"acme"}`})
	if status != http.StatusConflict {
		t.Fatalf("duplicate create = %d %v, want 409", status, body)
	}
	assertV1Error(t, body, "conflict", false)
	for _, tc := range []struct{ path, schema string }{
		{"/api/v1/registries", "RegistryList"},
		{"/api/v1/registries/" + id, "RegistryDetail"},
		{"/api/v1/registries/" + id + "/quote", "RegistryQuote"},
	} {
		status, body := h.do(t, v1Req{method: http.MethodGet, path: tc.path, session: session})
		if status != 200 {
			t.Fatalf("GET %s = %d %v", tc.path, status, body)
		}
		assertV1Schema(t, tc.schema, body)
	}
	if _, err := h.store.DB.ExecContext(t.Context(), `update registries set default_stamp_batch_id = ? where id = ?`, "legacy-opaque", id); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/api/v1/registries", "/api/v1/registries/" + id} {
		status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
		if status != http.StatusOK {
			t.Fatalf("opaque batch GET %s = %d %v", path, status, body)
		}
		if path == "/api/v1/registries" {
			assertV1Schema(t, "RegistryList", body)
			if got := body["registries"].([]any)[0].(map[string]any)["defaultBatchId"]; got != nil {
				t.Fatalf("opaque list defaultBatchId = %v, want null", got)
			}
		} else {
			assertV1Schema(t, "RegistryDetail", body)
			if got := body["registry"].(map[string]any)["defaultBatchId"]; got != nil {
				t.Fatalf("opaque detail defaultBatchId = %v, want null", got)
			}
		}
	}
	validBatch := strings.Repeat("b", 64)
	if _, err := h.store.DB.ExecContext(t.Context(), `update registries set default_stamp_batch_id = ? where id = ?`, validBatch, id); err != nil {
		t.Fatal(err)
	}
	status, body = h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/registries/" + id, session: session})
	if status != http.StatusOK || body["registry"].(map[string]any)["defaultBatchId"] != validBatch {
		t.Fatalf("valid batch detail = %d %v, want %q", status, body, validBatch)
	}
}

func TestV1CreatePersistsDerivedHost(t *testing.T) {
	h := newV1Harness(t)
	h.service.Quotes = &lifecycleQuotes{quote: quote.Quote{Depth: 20, UsableBytes: 1 << 20, InitialBalancePerChunk: big.NewInt(10), TotalBZZ: big.NewInt(100), NativeGasCost: big.NewInt(7), ValidUntil: time.Now().Add(time.Hour)}}
	h.service.Postage = &storageChain{economics: chainpkg.Economics{LastPrice: 10, BlockNumber: 100}}
	h.service.BlockTime = 12 * time.Second
	_, session := h.register(t, "custom-host@example.com")
	status, body := h.do(t, v1Req{
		method: http.MethodPost, path: "/api/v1/registries", session: session, csrf: h.csrf(t, session),
		body: `{"slug":"team-docs"}`,
	})
	if status != http.StatusCreated {
		t.Fatalf("create = %d %v, want 201", status, body)
	}
	registry := body["registry"].(map[string]any)
	if registry["host"] != "team-docs.uncloud-registry.com" {
		t.Fatalf("host = %v, want derived host", registry["host"])
	}
	id := int64(registry["id"].(float64))
	stored, err := h.store.FindRegistryByID(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Host != "team-docs.uncloud-registry.com" {
		t.Fatalf("stored host = %q, want derived host", stored.Host)
	}
	h.service.Quotes = nil
	h.service.Postage = nil
	status, detail := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/registries/" + strconv.FormatInt(id, 10), session: session})
	if status != http.StatusOK {
		t.Fatalf("detail during chain outage = %d %v, want persisted 200 response", status, detail)
	}
	quote := detail["quote"].(map[string]any)
	if quote["totalBzz"] != "100" || quote["nativeGasCost"] != "7" {
		t.Fatalf("persisted quote = %v, want original quote amounts", quote)
	}
}

type v1PreCreateOnlyQuoteSource struct {
	store *Store
	quote quote.Quote
	calls int
}

func (q *v1PreCreateOnlyQuoteSource) Quote(ctx context.Context, _ common.Address, _ RegistryQuoteInputs) (LifecycleQuote, error) {
	q.calls++
	var count int
	if err := q.store.DB.QueryRowContext(ctx, `select count(*) from registries`).Scan(&count); err != nil {
		return LifecycleQuote{}, err
	}
	if count != 0 {
		return LifecycleQuote{}, errors.New("quote unavailable after registry persistence")
	}
	return LifecycleQuote{Quote: q.quote, GasFeeCap: big.NewInt(2), GasTipCap: big.NewInt(1)}, nil
}

func TestV1CreateSecuresQuoteBeforePersistingRegistry(t *testing.T) {
	h := newV1Harness(t)
	source := &v1PreCreateOnlyQuoteSource{
		store: h.store,
		quote: quote.Quote{
			Depth: 20, UsableBytes: 1 << 20, InitialBalancePerChunk: big.NewInt(10),
			TotalBZZ: big.NewInt(100), NativeGasCost: big.NewInt(7), ValidUntil: time.Now().Add(time.Hour),
		},
	}
	h.service.Quotes = source
	h.service.Postage = &storageChain{economics: chainpkg.Economics{LastPrice: 10, BlockNumber: 100}}
	h.service.BlockTime = 12 * time.Second
	user, session := h.register(t, "prequote@example.com")
	status, body := h.do(t, v1Req{
		method: http.MethodPost, path: "/api/v1/registries", session: session, csrf: h.csrf(t, session),
		body: `{"slug":"prequote"}`,
	})
	if status != http.StatusCreated {
		t.Fatalf("create = %d %v, want 201", status, body)
	}
	if source.calls != 1 {
		t.Fatalf("quote calls = %d, want one pre-persistence call", source.calls)
	}
	registries, err := h.store.ListRegistriesForUser(t.Context(), user.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(registries) != 1 {
		t.Fatalf("created registries = %d, want one", len(registries))
	}
}

func TestV1CreateRequiresLifecycleWorkerBeforeMutation(t *testing.T) {
	h := newV1Harness(t)
	h.service.LifecycleProvisioningAvailable = false
	user, session := h.register(t, "no-worker@example.com")
	status, body := h.do(t, v1Req{
		method: http.MethodPost, path: "/api/v1/registries", session: session, csrf: h.csrf(t, session),
		body: `{"slug":"stranded"}`,
	})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("create without lifecycle worker = %d %v, want 503", status, body)
	}
	rows, err := h.store.ListRegistriesForUser(t.Context(), user.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("create without lifecycle worker persisted %d registries", len(rows))
	}
}

func assertV1Schema(t *testing.T, schema string, value any) {
	t.Helper()
	doc := oapiLoadDoc(t)
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var parsed any
	if err := oapiDecoder(bytes.NewReader(data)).Decode(&parsed); err != nil {
		t.Fatal(err)
	}
	v := &oapiValidator{root: doc}
	v.validate(oapiComponentMap(t, doc, "schemas")[schema], parsed, schema)
	if len(v.errs) != 0 {
		t.Fatalf("%s runtime invalid: %v; body %s", schema, v.errs, data)
	}
}

func TestV1InviteCreateResendAcceptRuntimeSchemas(t *testing.T) {
	h := newV1Harness(t)
	base, err := url.Parse("https://registry.example.test")
	if err != nil {
		t.Fatal(err)
	}
	h.service.ExternalURL = base
	owner, session := h.register(t, "owner@example.com")
	_, recipientSession := h.register(t, "recipient@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "invites", "invites.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.DB.ExecContext(t.Context(), `update registries set default_stamp_batch_id = ? where id = ?`, strings.Repeat("a", 64), reg.Registry.ID); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/invites"
	status, body := h.do(t, v1Req{method: http.MethodPost, path: path, session: session, csrf: h.csrf(t, session), body: `{"email":"recipient@example.com","role":"writer"}`})
	if status != 201 {
		t.Fatalf("create invite = %d %v", status, body)
	}
	assertV1Schema(t, "Invite", body)
	firstURL, err := url.Parse(body["manual_url"].(string))
	if err != nil {
		t.Fatal(err)
	}
	inviteID := strconv.FormatInt(int64(body["id"].(float64)), 10)
	if _, err := h.store.DB.ExecContext(t.Context(), `update registry_invites set invited_by_email = null where id = ?`, inviteID); err != nil {
		t.Fatal(err)
	}
	status, body = h.do(t, v1Req{method: http.MethodPost, path: path + "/" + inviteID + "/resend", session: session, csrf: h.csrf(t, session)})
	if status != 200 {
		t.Fatalf("resend invite = %d %v", status, body)
	}
	assertV1Schema(t, "Invite", body)
	if body["invitedBy"] != "owner@example.com" {
		t.Fatalf("migrated invite resend inviter = %v, want current caller", body["invitedBy"])
	}
	secondURL, err := url.Parse(body["manual_url"].(string))
	if err != nil {
		t.Fatal(err)
	}
	if firstURL.Query().Get("token") == secondURL.Query().Get("token") {
		t.Fatal("resend reused invite token")
	}
	for _, tc := range []struct {
		token  string
		status int
	}{{firstURL.Query().Get("token"), 404}, {secondURL.Query().Get("token"), 200}} {
		data, _ := json.Marshal(map[string]string{"token": tc.token})
		status, body := h.do(t, v1Req{method: http.MethodPost, path: "/api/v1/invites/accept", session: recipientSession, csrf: h.csrf(t, recipientSession), body: string(data)})
		if status != tc.status {
			t.Fatalf("accept invite: %d %v, want %d", status, body, tc.status)
		}
		if status == 200 {
			assertV1Schema(t, "InviteAcceptResult", body)
		}
	}
}

func TestV1InvalidQuoteDependencyFailsClosed(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "badquote", "badquote.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	h.service.Quotes = v1InvalidQuoteSource{}
	h.service.Postage = &storageChain{economics: chainpkg.Economics{LastPrice: 10}}
	h.service.BlockTime = 12 * time.Second
	path := "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/quote"
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != 503 {
		t.Fatalf("malformed quote: %d %v", status, body)
	}
	assertV1Error(t, body, "chain_unavailable", true)
}

func TestV1InviteRejectsMalformedEmailWithoutMutation(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "emails", "emails.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/invites"
	for _, email := range []string{"invalid", "@example.com", "x@example.com\nBcc:bad@example.com", strings.Repeat("a", 310) + "@example.com"} {
		body, _ := json.Marshal(map[string]string{"email": email, "role": "reader"})
		status, response := h.do(t, v1Req{method: http.MethodPost, path: path, session: session, csrf: h.csrf(t, session), body: string(body)})
		if status != 400 {
			t.Errorf("email %q: %d %v, want 400", email, status, response)
		}
	}
	invites, err := h.store.ListInvitesForRegistry(t.Context(), reg.Registry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(invites) != 0 {
		t.Fatalf("malformed emails created %d invites", len(invites))
	}
}

func TestV1TypedNilQuoteDependencyFailsClosed(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "typednil", "typednil.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	var missing *lifecycleQuotes
	h.service.Quotes = missing
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/quote", session: session})
	if status != 503 {
		t.Fatalf("typed nil quote = %d %v", status, body)
	}
}

func TestV1StampsRuntimeSchema(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "stamps", "stamps.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	batch := testBatchID("v1-stamp")
	if _, err := h.store.DB.ExecContext(t.Context(), `update registries set default_stamp_batch_id = ? where id = ?`, hex.EncodeToString(batch[:]), reg.Registry.ID); err != nil {
		t.Fatal(err)
	}
	reg.Registry.DefaultStampBatchID = hex.EncodeToString(batch[:])
	expires := time.Now().Add(30 * 24 * time.Hour)
	insertStampBatch(t, h.store.DB, batch, reg.Registry.ID, 20, &expires)
	dedicated := testBatchID("v1-stamp-dedicated")
	insertStampBatch(t, h.store.DB, dedicated, reg.Registry.ID, 20, &expires)
	writer, _, _, _ := newRepoIndexWriter(t, 0)
	writer.Reservations = h.store
	writer.NameClaims = h.store
	if err := writer.EnsureRepo(t.Context(), reg.Registry, "site", hex.EncodeToString(dedicated[:])); err != nil {
		t.Fatal(err)
	}
	h.service.RepoIndex = writer
	h.service.Postage = &storageChain{economics: chainpkg.Economics{LastPrice: 10, BlockNumber: 100}, batches: map[[32]byte]chainpkg.BatchState{
		batch:     {Owner: common.HexToAddress(reg.Registry.FeedOwnerAddress), Depth: 20, BucketDepth: 16, Immutable: true, NormalisedBalance: big.NewInt(1000), LastUpdatedBlockNumber: big.NewInt(90)},
		dedicated: {Owner: common.HexToAddress(reg.Registry.FeedOwnerAddress), Depth: 20, BucketDepth: 16, Immutable: true, NormalisedBalance: big.NewInt(1000), LastUpdatedBlockNumber: big.NewInt(90)},
	}}
	h.service.Stamps = stamper.NewService(h.store.DB, stamper.Options{})
	h.service.BlockTime = 12 * time.Second
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/stamps", session: session})
	if status != 200 {
		t.Fatalf("stamps = %d %v", status, body)
	}
	assertV1Schema(t, "StampList", body)
	labels := map[string]string{}
	for _, raw := range body["stamps"].([]any) {
		stamp := raw.(map[string]any)
		labels[stamp["batchId"].(string)] = stamp["label"].(string)
	}
	if labels[hex.EncodeToString(batch[:])] != "management" || labels[hex.EncodeToString(dedicated[:])] != "repo/site" {
		t.Fatalf("stamp labels = %v", labels)
	}
}

func TestV1TopUpQuoteAndStartRuntimeSchemas(t *testing.T) {
	service, harness, batch, _, _ := storageTopUpHarness(t)
	tokens := newTestSessionManager(t)
	service.Tokens = tokens
	session, err := tokens.Issue("user:"+strconv.FormatInt(harness.reg.OwnerUserID, 10), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	h := &v1Harness{handler: NewHTTPServer(service, auth.SubjectResolver{Tokens: tokens}), service: service, store: harness.store, tokens: tokens}
	path := "/api/v1/registries/" + strconv.FormatInt(harness.reg.ID, 10) + "/stamps/" + hex.EncodeToString(batch[:])
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path + "/topup-quote?days=30", session: session})
	if status != 200 {
		t.Fatalf("topup quote = %d %v", status, body)
	}
	assertV1Schema(t, "TopUpQuote", body)
	status, body = h.do(t, v1Req{method: http.MethodPost, path: path + "/topup", session: session, csrf: h.csrf(t, session), body: `{"days":30}`})
	if status != 202 {
		t.Fatalf("topup start = %d %v", status, body)
	}
	assertV1Schema(t, "Operation", body)
}

func TestV1RepositoryCreateAndListRuntimeSchemas(t *testing.T) {
	service, harness, objects, feeds, management, _ := storageRepoHarness(t)
	tokens := newTestSessionManager(t)
	service.Tokens = tokens
	session, err := tokens.Issue("user:"+strconv.FormatInt(harness.reg.OwnerUserID, 10), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	h := &v1Harness{handler: NewHTTPServer(service, auth.SubjectResolver{Tokens: tokens}), service: service, store: harness.store, tokens: tokens}
	path := "/api/v1/registries/" + strconv.FormatInt(harness.reg.ID, 10) + "/repos"
	status, body := h.do(t, v1Req{method: http.MethodPost, path: path, session: session, csrf: h.csrf(t, session), body: `{"name":"site","mode":"management"}`})
	if status != 201 {
		t.Fatalf("create repo = %d %v", status, body)
	}
	assertV1Schema(t, "Repository", body)
	if body["batchId"] != nil {
		t.Fatalf("management repo batchId = %v, want null", body["batchId"])
	}
	entries, err := service.RepoIndex.ListRepos(t.Context(), harness.reg)
	if err != nil || len(entries) != 1 {
		t.Fatalf("list index entries = %d, %v", len(entries), err)
	}
	entry := entries["site"]
	lastPush := "2026-10-18T12:30:00Z"
	stateBody, err := json.Marshal(spec.RepoStateDocument{
		Version: 1, Repo: "site", Generation: 1, UpdatedAt: lastPush,
		Tags: map[string]string{"latest": "sha256:manifest"},
		Manifests: map[string]spec.ManifestDescriptor{
			"sha256:manifest": {SwarmRef: "manifest-ref"},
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
	if err := feeds.UpdateRegistryFeed(t.Context(), harness.reg, entry.StateFeed, stateRef, hex.EncodeToString(management[:]), false); err != nil {
		t.Fatal(err)
	}
	committedAt := time.Date(2026, 12, 17, 11, 0, 0, 123, time.UTC)
	seedSucceededRepoPush(t, harness.store, harness.reg.ID, entry.StateFeed, "list-push", committedAt)
	status, body = h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != 200 {
		t.Fatalf("list repos = %d %v", status, body)
	}
	assertV1Schema(t, "RepositoryList", body)
	repos := body["repositories"].([]any)
	repo := repos[0].(map[string]any)
	if repo["tagCount"] != float64(1) || repo["lastPushAt"] != committedAt.Format(time.RFC3339Nano) {
		t.Fatalf("repository state summary = %v", repo)
	}
	currentReg, err := harness.store.FindRegistryByID(t.Context(), harness.reg.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.RepoIndex.EnsureRepo(t.Context(), currentReg, "media", strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	entries, err = service.RepoIndex.ListRepos(t.Context(), currentReg)
	if err != nil {
		t.Fatal(err)
	}
	var mediaState spec.RepoStateDocument
	if err := json.Unmarshal(stateBody, &mediaState); err != nil {
		t.Fatal(err)
	}
	mediaState.Repo = "media"
	mediaBody, err := json.Marshal(mediaState)
	if err != nil {
		t.Fatal(err)
	}
	mediaRef, err := objects.Put(t.Context(), mediaBody, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := feeds.UpdateRegistryFeed(t.Context(), harness.reg, entries["media"].StateFeed, mediaRef, hex.EncodeToString(management[:]), false); err != nil {
		t.Fatal(err)
	}
	status, body = h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusOK {
		t.Fatalf("list repos = %d %v", status, body)
	}
	foundMedia := false
	for _, raw := range body["repositories"].([]any) {
		item := raw.(map[string]any)
		if item["name"] == "media" {
			foundMedia = true
			if item["mode"] != "dedicated" || item["tagCount"] != float64(1) || item["lastPushAt"] != nil {
				t.Fatalf("dedicated repo without operation = %v", item)
			}
		}
	}
	if !foundMedia {
		t.Fatalf("dedicated repo missing from list: %v", body)
	}
}

func TestV1ListRepositoriesSignerStoreUnavailable(t *testing.T) {
	h, session, tagsPath, _, _, _ := tagsWorld(t)
	if _, err := h.store.DB.ExecContext(t.Context(), `drop table feed_signer_operations`); err != nil {
		t.Fatal(err)
	}
	path := strings.TrimSuffix(strings.TrimSuffix(tagsPath, "/tags"), "/site")
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("signer store read failure = %d %v, want 503", status, body)
	}
	assertV1Error(t, body, "chain_unavailable", true)
	status, body = h.do(t, v1Req{method: http.MethodGet, path: tagsPath, session: session})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("tags signer store read failure = %d %v, want 503", status, body)
	}
	assertV1Error(t, body, "chain_unavailable", true)
}

func TestV1ChainAndSessionRuntimeSchemas(t *testing.T) {
	h := newV1Harness(t)
	_, session := h.register(t, "alice@example.com")
	cfg := &config.ControlPlaneConfig{ChainID: 11155111, ChainName: "sepolia", ChainRPCURL: "https://server-rpc.sepolia.example.org/private-key", ChainPublicRPCURL: "https://rpc.sepolia.example.org", ChainExplorerURL: "https://explorer.sepolia.example.org", ChainBZZToken: common.HexToAddress("0x1234567890abcdef1234567890abcdef12345678"), ChainPostageContract: common.HexToAddress("0xabcdefabcdefabcdefabcdefabcdefabcdefabcd"), ChainBlockTime: 12 * time.Second}
	h.handler = NewHTTPServerWithConfig(h.service, auth.SubjectResolver{Tokens: h.tokens}, cfg)
	for _, tc := range []struct{ path, schema string }{{"/api/v1/session", "Session"}, {"/api/v1/chain", "Chain"}} {
		status, body := h.do(t, v1Req{method: http.MethodGet, path: tc.path, session: session})
		if status != 200 {
			t.Fatalf("GET %s = %d %v", tc.path, status, body)
		}
		assertV1Schema(t, tc.schema, body)
	}
}

type v1MailStub struct{ err error }

func (m v1MailStub) SendInvite(context.Context, InviteMail) error { return m.err }

func TestV1SentAndFailedInviteRuntimeSchemas(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "delivery", "delivery.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/invites"
	for _, tc := range []struct {
		email   string
		mailErr error
		want    string
	}{{"sent@example.com", nil, "sent"}, {"failed@example.com", errors.New("smtp password secret"), "failed"}} {
		h.service.Mailer = v1MailStub{err: tc.mailErr}
		data, _ := json.Marshal(map[string]string{"email": tc.email, "role": "reader"})
		status, body := h.do(t, v1Req{method: http.MethodPost, path: path, session: session, csrf: h.csrf(t, session), body: string(data)})
		if status != 201 {
			t.Fatalf("%s invite = %d %v", tc.want, status, body)
		}
		assertV1Schema(t, "Invite", body)
		if body["delivery"] != tc.want {
			t.Fatalf("delivery = %v, want %s", body["delivery"], tc.want)
		}
		if strings.Contains(fmt.Sprint(body), "secret") {
			t.Fatal("mailer detail leaked")
		}
	}
}

func TestV1MalformedPeerUsesClosedErrorEnvelope(t *testing.T) {
	h := newV1Harness(t)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/session", nil)
	req.RemoteAddr = "malformed-peer"
	w := httptest.NewRecorder()
	h.handler.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("malformed peer = %d %s", w.Code, w.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	assertV1Error(t, body, "validation_failed", false)
}

func TestV1RetryWithoutChainOperationHasValidOperation(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "retry", "retry.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.DB.ExecContext(t.Context(), `update registries set provisioning_state = 'failed', retryable = 1, retry_from_state = 'awaiting_funds', failure_reason = 'rpc secret' where id = ?`, reg.Registry.ID); err != nil {
		t.Fatal(err)
	}
	status, body := h.do(t, v1Req{method: http.MethodPost, path: "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/retry", session: session, csrf: h.csrf(t, session)})
	if status != 202 {
		t.Fatalf("retry = %d %v", status, body)
	}
	assertV1Schema(t, "RegistryRetryResult", body)
	if strings.Contains(fmt.Sprint(body), "rpc secret") {
		t.Fatalf("retry exposed failure: %v", body)
	}
}

func TestV1ConfirmedRevertIsRetryableThroughRetryRoute(t *testing.T) {
	h := newLifecycleHarness(t)
	h.service.LifecycleProvisioningAvailable = true
	reg := h.create(t, "worker-retry-api")
	h.network.receiptStatusForCall = func(call int) chainpkg.ReceiptStatus {
		if call <= 1 {
			return chainpkg.ReceiptSuccess
		}
		return chainpkg.ReceiptReverted
	}
	if err := h.worker.RunOnce(t.Context()); err != nil {
		t.Fatalf("worker run: %v", err)
	}
	failed := h.registry(t, reg.ID)
	if failed.ProvisioningState != LifecycleStateFailed || !failed.Retryable {
		t.Fatalf("worker did not project retryable failure: %+v", failed)
	}
	_, session, err := h.service.Login(t.Context(), "lifecycle@example.com", "password123")
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	api := &v1Harness{
		handler: NewHTTPServer(h.service, auth.SubjectResolver{Tokens: h.service.Tokens}),
		service: h.service, store: h.store, tokens: h.service.Tokens,
	}
	status, body := api.do(t, v1Req{
		method:  http.MethodPost,
		path:    "/api/v1/registries/" + strconv.FormatInt(reg.ID, 10) + "/retry",
		session: session,
		csrf:    api.csrf(t, session),
	})
	if status != http.StatusAccepted || body["accepted"] != true || body["state"] != LifecycleStateBuying {
		t.Fatalf("worker failure retry response = %d %v, want 202 buying", status, body)
	}
	h.network.receiptStatusForCall = func(int) chainpkg.ReceiptStatus { return chainpkg.ReceiptSuccess }
	h.advance(2 * time.Minute)
	if err := h.worker.RunOnce(t.Context()); err != nil {
		t.Fatalf("worker pass after HTTP retry: %v", err)
	}
	if got := h.registry(t, reg.ID); got.ProvisioningState != LifecycleStatePublishing {
		t.Fatalf("state after HTTP retry worker pass = %q, want publishing", got.ProvisioningState)
	}
}

type v1InvalidQuoteSource struct{}

func (v1InvalidQuoteSource) Quote(context.Context, common.Address, RegistryQuoteInputs) (LifecycleQuote, error) {
	return LifecycleQuote{Quote: quote.Quote{Depth: 20, ValidUntil: time.Now().Add(time.Hour)}}, nil
}
