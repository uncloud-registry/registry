package controlplane

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/mail"
	"net/url"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/config"
	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	resolver "github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/spec"
)

// ---------------------------------------------------------------------------
// Frozen /api/v1 error envelope. Every public error is the exact closed
// {error:{code,message,retryable}} shape; no dependency detail ever crosses it.
// ---------------------------------------------------------------------------

type v1ErrorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

func writeV1Error(w http.ResponseWriter, status int, code, message string, retryable bool) {
	writeJSON(w, status, map[string]any{"error": v1ErrorBody{Code: code, Message: message, Retryable: retryable}})
}

// isV1Path reports whether a request path is inside the frozen /api/v1 surface.
func isV1Path(path string) bool {
	return path == "/api/v1" || strings.HasPrefix(path, "/api/v1/")
}

// ---------------------------------------------------------------------------
// Deployment chain configuration served at GET /api/v1/chain.
// ---------------------------------------------------------------------------

// V1ChainInfo is the deployment chain configuration served to the SPA. Nil means
// no postage chain is configured and GET /api/v1/chain answers 503.
type V1ChainInfo struct {
	ChainID                uint64 `json:"chainId"`
	ChainName              string `json:"chainName"`
	RPCURL                 string `json:"rpcUrl"`
	ExplorerURL            string `json:"explorerUrl"`
	BZZContractAddress     string `json:"bzzContractAddress"`
	PostageContractAddress string `json:"postageContractAddress"`
	BlockTimeSeconds       int64  `json:"blockTimeSeconds"`
}

// v1ChainInfoFromConfig derives the frozen chain view from deployment config.
func v1ChainInfoFromConfig(cfg *config.ControlPlaneConfig) *V1ChainInfo {
	if cfg == nil || cfg.ChainPublicRPCURL == "" || !validV1PublicRPCURL(cfg.ChainPublicRPCURL) {
		return nil
	}
	return &V1ChainInfo{
		ChainID:                cfg.ChainID,
		ChainName:              cfg.ChainName,
		RPCURL:                 cfg.ChainPublicRPCURL,
		ExplorerURL:            cfg.ChainExplorerURL,
		BZZContractAddress:     cfg.ChainBZZToken.Hex(),
		PostageContractAddress: cfg.ChainPostageContract.Hex(),
		BlockTimeSeconds:       int64(cfg.ChainBlockTime / time.Second),
	}
}

func validV1PublicRPCURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.IsAbs() && u.Host != "" && u.Hostname() != "" &&
		(u.Scheme == "http" || u.Scheme == "https") && u.User == nil &&
		u.Fragment == "" && u.RawQuery == "" && !u.ForceQuery
}

// ---------------------------------------------------------------------------
// Canonical path identifier parsing.
// ---------------------------------------------------------------------------

// parseV1ID parses a canonical positive decimal resource id: ASCII digits only,
// no leading zero, no sign, strictly positive, and within int64 range. Anything
// else is rejected so a malformed/repeated identifier can never match a route.
func parseV1ID(raw string) (int64, bool) {
	if raw == "" || len(raw) > 19 {
		return 0, false
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, false
		}
	}
	if raw[0] == '0' {
		return 0, false
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// parseV1BatchID validates the frozen batch id form: exactly 64 lowercase hex.
func parseV1BatchID(raw string) bool {
	if len(raw) != 64 {
		return false
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// Strict request-body decoding.
// ---------------------------------------------------------------------------

// readV1JSON strictly decodes one JSON object: an exact application/json
// content type (when present), a route-specific payload cap, unknown-field
// rejection, and no trailing JSON. All failures are 400 validation_failed.
func (s *HTTPServer) readV1JSON(w http.ResponseWriter, r *http.Request, dst any, maxBytes int) bool {
	if body := requestBodyFromContext(r.Context()); body != nil && maxBytes > 0 && len(body) > maxBytes {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "request body too large", false)
		return false
	}
	if values := r.Header.Values("Content-Type"); len(values) != 1 || values[0] != "application/json" {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "request body must be application/json", false)
		return false
	}
	body := requestBodyFromContext(r.Context())
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' || !v1UniqueObjectKeys(body) || !v1HasExactObjectKeys(body, dst) || v1ContainsNull(body) {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "request did not validate", false)
		return false
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "request did not validate", false)
		return false
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "request body must contain exactly one JSON object", false)
		return false
	}
	return true
}

func (s *HTTPServer) requireV1EmptyBody(w http.ResponseWriter, r *http.Request) bool {
	if len(requestBodyFromContext(r.Context())) != 0 {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "request did not validate", false)
		return false
	}
	return true
}

func v1HasExactObjectKeys(body []byte, dst any) bool {
	var object map[string]json.RawMessage
	if err := json.Unmarshal(body, &object); err != nil {
		return false
	}
	t := reflect.TypeOf(dst)
	if t == nil || t.Kind() != reflect.Pointer {
		return false
	}
	t = t.Elem()
	if t.Kind() != reflect.Struct {
		return false
	}
	allowed := make(map[string]struct{}, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		name := strings.Split(t.Field(i).Tag.Get("json"), ",")[0]
		if name != "" && name != "-" {
			allowed[name] = struct{}{}
		}
	}
	for name := range object {
		if _, ok := allowed[name]; !ok {
			return false
		}
	}
	return true
}

func v1ContainsNull(body []byte) bool {
	var value any
	if err := json.Unmarshal(body, &value); err != nil {
		return false
	}
	var hasNull func(any) bool
	hasNull = func(v any) bool {
		if v == nil {
			return true
		}
		switch x := v.(type) {
		case map[string]any:
			for _, child := range x {
				if hasNull(child) {
					return true
				}
			}
		case []any:
			for _, child := range x {
				if hasNull(child) {
					return true
				}
			}
		}
		return false
	}
	return hasNull(value)
}

// v1UniqueObjectKeys rejects repeated keys at every nesting level. The
// standard struct decoder accepts the last value, which would make request
// validation depend on attacker controlled key order.
func v1UniqueObjectKeys(body []byte) bool {
	dec := json.NewDecoder(strings.NewReader(string(body)))
	var walk func() bool
	walk = func() bool {
		tok, err := dec.Token()
		if err != nil {
			return false
		}
		delim, ok := tok.(json.Delim)
		if !ok {
			return true
		}
		switch delim {
		case '{':
			seen := map[string]bool{}
			for dec.More() {
				key, err := dec.Token()
				if err != nil {
					return false
				}
				name, ok := key.(string)
				if !ok || seen[name] {
					return false
				}
				seen[name] = true
				if !walk() {
					return false
				}
			}
		case '[':
			for dec.More() {
				if !walk() {
					return false
				}
			}
		default:
			return false
		}
		end, err := dec.Token()
		return err == nil && end == json.Delim(map[json.Delim]json.Delim{'{': '}', '[': ']'}[delim])
	}
	return walk()
}

// ---------------------------------------------------------------------------
// Session resolution for the v1 surface.
// ---------------------------------------------------------------------------

// v1SessionClaims resolves the verified session claims for a request: a valid
// bearer Authorization first, else the session cookie. An unverifiable or
// non-Bearer Authorization is never collapsed into cookie/anonymous behavior.
func (s *HTTPServer) v1SessionClaims(r *http.Request) (auth.SessionClaims, bool) {
	if s.security == nil {
		return auth.SessionClaims{}, false
	}
	if values := r.Header.Values("Authorization"); len(values) != 0 {
		if len(values) != 1 {
			return auth.SessionClaims{}, false
		}
		claims, ok := s.security.verifyBearerClaims(values[0])
		if !ok || !parseV1BatchID(claims.CSRF) {
			return auth.SessionClaims{}, false
		}
		return claims, true
	}
	claims, ok := s.security.sessionClaimsFromCookie(r)
	if !ok || !parseV1BatchID(claims.CSRF) {
		return auth.SessionClaims{}, false
	}
	return claims, true
}

// v1RequireUser resolves the authenticated session principal, writing the
// frozen 401 unauthenticated envelope when absent or invalid.
func (s *HTTPServer) v1RequireUser(w http.ResponseWriter, r *http.Request) (int64, auth.SessionClaims, bool) {
	claims, ok := s.v1SessionClaims(r)
	if !ok {
		writeV1Error(w, http.StatusUnauthorized, "unauthenticated", "a valid session is required", false)
		return 0, auth.SessionClaims{}, false
	}
	userID, err := UserIDFromSubject(claims.Subject)
	if err != nil {
		writeV1Error(w, http.StatusUnauthorized, "unauthenticated", "a valid session is required", false)
		return 0, auth.SessionClaims{}, false
	}
	if s.Service == nil || !s.Service.v1Available() {
		writeV1Error(w, http.StatusUnauthorized, "unauthenticated", "a valid session is required", false)
		return 0, auth.SessionClaims{}, false
	}
	return userID, claims, true
}

// ---------------------------------------------------------------------------
// Router.
// ---------------------------------------------------------------------------

// writeV1NotFound renders the frozen not_found envelope for routing misses
// under /api/v1 (namespace/method rejections are indistinguishable from a
// missing resource and never enumerate).
func writeV1NotFound(w http.ResponseWriter) {
	writeV1Error(w, http.StatusNotFound, "not_found", "registry not found", false)
}

func (s *HTTPServer) serveAPIV1(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/v1")
	if rest == "" {
		writeV1NotFound(w)
		return
	}
	segs := strings.Split(strings.TrimPrefix(rest, "/"), "/")
	for _, seg := range segs {
		if seg == "" {
			writeV1NotFound(w)
			return
		}
	}
	if len(segs) == 0 {
		writeV1NotFound(w)
		return
	}

	switch segs[0] {
	case "session":
		if len(segs) == 1 && r.Method == http.MethodGet {
			s.handleV1Session(w, r)
			return
		}
	case "chain":
		if len(segs) == 1 && r.Method == http.MethodGet {
			s.handleV1Chain(w, r)
			return
		}
	case "registry-naming":
		if len(segs) == 1 && r.Method == http.MethodGet {
			s.handleV1RegistryNaming(w, r)
			return
		}
	case "quote":
		if len(segs) == 1 && r.Method == http.MethodGet {
			s.handleV1PreCreateQuote(w, r)
			return
		}
	case "invites":
		if len(segs) == 2 && segs[1] == "accept" && r.Method == http.MethodPost {
			s.handleV1AcceptInvite(w, r)
			return
		}
	case "registries":
		s.serveV1Registries(w, r, segs[1:])
		return
	}
	writeV1NotFound(w)
}

func (s *HTTPServer) serveV1Registries(w http.ResponseWriter, r *http.Request, segs []string) {
	// /api/v1/registries (collection)
	if len(segs) == 0 {
		switch r.Method {
		case http.MethodGet:
			s.handleV1ListRegistries(w, r)
		case http.MethodPost:
			s.handleV1CreateRegistry(w, r)
		default:
			writeV1NotFound(w)
		}
		return
	}

	sub := segs[1:]
	allowBadRegistryID := false
	recognized := false
	switch {
	case len(sub) == 0 && (r.Method == http.MethodGet || r.Method == http.MethodPatch):
		recognized, allowBadRegistryID = true, r.Method == http.MethodPatch
	case len(sub) == 1 && sub[0] == "quote" && r.Method == http.MethodGet:
		recognized = true
	case len(sub) == 1 && sub[0] == "retry" && r.Method == http.MethodPost:
		recognized, allowBadRegistryID = true, true
	case len(sub) == 1 && sub[0] == "stamps" && r.Method == http.MethodGet:
		recognized = true
	case len(sub) == 3 && sub[0] == "stamps" && (sub[2] == "topup-quote" && r.Method == http.MethodGet || sub[2] == "topup" && r.Method == http.MethodPost):
		recognized, allowBadRegistryID = true, true
	case len(sub) == 1 && sub[0] == "repos" && (r.Method == http.MethodGet || r.Method == http.MethodPost):
		recognized, allowBadRegistryID = true, r.Method == http.MethodPost
	case len(sub) >= 3 && sub[0] == "repos" && sub[len(sub)-1] == "tags" && r.Method == http.MethodGet:
		recognized = true
	case len(sub) == 1 && sub[0] == "members" && r.Method == http.MethodGet:
		recognized = true
	case len(sub) == 2 && sub[0] == "members" && r.Method == http.MethodPatch:
		recognized, allowBadRegistryID = true, true
	case len(sub) == 1 && sub[0] == "invites" && (r.Method == http.MethodPost || r.Method == http.MethodGet):
		recognized, allowBadRegistryID = true, r.Method == http.MethodPost
	case len(sub) == 3 && sub[0] == "invites" && sub[2] == "resend" && r.Method == http.MethodPost:
		recognized, allowBadRegistryID = true, true
	}
	if !recognized {
		writeV1NotFound(w)
		return
	}
	registryID, ok := parseV1ID(segs[0])
	if !ok {
		if allowBadRegistryID {
			writeV1Error(w, http.StatusBadRequest, "validation_failed", "registry id must be a canonical positive integer", false)
		} else {
			writeV1NotFound(w)
		}
		return
	}

	if len(sub) == 0 {
		switch r.Method {
		case http.MethodGet:
			s.handleV1GetRegistry(w, r, registryID)
		case http.MethodPatch:
			s.handleV1UpdateRegistry(w, r, registryID)
		default:
			writeV1NotFound(w)
		}
		return
	}

	switch sub[0] {
	case "quote":
		if len(sub) == 1 && r.Method == http.MethodGet {
			s.handleV1GetRegistryQuote(w, r, registryID)
			return
		}
	case "retry":
		if len(sub) == 1 && r.Method == http.MethodPost {
			s.handleV1RetryRegistry(w, r, registryID)
			return
		}
	case "stamps":
		if len(sub) == 1 && r.Method == http.MethodGet {
			s.handleV1ListStamps(w, r, registryID)
			return
		}
		if len(sub) == 3 {
			if !parseV1BatchID(sub[1]) {
				writeV1Error(w, http.StatusBadRequest, "validation_failed", "batch id must be 64 lowercase hex characters", false)
				return
			}
			switch {
			case sub[2] == "topup-quote" && r.Method == http.MethodGet:
				s.handleV1GetTopUpQuote(w, r, registryID, sub[1])
				return
			case sub[2] == "topup" && r.Method == http.MethodPost:
				s.handleV1StartTopUp(w, r, registryID, sub[1])
				return
			}
		}
	case "repos":
		if len(sub) == 1 {
			switch r.Method {
			case http.MethodGet:
				s.handleV1ListRepositories(w, r, registryID)
			case http.MethodPost:
				s.handleV1CreateRepository(w, r, registryID)
			default:
				writeV1NotFound(w)
			}
			return
		}
		if len(sub) >= 3 && sub[len(sub)-1] == "tags" && r.Method == http.MethodGet {
			s.handleV1ListRepositoryTags(w, r, registryID, strings.Join(sub[1:len(sub)-1], "/"))
			return
		}
	case "members":
		if len(sub) == 1 && r.Method == http.MethodGet {
			s.handleV1ListMembers(w, r, registryID)
			return
		}
		if len(sub) == 2 && r.Method == http.MethodPatch {
			memberID, ok := parseV1ID(sub[1])
			if !ok {
				writeV1Error(w, http.StatusBadRequest, "validation_failed", "member id must be a canonical positive integer", false)
				return
			}
			s.handleV1UpdateMemberRole(w, r, registryID, memberID)
			return
		}
	case "invites":
		if len(sub) == 1 && r.Method == http.MethodGet {
			s.handleV1ListInvites(w, r, registryID)
			return
		}
		if len(sub) == 1 && r.Method == http.MethodPost {
			s.handleV1CreateInvite(w, r, registryID)
			return
		}
		if len(sub) == 3 && sub[2] == "resend" && r.Method == http.MethodPost {
			inviteID, ok := parseV1ID(sub[1])
			if !ok {
				writeV1Error(w, http.StatusBadRequest, "validation_failed", "invite id must be a canonical positive integer", false)
				return
			}
			s.handleV1ResendInvite(w, r, registryID, inviteID)
			return
		}
	}
	writeV1NotFound(w)
}

// ---------------------------------------------------------------------------
// Frozen v1 response DTOs (exact wire shapes, null-vs-omitempty pinned).
// ---------------------------------------------------------------------------

type v1User struct {
	ID        int64     `json:"id"`
	Email     string    `json:"email"`
	CreatedAt time.Time `json:"createdAt"`
}

type v1Session struct {
	User      v1User `json:"user"`
	CSRFToken string `json:"csrfToken"`
}

type v1Capabilities struct {
	CanPull          bool `json:"canPull"`
	CanPush          bool `json:"canPush"`
	CanCreateRepo    bool `json:"canCreateRepo"`
	CanManageMembers bool `json:"canManageMembers"`
	CanTopUp         bool `json:"canTopUp"`
}

type v1RegistrySummary struct {
	ID               int64     `json:"id"`
	Slug             string    `json:"slug"`
	Host             string    `json:"host"`
	ENSName          *string   `json:"ensName"`
	FeedOwnerAddress string    `json:"feedOwnerAddress"`
	FundingAddress   string    `json:"fundingAddress"`
	AnonymousPull    bool      `json:"anonymousPull"`
	LifecycleState   string    `json:"lifecycleState"`
	DefaultBatchID   *string   `json:"defaultBatchId"`
	CreatedAt        time.Time `json:"createdAt"`
}

type v1RegistryList struct {
	Registries []v1RegistrySummary `json:"registries"`
}

type v1RegistryQuote struct {
	RegistryID      int64     `json:"registryId"`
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

type v1RegistryLifecycle struct {
	RegistryID      int64     `json:"registryId"`
	State           string    `json:"state"`
	OperationState  string    `json:"operationState"`
	Retryable       bool      `json:"retryable"`
	FailureReason   *string   `json:"failureReason"`
	TransactionHash *string   `json:"transactionHash"`
	UpdatedAt       time.Time `json:"updatedAt"`
}

type v1Operation struct {
	ID              int64     `json:"id"`
	RegistryID      int64     `json:"registryId"`
	Kind            string    `json:"kind"`
	State           string    `json:"state"`
	TransactionHash *string   `json:"transactionHash"`
	CreatedAt       time.Time `json:"createdAt"`
	UpdatedAt       time.Time `json:"updatedAt"`
}

type v1RegistryDetail struct {
	Registry  v1RegistrySummary   `json:"registry"`
	Quote     v1RegistryQuote     `json:"quote"`
	Lifecycle v1RegistryLifecycle `json:"lifecycle"`
	Operation *v1Operation        `json:"operation"`
}

type v1RegistryRetryResult struct {
	RegistryID int64       `json:"registryId"`
	Accepted   bool        `json:"accepted"`
	State      string      `json:"state"`
	Operation  v1Operation `json:"operation"`
}

type v1Member struct {
	ID           int64          `json:"id"`
	UserID       int64          `json:"userId"`
	Email        string         `json:"email"`
	Role         string         `json:"role"`
	IsOwner      bool           `json:"isOwner"`
	Capabilities v1Capabilities `json:"capabilities"`
	PolicyState  string         `json:"policyState"`
	CreatedAt    time.Time      `json:"createdAt"`
}

type v1MemberList struct {
	RegistryID int64      `json:"registryId"`
	Members    []v1Member `json:"members"`
}

type v1Repository struct {
	Name       string     `json:"name"`
	Mode       string     `json:"mode"`
	BatchID    *string    `json:"batchId"`
	TagCount   int64      `json:"tagCount"`
	LastPushAt *time.Time `json:"lastPushAt"`
	CreatedAt  time.Time  `json:"createdAt"`
}

type v1RepositoryList struct {
	RegistryID   int64          `json:"registryId"`
	Repositories []v1Repository `json:"repositories"`
}

type v1Invite struct {
	ID            int64     `json:"id"`
	RegistryID    int64     `json:"registryId"`
	Email         string    `json:"email"`
	Role          string    `json:"role"`
	Delivery      string    `json:"delivery"`
	ManualURL     *string   `json:"manual_url,omitempty"`
	FailureReason *string   `json:"failureReason,omitempty"`
	InvitedBy     string    `json:"invitedBy"`
	ExpiresAt     time.Time `json:"expiresAt"`
	CreatedAt     time.Time `json:"createdAt"`
}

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

type v1InviteAcceptResult struct {
	RegistryID int64  `json:"registryId"`
	MemberID   int64  `json:"memberId"`
	Role       string `json:"role"`
	Accepted   bool   `json:"accepted"`
}

// ---------------------------------------------------------------------------
// DTO mapping helpers.
// ---------------------------------------------------------------------------

func v1UserFrom(u User) v1User {
	return v1User{ID: u.ID, Email: u.Email, CreatedAt: u.CreatedAt.UTC()}
}

func v1CapabilitiesFrom(c Capabilities) v1Capabilities {
	return v1Capabilities{CanPull: c.CanPull, CanPush: c.CanPush, CanCreateRepo: c.CanCreateRepo, CanManageMembers: c.CanManageMembers, CanTopUp: c.CanTopUp}
}

func v1RegistrySummaryFrom(reg Registry) v1RegistrySummary {
	var batch *string
	if parseV1BatchID(reg.DefaultStampBatchID) {
		b := reg.DefaultStampBatchID
		batch = &b
	}
	var ensName *string
	if reg.ENSName != "" {
		name := reg.ENSName
		ensName = &name
	}
	return v1RegistrySummary{
		ID: reg.ID, Slug: reg.Slug, Host: reg.Host, ENSName: ensName,
		FeedOwnerAddress: reg.FeedOwnerAddress, FundingAddress: reg.FeedOwnerAddress,
		AnonymousPull: reg.AnonymousPull, LifecycleState: reg.ProvisioningState,
		DefaultBatchID: batch, CreatedAt: reg.CreatedAt.UTC(),
	}
}

func v1OperationFromChainOp(op ChainOperation) v1Operation {
	var hash *string
	if op.TransactionHash != nil {
		h := *op.TransactionHash
		hash = &h
	}
	return v1Operation{
		ID: op.ID, RegistryID: op.RegistryID, Kind: op.Kind, State: operationState(op.Status),
		TransactionHash: hash, CreatedAt: op.CreatedAt.UTC(), UpdatedAt: op.UpdatedAt.UTC(),
	}
}

func v1OperationFromOperation(op Operation) v1Operation {
	var hash *string
	if op.TransactionHash != nil {
		h := *op.TransactionHash
		hash = &h
	}
	return v1Operation{
		ID: op.ID, RegistryID: op.RegistryID, Kind: op.Kind, State: op.State,
		TransactionHash: hash, CreatedAt: op.CreatedAt.UTC(), UpdatedAt: op.UpdatedAt.UTC(),
	}
}

func v1MemberFrom(m Membership, reg Registry) v1Member {
	caps, _ := CapabilitiesForRole(m.Role)
	policyState := "current"
	if reg.PolicyPending {
		policyState = "pending"
	}
	return v1Member{
		ID: m.ID, UserID: m.UserID, Email: m.Email, Role: m.Role,
		IsOwner: m.UserID == reg.OwnerUserID, Capabilities: v1CapabilitiesFrom(caps),
		PolicyState: policyState, CreatedAt: m.CreatedAt.UTC(),
	}
}

func v1InviteFrom(inv Invite) v1Invite {
	out := v1Invite{
		ID: inv.ID, RegistryID: inv.RegistryID, Email: inv.Email, Role: inv.Role,
		Delivery: inv.DeliveryStatus, ExpiresAt: inv.ExpiresAt.UTC(), CreatedAt: inv.CreatedAt.UTC(),
	}
	if inv.InvitedByEmail != nil {
		out.InvitedBy = *inv.InvitedByEmail
	}
	switch inv.DeliveryStatus {
	case "manual":
		// The one-time manual link is returned exactly once, on the create/resend
		// response. The raw token is never reconstructed from the digest; callers
		// pass the manual URL explicitly.
		out.ManualURL = nil
	case "failed":
		if inv.DeliveryErrorClass != nil {
			fr := inviteDeliveryFailureReason(*inv.DeliveryErrorClass)
			out.FailureReason = &fr
		}
	}
	return out
}

func v1RepositoryFromRepo(r Repository) v1Repository {
	batchID := r.BatchID
	if r.Mode == "management" {
		batchID = nil
	}
	return v1Repository{
		Name: r.Name, Mode: r.Mode, BatchID: batchID, TagCount: r.TagCount,
		LastPushAt: r.LastPushAt, CreatedAt: r.CreatedAt.UTC(),
	}
}

func v1RepositoryFromEntry(name string, entry spec.RepoIndexEntry, tagCount int64, lastPushAt *time.Time) v1Repository {
	mode := "dedicated"
	var batchID *string
	if entry.Stamp == spec.RepoIndexStampManagement {
		mode = "management"
	} else {
		b := entry.Stamp
		batchID = &b
	}
	createdAt, _ := time.Parse(time.RFC3339, entry.CreatedAt)
	return v1Repository{Name: name, Mode: mode, BatchID: batchID, TagCount: tagCount, LastPushAt: lastPushAt, CreatedAt: createdAt.UTC()}
}

// inviteDeliveryFailureReason is a bounded, data-free public failure summary.
func inviteDeliveryFailureReason(class string) string {
	switch class {
	case inviteDeliveryErrorClassSMTP:
		return "email delivery failed"
	default:
		return "email delivery failed"
	}
}

// ---------------------------------------------------------------------------
// Handlers.
// ---------------------------------------------------------------------------

func (s *HTTPServer) handleV1Session(w http.ResponseWriter, r *http.Request) {
	userID, claims, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	user, err := s.Service.GetSessionUser(r.Context(), userID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeV1Error(w, http.StatusUnauthorized, "unauthenticated", "a valid session is required", false)
			return
		}
		writeV1Error(w, http.StatusUnauthorized, "unauthenticated", "a valid session is required", false)
		return
	}
	writeJSON(w, http.StatusOK, v1Session{User: v1UserFrom(user), CSRFToken: claims.CSRF})
}

func (s *HTTPServer) handleV1Chain(w http.ResponseWriter, r *http.Request) {
	if _, _, ok := s.v1RequireUser(w, r); !ok {
		return
	}
	if s.ChainInfo == nil {
		writeV1Error(w, http.StatusServiceUnavailable, "chain_unavailable", "chain service is unavailable", true)
		return
	}
	writeJSON(w, http.StatusOK, s.ChainInfo)
}

func (s *HTTPServer) handleV1RegistryNaming(w http.ResponseWriter, r *http.Request) {
	if _, _, ok := s.v1RequireUser(w, r); !ok {
		return
	}
	if s.Service.RegistryDomain == "" {
		s.writeV1ServiceError(w, ErrStorageNotConfigured, http.StatusServiceUnavailable)
		return
	}
	var suffix *string
	if s.Service.ENSSuffix != "" {
		value := s.Service.ENSSuffix
		suffix = &value
	}
	writeJSON(w, http.StatusOK, struct {
		RegistryDomain string  `json:"registryDomain"`
		ENSSuffix      *string `json:"ensSuffix"`
	}{s.Service.RegistryDomain, suffix})
}

func (s *HTTPServer) handleV1ListRegistries(w http.ResponseWriter, r *http.Request) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	registries, err := s.Service.ListRegistries(r.Context(), userID)
	if err != nil {
		writeV1Error(w, http.StatusUnauthorized, "unauthenticated", "a valid session is required", false)
		return
	}
	out := make([]v1RegistrySummary, 0, len(registries))
	for _, reg := range registries {
		out = append(out, v1RegistrySummaryFrom(reg))
	}
	writeJSON(w, http.StatusOK, v1RegistryList{Registries: out})
}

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

var v1RegistrySlugPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

func (s *HTTPServer) handleV1CreateRegistry(w http.ResponseWriter, r *http.Request) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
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
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusServiceUnavailable, http.StatusBadRequest, http.StatusForbidden, http.StatusConflict)
		return
	}
	reg := created.Registry
	updatedAt := reg.CreatedAt
	if reg.LifecycleUpdatedAt != nil {
		updatedAt = *reg.LifecycleUpdatedAt
	}
	detail := v1RegistryDetail{
		Registry: v1RegistrySummaryFrom(reg),
		Quote:    created.Quote,
		Lifecycle: v1RegistryLifecycle{
			RegistryID: reg.ID, State: reg.ProvisioningState, OperationState: "pending",
			Retryable: false, FailureReason: nil, TransactionHash: nil, UpdatedAt: updatedAt.UTC(),
		},
		Operation: nil,
	}
	writeJSON(w, http.StatusCreated, detail)
}

func (s *HTTPServer) handleV1GetRegistry(w http.ResponseWriter, r *http.Request, registryID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	detail, err := s.Service.GetRegistryDetail(r.Context(), userID, registryID)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

type v1RegistrySettingsUpdate struct {
	AnonymousPull *bool `json:"anonymousPull"`
}

func (s *HTTPServer) handleV1UpdateRegistry(w http.ResponseWriter, r *http.Request, registryID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	var req v1RegistrySettingsUpdate
	if !s.readV1JSON(w, r, &req, 4<<10) {
		return
	}
	if req.AnonymousPull == nil {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "anonymousPull is required", false)
		return
	}
	reg, err := s.Service.UpdateRegistryAnonymousPull(r.Context(), userID, registryID, *req.AnonymousPull)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusNotFound, http.StatusBadRequest, http.StatusForbidden)
		return
	}
	writeJSON(w, http.StatusOK, v1RegistrySummaryFrom(reg))
}

func (s *HTTPServer) handleV1GetRegistryQuote(w http.ResponseWriter, r *http.Request, registryID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	quote, err := s.Service.GetRegistryQuote(r.Context(), userID, registryID)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusServiceUnavailable, http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, quote)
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

// parseV1StorageQuery accepts exactly three fields, each once.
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

func (s *HTTPServer) handleV1RetryRegistry(w http.ResponseWriter, r *http.Request, registryID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	if !s.requireV1EmptyBody(w, r) {
		return
	}
	result, err := s.Service.RetryRegistry(r.Context(), userID, registryID)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusServiceUnavailable, http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound, http.StatusConflict)
		return
	}
	writeJSON(w, http.StatusAccepted, result)
}

func (s *HTTPServer) handleV1ListStamps(w http.ResponseWriter, r *http.Request, registryID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	stamps, err := s.Service.ListV1Stamps(r.Context(), userID, registryID)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, stamps)
}

func (s *HTTPServer) handleV1GetTopUpQuote(w http.ResponseWriter, r *http.Request, registryID int64, batchID string) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	values := r.URL.Query()["days"]
	var days64 int64
	var okParse bool
	if len(values) == 1 {
		days64, okParse = parseV1ID(values[0])
	}
	if !okParse {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "duration must be a positive number of days", false)
		return
	}
	days := int(days64)
	quote, err := s.Service.GetTopUpQuote(r.Context(), userID, registryID, batchID, days)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusServiceUnavailable, http.StatusBadRequest, http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, quote)
}

type v1TopUpStartRequest struct {
	Days int `json:"days"`
}

func (s *HTTPServer) handleV1StartTopUp(w http.ResponseWriter, r *http.Request, registryID int64, batchID string) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	var req v1TopUpStartRequest
	if !s.readV1JSON(w, r, &req, 4<<10) {
		return
	}
	if req.Days < 1 {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "duration must be a positive number of days", false)
		return
	}
	op, err := s.Service.StartTopUp(r.Context(), userID, registryID, batchID, TopUpStartRequest{Days: req.Days})
	if err != nil {
		if errors.Is(err, ErrStorageBatchExpired) {
			writeV1Error(w, http.StatusGone, "quote_expired", "the quote has expired; recompute and retry", true)
			return
		}
		s.writeV1ServiceError(w, err, http.StatusConflict, http.StatusBadRequest, http.StatusPaymentRequired, http.StatusForbidden, http.StatusNotFound, http.StatusGone, http.StatusLocked, http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusAccepted, v1OperationFromOperation(op))
}

func (s *HTTPServer) handleV1ListRepositories(w http.ResponseWriter, r *http.Request, registryID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	repos, err := s.Service.ListRepositories(r.Context(), userID, registryID)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusNotFound, http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, v1RepositoryList{RegistryID: registryID, Repositories: repos})
}

func (s *HTTPServer) handleV1CreateRepository(w http.ResponseWriter, r *http.Request, registryID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	var req struct {
		Name         string  `json:"name"`
		Mode         string  `json:"mode"`
		SizeBytes    *int64  `json:"sizeBytes"`
		DurationDays *int    `json:"durationDays"`
		Redundancy   *string `json:"redundancy"`
	}
	if !s.readV1JSON(w, r, &req, 4<<10) {
		return
	}
	if req.Mode != "management" && req.Mode != "dedicated" {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "mode must be management or dedicated", false)
		return
	}
	var sizeBytes int64
	var durationDays int
	var redundancy string
	if req.Mode == "dedicated" {
		if req.SizeBytes == nil || req.DurationDays == nil || req.Redundancy == nil || *req.SizeBytes <= 0 || *req.DurationDays <= 0 || (*req.Redundancy != "none" && *req.Redundancy != "medium") {
			writeV1Error(w, http.StatusBadRequest, "validation_failed", "sizeBytes, durationDays and redundancy are required for a dedicated repository", false)
			return
		}
		sizeBytes, durationDays, redundancy = *req.SizeBytes, *req.DurationDays, *req.Redundancy
	} else if req.SizeBytes != nil || req.DurationDays != nil || req.Redundancy != nil {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "management repositories do not accept sizing fields", false)
		return
	}
	repo, err := s.Service.CreateRepository(r.Context(), userID, registryID, RepositoryCreateRequest{
		Name: req.Name, Mode: req.Mode, SizeBytes: sizeBytes, DurationDays: durationDays, Redundancy: redundancy,
	})
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusConflict, http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound, http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusCreated, v1RepositoryFromRepo(repo))
}

func (s *HTTPServer) handleV1ListMembers(w http.ResponseWriter, r *http.Request, registryID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	members, err := s.Service.ListMembers(r.Context(), userID, registryID)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, members)
}

type v1MemberRoleUpdateRequest struct {
	Role string `json:"role"`
}

func (s *HTTPServer) handleV1UpdateMemberRole(w http.ResponseWriter, r *http.Request, registryID, memberID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	var req v1MemberRoleUpdateRequest
	if !s.readV1JSON(w, r, &req, 4<<10) {
		return
	}
	if _, valid := CapabilitiesForRole(req.Role); !valid {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "role must be one of admin, maintainer, writer, reader", false)
		return
	}
	membership, err := s.Service.UpdateMemberRoleByID(r.Context(), userID, registryID, memberID, req.Role)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusConflict, http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound)
		return
	}
	reg, rerr := s.Service.GetRegistry(r.Context(), userID, registryID)
	if rerr != nil {
		s.writeV1ServiceError(w, rerr, http.StatusConflict, http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, v1MemberFrom(membership, reg))
}

type v1InviteCreateRequest struct {
	Email string `json:"email"`
	Role  string `json:"role"`
}

// ListPendingInvites returns unexpired pending invites without tokens or links.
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
		s.writeV1ServiceError(w, err, http.StatusNotFound, http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, v1PendingInviteList{RegistryID: registryID, Invites: invites})
}

func (s *HTTPServer) handleV1CreateInvite(w http.ResponseWriter, r *http.Request, registryID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	var req v1InviteCreateRequest
	if !s.readV1JSON(w, r, &req, 4<<10) {
		return
	}
	if _, valid := CapabilitiesForRole(req.Role); !valid {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "role must be one of admin, maintainer, writer, reader", false)
		return
	}
	address, addressErr := mail.ParseAddress(req.Email)
	if addressErr != nil || address.Address != req.Email || len(req.Email) > 320 {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "email must be a valid address", false)
		return
	}
	if !s.Service.v1ManualInviteOriginAvailable() {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "manual invite delivery requires an external origin", false)
		return
	}
	invite, token, err := s.Service.CreateInvite(r.Context(), registryID, userID, req.Email, req.Role)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusBadGateway, http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound, http.StatusConflict)
		return
	}
	s.writeV1Invite(w, http.StatusCreated, invite, token)
}

func (s *HTTPServer) handleV1ResendInvite(w http.ResponseWriter, r *http.Request, registryID, inviteID int64) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	if !s.requireV1EmptyBody(w, r) {
		return
	}
	if !s.Service.v1ManualInviteOriginAvailable() {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "manual invite delivery requires an external origin", false)
		return
	}
	invite, token, err := s.Service.ResendInvite(r.Context(), userID, registryID, inviteID)
	if err != nil {
		s.writeV1ServiceError(w, err, http.StatusBadGateway, http.StatusBadRequest, http.StatusForbidden, http.StatusNotFound, http.StatusConflict)
		return
	}
	s.writeV1Invite(w, http.StatusOK, invite, token)
}

// writeV1Invite renders the invite view, including the one-time manual_url only
// for manual delivery (the raw token is never reconstructed from the digest).
func (s *HTTPServer) writeV1Invite(w http.ResponseWriter, status int, invite Invite, token string) {
	out := v1InviteFrom(invite)
	if invite.DeliveryStatus == "manual" {
		u := s.Service.inviteAcceptURL(token)
		out.ManualURL = &u
	}
	writeJSON(w, status, out)
}

func (s *HTTPServer) handleV1AcceptInvite(w http.ResponseWriter, r *http.Request) {
	userID, _, ok := s.v1RequireUser(w, r)
	if !ok {
		return
	}
	var req struct {
		Token string `json:"token"`
	}
	if !s.readV1JSON(w, r, &req, 4<<10) {
		return
	}
	if len(req.Token) < 16 || len(req.Token) > 512 {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "token is required", false)
		return
	}
	invite, err := s.Service.AcceptInvite(r.Context(), req.Token, userID)
	if err != nil {
		if errors.Is(err, errInviteNotFound) {
			writeV1Error(w, http.StatusNotFound, "not_found", "registry not found", false)
			return
		}
		writeV1Error(w, http.StatusConflict, "conflict", "repository already exists", false)
		return
	}
	membership, merr := s.Service.FindMembership(r.Context(), userID, invite.RegistryID)
	if merr != nil {
		writeV1Error(w, http.StatusConflict, "conflict", "repository already exists", false)
		return
	}
	writeJSON(w, http.StatusOK, v1InviteAcceptResult{
		RegistryID: invite.RegistryID, MemberID: membership.ID, Role: membership.Role, Accepted: true,
	})
}

// ---------------------------------------------------------------------------
// Service error mapping: every public v1 error is a fixed closed envelope.
// ---------------------------------------------------------------------------

func (s *HTTPServer) writeV1ServiceError(w http.ResponseWriter, err error, allowed ...int) {
	status, code, message, retryable := http.StatusServiceUnavailable, "chain_unavailable", "chain service is unavailable", true
	switch {
	case err == nil:
		return
	case errors.Is(err, sql.ErrNoRows):
		status, code, message, retryable = http.StatusNotFound, "not_found", "registry not found", false
	case errors.Is(err, errMemberManagementForbidden), errors.Is(err, ErrStorageForbidden), errors.Is(err, ErrStorageNotFound), errors.Is(err, errInviteNotFound):
		status, code, message, retryable = http.StatusNotFound, "not_found", "registry not found", false
	case errors.Is(err, errOwnerMembershipImmutable):
		status, code, message, retryable = http.StatusConflict, "conflict", "repository already exists", false
	case errors.Is(err, errPolicyPublicationInFlight):
		status, code, message, retryable = http.StatusConflict, "conflict", "repository already exists", false
	case errors.Is(err, ErrStorageConflict):
		status, code, message, retryable = http.StatusConflict, "conflict", "repository already exists", false
	case errors.Is(err, ErrLifecycleState), errors.Is(err, ErrLifecycleClaimLost):
		status, code, message, retryable = http.StatusConflict, "conflict", "repository already exists", false
	case errors.Is(err, ErrStorageQuoteStale):
		status, code, message, retryable = http.StatusGone, "quote_expired", "the quote has expired; recompute and retry", true
	case errors.Is(err, ErrChainOperationActive):
		status, code, message, retryable = http.StatusLocked, "operation_in_progress", "another operation is already in progress", true
	case errors.Is(err, ErrStorageInsufficientFunds):
		status, code, message, retryable = http.StatusPaymentRequired, "insufficient_funds", "the funding address does not cover the quoted amount", true
	case errors.Is(err, ErrChainTransactionReverted), errors.Is(err, ErrChainOperationTerminal):
		status, code, message, retryable = http.StatusBadGateway, "transaction_failed", "the chain transaction reverted", true
	case errors.Is(err, errInvalidRole), errors.Is(err, ErrStorageInvalid), errors.Is(err, ErrLifecyclePurchase),
		errors.Is(err, ErrStorageBatchExpired), errors.Is(err, errInviteRecipientRequired), errors.Is(err, errDefaultStampBatchRequired),
		errors.Is(err, errRegistryNotReady):
		status, code, message, retryable = http.StatusBadRequest, "validation_failed", "request did not validate", false
	case errors.Is(err, ErrStorageUnavailable), errors.Is(err, ErrStorageNotConfigured),
		errors.Is(err, ErrLifecycleNotConfigured), errors.Is(err, errFeedKeyCipherNotConfigured),
		errors.Is(err, errProvisioningNotConfigured):
		// Defaults already describe the closed dependency failure.
	}
	if len(allowed) != 0 {
		declared := false
		for _, candidate := range allowed {
			if status == candidate {
				declared = true
				break
			}
		}
		if !declared {
			status = allowed[0]
			code, message, retryable = v1CanonicalErrorTuple(status)
		}
	}
	writeV1Error(w, status, code, message, retryable)
}

func v1CanonicalErrorTuple(status int) (string, string, bool) {
	switch status {
	case http.StatusBadRequest:
		return "validation_failed", "request did not validate", false
	case http.StatusUnauthorized:
		return "unauthenticated", "a valid session is required", false
	case http.StatusForbidden:
		return "csrf_invalid", "missing or invalid CSRF token", false
	case http.StatusNotFound:
		return "not_found", "registry not found", false
	case http.StatusConflict:
		return "conflict", "repository already exists", false
	case http.StatusServiceUnavailable:
		return "chain_unavailable", "chain service is unavailable", true
	case http.StatusBadGateway:
		return "transaction_failed", "the chain transaction reverted", true
	case http.StatusPaymentRequired:
		return "insufficient_funds", "the funding address does not cover the quoted amount", true
	case http.StatusGone:
		return "quote_expired", "the quote has expired; recompute and retry", true
	case http.StatusLocked:
		return "operation_in_progress", "another operation is already in progress", true
	default:
		return "validation_failed", "request did not validate", false
	}
}

// ---------------------------------------------------------------------------
// v1 service methods. Handlers never reach store/chain/publisher directly:
// every read/write goes through these thin service boundaries, which reuse the
// durable Task 4.5-4.8 primitives and fail closed on missing dependencies.
// ---------------------------------------------------------------------------

// v1Available fails closed when the mandatory store is nil or typed nil.
func (s *Service) v1Available() bool {
	return s != nil && !isNilDependency(s.Store)
}

// CreateV1Registry checks mandatory quote dependencies before the durable
// identity creation. The existing Task 4.5 lifecycle method performs the
// actual write; no HTTP handler reaches those dependencies directly.
type v1CreatedRegistry struct {
	CreatedRegistry
	Quote v1RegistryQuote
}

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

// GetSessionUser resolves the public profile of an authenticated session user.
func (s *Service) GetSessionUser(ctx context.Context, userID int64) (User, error) {
	if isNilDependency(s.Store) {
		return User{}, errProvisioningNotConfigured
	}
	return s.Store.FindUserByID(ctx, userID)
}

// FindMembership returns the user's membership in a registry (service boundary
// for the accept-invite result's memberId).
func (s *Service) FindMembership(ctx context.Context, userID, registryID int64) (Membership, error) {
	if isNilDependency(s.Store) {
		return Membership{}, errProvisioningNotConfigured
	}
	return s.Store.FindMembership(ctx, registryID, userID)
}

// UpdateMemberRoleByID resolves the public Member.id within the requested
// registry before using the existing role update primitive (which accepts a
// user ID). A foreign membership ID is indistinguishable from a missing one.
func (s *Service) UpdateMemberRoleByID(ctx context.Context, callerID, registryID, memberID int64, role string) (Membership, error) {
	if _, err := s.v1MemberRegistry(ctx, callerID, registryID); err != nil {
		return Membership{}, err
	}
	ok, err := s.AuthorizeCapability(ctx, callerID, registryID, CapManageMembers)
	if err != nil {
		return Membership{}, err
	}
	if !ok {
		return Membership{}, errMemberManagementForbidden
	}
	members, err := s.Store.ListMembershipsForRegistry(ctx, registryID)
	if err != nil {
		return Membership{}, err
	}
	for _, member := range members {
		if member.ID == memberID {
			updated, err := s.UpdateMemberRole(ctx, callerID, registryID, member.UserID, role)
			if err != nil {
				return Membership{}, err
			}
			updated.Email = member.Email
			return updated, nil
		}
	}
	return Membership{}, sql.ErrNoRows
}

// v1MemberRegistry resolves a member-visible registry, collapsing a non-member
// and an unknown registry onto the same not-found story (never enumerated).
func (s *Service) v1MemberRegistry(ctx context.Context, userID, registryID int64) (Registry, error) {
	if isNilDependency(s.Store) || userID <= 0 || registryID <= 0 {
		return Registry{}, sql.ErrNoRows
	}
	if _, err := s.Store.FindMembership(ctx, registryID, userID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Registry{}, sql.ErrNoRows
		}
		return Registry{}, err
	}
	reg, err := s.Store.FindRegistryByID(ctx, registryID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Registry{}, sql.ErrNoRows
		}
		return Registry{}, err
	}
	return reg, nil
}

// UpdateRegistryAnonymousPull changes only the anonymous-pull flag, preserving
// the registry's existing management batch and enqueuing the coalesced policy
// update transactionally (never published inline).
func (s *Service) UpdateRegistryAnonymousPull(ctx context.Context, userID, registryID int64, anonymousPull bool) (Registry, error) {
	reg, err := s.v1MemberRegistry(ctx, userID, registryID)
	if err != nil {
		return Registry{}, err
	}
	caps, err := s.RegistryCapabilities(ctx, userID, registryID)
	if err != nil {
		return Registry{}, err
	}
	if !caps.Has(CapManageSettings) {
		return Registry{}, errMemberManagementForbidden
	}
	return s.Store.UpdateRegistrySettingsAndEnqueuePolicy(ctx, registryID, anonymousPull, reg.DefaultStampBatchID)
}

// precreateQuoteOwner prices storage before a registry key exists. Creation
// re-quotes with the registry key before persisting anything.
var precreateQuoteOwner = common.HexToAddress("0x000000000000000000000000000000000000dEaD")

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

// registryQuote re-prices persisted inputs at the current chain head.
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

// quoteView prices storage without signing or spending.
func (s *Service) quoteView(ctx context.Context, owner common.Address, inputs RegistryQuoteInputs) (v1RegistryQuote, error) {
	if isNilDependency(s.Quotes) {
		return v1RegistryQuote{}, ErrLifecycleNotConfigured
	}
	priced, err := s.Quotes.Quote(ctx, owner, inputs)
	if err != nil {
		return v1RegistryQuote{}, ErrStorageUnavailable
	}
	q := priced.Quote
	if q.Depth == 0 || q.InitialBalancePerChunk == nil || q.InitialBalancePerChunk.Sign() <= 0 || q.TotalBZZ == nil || q.TotalBZZ.Sign() <= 0 || q.NativeGasCost == nil || q.NativeGasCost.Sign() < 0 || !q.ValidUntil.After(s.storageNow()) {
		return v1RegistryQuote{}, ErrStorageUnavailable
	}
	if isNilDependency(s.Postage) {
		return v1RegistryQuote{}, ErrLifecycleNotConfigured
	}
	economics, err := s.Postage.Economics(ctx)
	if err != nil || economics.LastPrice == 0 {
		return v1RegistryQuote{}, ErrStorageUnavailable
	}
	var blocks int64
	if s.BlockTime > 0 {
		duration := time.Duration(inputs.DurationDays) * 24 * time.Hour
		blocks = int64(duration) / int64(s.BlockTime)
		if int64(duration)%int64(s.BlockTime) != 0 {
			blocks++
		}
	}
	validFor := int64(q.ValidUntil.Sub(s.storageNow()) / time.Second)
	if validFor < 1 {
		validFor = 1
	}
	return v1RegistryQuote{
		SizeBytes:       int64(inputs.SizeBytes),
		DurationDays:    int64(inputs.DurationDays),
		Redundancy:      inputs.Redundancy,
		Depth:           int(q.Depth),
		BucketDepth:     int(chainpkg.BucketDepth),
		Blocks:          blocks,
		PricePerChunk:   strconv.FormatUint(economics.LastPrice, 10),
		BZZPerChunk:     q.InitialBalancePerChunk.String(),
		TotalBZZ:        q.TotalBZZ.String(),
		NativeGasCost:   q.NativeGasCost.String(),
		ValidForSeconds: validFor,
		ExpiresAt:       q.ValidUntil.UTC(),
	}, nil
}

func v1OperationStateForRegistry(reg Registry, activeOp *ChainOperation) string {
	switch reg.ProvisioningState {
	case LifecycleStateReady:
		return "succeeded"
	case LifecycleStateFailed:
		return "failed"
	}
	if activeOp != nil {
		return operationState(activeOp.Status)
	}
	return "pending"
}

// registryLifecycle builds the frozen lifecycle view plus the current in-flight
// operation (nil when idle).
func (s *Service) registryLifecycle(ctx context.Context, reg Registry) (v1RegistryLifecycle, *v1Operation, error) {
	var activeOp, latestOp *ChainOperation
	if !isNilDependency(s.Store) {
		if op, ok, err := s.Store.ActiveChainOperation(ctx, reg.ID); err != nil {
			return v1RegistryLifecycle{}, nil, ErrStorageUnavailable
		} else if ok {
			activeOp = &op
		}
		if op, ok, err := s.Store.LatestChainOperation(ctx, reg.ID); err != nil {
			return v1RegistryLifecycle{}, nil, ErrStorageUnavailable
		} else if ok {
			latestOp = &op
		}
	}
	var txHash *string
	if latestOp != nil && latestOp.TransactionHash != nil {
		h := *latestOp.TransactionHash
		txHash = &h
	}
	var failureReason *string
	if reg.FailureReason != nil {
		fr := "registry operation failed"
		switch *reg.FailureReason {
		case lifecycleGasBudgetExceededReason, lifecycleGasEstimateFailedReason:
			fr = *reg.FailureReason
		}
		failureReason = &fr
	}
	updatedAt := reg.CreatedAt
	if reg.LifecycleUpdatedAt != nil {
		updatedAt = *reg.LifecycleUpdatedAt
	}
	lifecycle := v1RegistryLifecycle{
		RegistryID:      reg.ID,
		State:           reg.ProvisioningState,
		OperationState:  v1OperationStateForRegistry(reg, activeOp),
		Retryable:       reg.Retryable,
		FailureReason:   failureReason,
		TransactionHash: txHash,
		UpdatedAt:       updatedAt.UTC(),
	}
	var operation *v1Operation
	if activeOp != nil {
		op := v1OperationFromChainOp(*activeOp)
		operation = &op
	} else if latestOp != nil && latestOp.Kind == ChainOperationKindTopUp {
		// Top-up clients receive an operation ID from startTopUp and poll this
		// detail resource until that exact operation reaches a terminal state.
		// Retain the latest terminal top-up projection so a fast confirmation
		// cannot disappear between the mutation response and the first poll.
		op := v1OperationFromChainOp(*latestOp)
		operation = &op
	}
	return lifecycle, operation, nil
}

// GetRegistryDetail returns the frozen registry detail view. V1-created
// registries carry the creation quote so detail remains available when the
// chain is down; older rows without a snapshot retain the live-quote fallback.
func (s *Service) GetRegistryDetail(ctx context.Context, userID, registryID int64) (v1RegistryDetail, error) {
	reg, err := s.v1MemberRegistry(ctx, userID, registryID)
	if err != nil {
		return v1RegistryDetail{}, err
	}
	var quote v1RegistryQuote
	if len(reg.QuoteSnapshotJSON) != 0 {
		if err := json.Unmarshal(reg.QuoteSnapshotJSON, &quote); err != nil {
			return v1RegistryDetail{}, ErrStorageUnavailable
		}
		quote.RegistryID = reg.ID
		quote.ValidForSeconds = int64(quote.ExpiresAt.Sub(s.storageNow()) / time.Second)
		if quote.ValidForSeconds < 1 {
			quote.ValidForSeconds = 1
		}
	} else {
		quote, err = s.registryQuote(ctx, reg)
		if err != nil {
			return v1RegistryDetail{}, err
		}
	}
	lifecycle, operation, err := s.registryLifecycle(ctx, reg)
	if err != nil {
		return v1RegistryDetail{}, err
	}
	return v1RegistryDetail{
		Registry:  v1RegistrySummaryFrom(reg),
		Quote:     quote,
		Lifecycle: lifecycle,
		Operation: operation,
	}, nil
}

// GetRegistryQuote returns a fresh registry purchase quote for the member.
func (s *Service) GetRegistryQuote(ctx context.Context, userID, registryID int64) (v1RegistryQuote, error) {
	reg, err := s.v1MemberRegistry(ctx, userID, registryID)
	if err != nil {
		return v1RegistryQuote{}, err
	}
	return s.registryQuote(ctx, reg)
}

// RetryRegistry re-enters a failed registry at its recorded retry source
// (admin-only). It performs no chain write and no spend.
func (s *Service) RetryRegistry(ctx context.Context, userID, registryID int64) (v1RegistryRetryResult, error) {
	if !s.LifecycleProvisioningAvailable {
		return v1RegistryRetryResult{}, ErrStorageNotConfigured
	}
	if _, err := s.v1MemberRegistry(ctx, userID, registryID); err != nil {
		return v1RegistryRetryResult{}, err
	}
	ok, err := s.AuthorizeCapability(ctx, userID, registryID, CapManageStorage)
	if err != nil {
		return v1RegistryRetryResult{}, err
	}
	if !ok {
		return v1RegistryRetryResult{}, errMemberManagementForbidden
	}
	if err := s.Store.RetryRegistryLifecycle(ctx, registryID); err != nil {
		return v1RegistryRetryResult{}, err
	}
	updated, err := s.Store.FindRegistryByID(ctx, registryID)
	if err != nil {
		return v1RegistryRetryResult{}, err
	}
	var op v1Operation
	if active, ok, err := s.Store.ActiveChainOperation(ctx, registryID); err == nil && ok {
		op = v1OperationFromChainOp(active)
	} else if latest, ok, err := s.Store.LatestChainOperation(ctx, registryID); err == nil && ok {
		op = v1OperationFromChainOp(latest)
	} else {
		// Retrying a funding or publication failure has no chain transaction.
		// The persisted registry lifecycle is itself the queued operation in
		// this case; its registry ID is a stable operation identity for v1.
		op = v1Operation{ID: registryID, RegistryID: registryID, Kind: "registry_retry", State: "pending", CreatedAt: updated.CreatedAt.UTC(), UpdatedAt: s.storageNow().UTC()}
	}
	return v1RegistryRetryResult{RegistryID: registryID, Accepted: true, State: updated.ProvisioningState, Operation: op}, nil
}

// v1ManualInviteOriginAvailable is checked before manual invite persistence.
// Email delivery may use a relative link in development, but the v1 manual
// response is a public URI and therefore requires the canonical origin.
func (s *Service) v1ManualInviteOriginAvailable() bool {
	if !isNilDependency(s.Mailer) {
		return true
	}
	u := s.ExternalURL
	return u != nil && u.IsAbs() && (u.Scheme == "http" || u.Scheme == "https") &&
		u.Host != "" && u.Hostname() != "" && u.User == nil && u.Path == "" &&
		u.RawQuery == "" && u.Fragment == "" && u.RawPath == ""
}

// ListMembers returns the registry's members with their derived capabilities
// and owner flag (any member may list).
func (s *Service) ListMembers(ctx context.Context, userID, registryID int64) (v1MemberList, error) {
	reg, err := s.v1MemberRegistry(ctx, userID, registryID)
	if err != nil {
		return v1MemberList{}, err
	}
	memberships, err := s.Store.ListMembershipsForRegistry(ctx, registryID)
	if err != nil {
		return v1MemberList{}, err
	}
	out := make([]v1Member, 0, len(memberships))
	for _, m := range memberships {
		out = append(out, v1MemberFrom(m, reg))
	}
	return v1MemberList{RegistryID: registryID, Members: out}, nil
}

// ListV1Stamps applies the frozen public labels without changing the legacy
// storage service DTOs consumed by existing endpoints.
func (s *Service) ListV1Stamps(ctx context.Context, userID, registryID int64) (StampList, error) {
	list, err := s.ListStamps(ctx, userID, registryID)
	if err != nil {
		return StampList{}, err
	}
	reg, err := s.v1MemberRegistry(ctx, userID, registryID)
	if err != nil {
		return StampList{}, err
	}
	repositoryLabels := map[string]string{}
	if !isNilDependency(s.RepoIndex) {
		entries, err := s.RepoIndex.ListRepos(ctx, reg)
		if err != nil {
			return StampList{}, ErrStorageUnavailable
		}
		for name, entry := range entries {
			if entry.Stamp != spec.RepoIndexStampManagement {
				repositoryLabels[strings.ToLower(entry.Stamp)] = "repo/" + name
			}
		}
	}
	for i := range list.Stamps {
		stamp := &list.Stamps[i]
		switch {
		case stamp.Management:
			stamp.Label = "management"
		case repositoryLabels[strings.ToLower(stamp.BatchID)] != "":
			stamp.Label = repositoryLabels[strings.ToLower(stamp.BatchID)]
		case len(stamp.BatchID) >= 12:
			stamp.Label = "Stamp " + stamp.BatchID[:12]
		default:
			stamp.Label = "Stamp"
		}
	}
	return list, nil
}

// ListRepositories returns the registry's repository catalog in stable name
// order (any member may list).
func (s *Service) ListRepositories(ctx context.Context, userID, registryID int64) ([]v1Repository, error) {
	reg, err := s.v1MemberRegistry(ctx, userID, registryID)
	if err != nil {
		return nil, err
	}
	if isNilDependency(s.RepoIndex) {
		return nil, ErrStorageNotConfigured
	}
	entries, err := s.RepoIndex.ListRepos(ctx, reg)
	if err != nil {
		return nil, ErrStorageUnavailable
	}
	pushTimes, err := s.Store.LastRepoPushTimes(ctx, registryID)
	if err != nil {
		return nil, ErrStorageUnavailable
	}
	names := make([]string, 0, len(entries))
	for name := range entries {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]v1Repository, 0, len(names))
	for _, name := range names {
		entry := entries[name]
		var tagCount int64
		var lastPushAt *time.Time
		if pushedAt, ok := pushTimes[entry.StateFeed]; ok {
			lastPushAt = &pushedAt
		}
		stateRef, err := s.RepoIndex.Resolve.ResolveFeed(ctx, entry.StateFeed)
		if err != nil && !errors.Is(err, resolver.ErrFeedNotFound) {
			return nil, ErrStorageUnavailable
		}
		if err == nil {
			stateBody, err := s.RepoIndex.Documents.Get(ctx, stateRef)
			if err != nil {
				return nil, ErrStorageUnavailable
			}
			state, err := spec.DecodeRepoStateDocument(stateBody)
			if err != nil || state.Repo != name {
				return nil, ErrStorageUnavailable
			}
			tagCount = int64(len(state.Tags))
		}
		out = append(out, v1RepositoryFromEntry(name, entry, tagCount, lastPushAt))
	}
	return out, nil
}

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

var v1TagPattern = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$`)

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
	pushTimes, err := s.Store.LastRepoPushTimes(ctx, registryID)
	if err != nil {
		return v1TagPage{}, ErrStorageUnavailable
	}
	if pushedAt, ok := pushTimes[entry.StateFeed]; ok {
		page.RepoUpdatedAt = &pushedAt
	}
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

// describeManifest verifies the manifest body and reports image size or index platform.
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
		MediaType string `json:"mediaType"`
		Config    *struct {
			Size int64 `json:"size"`
		} `json:"config"`
		Layers []struct {
			Size int64 `json:"size"`
		} `json:"layers"`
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
		if layer.Size < 0 || total > int64(^uint64(0)>>1)-layer.Size {
			return v1Tag{}, errors.New("manifest layer size is invalid")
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
	if !spec.IsValidRepoName(repo) {
		writeV1Error(w, http.StatusBadRequest, "validation_failed", "repository name must be at most 200 bytes of lowercase ASCII letters, digits, dots, underscores, and hyphens in non-empty slash-separated segments; segments must not start with punctuation or contain consecutive dots", false)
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
		s.writeV1ServiceError(w, err, http.StatusNotFound, http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, page)
}
