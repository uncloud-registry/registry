package registry

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/spec"
)

// seedRepoIndex writes a v1:repos index feed into the in-memory stores with the
// given canonical repository names, all owned by owner and stamped management.
func seedRepoIndex(t *testing.T, docs *resolve.MemoryDocumentStore, feeds *resolve.MemoryFeedStore, owner, registry string, repos ...string) {
	t.Helper()
	doc := spec.RepoIndexDocument{
		Version:  1,
		Registry: registry,
		Repos:    map[string]spec.RepoIndexEntry{},
	}
	for _, repo := range repos {
		doc.Repos[repo] = spec.RepoIndexEntry{
			StateFeed: spec.RepoStateFeedRef(owner, repo),
			CreatedAt: "2026-04-05T12:00:00Z",
			Stamp:     spec.RepoIndexStampManagement,
		}
	}
	data, err := doc.Encode()
	if err != nil {
		t.Fatalf("encode repo index: %v", err)
	}
	feeds.Feeds[spec.RepoIndexFeedRef(owner)] = "repo-index-ref"
	docs.Documents["repo-index-ref"] = data
}

// catalogRepositories decodes the catalog response body and returns its
// repositories slice.
func catalogRepositories(t *testing.T, body []byte) []string {
	t.Helper()
	var got struct {
		Repositories []string `json:"repositories"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode catalog body %q: %v", body, err)
	}
	return got.Repositories
}

// seedPullPolicy writes an auth policy whose only grants are the given
// repo -> pull-subject lists (default deny).
func seedPullPolicy(t *testing.T, docs *resolve.MemoryDocumentStore, grants map[string][]string) {
	t.Helper()
	repos := map[string]any{}
	for repo, subjects := range grants {
		repos[repo] = map[string]any{"pull": subjects}
	}
	body, err := json.Marshal(map[string]any{
		"version":       1,
		"defaultAccess": "deny",
		"repos":         repos,
	})
	if err != nil {
		t.Fatalf("encode auth policy: %v", err)
	}
	docs.Documents["auth-policy-ref"] = body
}

// catalogGet performs a GET against the catalog path with an optional bearer
// header and returns the status, headers, and body.
func catalogGet(t *testing.T, server *httptest.Server, target, bearer string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, server.URL+target, nil)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	req.Host = testServiceHost
	if bearer != "" {
		req.Header.Set("Authorization", bearer)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp, body
}

// catalogGetRaw performs a GET against the catalog path and lets the caller
// mutate the request headers directly, so tests can genuinely send a present
// but empty, whitespace-only, or repeated Authorization header — none of which
// catalogGet (which omits an empty bearer) can express.
func catalogGetRaw(t *testing.T, server *httptest.Server, target string, mutate func(*http.Request)) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, server.URL+target, nil)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	req.Host = testServiceHost
	if mutate != nil {
		mutate(req)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp, body
}

// TestCatalogAnonymousListsAllowedRepositories pins the minimal supported
// catalog: an anonymous request lists every indexed repository the current pull
// policy grants anonymous, in a JSON envelope with the JSON charset content
// type.
func TestCatalogAnonymousListsAllowedRepositories(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedRepoIndex(t, docs, feeds, "0xaliceowner", testServiceHost, "backend/api")

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	req, err := http.NewRequest(http.MethodGet, server.URL+"/v2/_catalog", nil)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	req.Host = testServiceHost

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q, want application/json; charset=utf-8", ct)
	}
	if got, want := catalogRepositories(t, body), []string{"backend/api"}; len(got) != 1 || got[0] != want[0] {
		t.Fatalf("repositories = %v, want %v", got, want)
	}
}

// TestCatalogLexicalOrderingAndPagination pins the sorted catalog and the
// n/last pagination edges (n=0, n larger than the set, exact/between/past-end
// last) plus the RFC5988 Link encoding.
func TestCatalogLexicalOrderingAndPagination(t *testing.T) {
	t.Parallel()

	repos := []string{"gamma", "alpha", "ns/delta", "beta"}
	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedRepoIndex(t, docs, feeds, "0xaliceowner", testServiceHost, repos...)
	seedPullPolicy(t, docs, map[string][]string{
		"alpha":    {"anonymous"},
		"beta":     {"anonymous"},
		"gamma":    {"anonymous"},
		"ns/delta": {"anonymous"},
	})

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	cases := []struct {
		name     string
		query    string
		want     []string
		wantLink string
	}{
		{name: "n=0 empty no link", query: "?n=0", want: []string{}},
		{name: "n larger than set", query: "?n=100", want: []string{"alpha", "beta", "gamma", "ns/delta"}},
		{name: "first page links next", query: "?n=2", want: []string{"alpha", "beta"}, wantLink: `</v2/_catalog?last=beta&n=2>; rel="next"`},
		{name: "last exact", query: "?last=beta&n=2", want: []string{"gamma", "ns/delta"}},
		{name: "last between", query: "?last=bb", want: []string{"beta", "gamma", "ns/delta"}},
		{name: "last past end", query: "?last=zzz", want: []string{}},
		{name: "link encodes slash", query: "?n=3", want: []string{"alpha", "beta", "gamma"}, wantLink: `</v2/_catalog?last=gamma&n=3>; rel="next"`},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			resp, body := catalogGet(t, server, "/v2/_catalog"+tc.query, "")
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
			}
			got := catalogRepositories(t, body)
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("repositories = %v, want %v", got, tc.want)
			}
			if link := resp.Header.Get("Link"); link != tc.wantLink {
				t.Fatalf("Link = %q, want %q", link, tc.wantLink)
			}
		})
	}

	// The final page of a slash-terminated last value URL-encodes the slash.
	resp, body := catalogGet(t, server, "/v2/_catalog?last=gamma", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if got, want := catalogRepositories(t, body), []string{"ns/delta"}; len(got) != 1 || got[0] != want[0] {
		t.Fatalf("repositories = %v, want %v", got, want)
	}
}

// TestCatalogPaginationInvalid pins that malformed or repeated pagination
// parameters answer a fixed 400 PAGINATION_NUMBER_INVALID and never a partial
// list.
func TestCatalogPaginationInvalid(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedRepoIndex(t, docs, feeds, "0xaliceowner", testServiceHost, "backend/api")

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	for _, query := range []string{"?n=", "?n=abc", "?n=-1", "?n=1.5", "?n=1&n=2", "?last=a&last=b"} {
		resp, body := catalogGet(t, server, "/v2/_catalog"+query, "")
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400 (body %s)", query, resp.StatusCode, body)
			continue
		}
		code, _ := decodeErrorPayload(t, body)
		if code != ErrorCodePaginationInvalid {
			t.Errorf("%s: code %q, want %q", query, code, ErrorCodePaginationInvalid)
		}
		if strings.Contains(string(body), "repositories") {
			t.Errorf("%s: malformed pagination returned a partial list: %s", query, body)
		}
	}
}

// TestCatalogAuthenticatedPrincipalFilteredByCurrentPolicy pins that a valid
// login token and a repository token both establish ONLY the principal; the
// catalog still evaluates the current pull policy per indexed repo. A
// repository token scoped to one repo does not reveal repos the policy denies.
func TestCatalogAuthenticatedPrincipalFilteredByCurrentPolicy(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedRepoIndex(t, docs, feeds, "0xaliceowner", testServiceHost, "backend/api", "backend/other")
	seedPullPolicy(t, docs, map[string][]string{
		"backend/api": {"user:alice"},
	})

	handler, issuer := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	t.Run("login token", func(t *testing.T) {
		login, err := issuer.IssueLogin("user:alice", testServiceHost, time.Hour)
		if err != nil {
			t.Fatalf("issue login token: %v", err)
		}
		resp, body := catalogGet(t, server, "/v2/_catalog", "Bearer "+login)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
		}
		if got := catalogRepositories(t, body); len(got) != 1 || got[0] != "backend/api" {
			t.Fatalf("repositories = %v, want [backend/api]", got)
		}
	})

	t.Run("repository token does not grant its own repo if policy denies", func(t *testing.T) {
		// A repository token scoped to backend/other, whose policy does NOT
		// list user:alice for it, must not reveal it.
		token := registryBearer(t, issuer, "user:alice", testServiceHost, "backend/other", []auth.Action{auth.ActionPull}, time.Hour)
		resp, body := catalogGet(t, server, "/v2/_catalog", token)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
		}
		if got := catalogRepositories(t, body); len(got) != 1 || got[0] != "backend/api" {
			t.Fatalf("repositories = %v, want [backend/api]", got)
		}
	})
}

// TestCatalogAnonymousRepositoryTokenSeesAnonymousRepos pins that a valid
// anonymous repository token is identity "anonymous" and sees every repo the
// current pull policy grants anonymous — not merely the repo its token names.
func TestCatalogAnonymousRepositoryTokenSeesAnonymousRepos(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedRepoIndex(t, docs, feeds, "0xaliceowner", testServiceHost, "backend/api", "backend/other")
	seedPullPolicy(t, docs, map[string][]string{
		"backend/api":   {"anonymous"},
		"backend/other": {"anonymous"},
	})

	handler, issuer := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	anonToken := registryBearer(t, issuer, auth.AnonymousSubject, testServiceHost, "backend/api", []auth.Action{auth.ActionPull}, time.Hour)
	resp, body := catalogGet(t, server, "/v2/_catalog", anonToken)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if got, want := catalogRepositories(t, body), "backend/api,backend/other"; strings.Join(got, ",") != want {
		t.Fatalf("repositories = %v, want %s", got, want)
	}
}

// TestCatalogUnauthorizedReposOmitted pins that repos the principal may not
// pull are omitted entirely.
func TestCatalogUnauthorizedReposOmitted(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedRepoIndex(t, docs, feeds, "0xaliceowner", testServiceHost, "backend/api", "backend/secret")
	seedPullPolicy(t, docs, map[string][]string{
		"backend/api": {"anonymous"},
	})

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	resp, body := catalogGet(t, server, "/v2/_catalog", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if got := catalogRepositories(t, body); len(got) != 1 || got[0] != "backend/api" {
		t.Fatalf("repositories = %v, want [backend/api]", got)
	}
}

// TestCatalogPolicyFailureNoPartialJSON pins that any per-repo policy failure
// aborts the WHOLE response with the fixed dependency surface and never a
// partial list or a raw marker.
func TestCatalogPolicyFailureNoPartialJSON(t *testing.T) {
	t.Parallel()

	const marker = "policy-marker-abc123"
	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedRepoIndex(t, docs, feeds, "0xaliceowner", testServiceHost, "backend/api", "backend/other")

	handler, _ := newTestHandler(t, docs, feeds)
	h := handler.(*Handler)
	h.PullAuthorizer = &recordingPullAuthorizer{err: fmt.Errorf("policy %q: %w", "auth-policy-ref", errors.New(marker))}
	server := httptest.NewServer(h)
	defer server.Close()

	resp, body := catalogGet(t, server, "/v2/_catalog", "")
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503 (body %s)", resp.StatusCode, body)
	}
	if strings.Contains(string(body), marker) || strings.Contains(string(body), "repositories") {
		t.Fatalf("policy failure leaked data or a partial list: %s", body)
	}
}

// TestCatalogMalformedBearerIs401NoScope pins that a presented but malformed
// catalog credential is a fixed 401 whose challenge names realm+service but no
// repository scope.
func TestCatalogMalformedBearerIs401NoScope(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedRepoIndex(t, docs, feeds, "0xaliceowner", testServiceHost, "backend/api")

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	for _, header := range []string{"Bearer garbage", "Basic dXNlcjpwYXNz", "Bearer "} {
		resp, body := catalogGet(t, server, "/v2/_catalog", header)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%q: status %d, want 401 (body %s)", header, resp.StatusCode, body)
			continue
		}
		ch := resp.Header.Get("WWW-Authenticate")
		if !strings.Contains(ch, "realm=") || !strings.Contains(ch, "service=") {
			t.Errorf("%q: challenge %q missing realm/service", header, ch)
		}
		if strings.Contains(ch, "scope=") {
			t.Errorf("%q: catalog challenge must not carry a repository scope: %q", header, ch)
		}
	}
}

// TestCatalogPresentAuthorizationNeverAnonymous pins that anonymous access to
// the catalog is reserved for a TRULY ABSENT Authorization header: a present
// header — empty, whitespace-only, or repeated — is a presented credential and
// must fail the fixed scope-free 401 rather than silently becoming anonymous or
// selecting one of several values. No scope or raw credential may appear in the
// response.
func TestCatalogPresentAuthorizationNeverAnonymous(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedRepoIndex(t, docs, feeds, "0xaliceowner", testServiceHost, "backend/api")

	handler, issuer := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	// A structurally valid credential, so a repeated header whose FIRST value
	// is valid must still fail 401 instead of being authenticated.
	valid := registryBearer(t, issuer, auth.AnonymousSubject, testServiceHost, "backend/api", []auth.Action{auth.ActionPull}, time.Hour)
	if !strings.HasPrefix(valid, "Bearer ") {
		t.Fatalf("expected a Bearer credential, got %q", valid)
	}

	cases := []struct {
		name   string
		mutate func(*http.Request)
	}{
		{name: "present empty", mutate: func(r *http.Request) { r.Header.Add("Authorization", "") }},
		{name: "present whitespace only", mutate: func(r *http.Request) { r.Header.Add("Authorization", "   ") }},
		{name: "repeated valid first", mutate: func(r *http.Request) {
			r.Header.Add("Authorization", valid)
			r.Header.Add("Authorization", "Bearer secret-two")
		}},
		{name: "repeated empty then credential", mutate: func(r *http.Request) {
			r.Header.Add("Authorization", "")
			r.Header.Add("Authorization", "Bearer secret-two")
		}},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			resp, body := catalogGetRaw(t, server, "/v2/_catalog", tc.mutate)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status %d, want 401 (body %s)", resp.StatusCode, body)
			}
			code, _ := decodeErrorPayload(t, body)
			if code != "UNAUTHORIZED" {
				t.Fatalf("code %q, want UNAUTHORIZED", code)
			}
			ch := resp.Header.Get("WWW-Authenticate")
			if !strings.Contains(ch, "realm=") || !strings.Contains(ch, "service=") {
				t.Fatalf("challenge %q missing realm/service", ch)
			}
			if strings.Contains(ch, "scope=") {
				t.Fatalf("catalog challenge must not carry a scope: %q", ch)
			}
			if strings.Contains(string(body), "repositories") {
				t.Fatalf("presented credential returned a catalog body: %s", body)
			}
			for _, leaked := range []string{valid, "secret-two"} {
				if leaked != "" && (strings.Contains(string(body), leaked) || strings.Contains(ch, leaked)) {
					t.Fatalf("credential leaked: body=%q challenge=%q", body, ch)
				}
			}
		})
	}
}

// TestCatalogMissingIndexIsEmpty pins that a conclusively absent index feed is
// an empty catalog, not an error.
func TestCatalogMissingIndexIsEmpty(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	resp, body := catalogGet(t, server, "/v2/_catalog", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if resp.Header.Get("Content-Type") != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q", resp.Header.Get("Content-Type"))
	}
	if got := catalogRepositories(t, body); len(got) != 0 {
		t.Fatalf("repositories = %v, want empty", got)
	}
	if strings.TrimSpace(string(body)) != `{"repositories":[]}` {
		t.Fatalf("body = %s, want {\"repositories\":[]}", body)
	}
}

// TestCatalogIndexFailuresAreFixedDependency pins that a malformed, oversized,
// or foreign index aborts with the fixed data-free dependency surface, never a
// partial list or a raw marker.
func TestCatalogIndexFailuresAreFixedDependency(t *testing.T) {
	t.Parallel()

	validFeed := func(t *testing.T, registry string, repos ...string) []byte {
		t.Helper()
		doc := spec.RepoIndexDocument{Version: 1, Registry: registry, Repos: map[string]spec.RepoIndexEntry{}}
		for _, repo := range repos {
			doc.Repos[repo] = spec.RepoIndexEntry{StateFeed: "feed://deadbeef/" + repo, CreatedAt: "2026-04-05T12:00:00Z", Stamp: spec.RepoIndexStampManagement}
		}
		data, err := doc.Encode()
		if err != nil {
			t.Fatalf("encode index: %v", err)
		}
		return data
	}

	cases := map[string][]byte{
		"malformed": []byte("not-json-marker"),
		"oversized": make([]byte, spec.RepoIndexDocumentMaxBytes+1),
		"foreign":   validFeed(t, "evil.example.test", "backend/api"),
	}
	for name, raw := range cases {
		name, raw := name, raw
		t.Run(name, func(t *testing.T) {
			docs := resolve.NewMemoryDocumentStore()
			feeds := resolve.NewMemoryFeedStore()
			seedRegistryDocuments(t, docs, feeds)
			feeds.Feeds[spec.RepoIndexFeedRef("0xaliceowner")] = "repo-index-ref"
			docs.Documents["repo-index-ref"] = raw

			handler, _ := newTestHandler(t, docs, feeds)
			server := httptest.NewServer(handler)
			defer server.Close()

			resp, body := catalogGet(t, server, "/v2/_catalog", "")
			if resp.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("status %d, want 503 (body %s)", resp.StatusCode, body)
			}
			code, _ := decodeErrorPayload(t, body)
			if code != ErrorCodeDependencyUnavailable {
				t.Fatalf("code %q, want %q", code, ErrorCodeDependencyUnavailable)
			}
			for _, leaked := range []string{"repo-index-ref", "evil.example.test", "deadbeef", "repositories"} {
				if strings.Contains(string(body), leaked) {
					t.Fatalf("dependency failure leaked %q: %s", leaked, body)
				}
			}
		})
	}
}

// TestCatalogGetOnlyAllowContract pins the fixed 405 with Allow: GET for every
// other method.
func TestCatalogGetOnlyAllowContract(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodHead} {
		req, err := http.NewRequest(method, server.URL+"/v2/_catalog", nil)
		if err != nil {
			t.Fatalf("%s: create request: %v", method, err)
		}
		req.Host = testServiceHost
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: request failed: %v", method, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s: status %d, want 405 (body %s)", method, resp.StatusCode, body)
		}
		if got := resp.Header.Get("Allow"); got != allowCatalog {
			t.Errorf("%s: Allow = %q, want %q", method, got, allowCatalog)
		}
	}
}

// TestCatalogNilDependenciesFailClosed pins that missing (nil or typed-nil)
// resolver/policy dependencies abort with the fixed dependency surface rather
// than panicking.
func TestCatalogNilDependenciesFailClosed(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		disable func(h *Handler)
	}{
		{name: "nil feeds", disable: func(h *Handler) { h.Resolver.Feeds = nil }},
		{name: "nil docs", disable: func(h *Handler) { h.Resolver.Docs = nil }},
		{name: "typed nil pull authorizer", disable: func(h *Handler) { h.PullAuthorizer = (*recordingPullAuthorizer)(nil) }},
		{name: "nil registries", disable: func(h *Handler) { h.Resolver.Registries = nil }},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			docs := resolve.NewMemoryDocumentStore()
			feeds := resolve.NewMemoryFeedStore()
			seedRegistryDocuments(t, docs, feeds)
			seedRepoIndex(t, docs, feeds, "0xaliceowner", testServiceHost, "backend/api")

			handler, _ := newTestHandler(t, docs, feeds)
			h := handler.(*Handler)
			tc.disable(h)
			server := httptest.NewServer(h)
			defer server.Close()

			resp, body := catalogGet(t, server, "/v2/_catalog", "")
			if resp.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("status %d, want 503 (body %s)", resp.StatusCode, body)
			}
		})
	}
}
