package registry

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/observability"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/spec"
)

// tagsResponse is the `{ "name": <repo>, "tags": [...] }` envelope.
type tagsResponse struct {
	Name string   `json:"name"`
	Tags []string `json:"tags"`
}

// decodeTags decodes a tags-list response body.
func decodeTags(t *testing.T, body []byte) tagsResponse {
	t.Helper()
	var got tagsResponse
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("decode tags body %q: %v", body, err)
	}
	return got
}

// seedTagsState writes a valid repo-state document whose tags map to distinct
// synthetic manifest digests, and registers its state feed.
func seedTagsState(t *testing.T, docs *resolve.MemoryDocumentStore, feeds *resolve.MemoryFeedStore, owner, repo string, tags map[string]string) {
	t.Helper()
	manifests := map[string]spec.ManifestDescriptor{}
	for i, digest := range tags {
		if _, ok := manifests[digest]; ok {
			continue
		}
		manifests[digest] = spec.ManifestDescriptor{
			SwarmRef:  "manifest-ref",
			MediaType: "application/vnd.oci.image.manifest.v1+json",
			Size:      int64(len(i)),
		}
	}
	doc := spec.RepoStateDocument{
		Version:    1,
		Repo:       repo,
		Generation: 1,
		UpdatedAt:  "2026-04-05T12:00:00Z",
		Tags:       tags,
		Manifests:  manifests,
		Blobs:      map[string]spec.BlobDescriptor{},
	}
	data, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("encode repo state: %v", err)
	}
	ref := "repo-state-ref-" + strings.ReplaceAll(repo, "/", "-")
	docs.Documents[ref] = data
	feeds.Feeds[spec.RepoStateFeedRef(owner, repo)] = ref
}

// tagsGet performs a GET against a tags/list path with an optional bearer.
func tagsGet(t *testing.T, server *httptest.Server, target, bearer string) (*http.Response, []byte) {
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

// TestTagsListAnonymousAllowed pins the minimal supported tags/list route:
// GET /v2/<name>/tags/list resolves the repository through the existing
// repository-scoped pull path and returns the sorted tag keys.
func TestTagsListAnonymousAllowed(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	resp, body := tagsGet(t, server, "/v2/backend/api/tags/list", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q, want application/json; charset=utf-8", ct)
	}
	got := decodeTags(t, body)
	if got.Name != "backend/api" {
		t.Fatalf("name = %q, want backend/api", got.Name)
	}
	if strings.Join(got.Tags, ",") != "latest" {
		t.Fatalf("tags = %v, want [latest]", got.Tags)
	}
}

// TestTagsListSplitsRepositorySlashes pins that the route is parsed from the
// tail so a repository containing slashes — including a segment literally
// named "tags" — is not misparsed.
func TestTagsListSplitsRepositorySlashes(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedTagsState(t, docs, feeds, "0xaliceowner", "x/tags", map[string]string{"v1": "sha256:" + strings.Repeat("a", 64)})
	seedPullPolicy(t, docs, map[string][]string{"x/tags": {"anonymous"}})

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	resp, body := tagsGet(t, server, "/v2/x/tags/tags/list", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
	}
	got := decodeTags(t, body)
	if got.Name != "x/tags" {
		t.Fatalf("name = %q, want x/tags", got.Name)
	}
	if strings.Join(got.Tags, ",") != "v1" {
		t.Fatalf("tags = %v, want [v1]", got.Tags)
	}
}

// TestTagsListLexicalPaginationAndLink pins sorted tag keys and the shared
// n/last/Link pagination on a slash-containing tag.
func TestTagsListLexicalPaginationAndLink(t *testing.T) {
	t.Parallel()

	tags := map[string]string{
		"gamma":    "sha256:" + strings.Repeat("1", 64),
		"alpha":    "sha256:" + strings.Repeat("2", 64),
		"ns/delta": "sha256:" + strings.Repeat("3", 64),
		"beta":     "sha256:" + strings.Repeat("4", 64),
	}

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedTagsState(t, docs, feeds, "0xaliceowner", "backend/api", tags)
	seedPullPolicy(t, docs, map[string][]string{"backend/api": {"anonymous"}})

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	cases := []struct {
		name     string
		query    string
		want     string
		wantLink string
	}{
		{name: "n=0 empty", query: "?n=0", want: ""},
		{name: "all", query: "", want: "alpha,beta,gamma,ns/delta"},
		{name: "first page links", query: "?n=2", want: "alpha,beta", wantLink: `</v2/backend/api/tags/list?last=beta&n=2>; rel="next"`},
		{name: "last exact", query: "?last=beta", want: "gamma,ns/delta"},
		{name: "last past end", query: "?last=zzz", want: ""},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			resp, body := tagsGet(t, server, "/v2/backend/api/tags/list"+tc.query, "")
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
			}
			got := decodeTags(t, body)
			if strings.Join(got.Tags, ",") != tc.want {
				t.Fatalf("tags = %v, want %q", got.Tags, tc.want)
			}
			if link := resp.Header.Get("Link"); link != tc.wantLink {
				t.Fatalf("Link = %q, want %q", link, tc.wantLink)
			}
		})
	}
}

// TestTagsListUnknownRepositoryIs404 pins that an authorized request for a
// repository with no current state is a fixed 404 NAME_UNKNOWN.
func TestTagsListUnknownRepositoryIs404(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedPullPolicy(t, docs, map[string][]string{"backend/missing": {"anonymous"}})

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	resp, body := tagsGet(t, server, "/v2/backend/missing/tags/list", "")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status %d, want 404 (body %s)", resp.StatusCode, body)
	}
	code, _ := decodeErrorPayload(t, body)
	if code != ErrorCodeNameUnknown {
		t.Fatalf("code %q, want %q", code, ErrorCodeNameUnknown)
	}
}

// TestTagsListPolicyChallenge pins the normal repository pull challenge when
// the pull policy denies the caller.
func TestTagsListPolicyChallenge(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedTagsState(t, docs, feeds, "0xaliceowner", "backend/other", map[string]string{"latest": "sha256:" + strings.Repeat("a", 64)})
	seedPullPolicy(t, docs, map[string][]string{"backend/other": {"user:alice"}})

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	resp, body := tagsGet(t, server, "/v2/backend/other/tags/list", "")
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status %d, want 401 (body %s)", resp.StatusCode, body)
	}
	if ch := resp.Header.Get("WWW-Authenticate"); !strings.Contains(ch, "repository:backend/other:pull") {
		t.Fatalf("challenge %q missing repository scope", ch)
	}
}

// TestTagsListAuthenticatedPolicy pins that an authenticated pull token
// authorizes through the same policy path.
func TestTagsListAuthenticatedPolicy(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)
	seedPullPolicy(t, docs, map[string][]string{"backend/api": {"user:alice"}})

	handler, issuer := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	token := registryBearer(t, issuer, "user:alice", testServiceHost, "backend/api", []auth.Action{auth.ActionPull}, time.Hour)
	resp, body := tagsGet(t, server, "/v2/backend/api/tags/list", token)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200 (body %s)", resp.StatusCode, body)
	}
	if got := decodeTags(t, body); strings.Join(got.Tags, ",") != "latest" {
		t.Fatalf("tags = %v, want [latest]", got.Tags)
	}
}

// TestTagsListMalformedPagination pins the fixed 400 for malformed or repeated
// pagination parameters.
func TestTagsListMalformedPagination(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	for _, query := range []string{"?n=", "?n=abc", "?n=-1", "?n=1&n=2", "?last=a&last=b"} {
		resp, body := tagsGet(t, server, "/v2/backend/api/tags/list"+query, "")
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400 (body %s)", query, resp.StatusCode, body)
			continue
		}
		code, _ := decodeErrorPayload(t, body)
		if code != ErrorCodePaginationInvalid {
			t.Errorf("%s: code %q, want %q", query, code, ErrorCodePaginationInvalid)
		}
	}
}

// TestTagsListGetOnlyAllowContract pins the fixed 405 Allow: GET for every
// other method, answered before authentication.
func TestTagsListGetOnlyAllowContract(t *testing.T) {
	t.Parallel()

	docs := resolve.NewMemoryDocumentStore()
	feeds := resolve.NewMemoryFeedStore()
	seedRegistryDocuments(t, docs, feeds)

	handler, _ := newTestHandler(t, docs, feeds)
	server := httptest.NewServer(handler)
	defer server.Close()

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodHead} {
		req, err := http.NewRequest(method, server.URL+"/v2/backend/api/tags/list", nil)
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
		if got := resp.Header.Get("Allow"); got != allowTags {
			t.Errorf("%s: Allow = %q, want %q", method, got, allowTags)
		}
	}
}

// TestTagsListResolveFailureClassification pins that ONLY a conclusively absent
// repository feed (errors.Is ErrFeedNotFound) is a fixed 404 NAME_UNKNOWN.
// Every other ResolveRepoState failure class — feed transport/context errors, a
// resolved feed whose document is missing or malformed, and a document whose
// repo disagrees with the request — is the fixed data-free retryable 503
// DEPENDENCY_UNAVAILABLE, and never leaks a marker, document reference, or
// repository name.
func TestTagsListResolveFailureClassification(t *testing.T) {
	t.Parallel()

	const marker = "tags-resolve-marker-abc123"

	mismatchState := func(t *testing.T, repo string) []byte {
		t.Helper()
		body, err := json.Marshal(spec.RepoStateDocument{
			Version:    1,
			Repo:       repo,
			Generation: 1,
			UpdatedAt:  "2026-04-05T12:00:00Z",
			Tags:       map[string]string{},
			Manifests:  map[string]spec.ManifestDescriptor{},
			Blobs:      map[string]spec.BlobDescriptor{},
		})
		if err != nil {
			t.Fatalf("encode mismatch state: %v", err)
		}
		return body
	}

	cases := []struct {
		name       string
		setup      func(t *testing.T, h *Handler, docs *resolve.MemoryDocumentStore, feeds *resolve.MemoryFeedStore)
		wantStatus int
		wantCode   string
	}{
		{
			name:       "conclusively absent feed is 404 NAME_UNKNOWN",
			setup:      func(*testing.T, *Handler, *resolve.MemoryDocumentStore, *resolve.MemoryFeedStore) {},
			wantStatus: http.StatusNotFound,
			wantCode:   ErrorCodeNameUnknown,
		},
		{
			name: "feed transport error is 503",
			setup: func(_ *testing.T, h *Handler, _ *resolve.MemoryDocumentStore, _ *resolve.MemoryFeedStore) {
				h.Resolver.Feeds = failingFeedResolver{err: fmt.Errorf("feed transport %s", marker)}
			},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   ErrorCodeDependencyUnavailable,
		},
		{
			name: "context deadline is 503",
			setup: func(_ *testing.T, h *Handler, _ *resolve.MemoryDocumentStore, _ *resolve.MemoryFeedStore) {
				h.Resolver.Feeds = failingFeedResolver{err: context.DeadlineExceeded}
			},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   ErrorCodeDependencyUnavailable,
		},
		{
			name: "resolved feed with missing document is 503",
			setup: func(_ *testing.T, _ *Handler, _ *resolve.MemoryDocumentStore, feeds *resolve.MemoryFeedStore) {
				feeds.Feeds[spec.RepoStateFeedRef("0xaliceowner", "ns/tags")] = "missing-doc-ref-" + marker
			},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   ErrorCodeDependencyUnavailable,
		},
		{
			name: "malformed state is 503",
			setup: func(_ *testing.T, _ *Handler, docs *resolve.MemoryDocumentStore, feeds *resolve.MemoryFeedStore) {
				docs.Documents["bad-state-ref-"+marker] = []byte("not-json-" + marker)
				feeds.Feeds[spec.RepoStateFeedRef("0xaliceowner", "ns/tags")] = "bad-state-ref-" + marker
			},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   ErrorCodeDependencyUnavailable,
		},
		{
			name: "repo mismatch is 503",
			setup: func(t *testing.T, _ *Handler, docs *resolve.MemoryDocumentStore, feeds *resolve.MemoryFeedStore) {
				docs.Documents["mismatch-ref-"+marker] = mismatchState(t, "ns/other")
				feeds.Feeds[spec.RepoStateFeedRef("0xaliceowner", "ns/tags")] = "mismatch-ref-" + marker
			},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   ErrorCodeDependencyUnavailable,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			docs := resolve.NewMemoryDocumentStore()
			feeds := resolve.NewMemoryFeedStore()
			seedRegistryDocuments(t, docs, feeds)

			handler, _ := newTestHandler(t, docs, feeds)
			h := handler.(*Handler)
			// Isolate ResolveRepoState: policy is not the subject here, so allow
			// the pull and let every failure originate in the resolver.
			h.PullAuthorizer = &recordingPullAuthorizer{allowed: true}
			tc.setup(t, h, docs, feeds)

			server := httptest.NewServer(h)
			defer server.Close()

			resp, body := tagsGet(t, server, "/v2/ns/tags/tags/list", "")
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("status %d, want %d (body %s)", resp.StatusCode, tc.wantStatus, body)
			}
			code, _ := decodeErrorPayload(t, body)
			if code != tc.wantCode {
				t.Fatalf("code %q, want %q (body %s)", code, tc.wantCode, body)
			}
			for _, leaked := range []string{marker, "ns/tags", "ns/other", "bad-state-ref", "mismatch-ref", "missing-doc-ref"} {
				if strings.Contains(string(body), leaked) {
					t.Fatalf("resolve failure leaked %q: %s", leaked, body)
				}
			}
		})
	}
}

// TestTagsListEarlyDependenciesFailClosed pins the dependencies used before
// handleTagsList so nil and typed-nil interfaces cannot panic the request.
func TestTagsListEarlyDependenciesFailClosed(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		disable func(*Handler)
	}{
		{name: "nil registries", disable: func(h *Handler) { h.Resolver.Registries = nil }},
		{name: "typed nil registries", disable: func(h *Handler) { h.Resolver.Registries = (*failingRegistryResolver)(nil) }},
		{name: "nil authenticator", disable: func(h *Handler) { h.Authenticator = nil }},
		{name: "typed nil authenticator", disable: func(h *Handler) { h.Authenticator = (*BearerAuthenticator)(nil) }},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			docs := resolve.NewMemoryDocumentStore()
			feeds := resolve.NewMemoryFeedStore()
			seedRegistryDocuments(t, docs, feeds)
			handler, _ := newTestHandler(t, docs, feeds)
			h := handler.(*Handler)
			tc.disable(h)

			req := httptest.NewRequest(http.MethodGet, "http://"+testServiceHost+"/v2/backend/api/tags/list", nil)
			req.Host = testServiceHost
			recorder := httptest.NewRecorder()
			h.ServeHTTP(recorder, req)

			if recorder.Code != http.StatusServiceUnavailable {
				t.Fatalf("status %d, want 503 (body %s)", recorder.Code, recorder.Body.String())
			}
			code, message := decodeErrorPayload(t, recorder.Body.Bytes())
			if code != ErrorCodeDependencyUnavailable || message != messageDependencyUnavailable {
				t.Fatalf("error = (%q, %q), want (%q, %q)", code, message, ErrorCodeDependencyUnavailable, messageDependencyUnavailable)
			}
		})
	}
}

// TestListOperationLabels pins the bounded operation vocabulary for the two
// listing routes: the catalog stays "catalog" and tags/list gets its own
// bounded label rather than "unknown".
func TestListOperationLabels(t *testing.T) {
	t.Parallel()

	tags := httptest.NewRequest(http.MethodGet, "/v2/backend/api/tags/list", nil)
	if got := requestOperationLabel(tags); got != observability.OperationTagsList {
		t.Fatalf("tags/list operation = %q, want %q", got, observability.OperationTagsList)
	}
	catalog := httptest.NewRequest(http.MethodGet, "/v2/_catalog", nil)
	if got := requestOperationLabel(catalog); got != observability.OperationCatalog {
		t.Fatalf("catalog operation = %q, want %q", got, observability.OperationCatalog)
	}
}
