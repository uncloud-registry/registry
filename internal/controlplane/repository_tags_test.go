package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/spec"
)

type countingDocuments struct {
	ObjectStore
	gets        map[string]int
	failRef     string
	replaceRef  string
	replacement []byte
}

func (c *countingDocuments) Get(ctx context.Context, ref string) ([]byte, error) {
	c.gets[ref]++
	if ref == c.failRef {
		return nil, errors.New("state read failed")
	}
	if ref == c.replaceRef {
		return c.replacement, nil
	}
	return c.ObjectStore.Get(ctx, ref)
}

func sha256Digest(body []byte) string {
	sum := sha256.Sum256(body)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func tagsWorld(t *testing.T) (*v1Harness, string, string, *countingDocuments, string, string) {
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
	if status, body := h.do(t, v1Req{method: http.MethodPost, path: base, session: session, csrf: h.csrf(t, session), body: `{"name":"site","mode":"management"}`}); status != http.StatusCreated {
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
	seedSucceededRepoPush(t, harness.store, harness.reg.ID, entries["site"].StateFeed,
		"tags-push", time.Date(2026, 12, 17, 11, 0, 0, 123, time.UTC))
	counting := &countingDocuments{ObjectStore: service.RepoIndex.Documents, gets: map[string]int{}}
	service.RepoIndex.Documents = counting
	return h, session, base + "/site/tags", counting, singleRef, stateRef
}

func TestV1ListRepositoryTags(t *testing.T) {
	h, session, path, counting, singleRef, _ := tagsWorld(t)
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusOK {
		t.Fatalf("tags = %d %v", status, body)
	}
	assertV1Schema(t, "TagPage", body)
	tags := body["tags"].([]any)
	if len(tags) != 3 || body["nextCursor"] != nil || body["repoUpdatedAt"] != "2026-12-17T11:00:00.000000123Z" {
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

func TestV1ListRepositoryTagsNestedName(t *testing.T) {
	h, session, _, _, _, _ := tagsWorld(t)
	reg, err := h.store.FindRegistryByID(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.service.RepoIndex.EnsureRepo(t.Context(), reg, "org/app", spec.RepoIndexStampManagement); err != nil {
		t.Fatal(err)
	}
	base := "/api/v1/registries/" + strconv.FormatInt(reg.ID, 10) + "/repos/"
	for _, name := range []string{"org/app", "org%2Fapp"} {
		status, body := h.do(t, v1Req{method: http.MethodGet, path: base + name + "/tags", session: session})
		if status != http.StatusOK || body["repository"] != "org/app" {
			t.Fatalf("tags %q = %d %v", name, status, body)
		}
		assertV1Schema(t, "TagPage", body)
	}
	for _, name := range []string{"Org/App", strings.Repeat("a", 201)} {
		status, body := h.do(t, v1Req{method: http.MethodGet, path: base + name + "/tags", session: session})
		if status != http.StatusBadRequest {
			t.Fatalf("invalid repo %q = %d %v, want 400", name, status, body)
		}
		assertV1Error(t, body, "validation_failed", false)
	}
	if status, body := h.do(t, v1Req{method: http.MethodGet, path: base + "org//app/tags", session: session}); status != http.StatusNotFound {
		t.Fatalf("empty segment = %d %v, want 404", status, body)
	}
	if status, body := h.do(t, v1Req{method: http.MethodGet, path: base + "Org/App/tags"}); status != http.StatusUnauthorized {
		t.Fatalf("unauthenticated invalid repo = %d %v, want 401", status, body)
	}
	if status, body := h.do(t, v1Req{method: http.MethodPost, path: base + "org/app/tags", session: session, csrf: h.csrf(t, session)}); status != http.StatusNotFound {
		t.Fatalf("unsupported repo sub-route = %d %v, want 404", status, body)
	}
	status, body := h.do(t, v1Req{method: http.MethodGet, path: strings.TrimSuffix(base, "/"), session: session})
	if status != http.StatusOK {
		t.Fatalf("repository list = %d %v", status, body)
	}
	assertV1Schema(t, "RepositoryList", body)
	found := false
	for _, raw := range body["repositories"].([]any) {
		if raw.(map[string]any)["name"] == "org/app" {
			found = true
		}
	}
	if !found {
		t.Fatalf("repository list missing org/app: %v", body)
	}
}

func TestV1ListRepositoryTagsPaginates(t *testing.T) {
	h, session, path, _, _, _ := tagsWorld(t)
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path + "?limit=2", session: session})
	if status != http.StatusOK || len(body["tags"].([]any)) != 2 || body["nextCursor"] != "multi" {
		t.Fatalf("first page = %d %v, want latest,multi + cursor multi", status, body)
	}
	status, body = h.do(t, v1Req{method: http.MethodGet, path: path + "?limit=2&cursor=multi", session: session})
	if status != http.StatusOK {
		t.Fatalf("second page = %d %v, want 200", status, body)
	}
	tags := body["tags"].([]any)
	if len(tags) != 1 || tags[0].(map[string]any)["tag"] != "v1" || body["nextCursor"] != nil {
		t.Fatalf("second page = %d %v, want v1 only", status, body)
	}
	for _, q := range []string{"?limit=0", "?limit=101", "?limit=x", "?cursor=bad%20tag"} {
		if status, body := h.do(t, v1Req{method: http.MethodGet, path: path + q, session: session}); status != http.StatusBadRequest {
			t.Fatalf("query %s = %d %v, want 400", q, status, body)
		}
	}
}

func TestV1ListRepositoryTagsAccess(t *testing.T) {
	h, _, path, _, _, _ := tagsWorld(t)
	_, stranger := h.register(t, "stranger@example.com")
	if status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: stranger}); status != http.StatusNotFound {
		t.Fatalf("non-member = %d %v, want 404", status, body)
	}
}

func TestV1ListRepositoryTagsStateReadFailure(t *testing.T) {
	h, session, path, counting, _, stateRef := tagsWorld(t)
	counting.failRef = stateRef
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("state read failure = %d %v, want 503", status, body)
	}
	assertV1Error(t, body, "chain_unavailable", true)
}

func TestV1ListRepositoryTagsIgnoresStateUpdatedAt(t *testing.T) {
	h, session, path, counting, _, stateRef := tagsWorld(t)
	stateBody, err := counting.ObjectStore.Get(t.Context(), stateRef)
	if err != nil {
		t.Fatal(err)
	}
	var state spec.RepoStateDocument
	if err := json.Unmarshal(stateBody, &state); err != nil {
		t.Fatal(err)
	}
	state.UpdatedAt = "invalid"
	counting.replacement, err = json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	counting.replaceRef = stateRef
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusOK || body["repoUpdatedAt"] != "2026-12-17T11:00:00.000000123Z" {
		t.Fatalf("invalid state updatedAt = %d %v, want committed push time", status, body)
	}
	assertV1Schema(t, "TagPage", body)
}

func TestV1ListRepositoryTagsWithoutPush(t *testing.T) {
	h, session, path, _, _, _ := tagsWorld(t)
	if _, err := h.store.DB.ExecContext(t.Context(), `delete from feed_signer_operations where operation_id = 'tags-push'`); err != nil {
		t.Fatal(err)
	}
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusOK || body["repoUpdatedAt"] != nil || len(body["tags"].([]any)) != 3 {
		t.Fatalf("tags without committed push = %d %v", status, body)
	}
}
