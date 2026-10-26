package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/spec"
)

// The seed gateway fixture is retained for read-only wiring because it tests
// pre-existing arbitrary objects/feeds without a stamp issuer; the production
// chunk/SOC write path is covered by internal/controlplane/phase4_integration_test.go.
//
// TestChunkHandlerPullsManifest is the end-to-end wiring check: a full
// chunk-mode handler serves GET /v2/<repo>/manifests/<tag> for a manifest
// seeded in the in-memory gateway, with no Bee node API in the path.
func TestChunkHandlerPullsManifest(t *testing.T) {
	signer, owner := newChunkSecpSigner(t)
	ownerStr := "0x" + hex.EncodeToString(owner.Bytes())
	f := newChunkGatewayFixture(t)

	manifestBody := []byte(`{"schemaVersion":2,"config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":20,"digest":"sha256:0000000000000000000000000000000000000000000000000000000000000001"},"layers":[]}`)
	manifestRef := seedObject(t, f.mem, manifestBody)
	manifestDigest := publish.ComputeDigest(manifestBody)
	// A multi-chunk blob the handler must stream and verify.
	blobBody := make([]byte, 3*4096+123)
	for i := range blobBody {
		blobBody[i] = byte(i*7 + i/251)
	}
	blobRef := seedObject(t, f.mem, blobBody)
	blobDigest := publish.ComputeDigest(blobBody)

	repoStateDoc := fmt.Sprintf(`{
		"version":1,
		"repo":"backend/api",
		"generation":5,
		"tags":{"latest":%q},
		"manifests":{%q:{"swarmRef":%q,"mediaType":"application/vnd.oci.image.manifest.v1+json","size":%d}},
		"blobs":{%q:{"swarmRef":%q,"mediaType":"application/octet-stream","size":%d}}
	}`, manifestDigest, manifestDigest, hex.EncodeToString(manifestRef.Bytes()), len(manifestBody),
		blobDigest, hex.EncodeToString(blobRef.Bytes()), len(blobBody))
	repoStateRef := seedObject(t, f.mem, []byte(repoStateDoc))
	seedFeed(t, f.mem, signer, owner, mustDecodeTopic(t, spec.RepoStateFeedRef(ownerStr, "backend/api")), repoStateRef)

	authPolicyDoc := []byte(`{
		"version":1,
		"defaultAccess":"deny",
		"repos":{"backend/api":{"pull":["anonymous","user:alice"],"push":["user:alice"]}}
	}`)
	authPolicyRef := seedObject(t, f.mem, authPolicyDoc)
	seedFeed(t, f.mem, signer, owner, mustDecodeTopic(t, spec.AuthPolicyFeedRef(ownerStr)), authPolicyRef)

	key := newConfigTestKey(t)
	t.Setenv("REGISTRY_BACKEND", "chunk")
	t.Setenv("CHUNKSTORE_GATEWAYS", f.srv.URL)
	t.Setenv("REGISTRY_OWNER_MAP", wiringHost+"="+ownerStr)
	t.Setenv("REGISTRY_ID_MAP", wiringHost+"=7")
	t.Setenv("CONTROLPLANE_URL", "http://127.0.0.1:1")
	t.Setenv("CONTROLPLANE_INTERNAL_SECRET_FILE", writeSecretFile(t))
	t.Setenv("REGISTRY_TOKEN_PUBLIC_KEYS_FILE", writeConfigJWKS(t, key))
	t.Setenv("REGISTRY_TOKEN_ISSUER", configIssuer)
	t.Setenv("REGISTRY_TOKEN_AUDIENCE", wiringHost)
	setupRegistryStagingEnv(t)

	h, err := buildChunkHandler()
	if err != nil {
		t.Fatalf("build chunk handler: %v", err)
	}
	hr, ok := h.(*registry.Handler)
	if !ok {
		t.Fatalf("unexpected handler type %T", h)
	}
	t.Cleanup(func() { _ = hr.Close() })

	if _, ok := hr.Resolver.Feeds.(*docstore.FeedReader); !ok {
		t.Fatalf("chunk mode must wire docstore.FeedReader as Resolver.Feeds, got %T", hr.Resolver.Feeds)
	}
	if _, ok := hr.Resolver.Docs.(*docstore.Files); !ok {
		t.Fatalf("chunk mode must wire docstore.Files as Resolver.Docs, got %T", hr.Resolver.Docs)
	}

	ctx := context.Background()
	issuer, err := auth.NewRegistryTokenIssuer(key.priv, configIssuer, configKeyID)
	if err != nil {
		t.Fatalf("test token issuer: %v", err)
	}
	raw, err := issuer.Issue(ctx, auth.RegistryTokenRequest{
		Subject:    "user:alice",
		Service:    wiringHost,
		Repository: "backend/api",
		Actions:    []auth.Action{auth.ActionPull},
		TTL:        time.Hour,
	})
	if err != nil {
		t.Fatalf("issue token: %v", err)
	}

	server := httptest.NewServer(hr)
	defer server.Close()
	req, err := http.NewRequest(http.MethodGet, server.URL+"/v2/backend/api/manifests/latest", nil)
	if err != nil {
		t.Fatalf("create request: %v", err)
	}
	req.Host = wiringHost
	req.Header.Set("Authorization", "Bearer "+raw)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("pull request: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("manifest pull = %d, want 200: %s", resp.StatusCode, body)
	}
	if !bytes.Equal(body, manifestBody) {
		t.Fatalf("manifest body = %q, want %q", body, manifestBody)
	}
	bresp := func(method string) (*http.Response, []byte) {
		req, err := http.NewRequest(method, server.URL+"/v2/backend/api/blobs/"+blobDigest, nil)
		if err != nil {
			t.Fatalf("create blob request: %v", err)
		}
		req.Host = wiringHost
		req.Header.Set("Authorization", "Bearer "+raw)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("blob request: %v", err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read blob body: %v", err)
		}
		return resp, b
	}
	if resp, b := bresp(http.MethodGet); resp.StatusCode != http.StatusOK || !bytes.Equal(b, blobBody) {
		t.Fatalf("blob pull = %d (%d bytes), want 200 and %d identical bytes", resp.StatusCode, len(b), len(blobBody))
	}
	if resp, _ := bresp(http.MethodHead); resp.StatusCode != http.StatusOK {
		t.Fatalf("blob HEAD = %d, want 200", resp.StatusCode)
	}
	if f.postCount() != 0 {
		t.Fatalf("gateway saw %d POSTs, want 0 on the read path", f.postCount())
	}
}

// mustDecodeTopic extracts the 64-hex topic from a canonical feed string.
func mustDecodeTopic(t *testing.T, feed string) []byte {
	t.Helper()
	i := len("feed://")
	slash := -1
	for j := i; j < len(feed); j++ {
		if feed[j] == '/' {
			slash = j
			break
		}
	}
	if slash < 0 {
		t.Fatalf("feed %q has no topic", feed)
	}
	raw, err := hex.DecodeString(feed[slash+1:])
	if err != nil {
		t.Fatalf("feed %q topic: %v", feed, err)
	}
	return raw
}
