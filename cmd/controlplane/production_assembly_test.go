package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/beeharness"
	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/controlplane"
	"github.com/uncloud-registry/registry/internal/policy"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/registryassembly"
	"github.com/uncloud-registry/registry/internal/registrychunk"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/spec"
	"github.com/uncloud-registry/registry/internal/staging"
)

const combinedAssemblyHost = "production-assembly.test"
const combinedAssemblySecret = "production-internal-secret-12345678"
const combinedTokenIssuer = "uncloud-registry/registry"
const combinedTokenKeyID = "combined-key-1"

// TestProductionAssemblyRoundTrip is the one production-assembly acceptance:
// the registry uses the internalHandler and every storage dependency returned
// by assembleProductionControlPlane.
func TestProductionAssemblyRoundTrip(t *testing.T) {
	ctx := context.Background()
	batchID := [32]byte{0x4a}
	ownerKey, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	owner := ethcrypto.PubkeyToAddress(ownerKey.PublicKey)
	bee := beeharness.New(beeharness.Options{BatchID: batchID, BatchOwner: owner})
	defer bee.Close()
	master, err := controlplane.NewFeedKeyCipher(map[int][]byte{1: bytes.Repeat([]byte{0x71}, 32)}, 1)
	if err != nil {
		t.Fatal(err)
	}
	secret := []byte(combinedAssemblySecret)
	cfg := testCfg(config.ModeProduction, config.TLSTermTrustedProxy)
	cfg.DBPath = filepath.Join(t.TempDir(), "controlplane.sqlite")
	cfg.DBLockRoot = filepath.Join(t.TempDir(), "locks")
	if err := os.MkdirAll(cfg.DBLockRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg.ChunkGateways = bee.URL()
	cfg.InternalAddr = "127.0.0.1:0"
	cfg.InternalSecretFile = filepath.Join(t.TempDir(), "secret")
	cfg.ChainID = 1337
	cfg.ChainName = "local"
	cfg.ChainRPCURL = "http://rpc.invalid"
	cfg.ChainBZZToken = common.HexToAddress("0x00000000000000000000000000000000000000b1")
	cfg.ChainPostageContract = common.HexToAddress("0x00000000000000000000000000000000000000b2")
	cfg.ChainExplorerURL = "http://explorer.invalid"
	cfg.ChainNativeSymbol = "ETH"
	cfg.ChainBlockTime = time.Second
	cfg.ChainQuoteTTL = time.Minute
	cfg.ChainReceiptTimeout = time.Second
	cfg.ChainGasMarginBPS = 1000
	if err := os.WriteFile(cfg.InternalSecretFile, secret, 0o600); err != nil {
		t.Fatal(err)
	}
	deps := defaultDeps()
	deps.loadMasterKey = func(string) (*controlplane.FeedKeyCipher, error) { return master, nil }
	deps.loadInternalSecret = func(string) ([]byte, error) { return append([]byte(nil), secret...), nil }
	deps.dependencyHTTPClient = func() *http.Client {
		return &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, context.Canceled })}
	}
	comps, err := assembleProductionControlPlane(cfg, deps)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = comps.service.Store.Close() })
	if comps.chunk == nil || comps.chunk.stamps == nil || comps.chunk.updater == nil || comps.chunk.signer == nil || comps.stampGate == nil || comps.reconciler == nil || comps.lifecycle == nil || comps.internalHandler == nil {
		t.Fatal("returned production graph is incomplete")
	}
	if comps.service.Stamps != comps.chunk.stamps || comps.service.Store.WriteGate != comps.stampGate {
		t.Fatal("stamper/write-gate graph is not shared")
	}

	user, err := comps.service.Store.CreateUser(ctx, "production-owner@example.test", "hash")
	if err != nil {
		t.Fatal(err)
	}
	batchHex := hex.EncodeToString(batchID[:])
	reg, err := comps.service.Store.CreateProvisionedRegistry(ctx, controlplane.Registry{Slug: "production-assembly", Host: combinedAssemblyHost, OwnerUserID: user.ID, FeedOwnerAddress: "0x" + hex.EncodeToString(owner.Bytes()), DefaultStampBatchID: batchHex}, master, ethcrypto.FromECDSA(ownerKey), []byte(`{"version":1,"defaultAccess":"deny","defaultRepo":{"pull":["user:alice"],"push":["user:alice"]},"repos":{}}`), []byte(`{"version":1,"defaultPolicy":{"batchID":"`+batchHex+`","allowPushFor":["user:alice"]},"repos":{}}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := comps.service.Store.MarkRegistryReady(ctx, reg.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := comps.service.Store.DB.Exec(`insert into stamp_batches (batch_id, registry_id, depth, bucket_depth, immutable, expires_at, created_at) values (?, ?, 20, 16, 1, ?, ?)`, batchID[:], reg.ID, time.Now().Add(24*time.Hour).UTC().Format(time.RFC3339), time.Now().UTC().Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	if _, err := comps.service.Publisher.PublishRawAuthPolicy(ctx, reg, spec.AuthPolicyDocument{Version: 1, DefaultAccess: "deny", Repos: map[string]spec.RepoAuthPolicyEntry{"app": {Pull: []string{"user:alice"}, Push: []string{"user:alice"}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := comps.service.Publisher.PublishRawStampPolicy(ctx, reg, spec.StampPolicyDocument{Version: 1, DefaultPolicy: spec.StampAccessPolicy{BatchID: batchHex, AllowPushFor: []string{"user:alice"}}, Repos: map[string]spec.StampAccessPolicy{}}); err != nil {
		t.Fatal(err)
	}

	internalHTTP := newIPv4TestServer(comps.internalHandler)
	defer internalHTTP.Close()
	productionChunk, err := registrychunk.NewBackend(cfg.ChunkGateways, registrychunk.ControlPlane{BaseURL: internalHTTP.URL, Secret: secret, HTTPClient: internalHTTP.Client()})
	if err != nil {
		t.Fatalf("production chunk backend: %v", err)
	}
	if productionChunk.Objects == nil {
		t.Fatal("production chunk backend returned nil objects")
	}
	key := newCombinedTokenKey(t)
	keyFile := filepath.Join(t.TempDir(), "keys.json")
	x := base64.RawURLEncoding.EncodeToString(key.pub)
	if err := os.WriteFile(keyFile, []byte(`{"keys":[{"kty":"OKP","crv":"Ed25519","kid":"`+combinedTokenKeyID+`","x":"`+x+`"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	keys, err := auth.LoadJWKSFromFile(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := auth.NewMultiServiceVerifier(keys, combinedTokenIssuer, []string{combinedAssemblyHost})
	if err != nil {
		t.Fatal(err)
	}
	stageBase, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(stageBase, 0o700); err != nil {
		t.Fatal(err)
	}
	stageRoot := filepath.Join(stageBase, "spool")
	if err := os.MkdirAll(stageRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	stage, err := staging.NewService(ctx, stageRoot, filepath.Join(stageBase, "staging.db"))
	if err != nil {
		t.Fatal(err)
	}
	stage.SetLimits(staging.Limits{MaxUploadBytes: 1 << 30, MaxRepositoryBytes: 2 << 30, MaxTotalStagingBytes: 4 << 30})
	t.Cleanup(func() { _ = stage.Close() })
	objects := productionChunk.Objects
	feeds := productionChunk.Feeds
	resolver := resolve.RegistryResolver{Registries: publish.ControlPlaneRegistryIdentityResolver{BaseURL: internalHTTP.URL, Secret: secret, HTTPClient: internalHTTP.Client()}, Docs: productionChunk.Docs, Feeds: feeds}
	identity, err := resolver.Registries.ResolveRegistry(ctx, combinedAssemblyHost)
	if err != nil {
		t.Fatalf("production identity resolution: %v", err)
	} else if identity.RegistryID != reg.ID {
		t.Fatalf("resolved registry ID = %d, want %d", identity.RegistryID, reg.ID)
	}
	if _, err := (policy.AuthPolicyResolver{Docs: productionChunk.Docs, Feeds: feeds}).Resolve(ctx, identity); err != nil {
		t.Fatalf("production auth policy resolution: %v", err)
	}
	if _, err := (policy.StampPolicyResolver{Docs: productionChunk.Docs, Feeds: feeds}).Resolve(ctx, identity); err != nil {
		t.Fatalf("production stamp policy resolution: %v", err)
	}
	assembled, err := registryassembly.Assemble(registryassembly.Config{Resolver: resolver, Objects: objects, Uploader: objects, PullAuthorizer: policy.PullAuthorizer{Policies: policy.AuthPolicyResolver{Docs: productionChunk.Docs, Feeds: feeds}}, PushAuthorizer: policy.PushAuthorizer{AuthPolicies: policy.AuthPolicyResolver{Docs: productionChunk.Docs, Feeds: feeds}, StampPolicies: policy.StampPolicyResolver{Docs: productionChunk.Docs, Feeds: feeds}}, Authenticator: registry.BearerAuthenticator{Tokens: verifier}, Staging: stage, Publisher: publish.Publisher{Builder: publish.DefaultBuilder{}, Objects: objects, Commits: &publish.ControlPlaneCommitter{BaseURL: internalHTTP.URL, Secret: secret, HTTPClient: internalHTTP.Client()}}, Preflight: &publish.ControlPlaneOperationBinder{BaseURL: internalHTTP.URL, Secret: secret, HTTPClient: internalHTTP.Client()}, AuthRealm: "http://auth.test/token", MaxUploadBytes: 1 << 30, SessionTTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	rh := assembled.Handler
	t.Cleanup(func() { _ = rh.Close() })
	if _, ok := rh.Publisher.Commits.(*publish.ControlPlaneCommitter); !ok {
		t.Fatalf("committer = %T", rh.Publisher.Commits)
	}
	if _, ok := rh.Preflight.(*publish.ControlPlaneOperationBinder); !ok {
		t.Fatalf("binder = %T", rh.Preflight)
	}
	if _, ok := rh.Resolver.Registries.(publish.ControlPlaneRegistryIdentityResolver); !ok {
		t.Fatalf("resolver = %T", rh.Resolver.Registries)
	}
	issuer, err := auth.NewRegistryTokenIssuer(key.priv, combinedTokenIssuer, combinedTokenKeyID)
	if err != nil {
		t.Fatal(err)
	}
	token, err := issuer.Issue(ctx, auth.RegistryTokenRequest{Subject: "user:alice", Service: combinedAssemblyHost, Repository: "app", Actions: []auth.Action{auth.ActionPush, auth.ActionPull}, TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	server := newIPv4TestServer(rh)
	defer server.Close()
	var baselineStamps int
	if err := comps.service.Store.DB.QueryRow(`select count(*) from stamp_items`).Scan(&baselineStamps); err != nil {
		t.Fatal(err)
	}
	blob := bytes.Repeat([]byte("production-assembly-blob-"), 300)
	digest := publish.ComputeDigest(blob)
	pushCombinedBlob(t, server.Client(), server.URL, token, blob, digest)
	pullCombined(t, server.Client(), server.URL, token, "/v2/app/blobs/"+digest, blob)
	manifest := []byte(`{"schemaVersion":2,"config":{"mediaType":"application/octet-stream","digest":"` + digest + `","size":` + strconv.Itoa(len(blob)) + `},"layers":[]}`)
	putCombinedManifest(t, server.Client(), server.URL, token, manifest)
	pullCombined(t, server.Client(), server.URL, token, "/v2/app/manifests/latest", manifest)
	requests := bee.Requests()
	var uploads int
	for _, request := range requests {
		switch {
		case request.Method == http.MethodPost && request.Path == "/chunks":
			uploads++
		case request.Method == http.MethodPost && strings.HasPrefix(request.Path, "/soc/") && strings.Count(request.Path, "/") == 3 && request.RawQuery != "":
			uploads++
		case request.Method == http.MethodGet && strings.HasPrefix(request.Path, "/chunks/") && len(strings.TrimPrefix(request.Path, "/chunks/")) == 64:
		default:
			t.Fatalf("non-canonical Bee route: %s %s?%s", request.Method, request.Path, request.RawQuery)
		}
		if request.Method == http.MethodPost && request.DeferredUpload != "false" {
			t.Fatalf("Bee upload was not direct: %s %s deferred=%q", request.Method, request.Path, request.DeferredUpload)
		}
	}
	if uploads == 0 {
		t.Fatal("production registry round trip made no canonical Bee uploads")
	}
	var bindings, stamps int
	if err := comps.service.Store.DB.QueryRow(`select count(*) from publication_bindings`).Scan(&bindings); err != nil {
		t.Fatal(err)
	}
	if bindings == 0 {
		t.Fatal("no durable operation binding")
	}
	if err := comps.service.Store.DB.QueryRow(`select count(*) from stamp_items`).Scan(&stamps); err != nil {
		t.Fatal(err)
	}
	if stamps <= baselineStamps {
		t.Fatalf("registry round trip did not reserve stamps: baseline=%d after=%d", baselineStamps, stamps)
	}
	var succeeded int
	if err := comps.service.Store.DB.QueryRow(`select count(*) from feed_signer_operations where state = 'succeeded'`).Scan(&succeeded); err != nil {
		t.Fatal(err)
	}
	if succeeded == 0 {
		t.Fatal("no successful internal feed operation")
	}
}

type combinedTokenKey struct {
	priv ed25519.PrivateKey
	pub  ed25519.PublicKey
}

func newCombinedTokenKey(t *testing.T) combinedTokenKey {
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	return combinedTokenKey{priv, pub}
}
func combinedReq(t *testing.T, c *http.Client, method, url, host, token string, body io.Reader) *http.Response {
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = host
	req.Header.Set("Authorization", "Bearer "+token)
	r, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func pushCombinedBlob(t *testing.T, c *http.Client, base, token string, body []byte, digest string) {
	r := combinedReq(t, c, http.MethodPost, base+"/v2/app/blobs/uploads/", combinedAssemblyHost, token, nil)
	if r.StatusCode < 200 || r.StatusCode >= 300 {
		data, _ := io.ReadAll(r.Body)
		r.Body.Close()
		t.Fatalf("blob create status=%d: %s", r.StatusCode, data)
	}
	loc := r.Header.Get("Location")
	r.Body.Close()
	r = combinedReq(t, c, http.MethodPatch, base+loc, combinedAssemblyHost, token, bytes.NewReader(body))
	if r.StatusCode < 200 || r.StatusCode >= 300 {
		t.Fatalf("blob append status=%d", r.StatusCode)
	}
	r.Body.Close()
	r = combinedReq(t, c, http.MethodPut, base+loc+"?digest="+digest, combinedAssemblyHost, token, nil)
	defer r.Body.Close()
	if r.StatusCode != http.StatusCreated {
		t.Fatalf("blob status=%d", r.StatusCode)
	}
}
func putCombinedManifest(t *testing.T, c *http.Client, base, token string, body []byte) {
	req, _ := http.NewRequest(http.MethodPut, base+"/v2/app/manifests/latest", bytes.NewReader(body))
	req.Host = combinedAssemblyHost
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
	r, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	if r.StatusCode != http.StatusCreated {
		data, _ := io.ReadAll(r.Body)
		t.Fatalf("manifest status=%d: %s", r.StatusCode, data)
	}
}
func pullCombined(t *testing.T, c *http.Client, base, token, path string, want []byte) {
	r := combinedReq(t, c, http.MethodGet, base+path, combinedAssemblyHost, token, nil)
	defer r.Body.Close()
	got, _ := io.ReadAll(r.Body)
	if r.StatusCode != http.StatusOK || !bytes.Equal(got, want) {
		t.Fatalf("pull status=%d body=%q", r.StatusCode, got)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func newIPv4TestServer(handler http.Handler) *httptest.Server {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	s := &httptest.Server{Listener: listener, Config: &http.Server{Handler: handler}}
	s.Start()
	return s
}
