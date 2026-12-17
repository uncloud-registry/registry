package controlplane

// This is the Phase 4 production-shaped smoke: the lifecycle owns a real
// SQLite store, the chunk path is the production HTTP chunk/SOC adapter, and
// the registry handler commits repository feeds through the real internal
// control-plane HTTP boundary. The transaction network and mailer are the
// only deliberately scripted dependencies.

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	incentivesabi "github.com/ethersphere/go-storage-incentives-abi/abi"
	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/beeharness"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/policy"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/staging"
	"github.com/uncloud-registry/registry/internal/stamper"
)

func TestPhase4LocalRoundTrip(t *testing.T) {
	ctx := context.Background()
	h := newLifecycleHarness(t)
	// This round trip deliberately uses a real file-backed database. The worker,
	// reconciler, and HTTP handlers are rebuilt over this same path below.
	store, err := OpenSQLite(t.TempDir() + "/phase4.sqlite")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	h.store = store
	h.service.Store = store
	h.exec.store = store
	h.worker.Store = store
	issuer, publicKeys := newTestRegistryPair(t)
	service := h.service
	service.RegistryTokens = issuer
	service.RegistryDomain = "phase4.test"
	service.ExternalURL = mustParseURL("https://phase4.test")
	service.FeedKeys = newTestFeedKeyCipher(t)
	service.Tokens = newTestSessionManager(t)
	service.LifecycleProvisioningAvailable = true
	ownerToken := publicJSONToken(t, service, http.MethodPost, "/api/users/register", map[string]string{"email": "owner@phase4.test", "password": "password123"})
	guestToken := publicJSONToken(t, service, http.MethodPost, "/api/users/register", map[string]string{"email": "guest@phase4.test", "password": "password123"})
	// Register and login are both exercised through the public HTTP boundary.
	ownerToken = publicJSONToken(t, service, http.MethodPost, "/api/auth/login", map[string]string{"email": "owner@phase4.test", "password": "password123"})
	_ = publicJSONToken(t, service, http.MethodPost, "/api/auth/login", map[string]string{"email": "guest@phase4.test", "password": "password123"})
	owner, err := store.FindUserByEmail(ctx, "owner@phase4.test")
	if err != nil {
		t.Fatal(err)
	}
	guest, err := store.FindUserByEmail(ctx, "guest@phase4.test")
	if err != nil {
		t.Fatal(err)
	}
	_ = ownerToken
	_ = guestToken
	// Keep the lifecycle's durable chain executor, but use this fixture's
	// service/key source and real publisher after the purchase is committed.
	h.store = store
	h.service = service
	h.ownerID = owner.ID
	h.exec.store = store
	h.exec.keys = service
	h.worker.Store = store
	h.worker.Executor = h.exec
	phase4Now := time.Now().UTC().Add(12 * time.Hour).Truncate(time.Second)
	h.worker.Now = func() time.Time { return phase4Now }
	h.quotes.quote.ValidUntil = phase4Now.Add(time.Hour)
	// The lifecycle read side uses the same bounded production chain client as
	// the HTTP quote endpoint.  The first scripted balance is deliberately too
	// small; the worker must persist awaiting_funds before the script is funded.
	chainClient, _, chainBalances := phase4ScriptedChain(t, common.Address{}, 20, chainpkg.BucketDepth)
	service.Funding = chainClient
	service.Postage = chainClient
	service.Quotes = NewChainQuoteSource(chainClient, testBZZToken, testPostageContract, time.Second, time.Minute, 1000)
	service.TopUpQuotes = service.Quotes.(TopUpQuoteSource)
	service.ChainExecutor = h.exec
	h.worker.Funding = chainClient
	h.worker.Quotes = service.Quotes
	service.BlockTime = time.Second
	public := NewHTTPServer(service, auth.SubjectResolver{Tokens: service.Tokens})
	createResp := callJSON(t, public, http.MethodPost, "/api/v1/registries", ownerToken, `{"slug":"phase4","host":"phase4.phase4.test","ensName":"phase4.eth","anonymousPull":false}`)
	var createBody struct {
		Registry struct {
			ID int64 `json:"id"`
		} `json:"registry"`
		Quote struct {
			Depth         int    `json:"depth"`
			TotalBZZ      string `json:"totalBzz"`
			NativeGasCost string `json:"nativeGasCost"`
		} `json:"quote"`
	}
	decodeJSONBody(t, createResp, &createBody)
	if createBody.Registry.ID == 0 {
		t.Fatal("registry create route returned no id")
	}
	// nativeGasCost = (approve ceil(50000*1.1) + createBatch fixed 400000)
	// * fee cap (2 * gasPrice 1) * 1.1 margin = 1001000.
	if createBody.Quote.Depth != 21 || createBody.Quote.TotalBZZ != "5435817984000" || createBody.Quote.NativeGasCost != "1001000" {
		t.Fatalf("create route did not return the scripted production quote: %+v", createBody.Quote)
	}
	createdReg, err := store.FindRegistryByID(ctx, createBody.Registry.ID)
	if err != nil {
		t.Fatal(err)
	}
	created := CreatedRegistry{Registry: createdReg}
	// The executor now verifies a real ABI-encoded BatchCreated receipt through
	// the production chain client. The RPC server is scripted and local; it is
	// only a deterministic transport, never a live-chain dependency.
	_, receiptLog, _ := phase4ScriptedChain(t, common.HexToAddress(created.Registry.FeedOwnerAddress), 21, chainpkg.BucketDepth)
	if _, err := chainClient.DecodeBatchCreated([]types.Log{receiptLog}, chainpkg.BatchCreatedExpectation{Owner: common.HexToAddress(created.Registry.FeedOwnerAddress), Depth: 21, BucketDepth: chainpkg.BucketDepth, Immutable: true}); err != nil {
		t.Fatalf("production BatchCreated decode: %v", err)
	}
	h.exec.batchCreated = chainClient
	h.network.receiptLogs = []types.Log{receiptLog}
	if err := h.worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	awaiting, err := store.FindRegistryByID(ctx, created.Registry.ID)
	if err != nil || awaiting.ProvisioningState != LifecycleStateAwaitingFunds {
		t.Fatalf("insufficient scripted funding state=%q err=%v", awaiting.ProvisioningState, err)
	}
	if err := chainBalances.set(big.NewInt(1_000_000_000_000_000), big.NewInt(1_000_000_000_000_000)); err != nil {
		t.Fatal(err)
	}
	h.worker.Now = func() time.Time { return phase4Now.Add(2 * time.Minute) }
	for i := 0; i < 2; i++ {
		if err := h.worker.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	reg, err := store.FindRegistryByID(ctx, created.Registry.ID)
	if err != nil || reg.ProvisioningState != LifecycleStatePublishing {
		rows, qerr := store.DB.Query(`select step,status,failure_reason from chain_operations where registry_id = ? order by id`, created.Registry.ID)
		if qerr != nil {
			t.Logf("chain operation query: %v", qerr)
		}
		defer func() {
			if rows != nil {
				rows.Close()
			}
		}()
		for rows != nil && rows.Next() {
			var step, status, last string
			_ = rows.Scan(&step, &status, &last)
			t.Logf("chain op step=%s status=%s error=%s", step, status, last)
		}
		reason := ""
		if reg.FailureReason != nil {
			reason = *reg.FailureReason
		}
		h.network.mu.Lock()
		t.Logf("network broadcasts=%d txlookups=%d receipts=%d logs=%d status=%v", h.network.broadcastCalls, h.network.transactionCalls, h.network.receiptCalls, len(h.network.receiptLogs), h.network.receiptStatus)
		h.network.mu.Unlock()
		t.Fatalf("purchase state = %q reason=%q, err=%v", reg.ProvisioningState, reason, err)
	}

	batch := mustBatchID(t, reg.DefaultStampBatchID)
	bee := beeharness.New(beeharness.Options{BatchID: batch, BatchOwner: common.HexToAddress(reg.FeedOwnerAddress)})
	defer bee.Close()
	chunks := chunkstore.NewGateways([]*chunkstore.Gateway{chunkstore.NewGateway(bee.URL(), nil)}, chunkstore.DefaultConfig())
	t.Cleanup(func() { _ = chunks.Close() })
	reader := &docstore.FeedReader{Store: chunks, LookupTimeout: time.Second}
	stamps := stamper.NewService(store.DB, stamper.Options{Keys: &FeedKeySource{Service: service}})
	objects := NewChunkObjectStore(store, chunks, stamps)
	updater := &ChunkRegistryFeedUpdater{Keys: service, Store: store, Chunks: chunks, Stamps: stamps, Reader: reader}
	bootstrap := &BootstrapFeedUpdater{Inner: updater, Store: store}
	service.Publisher = &Publisher{Documents: objects, Feeds: bootstrap, FeedsReader: reader}
	service.Stamps = stamps
	service.BatchOwnerCheck = StampBatchOwnerCheck(store)
	service.RepoIndex = &RepoIndexWriter{Documents: objects, Feeds: bootstrap, Resolve: reader, Heads: store, Reservations: store, NameClaims: store}

	reconciler, err := NewReconciler(store, objects, bootstrap, reader)
	if err != nil {
		t.Fatal(err)
	}
	reconciler.now = func() time.Time { return phase4Now.Add(2 * time.Hour) }
	// Fail the first durable publication before completion, then rebuild the
	// reconciler over the same file-backed DB and prove the pending jobs converge.
	bee.SetFault(beeharness.Fault{Method: http.MethodPost, PathPrefix: "/chunks", Status: http.StatusInternalServerError})
	for i := 0; i < 3; i++ {
		if err := reconciler.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if !beeSawFailure(bee, http.MethodPost, "/chunks") {
		t.Fatal("object PUT fault was not observed before completion")
	}
	bee.ClearFault()
	reconciler, err = NewReconciler(store, objects, bootstrap, reader)
	if err != nil {
		t.Fatal(err)
	}
	reconciler.now = func() time.Time { return phase4Now.Add(6 * time.Hour) }
	for i := 0; i < 8; i++ {
		if err := reconciler.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	reg, err = store.FindRegistryByID(ctx, reg.ID)
	if err != nil || reg.ProvisioningState != LifecycleStateReady {
		jobs, _ := store.listJobsForRegistry(ctx, reg.ID)
		for _, j := range jobs {
			t.Logf("publication job kind=%s state=%s attempts=%d next=%v error=%s", j.Kind, j.State, j.Attempts, j.NextAttempt, j.LastError)
		}
		t.Fatalf("ready state = %q, err=%v", reg.ProvisioningState, err)
	}
	if h.txs.approveCalls != 1 || h.txs.createCalls != 1 {
		t.Fatalf("purchase transaction counts approve=%d create=%d, want one each", h.txs.approveCalls, h.txs.createCalls)
	}

	docs := &docstore.Files{Getter: chunks, NewPutter: objects.newPutter}

	identity := resolve.RegistryIdentity{Host: reg.Host, Owner: reg.FeedOwnerAddress, RegistryID: reg.ID}
	verifier := auth.NewRegistryTokenVerifier(staticTestKeySet(publicKeys), auth.RegistryIssuer, reg.Host)
	resolver := resolve.RegistryResolver{Registries: resolve.StaticRegistryIdentityResolver{Hosts: map[string]resolve.RegistryIdentity{reg.Host: identity}}, Docs: docs, Feeds: reader}
	regHandler := registry.NewHandler(resolver, docs, docs,
		policy.PullAuthorizer{Policies: policy.AuthPolicyResolver{Docs: docs, Feeds: reader}},
		policy.PushAuthorizer{AuthPolicies: policy.AuthPolicyResolver{Docs: docs, Feeds: reader}, StampPolicies: policy.StampPolicyResolver{Docs: docs, Feeds: reader}},
		registry.BearerAuthenticator{Tokens: verifier}, staging.NewMemoryStore(),
		publish.Publisher{Builder: publish.DefaultBuilder{}, Objects: docs, Feeds: phase4FeedUpdater{registry: reg, inner: bootstrap, batch: reg.DefaultStampBatchID}}, nil, "https://phase4.test/token")
	regHandler.(*registry.Handler).Logger = slog.Default()
	registryURL := "http://registry.local"
	registryClient := &http.Client{Transport: localHandlerTransport{handler: regHandler}}

	callJSON(t, public, http.MethodPost, "/api/v1/registries/"+strconv.FormatInt(reg.ID, 10)+"/repos", ownerToken, `{"name":"app","mode":"management"}`)
	token, err := service.IssueRegistryToken(ctx, reg.Host, "repository:app:push,pull", "owner@phase4.test", "password123")
	if err != nil {
		t.Fatal(err)
	}
	blob := bytes.Repeat([]byte("phase4-blob-"), 900)
	digest := publish.ComputeDigest(blob)
	pushBlob(t, registryClient, registryURL, reg.Host, token, blob, digest)
	pull(t, registryClient, registryURL, reg.Host, token, "/v2/app/blobs/"+digest, blob)
	manifest := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/octet-stream","digest":"` + digest + `","size":` + strconv.Itoa(len(blob)) + `},"layers":[]}`)
	manifestDigest := publish.ComputeDigest(manifest)
	putManifest(t, registryClient, registryURL, reg.Host, token, manifest)
	pull(t, registryClient, registryURL, reg.Host, token, "/v2/app/manifests/"+manifestDigest, manifest)
	service.Mailer = phase4FailMailer{}
	smtpFailure := callJSON(t, public, http.MethodPost, "/api/v1/registries/"+strconv.FormatInt(reg.ID, 10)+"/invites", ownerToken, `{"email":"smtp-failure@phase4.test","role":"reader"}`)
	var failedInvite struct {
		ID       int64  `json:"id"`
		Delivery string `json:"delivery"`
	}
	decodeJSONBody(t, smtpFailure, &failedInvite)
	if failedInvite.ID == 0 || failedInvite.Delivery != "failed" {
		t.Fatalf("SMTP failure was not persisted: %+v", failedInvite)
	}
	service.Mailer = nil

	inviteResp := callJSON(t, public, http.MethodPost, "/api/v1/registries/"+strconv.FormatInt(reg.ID, 10)+"/invites", ownerToken, `{"email":"guest@phase4.test","role":"writer"}`)
	var inviteBody struct {
		ID        int64   `json:"id"`
		ManualURL *string `json:"manual_url"`
	}
	decodeJSONBody(t, inviteResp, &inviteBody)
	if inviteBody.ID == 0 || inviteBody.ManualURL == nil {
		t.Fatal("invite route did not return durable manual invite")
	}
	inviteToken := inviteTokenFromURL(t, *inviteBody.ManualURL)
	callJSON(t, public, http.MethodPost, "/api/v1/invites/accept", guestToken, `{"token":"`+inviteToken+`"}`)
	membersResp := callJSON(t, public, http.MethodGet, "/api/v1/registries/"+strconv.FormatInt(reg.ID, 10)+"/members", ownerToken, "")
	var members struct {
		Members []struct {
			ID, UserID int64
			Role       string `json:"role"`
		} `json:"members"`
	}
	decodeJSONBody(t, membersResp, &members)
	var guestMember int64
	for _, m := range members.Members {
		if m.UserID == guest.ID {
			guestMember = m.ID
		}
	}
	if guestMember == 0 {
		t.Fatal("guest membership missing after HTTP invite acceptance")
	}
	for i := 0; i < 8; i++ {
		if err := reconciler.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	guestRegistryToken, err := service.IssueRegistryToken(ctx, reg.Host, "repository:app:push,pull", "guest@phase4.test", "password123")
	if err != nil {
		t.Fatal(err)
	}
	guestBlob := bytes.Repeat([]byte("guest-writer-"), 40)
	guestDigest := publish.ComputeDigest(guestBlob)
	if status := pushBlobStatus(t, registryClient, registryURL, reg.Host, guestRegistryToken, guestBlob, guestDigest); status != http.StatusCreated {
		t.Fatalf("guest writer status=%d", status)
	}
	callJSON(t, public, http.MethodPatch, "/api/v1/registries/"+strconv.FormatInt(reg.ID, 10)+"/members/"+strconv.FormatInt(guestMember, 10), ownerToken, `{"role":"reader"}`)
	// Role policy republish is also forced through a failed SOC write and a
	// reconstructed reconciler, rather than being assumed complete after the
	// service mutation.
	bee.SetFault(beeharness.Fault{Method: http.MethodPost, PathPrefix: "/soc", Status: http.StatusInternalServerError})
	if err := reconciler.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if !beeSawFailure(bee, http.MethodPost, "/soc/") {
		t.Fatal("policy republish fault was not observed")
	}
	bee.ClearFault()
	reconciler, err = NewReconciler(store, objects, bootstrap, reader)
	if err != nil {
		t.Fatal(err)
	}
	reconciler.now = func() time.Time { return phase4Now.Add(8 * time.Hour) }
	for i := 0; i < 3; i++ {
		if err := reconciler.RunOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if status := pushBlobStatus(t, registryClient, registryURL, reg.Host, guestRegistryToken, guestBlob, guestDigest); status == http.StatusCreated {
		t.Fatal("demoted guest retained writer access")
	}
	pull(t, registryClient, registryURL, reg.Host, guestRegistryToken, "/v2/app/blobs/"+digest, blob)
	if inviteBody.ID == 0 {
		t.Fatal("invite was not durable")
	}

	beforeTopUp := h.txs.topUpCalls
	batchBefore, found, err := store.FindRegistryStampBatch(ctx, reg.ID, mustBatchID(t, reg.DefaultStampBatchID))
	if err != nil || !found {
		t.Fatalf("batch projection before top-up: found=%v err=%v", found, err)
	}
	// Keep the production chain quote/funding readers in place for top-up too;
	// this exercises the same RPC economics, gas and balance paths after the
	// lifecycle restart rather than switching back to a test pricing object.
	service.ChainExecutor = h.exec
	topUpResp := callJSON(t, public, http.MethodPost, "/api/v1/registries/"+strconv.FormatInt(reg.ID, 10)+"/stamps/"+reg.DefaultStampBatchID+"/topup", ownerToken, `{"days":30}`)
	if topUpResp.Code != http.StatusAccepted {
		t.Fatalf("top-up route status=%d", topUpResp.Code)
	}
	if h.txs.topUpCalls <= beforeTopUp {
		t.Fatal("top-up did not reach the production executor")
	}
	var topUpOp struct {
		ID    int64  `json:"id"`
		State string `json:"state"`
	}
	decodeJSONBody(t, topUpResp, &topUpOp)
	topUpStored, err := store.GetChainOperation(ctx, topUpOp.ID)
	if err != nil || topUpStored.Status != ChainOperationStatusConfirmed || len(topUpStored.RawTransaction) == 0 {
		t.Fatalf("top-up was not durably confirmed: op=%+v err=%v", topUpStored, err)
	}
	topUps := h.txs.topUpCalls
	replay := callJSON(t, public, http.MethodPost, "/api/v1/registries/"+strconv.FormatInt(reg.ID, 10)+"/stamps/"+reg.DefaultStampBatchID+"/topup", ownerToken, `{"days":30}`)
	var replayOp struct {
		ID int64 `json:"id"`
	}
	decodeJSONBody(t, replay, &replayOp)
	if replayOp.ID != topUpOp.ID {
		t.Fatalf("replayed top-up allocated operation %d, want %d", replayOp.ID, topUpOp.ID)
	}
	if h.txs.topUpCalls != topUps {
		t.Fatalf("replayed top-up allocated another transaction: %d -> %d", topUps, h.txs.topUpCalls)
	}
	batchAfter, found, err := store.FindRegistryStampBatch(ctx, reg.ID, mustBatchID(t, reg.DefaultStampBatchID))
	if err != nil || !found || batchAfter.ExpiresAt == nil || (batchBefore.ExpiresAt != nil && !batchAfter.ExpiresAt.After(*batchBefore.ExpiresAt)) {
		t.Fatalf("top-up did not change durable expiry projection: before=%+v after=%+v err=%v", batchBefore, batchAfter, err)
	}
	pull(t, registryClient, registryURL, reg.Host, token, "/v2/app/manifests/"+manifestDigest, manifest)
	pull(t, registryClient, registryURL, reg.Host, token, "/v2/app/blobs/"+digest, blob)

	for _, req := range bee.Requests() {
		valid := req.Method == http.MethodGet && strings.HasPrefix(req.Path, "/chunks/") && len(strings.TrimPrefix(req.Path, "/chunks/")) == 64
		valid = valid || (req.Method == http.MethodPost && req.Path == "/chunks")
		valid = valid || (req.Method == http.MethodPost && canonicalSOCPath(req.Path))
		if !valid {
			t.Fatalf("unexpected Bee request: %s %s", req.Method, req.Path)
		}
		if req.Method == http.MethodPost && req.DeferredUpload != "false" {
			t.Fatalf("Bee write %s %s carried deferred upload %q", req.Method, req.Path, req.DeferredUpload)
		}
	}
}

func bigInt(v int64) *big.Int { return big.NewInt(v) }

func mustBatchID(t *testing.T, s string) [32]byte {
	t.Helper()
	var out [32]byte
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(out) {
		t.Fatalf("batch id: %v", err)
	}
	copy(out[:], b)
	return out
}

func pushBlob(t *testing.T, client *http.Client, base, host, token string, body []byte, digest string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, base+"/v2/app/blobs/uploads/", nil)
	req.Host = host
	req.Header.Set("Authorization", "Bearer "+token)
	r, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	loc := r.Header.Get("Location")
	r.Body.Close()
	req, _ = http.NewRequest(http.MethodPatch, base+loc, bytes.NewReader(body))
	req.Host = host
	req.Header.Set("Authorization", "Bearer "+token)
	r, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	req, _ = http.NewRequest(http.MethodPut, base+loc+"?digest="+digest, nil)
	req.Host = host
	req.Header.Set("Authorization", "Bearer "+token)
	r, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	if r.StatusCode != http.StatusCreated {
		t.Fatalf("blob finalize status %d", r.StatusCode)
	}
}

func pushBlobStatus(t *testing.T, client *http.Client, base, host, token string, body []byte, digest string) int {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, base+"/v2/app/blobs/uploads/", nil)
	req.Host = host
	req.Header.Set("Authorization", "Bearer "+token)
	r, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	loc := r.Header.Get("Location")
	r.Body.Close()
	req, _ = http.NewRequest(http.MethodPatch, base+loc, bytes.NewReader(body))
	req.Host = host
	req.Header.Set("Authorization", "Bearer "+token)
	r, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	r.Body.Close()
	req, _ = http.NewRequest(http.MethodPut, base+loc+"?digest="+digest, nil)
	req.Host = host
	req.Header.Set("Authorization", "Bearer "+token)
	r, err = client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	status := r.StatusCode
	r.Body.Close()
	return status
}

func putManifest(t *testing.T, client *http.Client, base, host, token string, body []byte) {
	req, _ := http.NewRequest(http.MethodPut, base+"/v2/app/manifests/latest", bytes.NewReader(body))
	req.Host = host
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
	r, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	responseBody, _ := io.ReadAll(r.Body)
	r.Body.Close()
	if r.StatusCode != http.StatusCreated {
		t.Fatalf("manifest status %d: %s", r.StatusCode, responseBody)
	}
}

func pull(t *testing.T, client *http.Client, base, host, token, path string, want []byte) {
	req, _ := http.NewRequest(http.MethodGet, base+path, nil)
	req.Host = host
	req.Header.Set("Authorization", "Bearer "+token)
	r, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(r.Body)
	r.Body.Close()
	if r.StatusCode != http.StatusOK || !bytes.Equal(got, want) {
		t.Fatalf("pull status=%d body=%d", r.StatusCode, len(got))
	}
}

type phase4HTTPResponse struct {
	Code int
	Body []byte
}

type phase4FailMailer struct{}

func (phase4FailMailer) SendInvite(context.Context, InviteMail) error {
	return errors.New("scripted SMTP failure")
}

type phase4Postage struct{}

func (phase4Postage) Economics(context.Context) (chainpkg.Economics, error) {
	return chainpkg.Economics{LastPrice: 1, MinimumValidityBlocks: 1, BlockNumber: 11}, nil
}

func (phase4Postage) Batch(context.Context, [32]byte) (chainpkg.BatchState, error) {
	return chainpkg.BatchState{NormalisedBalance: bigInt(1000), LastUpdatedBlockNumber: bigInt(11)}, nil
}

func publicJSONToken(t *testing.T, service *Service, method, path string, body map[string]string) string {
	t.Helper()
	h := NewHTTPServer(service, auth.SubjectResolver{Tokens: service.Tokens})
	b, _ := json.Marshal(body)
	r := httptest.NewRequest(method, path, bytes.NewReader(b))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusCreated && w.Code != http.StatusOK {
		t.Fatalf("%s %s: status=%d body=%s", method, path, w.Code, w.Body.Bytes())
	}
	var out struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || out.Token == "" {
		t.Fatalf("%s %s: missing session token: %s", method, path, w.Body.Bytes())
	}
	return out.Token
}

func callJSON(t *testing.T, h http.Handler, method, path, bearer, body string) phase4HTTPResponse {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	r := httptest.NewRequest(method, path, reader)
	if bearer != "" {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	if body != "" {
		r.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code >= 400 {
		t.Fatalf("%s %s: status=%d body=%s", method, path, w.Code, w.Body.Bytes())
	}
	return phase4HTTPResponse{Code: w.Code, Body: append([]byte(nil), w.Body.Bytes()...)}
}

func decodeJSONBody(t *testing.T, r phase4HTTPResponse, dst any) {
	t.Helper()
	if err := json.Unmarshal(r.Body, dst); err != nil {
		t.Fatalf("decode response: %v (%s)", err, r.Body)
	}
}

func inviteTokenFromURL(t *testing.T, raw string) string {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	token := u.Query().Get("token")
	if token == "" {
		t.Fatalf("manual invite URL has no token: %q", raw)
	}
	return token
}

func canonicalSOCPath(path string) bool {
	parts := strings.Split(strings.TrimPrefix(path, "/soc/"), "/")
	return strings.HasPrefix(path, "/soc/") && len(parts) == 2 && len(parts[0]) == 40 && len(parts[1]) == 64 && isLowerHex(parts[0]) && isLowerHex(parts[1])
}

func beeSawFailure(bee *beeharness.Server, method, prefix string) bool {
	for _, req := range bee.Requests() {
		if req.Method == method && strings.HasPrefix(req.Path, prefix) && req.Status >= http.StatusInternalServerError {
			return true
		}
	}
	return false
}

func isLowerHex(s string) bool {
	for i := range s {
		if !((s[i] >= '0' && s[i] <= '9') || (s[i] >= 'a' && s[i] <= 'f')) {
			return false
		}
	}
	return true
}

type phase4ScriptedBalances struct {
	mu          sync.Mutex
	bzz, native *big.Int
}

func (b *phase4ScriptedBalances) set(bzz, native *big.Int) error {
	if bzz == nil || native == nil || bzz.Sign() < 0 || native.Sign() < 0 {
		return errors.New("invalid scripted balance")
	}
	b.mu.Lock()
	b.bzz, b.native = new(big.Int).Set(bzz), new(big.Int).Set(native)
	b.mu.Unlock()
	return nil
}

func phase4ScriptedChain(t *testing.T, owner common.Address, depth, bucket uint8) (*chainpkg.Client, types.Log, *phase4ScriptedBalances) {
	t.Helper()
	parsed, err := abi.JSON(strings.NewReader(incentivesabi.TestnetPostageStampABI))
	if err != nil {
		t.Fatal(err)
	}
	batchID := testBatchID("phase4-production-event")
	event := parsed.Events["BatchCreated"]
	data, err := event.Inputs.NonIndexed().Pack(bigInt(1000), bigInt(1000), owner, depth, bucket, true)
	if err != nil {
		t.Fatal(err)
	}
	// The scripted network fills receipt block/tx binding fields exactly as a
	// JSON-RPC receipt would; leaving these zero lets that boundary be tested.
	log := types.Log{Address: testPostageContract, Topics: []common.Hash{event.ID, common.BytesToHash(batchID[:])}, Data: data}
	balances := &phase4ScriptedBalances{bzz: big.NewInt(1), native: big.NewInt(1)}
	rpcHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			JSONRPC string            `json:"jsonrpc"`
			ID      uint64            `json:"id"`
			Method  string            `json:"method"`
			Params  []json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad rpc", 400)
			return
		}
		result := "0x0"
		switch req.Method {
		case "eth_chainId":
			result = "0xaa36a7"
		case "eth_getBalance":
			balances.mu.Lock()
			result = "0x" + balances.native.Text(16)
			balances.mu.Unlock()
		case "eth_gasPrice":
			result = "0x1"
		case "eth_estimateGas":
			result = "0xc350"
		case "eth_call":
			// The production client identifies the postage method by selector.
			// Return ABI-shaped values for balanceOf, economics and batches.
			var p struct {
				Input string `json:"input"`
			}
			if len(req.Params) > 0 {
				_ = json.Unmarshal(req.Params[0], &p)
			}
			data := ""
			data = p.Input
			balances.mu.Lock()
			bzz := new(big.Int).Set(balances.bzz)
			balances.mu.Unlock()
			switch {
			case strings.HasPrefix(data, "0x70a08231"):
				result = "0x" + fmt.Sprintf("%064x", bzz)
			case strings.HasPrefix(data, "0x") && len(data) >= 10 && (strings.HasPrefix(data, "0x"+hex.EncodeToString(parsed.Methods["lastPrice"].ID)) || strings.HasPrefix(data, "0x"+hex.EncodeToString(parsed.Methods["minimumValidityBlocks"].ID))):
				result = "0x" + fmt.Sprintf("%064x", 1)
			case strings.HasPrefix(data, "0x"+hex.EncodeToString(parsed.Methods["paused"].ID)):
				result = "0x" + strings.Repeat("0", 64)
			case strings.HasPrefix(data, "0x"+hex.EncodeToString(parsed.Methods["batches"].ID)):
				result = "0x" + strings.Repeat("0", 64*6)
			}
		case "eth_blockNumber":
			result = "0xb"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
	})
	u, _ := url.Parse("http://chain.local/rpc")
	client, err := chainpkg.NewClientWithHTTPClient(chainpkg.Config{ChainID: testExecutorChainID, Name: "local", RPCURL: u, BZZToken: testBZZToken, PostageContract: testPostageContract, ExplorerURL: u, NativeSymbol: "ETH", BlockTime: time.Second, QuoteTTL: time.Minute, GasMarginBPS: 1000, ReceiptTimeout: time.Second}, &http.Client{Transport: localHandlerTransport{handler: rpcHandler}})
	if err != nil {
		t.Fatal(err)
	}
	if balances, err := client.Balances(context.Background(), owner); err != nil || balances.BZZ.Sign() != 1 {
		t.Fatalf("scripted chain balance: %v", err)
	}
	return client, log, balances
}

type localHandlerTransport struct{ handler http.Handler }

type phase4FeedUpdater struct {
	registry Registry
	inner    RegistryFeedUpdater
	batch    string
}

type phase4TopUpQuotes struct{}

func (phase4TopUpQuotes) QuoteTopUp(context.Context, common.Address, [32]byte, uint8, uint32) (TopUpPricing, error) {
	return TopUpPricing{AmountPerChunk: bigInt(10), TotalBZZ: bigInt(100), NativeGasCost: bigInt(7), LastPrice: bigInt(1), ApproveGas: 21000, TopUpGas: 50000, GasFeeCap: bigInt(2), GasTipCap: bigInt(1), ValidUntil: time.Now().Add(time.Hour)}, nil
}

func (p phase4FeedUpdater) UpdateFeed(ctx context.Context, feed, ref string) error {
	return p.inner.UpdateRegistryFeed(ctx, p.registry, feed, ref, p.batch, false)
}

func (t localHandlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if t.handler == nil {
		return nil, errors.New("local handler transport is not configured")
	}
	clone := r.Clone(r.Context())
	if clone.Body == nil {
		clone.Body = http.NoBody
	}
	if clone.URL == nil {
		clone.URL = &url.URL{Path: "/"}
	}
	rec := httptest.NewRecorder()
	t.handler.ServeHTTP(rec, clone)
	return rec.Result(), nil
}
