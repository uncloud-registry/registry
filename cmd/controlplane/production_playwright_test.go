package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	incentivesabi "github.com/ethersphere/go-storage-incentives-abi/abi"
	"github.com/uncloud-registry/registry/internal/beeharness"
	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/controlplane"
	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/spec"
)

type productionInviteMailer struct {
	mu   sync.Mutex
	urls []string
}

func (m *productionInviteMailer) SendInvite(_ context.Context, mail controlplane.InviteMail) error {
	m.mu.Lock()
	m.urls = append(m.urls, mail.AcceptURL)
	m.mu.Unlock()
	return nil
}

type productionChainScript struct {
	mu          sync.Mutex
	bzz, native *big.Int
	txs         []*types.Transaction
	receipts    map[common.Hash]map[string]any
	owner       common.Address
	depth       uint8
	batchID     [32]byte
	postage     common.Address
	onBatch     func([32]byte, common.Address)
}

func newProductionChainScript(postage common.Address) *productionChainScript {
	return &productionChainScript{bzz: big.NewInt(1), native: big.NewInt(1), receipts: map[common.Hash]map[string]any{}, postage: postage}
}
func (s *productionChainScript) creditBZZ() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.bzz = new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)
}
func (s *productionChainScript) creditNative() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.native = new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)
}

func (s *productionChainScript) rpc(t *testing.T) http.Handler {
	parsed, err := abi.JSON(strings.NewReader(incentivesabi.TestnetPostageStampABI))
	if err != nil {
		t.Fatal(err)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q struct {
			JSONRPC string            `json:"jsonrpc"`
			ID      uint64            `json:"id"`
			Method  string            `json:"method"`
			Params  []json.RawMessage `json:"params"`
		}
		if json.NewDecoder(r.Body).Decode(&q) != nil {
			http.Error(w, "bad rpc", 400)
			return
		}
		s.mu.Lock()
		bzz, native := new(big.Int).Set(s.bzz), new(big.Int).Set(s.native)
		owner, depth := s.owner, s.depth
		s.mu.Unlock()
		var result any = "0x0"
		switch q.Method {
		case "eth_chainId":
			result = "0x539"
		case "eth_getBalance":
			result = "0x" + native.Text(16)
		case "eth_gasPrice":
			result = "0x1"
		case "eth_estimateGas":
			result = "0xc350"
		case "eth_blockNumber":
			result = "0xb"
		case "eth_call":
			var call struct {
				Input string `json:"input"`
			}
			if len(q.Params) > 0 {
				_ = json.Unmarshal(q.Params[0], &call)
			}
			switch {
			case strings.HasPrefix(call.Input, "0x70a08231"):
				result = "0x" + fmt.Sprintf("%064x", bzz)
			case strings.HasPrefix(call.Input, "0x"+hex.EncodeToString(parsed.Methods["lastPrice"].ID)):
				result = "0x" + fmt.Sprintf("%064x", 1)
			case strings.HasPrefix(call.Input, "0x"+hex.EncodeToString(parsed.Methods["minimumValidityBlocks"].ID)):
				result = "0x" + fmt.Sprintf("%064x", 1)
			case strings.HasPrefix(call.Input, "0x"+hex.EncodeToString(parsed.Methods["paused"].ID)):
				result = "0x" + strings.Repeat("0", 64)
			case strings.HasPrefix(call.Input, "0x"+hex.EncodeToString(parsed.Methods["batches"].ID)):
				result = "0x" +
					fmt.Sprintf("%064x", owner.Bytes()) +
					fmt.Sprintf("%064x", depth) +
					fmt.Sprintf("%064x", chainpkg.BucketDepth) +
					fmt.Sprintf("%064x", 1) +
					fmt.Sprintf("%064x", 1_000_000) +
					fmt.Sprintf("%064x", 1)
			}
		case "eth_sendRawTransaction":
			var raw string
			if len(q.Params) > 0 {
				_ = json.Unmarshal(q.Params[0], &raw)
			}
			bytes, e := hex.DecodeString(strings.TrimPrefix(raw, "0x"))
			if e != nil {
				http.Error(w, "bad tx", 400)
				return
			}
			var tx types.Transaction
			if e = tx.UnmarshalBinary(bytes); e != nil {
				http.Error(w, "bad tx", 400)
				return
			}
			var onBatch func([32]byte, common.Address)
			var batchID [32]byte
			var batchOwner common.Address
			s.mu.Lock()
			s.txs = append(s.txs, &tx)
			if tx.To() != nil && *tx.To() == s.postage && len(tx.Data()) >= 4 && string(tx.Data()[:4]) == string(parsed.Methods["createBatch"].ID) {
				vals, _ := parsed.Methods["createBatch"].Inputs.Unpack(tx.Data()[4:])
				if len(vals) == 6 {
					s.owner, _ = vals[0].(common.Address)
					s.depth, _ = vals[2].(uint8)
					s.batchID, _ = vals[4].([32]byte)
				}
				onBatch = s.onBatch
				batchID, batchOwner = s.batchID, s.owner
				ev := parsed.Events["BatchCreated"]
				data, _ := ev.Inputs.NonIndexed().Pack(big.NewInt(1000), big.NewInt(1000), s.owner, s.depth, chainpkg.BucketDepth, true)
				log := map[string]any{"address": s.postage.Hex(), "topics": []string{ev.ID.Hex(), common.BytesToHash(s.batchID[:]).Hex()}, "data": "0x" + hex.EncodeToString(data), "blockNumber": "0xb", "transactionHash": tx.Hash().Hex(), "transactionIndex": "0x0", "blockHash": common.Hash{}.Hex(), "logIndex": "0x0", "removed": false}
				s.receipts[tx.Hash()] = map[string]any{"transactionHash": tx.Hash().Hex(), "blockNumber": "0xb", "status": "0x1", "logs": []any{log}}
			} else {
				s.receipts[tx.Hash()] = map[string]any{"transactionHash": tx.Hash().Hex(), "blockNumber": "0xb", "status": "0x1", "logs": []any{}}
			}
			s.mu.Unlock()
			if onBatch != nil {
				onBatch(batchID, batchOwner)
			}
			result = tx.Hash().Hex()
		case "eth_getTransactionReceipt":
			var h common.Hash
			if len(q.Params) > 0 {
				_ = json.Unmarshal(q.Params[0], &h)
			}
			s.mu.Lock()
			result = s.receipts[h]
			s.mu.Unlock()
		case "eth_getTransactionByHash":
			result = nil
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": q.ID, "result": result})
	})
}

type productionBridge struct {
	chain  *productionChainScript
	mailer *productionInviteMailer
	token  common.Address
	step   int
	funded common.Address
	mu     sync.Mutex
}

type productionHTTPRecord struct {
	mu     sync.Mutex
	events []string
	fails  []string
}

func (r *productionHTTPRecord) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.events = append(r.events, req.Method+" "+req.URL.RequestURI())
		r.mu.Unlock()
		rec := httptest.NewRecorder()
		next.ServeHTTP(rec, req)
		expectedAnonymousSession := req.Method == http.MethodGet && req.URL.Path == "/api/v1/session" && rec.Code == http.StatusUnauthorized
		// A request the browser aborted (navigation, unmount) fails with a
		// cancelled context; nobody receives that response.
		clientGone := req.Context().Err() != nil
		if strings.HasPrefix(req.URL.Path, "/api/") && rec.Code >= 400 && !expectedAnonymousSession && !clientGone {
			r.mu.Lock()
			r.fails = append(r.fails, req.Method+" "+req.URL.Path)
			r.mu.Unlock()
		}
		for k, values := range rec.Header() {
			for _, value := range values {
				w.Header().Add(k, value)
			}
		}
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	})
}

func (b *productionBridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	if r.URL.Path == "/wallet/transaction" && r.Method == http.MethodPost {
		var tx struct {
			To    string  `json:"to"`
			Value string  `json:"value"`
			Data  *string `json:"data"`
		}
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		if decoder.Decode(&tx) != nil || decoder.Decode(&struct{}{}) != io.EOF {
			http.Error(w, "bad", 400)
			return
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		if err := b.validateWalletStep(tx.To, tx.Value, tx.Data); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.URL.Path == "/mailer/invite" && r.Method == http.MethodGet {
		b.mailer.mu.Lock()
		defer b.mailer.mu.Unlock()
		if len(b.mailer.urls) == 0 {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"accept_url": b.mailer.urls[len(b.mailer.urls)-1]})
		return
	}
	http.NotFound(w, r)
}

func (b *productionBridge) validateWalletStep(to, value string, data *string) error {
	if b.step >= 4 {
		return errors.New("unexpected extra wallet transaction")
	}
	// Native amounts follow the server quote (gas budgets and fee-cap rules), so
	// they are only required to be positive here; the browser spec asserts each
	// equals the quote's nativeGasCost.
	if b.step == 0 || b.step == 2 {
		if !strings.EqualFold(value, "0x0") {
			return fmt.Errorf("wallet transaction %d has unexpected value", b.step)
		}
	} else if v, ok := new(big.Int).SetString(strings.TrimPrefix(strings.ToLower(value), "0x"), 16); !ok || !strings.HasPrefix(strings.ToLower(value), "0x") || v.Sign() <= 0 {
		return fmt.Errorf("wallet transaction %d has unexpected value", b.step)
	}
	switch b.step {
	case 0, 2:
		if !strings.EqualFold(to, b.token.Hex()) || data == nil {
			return errors.New("invalid ERC-20 transfer destination or data")
		}
		raw, err := hex.DecodeString(strings.TrimPrefix(*data, "0x"))
		if err != nil || !strings.HasPrefix(*data, "0x") || len(raw) != 68 || !strings.EqualFold(hex.EncodeToString(raw[:4]), "a9059cbb") {
			return errors.New("invalid ERC-20 transfer")
		}
		recipient := common.BytesToAddress(raw[16:36])
		amount := new(big.Int).SetBytes(raw[36:68])
		want := map[int]string{0: "5435817984000", 2: "2592000"}[b.step]
		if amount.String() != want || (b.step == 2 && recipient != b.funded) {
			return errors.New("invalid ERC-20 transfer recipient or amount")
		}
		if b.step == 0 {
			b.funded = recipient
		}
		b.chain.creditBZZ()
	case 1, 3:
		if !strings.EqualFold(to, b.funded.Hex()) || data != nil {
			return errors.New("invalid native funding transaction")
		}
		b.chain.creditNative()
	}
	b.step++
	return nil
}

func TestProductionBridgeRejectsInvalidAndExtraWalletTransactions(t *testing.T) {
	token := common.HexToAddress("0x00000000000000000000000000000000000000b1")
	funded := common.HexToAddress("0x1234567890abcdef1234567890abcdef12345678")
	chain := newProductionChainScript(common.Address{})
	bridge := &productionBridge{chain: chain, token: token}
	if err := bridge.validateWalletStep(funded.Hex(), "0x1adb0", nil); err == nil || bridge.step != 0 {
		t.Fatalf("out-of-order native transfer err=%v step=%d", err, bridge.step)
	}
	transfer := func(amount int64) *string {
		data := "0xa9059cbb" + hex.EncodeToString(common.LeftPadBytes(funded.Bytes(), 32)) + hex.EncodeToString(common.LeftPadBytes(big.NewInt(amount).Bytes(), 32))
		return &data
	}
	valid := []struct {
		to, value string
		data      *string
	}{
		{token.Hex(), "0x0", transfer(5_435_817_984_000)},
		{funded.Hex(), "0x1adb0", nil},
		{token.Hex(), "0x0", transfer(2_592_000)},
		{funded.Hex(), "0x1adb0", nil},
	}
	for i, tx := range valid {
		if err := bridge.validateWalletStep(tx.to, tx.value, tx.data); err != nil {
			t.Fatalf("valid wallet transaction %d: %v", i, err)
		}
	}
	if err := bridge.validateWalletStep(funded.Hex(), "0x1adb0", nil); err == nil {
		t.Fatal("extra wallet transaction was accepted")
	}
}

func TestProductionPlaywrightFullJourney(t *testing.T) {
	if os.Getenv("RUN_PRODUCTION_PLAYWRIGHT") != "1" {
		t.Skip("set RUN_PRODUCTION_PLAYWRIGHT=1 to run the production browser gate")
	}
	root := t.TempDir()
	publicListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer publicListener.Close()
	publicURL, _ := url.Parse("https://" + publicListener.Addr().String())
	bee := beeharness.New(beeharness.Options{BatchID: [32]byte{0x71}, BatchOwner: common.HexToAddress("0x1234567890abcdef1234567890abcdef12345678")})
	defer bee.Close()
	postage := common.HexToAddress("0x00000000000000000000000000000000000000b2")
	chain := newProductionChainScript(postage)
	chain.onBatch = bee.SetBatch
	chainSrv := httptest.NewServer(chain.rpc(t))
	defer chainSrv.Close()
	bridge := &productionBridge{chain: chain, mailer: &productionInviteMailer{}, token: common.HexToAddress("0x00000000000000000000000000000000000000b1")}
	bridgeSrv := httptest.NewServer(bridge)
	defer bridgeSrv.Close()
	cfg := testCfg(config.ModeProduction, config.TLSTermTrustedProxy)
	cfg.DBPath = filepath.Join(root, "production-playwright.sqlite")
	cfg.DBLockRoot = filepath.Join(root, "locks")
	if err := os.MkdirAll(cfg.DBLockRoot, 0700); err != nil {
		t.Fatal(err)
	}
	cfg.ExternalURL = publicURL
	cfg.ChunkGateways = bee.URL()
	cfg.ChainRPCURL = chainSrv.URL
	cfg.ChainPublicRPCURL = chainSrv.URL
	cfg.ChainID = 1337
	cfg.ChainName = "local"
	cfg.ChainBZZToken = common.HexToAddress("0x00000000000000000000000000000000000000b1")
	cfg.ChainPostageContract = postage
	cfg.ChainExplorerURL = chainSrv.URL
	cfg.ChainNativeSymbol = "ETH"
	cfg.ChainBlockTime = time.Second
	cfg.ChainQuoteTTL = time.Minute
	cfg.ChainReceiptTimeout = time.Second
	cfg.ChainGasMarginBPS = 1000
	internalListener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer internalListener.Close()
	cfg.InternalAddr = internalListener.Addr().String()
	cfg.InternalSecretFile = filepath.Join(root, "internal.secret")
	if err := os.WriteFile(cfg.InternalSecretFile, []byte("production-playwright-internal-secret-123456789"), 0600); err != nil {
		t.Fatal(err)
	}
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.dependencyHTTPClient = func() *http.Client { return &http.Client{Transport: localOnlyTransport{}} }
	comps, err := assembleProductionControlPlane(cfg, deps)
	if err != nil {
		t.Fatalf("assemble production control plane: %v", err)
	}
	comps.service.Mailer = bridge.mailer
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	errCh := make(chan error, 3)
	start := func(fn func(context.Context) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(ctx); err != nil && !errors.Is(err, context.Canceled) {
				errCh <- err
			}
		}()
	}
	if comps.stamperRuntime != nil {
		if err := comps.stamperRuntime.Start(ctx); err != nil {
			t.Fatal(err)
		}
		start(comps.stamperRuntime.Run)
	}
	if comps.lifecycle == nil || comps.reconciler == nil {
		t.Fatal("production lifecycle graph is incomplete")
	}
	start(comps.lifecycle.Run)
	start(comps.reconciler.Run)
	go func() { _ = http.Serve(internalListener, comps.internalHandler) }()
	recorder := &productionHTTPRecord{}
	server := &httptest.Server{Listener: publicListener, Config: &http.Server{Handler: recorder.wrap(comps.handler)}}
	server.StartTLS()
	defer func() { cancel(); wg.Wait(); server.Close(); _ = comps.service.Store.Close() }()
	_, thisFile, _, _ := runtime.Caller(0)
	dashboardDir := filepath.Join(filepath.Dir(thisFile), "..", "..", "dashboard")
	cmd := exec.Command("npm", "exec", "playwright", "test", "--", "--config", "playwright.production.config.ts")
	cmd.Dir = dashboardDir
	cmd.Env = append(os.Environ(), "PRODUCTION_E2E_BASE_URL="+server.URL, "PRODUCTION_TEST_BRIDGE_URL="+bridgeSrv.URL)
	if out, err := cmd.CombinedOutput(); err != nil {
		recorder.mu.Lock()
		t.Logf("control-plane failures: %v", recorder.fails)
		recorder.mu.Unlock()
		rows, queryErr := comps.service.Store.DB.QueryContext(ctx, `select id, provisioning_state, coalesce(failure_reason, '') from registries order by id`)
		if queryErr == nil {
			defer rows.Close()
			for rows.Next() {
				var id int64
				var state, reason string
				_ = rows.Scan(&id, &state, &reason)
				t.Logf("registry id=%d state=%s failure=%q", id, state, reason)
			}
		}
		opRows, opErr := comps.service.Store.DB.QueryContext(ctx, `select step, status, coalesce(failure_reason, '') from chain_operations order by id`)
		if opErr == nil {
			defer opRows.Close()
			for opRows.Next() {
				var step, status, reason string
				_ = opRows.Scan(&step, &status, &reason)
				t.Logf("chain operation step=%s status=%s failure=%q", step, status, reason)
			}
		}
		select {
		case workerErr := <-errCh:
			t.Fatalf("production Playwright journey failed: %v; worker failed: %v\n%s", err, workerErr, out)
		default:
			t.Fatalf("production Playwright journey failed: %v\n%s", err, out)
		}
	}
	recorder.mu.Lock()
	apiFailures := append([]string(nil), recorder.fails...)
	events := append([]string(nil), recorder.events...)
	recorder.mu.Unlock()
	if len(apiFailures) != 0 {
		t.Fatalf("unexpected control-plane failures: %v", apiFailures)
	}
	bridge.mu.Lock()
	walletSteps := bridge.step
	bridge.mu.Unlock()
	if walletSteps != 4 {
		t.Fatalf("accepted wallet transactions=%d, want exact four-step flow", walletSteps)
	}
	assertHTTPSequence(t, events, []string{"POST /api/users/register", "POST /api/auth/login", "POST /api/v1/registries", "POST /api/v1/registries/1/repos", "POST /api/v1/registries/1/invites"})
	chain.mu.Lock()
	txs := append([]*types.Transaction(nil), chain.txs...)
	chain.mu.Unlock()
	if len(txs) != 4 {
		t.Fatalf("chain transactions=%d, want exact approve/create/approve/topup sequence", len(txs))
	}
	if *txs[0].To() != cfg.ChainBZZToken || *txs[1].To() != cfg.ChainPostageContract || *txs[2].To() != cfg.ChainBZZToken || *txs[3].To() != cfg.ChainPostageContract {
		t.Fatalf("chain transaction targets are not approve/create/approve/topup: %s, %s, %s, %s", txs[0].To(), txs[1].To(), txs[2].To(), txs[3].To())
	}
	if !strings.EqualFold(hex.EncodeToString(txs[0].Data()[:4]), hex.EncodeToString(txs[2].Data()[:4])) || strings.EqualFold(hex.EncodeToString(txs[1].Data()[:4]), hex.EncodeToString(txs[3].Data()[:4])) {
		t.Fatalf("chain calldata does not preserve approve/create/approve/topup order")
	}
	bridge.mailer.mu.Lock()
	deliveryCount := len(bridge.mailer.urls)
	bridge.mailer.mu.Unlock()
	if deliveryCount != 1 {
		t.Fatalf("invite delivery count=%d, want 1", deliveryCount)
	}
	var registryID int64
	if err := comps.service.Store.DB.QueryRowContext(ctx, `select id from registries where slug = ?`, "production-journey").Scan(&registryID); err != nil {
		t.Fatal(err)
	}
	reg, err := comps.service.Store.FindRegistryByID(ctx, registryID)
	if err != nil {
		t.Fatal(err)
	}
	if reg.ProvisioningState != "ready" {
		t.Fatalf("final lifecycle=%q, want ready", reg.ProvisioningState)
	}
	if !reg.AnonymousPull {
		t.Fatal("durable registry settings did not persist anonymous pull")
	}
	members, err := comps.service.Store.ListMembershipsForRegistry(ctx, reg.ID)
	if err != nil {
		t.Fatal(err)
	}
	role := ""
	for _, m := range members {
		if m.Email == "invitee@example.test" {
			role = m.Role
		}
	}
	if role != "reader" {
		t.Fatalf("invitee durable role=%q, want reader", role)
	}
	var policyPending int
	if err := comps.service.Store.DB.QueryRowContext(ctx, `select policy_pending from registries where id = ?`, reg.ID).Scan(&policyPending); err != nil {
		t.Fatal(err)
	}
	if policyPending != 0 {
		t.Fatalf("registry policy_pending=%d, want cleared", policyPending)
	}
	for _, kind := range []string{controlplane.PublicationKindAuth, controlplane.PublicationKindStamp} {
		var state, objectRef, feedRef string
		if err := comps.service.Store.DB.QueryRowContext(ctx, `select state, object_ref, feed_ref from registry_publication_jobs where registry_id = ? and kind = ?`, reg.ID, kind).Scan(&state, &objectRef, &feedRef); err != nil {
			t.Fatalf("read %s publication job: %v", kind, err)
		}
		if state != controlplane.PublicationStateSucceeded || objectRef == "" || feedRef == "" {
			t.Fatalf("%s publication job state=%q object=%q feed=%q, want verified succeeded job", kind, state, objectRef, feedRef)
		}
	}
	members, err = comps.service.Store.ListMembershipsForRegistry(ctx, reg.ID)
	var inviteeID int64
	for _, member := range members {
		if member.Email == "invitee@example.test" {
			inviteeID = member.UserID
		}
	}
	if inviteeID == 0 {
		t.Fatal("invitee membership has no user id")
	}
	authRef, err := comps.service.Publisher.FeedsReader.ResolveFeed(ctx, spec.AuthPolicyFeedRef(reg.FeedOwnerAddress))
	if err != nil {
		t.Fatalf("resolve published auth policy: %v", err)
	}
	authBytes, err := comps.service.Publisher.Documents.Get(ctx, authRef)
	if err != nil {
		t.Fatalf("read published auth policy: %v", err)
	}
	authDoc, err := spec.DecodeAuthPolicyDocument(authBytes)
	if err != nil {
		t.Fatalf("decode published auth policy: %v", err)
	}
	entry := authDoc.DefaultRepo
	if entry == nil || !containsString(entry.Pull, fmt.Sprintf("user:%d", inviteeID)) || containsString(entry.Push, fmt.Sprintf("user:%d", inviteeID)) {
		t.Fatalf("published auth policy does not prove invitee reader capabilities: %+v", authDoc)
	}
	stampRef, err := comps.service.Publisher.FeedsReader.ResolveFeed(ctx, spec.StampPolicyFeedRef(reg.FeedOwnerAddress))
	if err != nil {
		t.Fatalf("resolve published stamp policy: %v", err)
	}
	stampBytes, err := comps.service.Publisher.Documents.Get(ctx, stampRef)
	if err != nil {
		t.Fatalf("read published stamp policy: %v", err)
	}
	stampDoc, err := spec.DecodeStampPolicyDocument(stampBytes)
	if err != nil {
		t.Fatalf("decode published stamp policy: %v", err)
	}
	if containsString(stampDoc.DefaultPolicy.AllowPushFor, fmt.Sprintf("user:%d", inviteeID)) {
		t.Fatalf("published stamp policy grants invitee writer capability: %+v", stampDoc)
	}
	invites, err := comps.service.Store.ListInvitesForRegistry(ctx, reg.ID)
	if err != nil || len(invites) != 1 || invites[0].DeliveryStatus != "sent" {
		t.Fatalf("invite delivery durable state=%+v err=%v", invites, err)
	}
	uploads := 0
	for _, r := range bee.Requests() {
		if r.Method == http.MethodPost {
			uploads++
			if r.DeferredUpload != "false" {
				t.Fatalf("Bee upload %s was not direct", r.Path)
			}
		}
		if r.Path != "/chunks" && !strings.HasPrefix(r.Path, "/chunks/") && !strings.HasPrefix(r.Path, "/soc/") {
			t.Fatalf("non-canonical Bee path %s", r.Path)
		}
	}
	if uploads == 0 {
		t.Fatal("no Bee uploads")
	}
}

func assertHTTPSequence(t *testing.T, events, want []string) {
	t.Helper()
	position := 0
	for _, event := range events {
		if position < len(want) && strings.HasPrefix(event, want[position]) {
			position++
		}
	}
	if position != len(want) {
		t.Fatalf("control-plane request order missing %q in %v", want[position:], events)
	}
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

type localOnlyTransport struct{}

func (localOnlyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	h := r.URL.Hostname()
	ip := net.ParseIP(h)
	if h != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return nil, errors.New("non-loopback dependency rejected")
	}
	return http.DefaultTransport.RoundTrip(r)
}
