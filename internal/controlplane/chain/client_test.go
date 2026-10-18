package chain

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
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
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
)

const (
	testChainID   = 11155111
	testBZZToken  = "0x543ddb01ba47acb11de34891cd86b675f04840db"
	testPostage   = "0xcdfdc3752caaa826fe62531e0000c40546ec56a6"
	testOwnerStr  = "0x1111111111111111111111111111111111111111"
	testRPCURL    = "https://rpc.example.test"
	testExplorer  = "https://sepolia.etherscan.io"
	testSymbol    = "sETH"
	testBlockTime = 12 * time.Second
)

func mustURL(t testing.TB, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	return u
}

func testChainConfig(rpc string) Config {
	return Config{
		ChainID:         testChainID,
		Name:            "sepolia",
		RPCURL:          mustURLNoFatal(rpc),
		BZZToken:        common.HexToAddress(testBZZToken),
		PostageContract: common.HexToAddress(testPostage),
		ExplorerURL:     mustURLNoFatal(testExplorer),
		NativeSymbol:    testSymbol,
		BlockTime:       20 * time.Millisecond,
		QuoteTTL:        10 * time.Minute,
		GasMarginBPS:    2000,
		ReceiptTimeout:  60 * time.Millisecond,
	}
}

func mustURLNoFatal(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil {
		panic(err)
	}
	return u
}

// ---------------------------------------------------------------------------
// Scripted JSON-RPC server
// ---------------------------------------------------------------------------

type rpcCall struct {
	method string
	params []json.RawMessage
}

type scriptedRPC struct {
	tb      testing.TB
	mu      sync.Mutex
	calls   []rpcCall
	respond func(method string, params []json.RawMessage) (any, bool)
}

func (s *scriptedRPC) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "", http.StatusInternalServerError)
		return
	}
	var req struct {
		JSONRPC string            `json:"jsonrpc"`
		ID      json.RawMessage   `json:"id"`
		Method  string            `json:"method"`
		Params  []json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.calls = append(s.calls, rpcCall{method: req.Method, params: req.Params})
	s.mu.Unlock()

	result, isErr := s.respond(req.Method, req.Params)
	w.Header().Set("Content-Type", "application/json")
	var out []byte
	if isErr {
		out, _ = json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"error":   map[string]any{"code": -32000, "message": "scripted failure"},
		})
	} else {
		out, _ = json.Marshal(struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Result  any             `json:"result"`
		}{"2.0", req.ID, result})
	}
	_, _ = w.Write(out)
}

func (s *scriptedRPC) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func newScriptedClient(t *testing.T, respond func(string, []json.RawMessage) (any, bool)) (*Client, *scriptedRPC) {
	t.Helper()
	srv := &scriptedRPC{tb: t, respond: respond}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	c, err := NewClient(testChainConfig(ts.URL))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c, srv
}

func clientForURL(t *testing.T, raw string) *Client {
	t.Helper()
	c, err := NewClient(testChainConfig(raw))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c
}

func callParams(t testing.TB, params []json.RawMessage) (common.Address, hexutil.Bytes) {
	t.Helper()
	if len(params) == 0 {
		t.Errorf("missing call params")
		return common.Address{}, nil
	}
	var msg struct {
		To   common.Address `json:"to"`
		Data hexutil.Bytes  `json:"data"`
	}
	if err := json.Unmarshal(params[0], &msg); err != nil {
		t.Errorf("decode call msg: %v", err)
	}
	return msg.To, msg.Data
}

func methodSelector(data []byte, name string) bool {
	return selectorIn(postageABI, data, name)
}

func selectorIn(a abi.ABI, data []byte, name string) bool {
	m, ok := a.Methods[name]
	if !ok {
		return false
	}
	return len(data) >= 4 && bytes.Equal(data[:4], m.ID)
}

func packOut(t testing.TB, a abi.ABI, method string, vals ...any) hexutil.Bytes {
	t.Helper()
	out, err := a.Methods[method].Outputs.Pack(vals...)
	if err != nil {
		t.Fatalf("pack %s outputs: %v", method, err)
	}
	return out
}

func hexQuantity(v uint64) string { return "0x" + strconv.FormatUint(v, 16) }

// ---------------------------------------------------------------------------
// ABI codec
// ---------------------------------------------------------------------------

func TestPostageABIPinnedShape(t *testing.T) {
	if BucketDepth != 16 {
		t.Fatalf("pinned bucket depth must be 16, got %d", BucketDepth)
	}
	owner := common.HexToAddress(testOwnerStr)
	bal := big.NewInt(123456789)
	nonce := [32]byte{1, 2, 3}

	got, err := EncodeCreateBatch(owner, bal, 20, BucketDepth, nonce, true)
	if err != nil {
		t.Fatalf("EncodeCreateBatch: %v", err)
	}
	want, err := postageABI.Pack("createBatch", owner, bal, uint8(20), BucketDepth, nonce, true)
	if err != nil {
		t.Fatalf("pinned pack: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("createBatch calldata does not match pinned ABI")
	}
	if !methodSelector(got, "createBatch") {
		t.Fatal("createBatch selector mismatch")
	}

	batchID := [32]byte{9, 8, 7}
	topup, err := EncodeTopUp(batchID, big.NewInt(42))
	if err != nil {
		t.Fatalf("EncodeTopUp: %v", err)
	}
	wantTop, err := postageABI.Pack("topUp", common.BytesToHash(batchID[:]), big.NewInt(42))
	if err != nil {
		t.Fatalf("pinned topUp pack: %v", err)
	}
	if !bytes.Equal(topup, wantTop) {
		t.Fatal("topUp calldata does not match pinned ABI")
	}
}

func TestERC20ABIPinnedShape(t *testing.T) {
	owner := common.HexToAddress(testOwnerStr)
	spender := common.HexToAddress("0x2222222222222222222222222222222222222222")

	got, err := EncodeBalanceOf(owner)
	if err != nil {
		t.Fatalf("EncodeBalanceOf: %v", err)
	}
	want, _ := erc20ABI.Pack("balanceOf", owner)
	if !bytes.Equal(got, want) {
		t.Fatal("balanceOf calldata does not match pinned ERC-20 ABI")
	}

	approve, err := EncodeApprove(spender, big.NewInt(7))
	if err != nil {
		t.Fatalf("EncodeApprove: %v", err)
	}
	wantApprove, _ := erc20ABI.Pack("approve", spender, big.NewInt(7))
	if !bytes.Equal(approve, wantApprove) {
		t.Fatal("approve calldata does not match pinned ERC-20 ABI")
	}
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

func TestChainIDAndEconomics(t *testing.T) {
	c, _ := newScriptedClient(t, func(method string, params []json.RawMessage) (any, bool) {
		switch method {
		case "eth_chainId":
			return hexQuantity(testChainID), false
		case "eth_blockNumber":
			return "0x100", false
		case "eth_call":
			to, data := callParams(t, params)
			if to != common.HexToAddress(testPostage) {
				t.Errorf("economics eth_call sent to %s", to.Hex())
			}
			switch {
			case methodSelector(data, "lastPrice"):
				return packOut(t, postageABI, "lastPrice", uint64(100)), false
			case methodSelector(data, "minimumValidityBlocks"):
				return packOut(t, postageABI, "minimumValidityBlocks", uint64(24)), false
			case methodSelector(data, "paused"):
				return packOut(t, postageABI, "paused", false), false
			}
			t.Errorf("unexpected postage eth_call")
			return nil, true
		}
		t.Errorf("unexpected method %s", method)
		return nil, true
	})

	got, err := c.Economics(context.Background())
	if err != nil {
		t.Fatalf("Economics: %v", err)
	}
	if got.LastPrice != 100 || got.MinimumValidityBlocks != 24 || got.Paused {
		t.Fatalf("unexpected economics: %+v", got)
	}
	if got.BlockNumber != 256 {
		t.Fatalf("unexpected block number: %d", got.BlockNumber)
	}
}

func TestChainIDMismatchRejected(t *testing.T) {
	c, _ := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_chainId" {
			return "0x1", false
		}
		return nil, true
	})
	if _, err := c.ChainID(context.Background()); err != ErrChainIDMismatch {
		t.Fatalf("want ErrChainIDMismatch, got %v", err)
	}
}

func TestBalances(t *testing.T) {
	c, _ := newScriptedClient(t, func(method string, params []json.RawMessage) (any, bool) {
		switch method {
		case "eth_getBalance":
			if len(params) != 2 {
				t.Errorf("eth_getBalance params: %d", len(params))
			}
			return "0xde0b6b3a7640000", false
		case "eth_call":
			to, data := callParams(t, params)
			if to != common.HexToAddress(testBZZToken) {
				t.Errorf("balanceOf sent to %s, want BZZ token", to.Hex())
			}
			if !selectorIn(erc20ABI, data, "balanceOf") {
				t.Errorf("expected balanceOf calldata")
			}
			return packOut(t, erc20ABI, "balanceOf", big.NewInt(500)), false
		}
		return nil, true
	})

	got, err := c.Balances(context.Background(), common.HexToAddress(testOwnerStr))
	if err != nil {
		t.Fatalf("Balances: %v", err)
	}
	if got.Native.Cmp(big.NewInt(1_000_000_000_000_000_000)) != 0 {
		t.Fatalf("unexpected native balance: %s", got.Native)
	}
	if got.BZZ.Cmp(big.NewInt(500)) != 0 {
		t.Fatalf("unexpected bzz balance: %s", got.BZZ)
	}
}

func TestBatch(t *testing.T) {
	owner := common.HexToAddress(testOwnerStr)
	id := [32]byte{1}
	want, err := postageABI.Pack("batches", common.BytesToHash(id[:]))
	if err != nil {
		t.Fatalf("pack batches: %v", err)
	}
	c, _ := newScriptedClient(t, func(method string, params []json.RawMessage) (any, bool) {
		if method != "eth_call" {
			return nil, true
		}
		to, data := callParams(t, params)
		if to != common.HexToAddress(testPostage) {
			t.Errorf("batches eth_call sent to %s", to.Hex())
		}
		if !bytes.Equal(data, want) {
			t.Errorf("batches calldata does not match pinned ABI: got %x want %x", data, want)
		}
		return packOut(t, postageABI, "batches",
			owner, uint8(20), uint8(16), true, big.NewInt(777), big.NewInt(999)), false
	})

	got, err := c.Batch(context.Background(), id)
	if err != nil {
		t.Fatalf("Batch: %v", err)
	}
	if got.Owner != owner || got.Depth != 20 || got.BucketDepth != 16 || !got.Immutable {
		t.Fatalf("unexpected batch state: %+v", got)
	}
	if got.NormalisedBalance.Cmp(big.NewInt(777)) != 0 || got.LastUpdatedBlockNumber.Cmp(big.NewInt(999)) != 0 {
		t.Fatalf("unexpected batch balances: %+v", got)
	}
}

func TestEstimateGas(t *testing.T) {
	c, _ := newScriptedClient(t, func(method string, params []json.RawMessage) (any, bool) {
		if method != "eth_estimateGas" {
			return nil, true
		}
		to, data := callParams(t, params)
		if to != common.HexToAddress(testPostage) {
			t.Errorf("estimateGas to %s", to.Hex())
		}
		if len(data) < 4 {
			t.Errorf("estimateGas calldata too short")
		}
		return "0x5208", false
	})
	got, err := c.EstimateGas(context.Background(), common.HexToAddress(testPostage), []byte{0x01, 0x02, 0x03, 0x04})
	if err != nil {
		t.Fatalf("EstimateGas: %v", err)
	}
	if got != 21000 {
		t.Fatalf("unexpected gas: %d", got)
	}
}

// ---------------------------------------------------------------------------
// Receipts and BatchCreated
// ---------------------------------------------------------------------------

func batchCreatedLog(t testing.TB, batchID [32]byte, owner common.Address, depth, bucketDepth uint8, immutable bool, total, norm *big.Int) types.Log {
	t.Helper()
	ev := postageABI.Events["BatchCreated"]
	data, err := ev.Inputs.NonIndexed().Pack(total, norm, owner, depth, bucketDepth, immutable)
	if err != nil {
		t.Fatalf("pack BatchCreated: %v", err)
	}
	return types.Log{
		Address:     common.HexToAddress(testPostage),
		Topics:      []common.Hash{ev.ID, common.BytesToHash(batchID[:])},
		Data:        data,
		BlockNumber: 300,
		TxHash:      common.HexToHash("0xabc"),
	}
}

func rpcLogJSON(t testing.TB, l types.Log) map[string]any {
	t.Helper()
	topics := make([]string, len(l.Topics))
	for i, tp := range l.Topics {
		topics[i] = tp.Hex()
	}
	return map[string]any{
		"address":          l.Address.Hex(),
		"topics":           topics,
		"data":             hexutil.Bytes(l.Data),
		"blockNumber":      hexutil.Uint64(l.BlockNumber),
		"transactionHash":  l.TxHash.Hex(),
		"transactionIndex": "0x0",
		"blockHash":        common.Hash{}.Hex(),
		"logIndex":         "0x0",
	}
}

func TestReceiptSuccessDecodesBatchCreated(t *testing.T) {
	batchID := [32]byte{7, 7, 7}
	owner := common.HexToAddress(testOwnerStr)
	log := batchCreatedLog(t, batchID, owner, 20, 16, true, big.NewInt(1000), big.NewInt(900))
	txHash := common.HexToHash("0xfeed")

	c, _ := newScriptedClient(t, func(method string, params []json.RawMessage) (any, bool) {
		if method != "eth_getTransactionReceipt" {
			return nil, true
		}
		var sent string
		_ = json.Unmarshal(params[0], &sent)
		if common.HexToHash(sent) != txHash {
			t.Errorf("receipt requested for %s", sent)
		}
		return map[string]any{
			"transactionHash": txHash.Hex(),
			"blockNumber":     hexutil.Uint64(300),
			"status":          "0x1",
			"logs":            []any{rpcLogJSON(t, log)},
		}, false
	})

	state, err := c.Receipt(context.Background(), txHash)
	if err != nil {
		t.Fatalf("Receipt: %v", err)
	}
	if state.Status != ReceiptSuccess {
		t.Fatalf("want success, got %v", state.Status)
	}
	if state.BlockNumber != 300 || len(state.Logs) != 1 {
		t.Fatalf("unexpected receipt state: %+v", state)
	}

	created, err := c.DecodeBatchCreated(state.Logs, BatchCreatedExpectation{
		Owner: owner, Depth: 20, BucketDepth: 16, Immutable: true,
	})
	if err != nil {
		t.Fatalf("DecodeBatchCreated: %v", err)
	}
	if created.BatchID != batchID {
		t.Fatalf("batch id mismatch: %x", created.BatchID)
	}
	if created.TotalAmount.Cmp(big.NewInt(1000)) != 0 || created.NormalisedBalance.Cmp(big.NewInt(900)) != 0 {
		t.Fatalf("unexpected amounts: %+v", created)
	}
}

func TestReceiptReverted(t *testing.T) {
	txHash := common.HexToHash("0xdead")
	c, _ := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method != "eth_getTransactionReceipt" {
			return nil, true
		}
		return map[string]any{
			"transactionHash": txHash.Hex(),
			"blockNumber":     hexutil.Uint64(301),
			"status":          "0x0",
			"logs":            []any{},
		}, false
	})
	state, err := c.Receipt(context.Background(), txHash)
	if err != nil {
		t.Fatalf("Receipt: %v", err)
	}
	if state.Status != ReceiptReverted || len(state.Logs) != 0 {
		t.Fatalf("want reverted with no logs, got %+v", state)
	}
}

func TestReceiptPendingTimesOut(t *testing.T) {
	c, srv := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_getTransactionReceipt" {
			return nil, false
		}
		return nil, true
	})
	_, err := c.Receipt(context.Background(), common.HexToHash("0x01"))
	if err != ErrReceiptTimeout {
		t.Fatalf("want ErrReceiptTimeout, got %v", err)
	}
	if srv.count() < 2 {
		t.Fatalf("expected repeated polling, got %d calls", srv.count())
	}
}

func TestDecodeBatchCreatedStrict(t *testing.T) {
	batchID := [32]byte{5}
	owner := common.HexToAddress(testOwnerStr)
	log := batchCreatedLog(t, batchID, owner, 20, 16, true, big.NewInt(1), big.NewInt(1))
	c := clientForURL(t, testRPCURL)

	// Wrong contract address: never accepted.
	wrongContract := log
	wrongContract.Address = common.HexToAddress("0x3333333333333333333333333333333333333333")
	if _, err := c.DecodeBatchCreated([]types.Log{wrongContract}, BatchCreatedExpectation{Owner: owner, Depth: 20, BucketDepth: 16, Immutable: true}); err != ErrBatchCreatedNotFound {
		t.Fatalf("wrong contract: want ErrBatchCreatedNotFound, got %v", err)
	}

	// Wrong event topic: never accepted.
	wrongTopic := log
	wrongTopic.Topics = []common.Hash{common.HexToHash("0x1234")}
	if _, err := c.DecodeBatchCreated([]types.Log{wrongTopic}, BatchCreatedExpectation{Owner: owner, Depth: 20, BucketDepth: 16, Immutable: true}); err != ErrBatchCreatedNotFound {
		t.Fatalf("wrong topic: want ErrBatchCreatedNotFound, got %v", err)
	}

	// Field mismatches are rejected, not silently skipped.
	for _, tc := range []struct {
		name string
		exp  BatchCreatedExpectation
	}{
		{"owner", BatchCreatedExpectation{Owner: common.HexToAddress("0x4444444444444444444444444444444444444444"), Depth: 20, BucketDepth: 16, Immutable: true}},
		{"depth", BatchCreatedExpectation{Owner: owner, Depth: 21, BucketDepth: 16, Immutable: true}},
		{"bucket depth", BatchCreatedExpectation{Owner: owner, Depth: 20, BucketDepth: 15, Immutable: true}},
		{"immutable", BatchCreatedExpectation{Owner: owner, Depth: 20, BucketDepth: 16, Immutable: false}},
	} {
		if _, err := c.DecodeBatchCreated([]types.Log{log}, tc.exp); err != ErrBatchCreatedMismatch {
			t.Errorf("%s mismatch: want ErrBatchCreatedMismatch, got %v", tc.name, err)
		}
	}

	// Exact match decodes.
	got, err := c.DecodeBatchCreated([]types.Log{log}, BatchCreatedExpectation{Owner: owner, Depth: 20, BucketDepth: 16, Immutable: true})
	if err != nil {
		t.Fatalf("matching log rejected: %v", err)
	}
	if got.BatchID != batchID {
		t.Fatalf("batch id mismatch: %x", got.BatchID)
	}
}

// ---------------------------------------------------------------------------
// RPC hardening
// ---------------------------------------------------------------------------

func TestRPCErrorIsFixedAndDataFree(t *testing.T) {
	c, _ := newScriptedClient(t, func(string, []json.RawMessage) (any, bool) {
		return nil, true
	})
	_, err := c.ChainID(context.Background())
	if err != ErrRPCError {
		t.Fatalf("want ErrRPCError, got %v", err)
	}
	if strings.Contains(err.Error(), testRPCURL) || strings.Contains(err.Error(), "scripted failure") {
		t.Fatalf("error leaked RPC detail: %v", err)
	}
}

func TestRPCBoundedResponse(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":"`)
		_, _ = io.WriteString(w, strings.Repeat("a", maxRPCResponseBytes+1024))
		_, _ = io.WriteString(w, `"}`)
	}))
	defer ts.Close()
	c := clientForURL(t, ts.URL)
	if _, err := c.ChainID(context.Background()); err != ErrRPCResponseTooLarge {
		t.Fatalf("want ErrRPCResponseTooLarge, got %v", err)
	}
}

func TestRPCRejectsBadIDAndQuantity(t *testing.T) {
	c, _ := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		return "0x01", false // canonical quantities have no leading zero
	})
	if _, err := c.ChainID(context.Background()); err != ErrRPCBadResponse {
		t.Fatalf("non-canonical quantity: want ErrRPCBadResponse, got %v", err)
	}
}

func TestRPCMismatchedIDRejected(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":424242,"result":"0x1"}`)
	}))
	defer ts.Close()
	c := clientForURL(t, ts.URL)
	if _, err := c.ChainID(context.Background()); err != ErrRPCBadResponse {
		t.Fatalf("want ErrRPCBadResponse, got %v", err)
	}
}

func TestRPCHonoursCancellation(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(1 * time.Second):
		}
	}))
	defer ts.Close()
	c := clientForURL(t, ts.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if _, err := c.ChainID(ctx); err == nil {
		t.Fatal("cancelled request must fail")
	}
	ts.CloseClientConnections()
}

func TestNewClientRejectsInvalidConfig(t *testing.T) {
	bad := testChainConfig(testRPCURL)
	bad.ChainID = 0
	if _, err := NewClient(bad); err == nil {
		t.Fatal("zero chain id config must be rejected")
	}
	bad = testChainConfig(testRPCURL)
	bad.RPCURL = nil
	if _, err := NewClient(bad); err == nil {
		t.Fatal("nil RPC URL must be rejected")
	}
}
