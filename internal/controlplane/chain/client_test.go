package chain

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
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

// Independently verified Keccak-256 selectors/topic (task-4.1-fix1.md). These
// are the source of truth; the tests never derive them from the production ABI.
const (
	selLastPrice       = "053f14da"
	selMinimumValidity = "dd483cfb"
	selPaused          = "5c975abb"
	selBatches         = "c81e25ab"
	selBalanceOf       = "70a08231"
	selApprove         = "095ea7b3"
	selCreateBatch     = "5239af71"
	selTopUp           = "b67644b9"
	topicBatchCreated  = "9b088e2c89b322a3c1d81515e1c88db3d386d022926f0e2d0b9b5813b7413d58"
)

// ---------------------------------------------------------------------------
// Fixtures and hex helpers
// ---------------------------------------------------------------------------

func mustURL(t testing.TB, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	return u
}

func mustURLNoFatal(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil {
		panic(err)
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

func hexQuantity(v uint64) string { return "0x" + strconv.FormatUint(v, 16) }

// wordHex left-pads a hex body (no 0x prefix) to a full 32-byte EVM word.
func wordHex(body string) string { return strings.Repeat("0", 64-len(body)) + body }

func wordUint(v uint64) string { return wordHex(strconv.FormatUint(v, 16)) }

func wordBig(v *big.Int) string { return wordHex(v.Text(16)) }

func wordBool(b bool) string {
	if b {
		return wordHex("1")
	}
	return wordHex("0")
}

func wordAddress(a common.Address) string { return wordHex(strings.ToLower(a.Hex()[2:])) }

// ---------------------------------------------------------------------------
// Scripted JSON-RPC server
// ---------------------------------------------------------------------------

type rpcCall struct {
	method    string
	id        uint64
	params    []json.RawMessage
	hasParams bool
	raw       []byte
	path      string
}

type scriptedRPC struct {
	tb      testing.TB
	mu      sync.Mutex
	calls   []rpcCall
	chainID string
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
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(body, &fields)
	_, hasParams := fields["params"]
	var id uint64
	_ = json.Unmarshal(req.ID, &id)

	s.mu.Lock()
	s.calls = append(s.calls, rpcCall{
		method: req.Method, id: id, params: req.Params,
		hasParams: hasParams, raw: body, path: r.URL.Path,
	})
	chainID := s.chainID
	s.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	if req.Method == "eth_chainId" {
		if chainID == "" {
			chainID = hexQuantity(testChainID)
		}
		writeResult(w, req.ID, chainID)
		return
	}
	result, isErr := s.respond(req.Method, req.Params)
	if isErr {
		writeError(w, req.ID)
		return
	}
	writeResult(w, req.ID, result)
}

func writeResult(w http.ResponseWriter, id json.RawMessage, result any) {
	out, _ := json.Marshal(struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Result  any             `json:"result"`
	}{"2.0", id, result})
	_, _ = w.Write(out)
}

func writeError(w http.ResponseWriter, id json.RawMessage) {
	out, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"error":   map[string]any{"code": -32000, "message": "scripted failure"},
	})
	_, _ = w.Write(out)
}

func (s *scriptedRPC) all() []rpcCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]rpcCall(nil), s.calls...)
}

func (s *scriptedRPC) callsFor(method string) []rpcCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []rpcCall
	for _, c := range s.calls {
		if c.method == method {
			out = append(out, c)
		}
	}
	return out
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

// ---------------------------------------------------------------------------
// Raw-request assertions
// ---------------------------------------------------------------------------

// decodeRaw decodes JSON preserving numbers (as json.Number) so request ids
// compare exactly without float coercion.
func decodeRaw(t testing.TB, b []byte) any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("decode raw json %q: %v", b, err)
	}
	return v
}

// assertRawRequests compares each observed outer JSON-RPC request against an
// independently authored expected document, in order and in full (every key and
// every nested value, including the presence or absence of "params").
func assertRawRequests(t testing.TB, got [][]byte, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d requests, want %d", len(got), len(want))
	}
	for i := range want {
		gotV := decodeRaw(t, got[i])
		wantV := decodeRaw(t, []byte(want[i]))
		if !reflect.DeepEqual(gotV, wantV) {
			t.Fatalf("request %d mismatch\n got: %s\nwant: %s", i, got[i], want[i])
		}
	}
}

func rawRequests(calls []rpcCall) [][]byte {
	out := make([][]byte, len(calls))
	for i, call := range calls {
		out[i] = call.raw
	}
	return out
}

// ---------------------------------------------------------------------------
// ABI selectors and encode vectors (independent literals)
// ---------------------------------------------------------------------------

func TestABISelectorLiterals(t *testing.T) {
	for _, tc := range []struct {
		name     string
		selector string
		contract abi.ABI
	}{
		{"lastPrice", selLastPrice, postageABI},
		{"minimumValidityBlocks", selMinimumValidity, postageABI},
		{"paused", selPaused, postageABI},
		{"batches", selBatches, postageABI},
		{"createBatch", selCreateBatch, postageABI},
		{"topUp", selTopUp, postageABI},
		{"balanceOf", selBalanceOf, erc20ABI},
		{"approve", selApprove, erc20ABI},
	} {
		m, ok := tc.contract.Methods[tc.name]
		if !ok {
			t.Fatalf("%s not present in pinned ABI", tc.name)
		}
		if got := hexutil.Encode(m.ID); got != "0x"+tc.selector {
			t.Errorf("%s selector = %s, want 0x%s", tc.name, got, tc.selector)
		}
	}
	createdTopic := postageABI.Events["BatchCreated"].ID
	if got := hexutil.Encode(createdTopic[:]); got != "0x"+topicBatchCreated {
		t.Errorf("BatchCreated topic = %s, want 0x%s", got, topicBatchCreated)
	}
	if BucketDepth != 16 {
		t.Fatalf("pinned bucket depth must be 16, got %d", BucketDepth)
	}
}

func TestEncodeVectors(t *testing.T) {
	owner := common.HexToAddress(testOwnerStr)
	spender := common.HexToAddress("0x2222222222222222222222222222222222222222")
	nonce := [32]byte{1, 2, 3}
	topUpID := [32]byte{9, 8, 7}

	bal, err := EncodeBalanceOf(owner)
	if err != nil {
		t.Fatalf("EncodeBalanceOf: %v", err)
	}
	if got, want := hexutil.Encode(bal), "0x"+selBalanceOf+wordAddress(owner); got != want {
		t.Errorf("balanceOf = %s, want %s", got, want)
	}

	app, err := EncodeApprove(spender, big.NewInt(7))
	if err != nil {
		t.Fatalf("EncodeApprove: %v", err)
	}
	if got, want := hexutil.Encode(app), "0x"+selApprove+wordAddress(spender)+wordBig(big.NewInt(7)); got != want {
		t.Errorf("approve = %s, want %s", got, want)
	}

	created, err := EncodeCreateBatch(owner, big.NewInt(1000), 20, BucketDepth, nonce, true)
	if err != nil {
		t.Fatalf("EncodeCreateBatch: %v", err)
	}
	wantCreated := "0x" + selCreateBatch + wordAddress(owner) + wordBig(big.NewInt(1000)) +
		wordUint(20) + wordUint(uint64(BucketDepth)) + hexutil.Encode(nonce[:])[2:] + wordBool(true)
	if got := hexutil.Encode(created); got != wantCreated {
		t.Errorf("createBatch = %s, want %s", got, wantCreated)
	}

	topUp, err := EncodeTopUp(topUpID, big.NewInt(42))
	if err != nil {
		t.Fatalf("EncodeTopUp: %v", err)
	}
	if got, want := hexutil.Encode(topUp), "0x"+selTopUp+hexutil.Encode(topUpID[:])[2:]+wordBig(big.NewInt(42)); got != want {
		t.Errorf("topUp = %s, want %s", got, want)
	}

	gotSpender, gotAmount, err := DecodeApprove(app)
	if err != nil {
		t.Fatalf("DecodeApprove: %v", err)
	}
	if gotSpender != spender || gotAmount.Cmp(big.NewInt(7)) != 0 {
		t.Errorf("DecodeApprove = %s/%s, want %s/7", gotSpender, gotAmount, spender)
	}

	gotOwner, gotInitial, gotDepth, gotBucket, gotNonce, gotImmutable, err := DecodeCreateBatch(created)
	if err != nil {
		t.Fatalf("DecodeCreateBatch: %v", err)
	}
	if gotOwner != owner || gotInitial.Cmp(big.NewInt(1000)) != 0 || gotDepth != 20 ||
		gotBucket != BucketDepth || gotNonce != nonce || !gotImmutable {
		t.Errorf("DecodeCreateBatch = %s/%s/%d/%d/%x/%v", gotOwner, gotInitial, gotDepth, gotBucket, gotNonce, gotImmutable)
	}
}

func TestGasPrice(t *testing.T) {
	c, _ := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_gasPrice" {
			return "0x3b9aca00", false
		}
		return nil, true
	})
	got, err := c.GasPrice(context.Background())
	if err != nil {
		t.Fatalf("GasPrice: %v", err)
	}
	if got.Cmp(big.NewInt(1_000_000_000)) != 0 {
		t.Fatalf("gas price = %s", got)
	}

	zero, _ := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_gasPrice" {
			return "0x0", false
		}
		return nil, true
	})
	if _, err := zero.GasPrice(context.Background()); !errors.Is(err, ErrRPCBadResponse) {
		t.Fatalf("zero gas price error = %v, want ErrRPCBadResponse", err)
	}
}

// ---------------------------------------------------------------------------
// JSON-RPC request shapes
// ---------------------------------------------------------------------------

func TestNoArgMethodsOmitParams(t *testing.T) {
	c, srv := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_blockNumber" {
			return "0x100", false
		}
		return nil, true
	})
	if _, err := c.ChainID(context.Background()); err != nil {
		t.Fatalf("ChainID: %v", err)
	}
	if _, err := c.currentBlock(context.Background()); err != nil {
		t.Fatalf("currentBlock: %v", err)
	}
	assertRawRequests(t, rawRequests(srv.all()),
		`{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`,
		`{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber"}`,
	)
}

func TestEthCallRequestShape(t *testing.T) {
	c, srv := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_call" {
			return "0x" + wordUint(100), false
		}
		return nil, true
	})
	if _, err := c.uint64Property(context.Background(), "lastPrice"); err != nil {
		t.Fatalf("uint64Property: %v", err)
	}
	assertRawRequests(t, rawRequests(srv.all()),
		`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"input":"0x053f14da","to":"0xcdfdc3752caaa826fe62531e0000c40546ec56a6"},"latest"]}`,
	)
}

func TestEstimateGasRequestShape(t *testing.T) {
	from := common.HexToAddress("0x2222222222222222222222222222222222222222")
	to := common.HexToAddress(testPostage)
	data := []byte{0xde, 0xad, 0xbe, 0xef}
	c, srv := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_estimateGas" {
			return "0x5208", false
		}
		return nil, true
	})
	got, err := c.EstimateGas(context.Background(), from, to, data)
	if err != nil {
		t.Fatalf("EstimateGas: %v", err)
	}
	if got != 21000 {
		t.Fatalf("gas = %d, want 21000", got)
	}
	assertRawRequests(t, rawRequests(srv.all()),
		`{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`,
		`{"jsonrpc":"2.0","id":2,"method":"eth_estimateGas","params":[{"from":"0x2222222222222222222222222222222222222222","input":"0xdeadbeef","to":"0xcdfdc3752caaa826fe62531e0000c40546ec56a6"}]}`,
	)
}

func TestBalancesRequestShape(t *testing.T) {
	owner := common.HexToAddress(testOwnerStr)
	c, srv := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		switch method {
		case "eth_getBalance":
			return "0x1", false
		case "eth_call":
			return "0x" + wordUint(500), false
		}
		return nil, true
	})
	if _, err := c.Balances(context.Background(), owner); err != nil {
		t.Fatalf("Balances: %v", err)
	}
	assertRawRequests(t, rawRequests(srv.all()),
		`{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`,
		`{"jsonrpc":"2.0","id":2,"method":"eth_getBalance","params":["0x1111111111111111111111111111111111111111","latest"]}`,
		`{"jsonrpc":"2.0","id":3,"method":"eth_call","params":[{"input":"0x70a082310000000000000000000000001111111111111111111111111111111111111111","to":"0x543ddb01ba47acb11de34891cd86b675f04840db"},"latest"]}`,
	)
}

func TestBatchRequestShape(t *testing.T) {
	id := [32]byte{1}
	owner := common.HexToAddress(testOwnerStr)
	c, srv := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_call" {
			return "0x" + wordAddress(owner) + wordUint(20) + wordUint(16) + wordBool(true) +
				wordBig(big.NewInt(777)) + wordBig(big.NewInt(999)), false
		}
		return nil, true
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
	assertRawRequests(t, rawRequests(srv.all()),
		`{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`,
		`{"jsonrpc":"2.0","id":2,"method":"eth_call","params":[{"input":"0xc81e25ab0100000000000000000000000000000000000000000000000000000000000000","to":"0xcdfdc3752caaa826fe62531e0000c40546ec56a6"},"latest"]}`,
	)
}

func TestReceiptRequestShape(t *testing.T) {
	tx := common.HexToHash("0xfeed")
	c, srv := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_getTransactionReceipt" {
			return receiptJSON(tx, 300, 1, nil), false
		}
		return nil, true
	})
	if _, err := c.Receipt(context.Background(), tx); err != nil {
		t.Fatalf("Receipt: %v", err)
	}
	assertRawRequests(t, rawRequests(srv.all()),
		`{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`,
		`{"jsonrpc":"2.0","id":2,"method":"eth_getTransactionReceipt","params":["0x000000000000000000000000000000000000000000000000000000000000feed"]}`,
	)
}

func TestRequestIDsMonotonic(t *testing.T) {
	c, srv := newScriptedClient(t, economicsRespond(t))
	if _, err := c.Economics(context.Background()); err != nil {
		t.Fatalf("Economics: %v", err)
	}
	postage := "0xcdfdc3752caaa826fe62531e0000c40546ec56a6"
	assertRawRequests(t, rawRequests(srv.all()),
		`{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`,
		`{"jsonrpc":"2.0","id":2,"method":"eth_call","params":[{"input":"0x053f14da","to":"`+postage+`"},"latest"]}`,
		`{"jsonrpc":"2.0","id":3,"method":"eth_call","params":[{"input":"0xdd483cfb","to":"`+postage+`"},"latest"]}`,
		`{"jsonrpc":"2.0","id":4,"method":"eth_call","params":[{"input":"0x5c975abb","to":"`+postage+`"},"latest"]}`,
		`{"jsonrpc":"2.0","id":5,"method":"eth_blockNumber"}`,
	)
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

func economicsRespond(t testing.TB) func(string, []json.RawMessage) (any, bool) {
	return func(method string, params []json.RawMessage) (any, bool) {
		switch method {
		case "eth_blockNumber":
			return "0x100", false
		case "eth_call":
			var obj struct {
				To    common.Address `json:"to"`
				Input hexutil.Bytes  `json:"input"`
			}
			if err := json.Unmarshal(params[0], &obj); err != nil {
				t.Errorf("decode call object: %v", err)
				return nil, true
			}
			if obj.To != common.HexToAddress(testPostage) {
				t.Errorf("economics eth_call to %s", obj.To.Hex())
			}
			switch hexutil.Encode(obj.Input) {
			case "0x" + selLastPrice:
				return "0x" + wordUint(100), false
			case "0x" + selMinimumValidity:
				return "0x" + wordUint(24), false
			case "0x" + selPaused:
				return "0x" + wordBool(false), false
			}
			t.Errorf("unexpected postage eth_call %s", hexutil.Encode(obj.Input))
			return nil, true
		}
		t.Errorf("unexpected method %s", method)
		return nil, true
	}
}

func TestEconomics(t *testing.T) {
	c, _ := newScriptedClient(t, economicsRespond(t))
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

func TestBalances(t *testing.T) {
	owner := common.HexToAddress(testOwnerStr)
	c, _ := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		switch method {
		case "eth_getBalance":
			return "0xde0b6b3a7640000", false
		case "eth_call":
			return "0x" + wordUint(500), false
		}
		return nil, true
	})
	got, err := c.Balances(context.Background(), owner)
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

// ---------------------------------------------------------------------------
// Chain-id gating
// ---------------------------------------------------------------------------

func TestPublicOpsVerifyChainID(t *testing.T) {
	owner := common.HexToAddress(testOwnerStr)
	ops := []struct {
		name string
		fn   func(*Client) error
	}{
		{"Balances", func(c *Client) error {
			_, err := c.Balances(context.Background(), owner)
			return err
		}},
		{"Economics", func(c *Client) error {
			_, err := c.Economics(context.Background())
			return err
		}},
		{"GasPrice", func(c *Client) error {
			_, err := c.GasPrice(context.Background())
			return err
		}},
		{"Batch", func(c *Client) error {
			_, err := c.Batch(context.Background(), [32]byte{})
			return err
		}},
		{"EstimateGas", func(c *Client) error {
			_, err := c.EstimateGas(context.Background(), owner, common.HexToAddress(testPostage), []byte{1, 2, 3, 4})
			return err
		}},
		{"Receipt", func(c *Client) error {
			_, err := c.Receipt(context.Background(), common.HexToHash("0x1"))
			return err
		}},
	}
	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) {
			c, srv := newScriptedClient(t, func(string, []json.RawMessage) (any, bool) {
				return nil, true
			})
			srv.chainID = "0x1"
			if err := op.fn(c); err != ErrChainIDMismatch {
				t.Fatalf("want ErrChainIDMismatch, got %v", err)
			}
			if n := len(srv.callsFor("eth_chainId")); n != 1 {
				t.Fatalf("want exactly one chain-id check, got %d", n)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Receipts and BatchCreated
// ---------------------------------------------------------------------------

func receiptJSON(tx common.Hash, block uint64, status uint8, logs []any) map[string]any {
	if logs == nil {
		logs = []any{}
	}
	return map[string]any{
		"transactionHash": tx.Hex(),
		"blockNumber":     hexQuantity(block),
		"status":          hexQuantity(uint64(status)),
		"logs":            logs,
	}
}

func handBatchCreatedLog(t testing.TB, batchID [32]byte, owner common.Address, depth, bucketDepth uint8, immutable bool, total, norm *big.Int) types.Log {
	t.Helper()
	dataHex := "0x" + wordBig(total) + wordBig(norm) + wordAddress(owner) +
		wordUint(uint64(depth)) + wordUint(uint64(bucketDepth)) + wordBool(immutable)
	data, err := hexutil.Decode(dataHex)
	if err != nil {
		t.Fatalf("decode hand-authored event data: %v", err)
	}
	return types.Log{
		Address:     common.HexToAddress(testPostage),
		Topics:      []common.Hash{common.HexToHash("0x" + topicBatchCreated), common.BytesToHash(batchID[:])},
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
	log := handBatchCreatedLog(t, batchID, owner, 20, 16, true, big.NewInt(1000), big.NewInt(900))
	txHash := common.HexToHash("0xfeed")

	c, _ := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_getTransactionReceipt" {
			return receiptJSON(txHash, 300, 1, []any{rpcLogJSON(t, log)}), false
		}
		return nil, true
	})

	state, err := c.Receipt(context.Background(), txHash)
	if err != nil {
		t.Fatalf("Receipt: %v", err)
	}
	if state.Status != ReceiptSuccess {
		t.Fatalf("want success, got %v", state.Status)
	}
	if state.TxHash != txHash {
		t.Fatalf("receipt tx hash = %s, want %s", state.TxHash, txHash)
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
	if created.Owner != owner || created.Depth != 20 || created.BucketDepth != 16 || !created.Immutable {
		t.Fatalf("unexpected event fields: %+v", created)
	}
}

func TestReceiptReverted(t *testing.T) {
	txHash := common.HexToHash("0xdead")
	c, _ := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_getTransactionReceipt" {
			return receiptJSON(txHash, 301, 0, nil), false
		}
		return nil, true
	})
	state, err := c.Receipt(context.Background(), txHash)
	if err != nil {
		t.Fatalf("Receipt: %v", err)
	}
	if state.Status != ReceiptReverted || len(state.Logs) != 0 {
		t.Fatalf("want reverted with no logs, got %+v", state)
	}
	if state.BlockNumber != 301 {
		t.Fatalf("reverted block number = %d, want 301", state.BlockNumber)
	}
}

func TestReceiptRejectsMalformed(t *testing.T) {
	tx := common.HexToHash("0xfeed")
	other := common.HexToHash("0xbeef")
	cases := []struct {
		name   string
		result any
	}{
		{"empty object", map[string]any{}},
		{"missing status", map[string]any{"transactionHash": tx.Hex(), "blockNumber": "0x12c"}},
		{"missing transaction hash", map[string]any{"blockNumber": "0x12c", "status": "0x1"}},
		{"missing block number", map[string]any{"transactionHash": tx.Hex(), "status": "0x1"}},
		{"null status", map[string]any{"transactionHash": tx.Hex(), "blockNumber": "0x12c", "status": nil}},
		{"null block number", map[string]any{"transactionHash": tx.Hex(), "blockNumber": nil, "status": "0x1"}},
		{"null transaction hash", map[string]any{"transactionHash": nil, "blockNumber": "0x12c", "status": "0x1"}},
		{"mismatched transaction hash", map[string]any{"transactionHash": other.Hex(), "blockNumber": "0x12c", "status": "0x1"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
				if method == "eth_getTransactionReceipt" {
					return tc.result, false
				}
				return nil, true
			})
			if _, err := c.Receipt(context.Background(), tx); err != ErrRPCBadResponse {
				t.Fatalf("want ErrRPCBadResponse, got %v", err)
			}
		})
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
	if n := len(srv.callsFor("eth_getTransactionReceipt")); n < 2 {
		t.Fatalf("expected repeated polling, got %d calls", n)
	}
}

func TestReceiptHonoursCallerDeadline(t *testing.T) {
	c, _ := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_getTransactionReceipt" {
			return nil, false
		}
		return nil, true
	})
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	_, err := c.Receipt(ctx, common.HexToHash("0x01"))
	if errors.Is(err, ErrReceiptTimeout) {
		t.Fatal("client-owned receipt timeout must not be reported when the caller deadline fired")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want caller context deadline error, got %v", err)
	}
}

func TestReceiptHonoursCallerCancellation(t *testing.T) {
	c, _ := newScriptedClient(t, func(method string, _ []json.RawMessage) (any, bool) {
		if method == "eth_getTransactionReceipt" {
			return nil, false
		}
		return nil, true
	})
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	defer cancel()
	_, err := c.Receipt(ctx, common.HexToHash("0x01"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want caller context cancellation, got %v", err)
	}
}

func TestDecodeBatchCreatedStrict(t *testing.T) {
	batchID := [32]byte{5}
	owner := common.HexToAddress(testOwnerStr)
	log := handBatchCreatedLog(t, batchID, owner, 20, 16, true, big.NewInt(1), big.NewInt(1))
	c := clientForURL(t, testRPCURL)

	wrongContract := log
	wrongContract.Address = common.HexToAddress("0x3333333333333333333333333333333333333333")
	if _, err := c.DecodeBatchCreated([]types.Log{wrongContract}, BatchCreatedExpectation{Owner: owner, Depth: 20, BucketDepth: 16, Immutable: true}); err != ErrBatchCreatedNotFound {
		t.Fatalf("wrong contract: want ErrBatchCreatedNotFound, got %v", err)
	}

	wrongTopic := log
	wrongTopic.Topics = []common.Hash{common.HexToHash("0x1234")}
	if _, err := c.DecodeBatchCreated([]types.Log{wrongTopic}, BatchCreatedExpectation{Owner: owner, Depth: 20, BucketDepth: 16, Immutable: true}); err != ErrBatchCreatedNotFound {
		t.Fatalf("wrong topic: want ErrBatchCreatedNotFound, got %v", err)
	}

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

func TestRPCEnvelopeValidation(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		wantErr error
	}{
		{"wrong jsonrpc version", `{"jsonrpc":"1.0","id":1,"result":"0x1"}`, ErrRPCBadResponse},
		{"missing jsonrpc", `{"id":1,"result":"0x1"}`, ErrRPCBadResponse},
		{"both result and error", `{"jsonrpc":"2.0","id":1,"result":"0x1","error":{"code":-1,"message":"x"}}`, ErrRPCBadResponse},
		{"neither result nor error", `{"jsonrpc":"2.0","id":1}`, ErrRPCBadResponse},
		{"null error only", `{"jsonrpc":"2.0","id":1,"error":null}`, ErrRPCBadResponse},
		{"null success", `{"jsonrpc":"2.0","id":1,"result":null}`, ErrRPCBadResponse},
		{"error envelope", `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"boom"}}`, ErrRPCError},
		{"malformed json", `not json`, ErrRPCBadResponse},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.ReadAll(r.Body)
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tc.body)
			}))
			defer ts.Close()
			c := clientForURL(t, ts.URL)
			if _, err := c.ChainID(context.Background()); err != tc.wantErr {
				t.Fatalf("want %v, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestRPCErrorIsFixedAndDataFree(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"scripted failure"}}`)
	}))
	defer ts.Close()
	c := clientForURL(t, ts.URL)
	_, err := c.ChainID(context.Background())
	if err != ErrRPCError {
		t.Fatalf("want ErrRPCError, got %v", err)
	}
	if strings.Contains(err.Error(), "scripted failure") || strings.Contains(err.Error(), ts.URL) {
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

func TestRPCRejectsNonCanonicalQuantity(t *testing.T) {
	c, srv := newScriptedClient(t, func(string, []json.RawMessage) (any, bool) {
		return nil, true
	})
	srv.chainID = "0x01" // canonical quantities have no leading zero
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
	if _, err := c.ChainID(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancelled request must return the caller error, got %v", err)
	}
	ts.CloseClientConnections()
}

func TestRequestSizeBound(t *testing.T) {
	c, srv := newScriptedClient(t, func(string, []json.RawMessage) (any, bool) {
		return nil, true
	})
	_, err := c.EstimateGas(context.Background(), common.HexToAddress(testOwnerStr),
		common.HexToAddress(testPostage), make([]byte, maxRPCRequestBytes+1))
	if err != ErrRPCRequestTooLarge {
		t.Fatalf("want ErrRPCRequestTooLarge, got %v", err)
	}
	if n := len(srv.callsFor("eth_estimateGas")); n != 0 {
		t.Fatalf("oversized request must not be sent, got %d calls", n)
	}
}

func TestNewClientClonesEndpoint(t *testing.T) {
	var (
		mu  sync.Mutex
		got string
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = r.URL.Path
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":"`+hexQuantity(testChainID)+`"}`)
	}))
	defer ts.Close()

	endpoint := mustURL(t, ts.URL+"/original")
	cfg := testChainConfig(ts.URL)
	cfg.RPCURL = endpoint
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	endpoint.Path = "/mutated"

	if _, err := c.ChainID(context.Background()); err != nil {
		t.Fatalf("ChainID: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if got != "/original" {
		t.Fatalf("endpoint was not cloned: request hit %q, want /original", got)
	}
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
