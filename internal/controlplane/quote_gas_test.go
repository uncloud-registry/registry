package controlplane

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	incentivesabi "github.com/ethersphere/go-storage-incentives-abi/abi"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
)

// contractFaithfulChain is a JSON-RPC fake whose eth_estimateGas behaves like
// the real BZZ token and PostageStamp contracts for a freshly generated,
// unfunded, un-approved registry owner: approve estimates succeed, while
// createBatch/topUp estimates revert (no balance, no allowance).
type contractFaithfulChain struct {
	mu             sync.Mutex
	postageEstimts int
}

func (c *contractFaithfulChain) postageEstimates() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.postageEstimts
}

func (c *contractFaithfulChain) client(t *testing.T) *chainpkg.Client {
	t.Helper()
	parsed, err := abi.JSON(strings.NewReader(incentivesabi.TestnetPostageStampABI))
	if err != nil {
		t.Fatal(err)
	}
	selector := func(name string) string { return "0x" + hex.EncodeToString(parsed.Methods[name].ID) }
	word := func(v uint64) string { return "0x" + fmt.Sprintf("%064x", v) }
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     uint64            `json:"id"`
			Method string            `json:"method"`
			Params []json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad rpc", http.StatusBadRequest)
			return
		}
		var tx struct {
			To    string `json:"to"`
			Input string `json:"input"`
		}
		if len(req.Params) > 0 {
			_ = json.Unmarshal(req.Params[0], &tx)
		}
		reply := map[string]any{"jsonrpc": "2.0", "id": req.ID}
		switch req.Method {
		case "eth_chainId":
			reply["result"] = "0xaa36a7"
		case "eth_blockNumber":
			reply["result"] = "0x64"
		case "eth_gasPrice":
			reply["result"] = "0x3b9aca00" // 1 gwei
		case "eth_estimateGas":
			if common.HexToAddress(tx.To) == testPostageContract {
				c.mu.Lock()
				c.postageEstimts++
				c.mu.Unlock()
				reply["error"] = map[string]any{"code": 3, "message": "execution reverted: ERC20: insufficient allowance"}
				break
			}
			reply["result"] = "0xb4ad" // 46253, measured approve estimate
		case "eth_call":
			switch {
			case strings.HasPrefix(tx.Input, selector("lastPrice")):
				reply["result"] = word(24000)
			case strings.HasPrefix(tx.Input, selector("minimumValidityBlocks")):
				reply["result"] = word(12)
			case strings.HasPrefix(tx.Input, selector("paused")):
				reply["result"] = word(0)
			default:
				reply["result"] = word(0)
			}
		default:
			reply["result"] = "0x0"
		}
		_ = json.NewEncoder(w).Encode(reply)
	})
	u, _ := url.Parse("http://chain.local/rpc")
	client, err := chainpkg.NewClientWithHTTPClient(chainpkg.Config{
		ChainID: testExecutorChainID, Name: "local", RPCURL: u,
		BZZToken: testBZZToken, PostageContract: testPostageContract,
		ExplorerURL: u, NativeSymbol: "ETH", BlockTime: time.Second,
		QuoteTTL: time.Minute, GasMarginBPS: 2000, ReceiptTimeout: time.Second,
	}, &http.Client{Transport: localHandlerTransport{handler: handler}})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// requiredNative is what a node demands to accept the approve and the
// follow-up batch transaction: sum(gasLimit) * maxFeePerGas.
func requiredNative(gasLimits uint64, feeCap *big.Int) *big.Int {
	return new(big.Int).Mul(new(big.Int).SetUint64(gasLimits), feeCap)
}

func TestChainQuoteSourceQuoteWorksForUnapprovedOwner(t *testing.T) {
	fake := &contractFaithfulChain{}
	src := NewChainQuoteSource(fake.client(t), testBZZToken, testPostageContract, time.Second, time.Minute, 2000)
	owner := common.HexToAddress("0x3333333333333333333333333333333333333333")

	priced, err := src.Quote(context.Background(), owner, RegistryQuoteInputs{SizeBytes: 1 << 30, DurationDays: 30, Redundancy: "medium"})
	if err != nil {
		t.Fatalf("Quote for an unfunded, un-approved owner: %v", err)
	}
	if n := fake.postageEstimates(); n != 0 {
		t.Fatalf("Quote estimated %d PostageStamp calls; they always revert before approval", n)
	}
	q := priced.Quote
	if q.ApproveGas != 55504 { // ceil(46253 * 1.2): estimate plus gas margin
		t.Fatalf("ApproveGas = %d, want estimate+margin 55504", q.ApproveGas)
	}
	if q.CreateGas != createBatchGasLimit {
		t.Fatalf("CreateGas = %d, want createBatchGasLimit %d", q.CreateGas, createBatchGasLimit)
	}
	if q.CreateGas != 600_000 {
		t.Fatalf("CreateGas budget = %d, want 600000", q.CreateGas)
	}
	need := requiredNative(q.ApproveGas+q.CreateGas, priced.GasFeeCap)
	if q.NativeGasCost.Cmp(need) < 0 {
		t.Fatalf("quoted native %s is below the node submission requirement %s", q.NativeGasCost, need)
	}
	// Funding exactly what the dashboard sends must satisfy the purchase gate.
	if !fundedForQuote(chainpkg.Balances{BZZ: new(big.Int).Set(q.TotalBZZ), Native: new(big.Int).Set(q.NativeGasCost)}, priced) {
		t.Fatal("funding exactly the quoted BZZ and native amounts does not satisfy fundedForQuote")
	}
}

func TestChainQuoteSourceQuoteTopUpWorksForUnapprovedOwner(t *testing.T) {
	fake := &contractFaithfulChain{}
	src := NewChainQuoteSource(fake.client(t), testBZZToken, testPostageContract, time.Second, time.Minute, 2000)
	owner := common.HexToAddress("0x3333333333333333333333333333333333333333")

	pricing, err := src.QuoteTopUp(context.Background(), owner, testBatchID("topup-unapproved"), 20, 30)
	if err != nil {
		t.Fatalf("QuoteTopUp for an un-approved owner: %v", err)
	}
	if n := fake.postageEstimates(); n != 0 {
		t.Fatalf("QuoteTopUp estimated %d PostageStamp calls; they always revert before approval", n)
	}
	if pricing.ApproveGas != 55504 { // ceil(46253 * 1.2): estimate plus gas margin
		t.Fatalf("ApproveGas = %d, want estimate+margin 55504", pricing.ApproveGas)
	}
	if pricing.TopUpGas != topUpGasLimit {
		t.Fatalf("TopUpGas = %d, want topUpGasLimit %d", pricing.TopUpGas, topUpGasLimit)
	}
	if pricing.TopUpGas != 350_000 {
		t.Fatalf("TopUpGas budget = %d, want 350000", pricing.TopUpGas)
	}
	need := requiredNative(pricing.ApproveGas+pricing.TopUpGas, pricing.GasFeeCap)
	if pricing.NativeGasCost.Cmp(need) < 0 {
		t.Fatalf("quoted native %s is below the node submission requirement %s", pricing.NativeGasCost, need)
	}
}
