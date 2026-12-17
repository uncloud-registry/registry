package chain

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
)

var (
	_ FundingReader = (*Client)(nil)
	_ PostageReader = (*Client)(nil)
)

// maxRPCResponseBytes bounds a single JSON-RPC response. Receipts can be large,
// so the bound is generous but finite; anything beyond it is rejected before
// decoding.
const maxRPCResponseBytes = 4 << 20

// maxRPCRequestBytes bounds an outbound JSON-RPC request before it is sent.
const maxRPCRequestBytes = 1 << 20

// defaultRPCTimeout bounds a call whose context carries no deadline.
const defaultRPCTimeout = 30 * time.Second

// Fixed, data-free public errors. None carries a URL, request body, response
// body, calldata, address, or credential.
var (
	ErrRPCError             = errors.New("chain: rpc returned an error")
	ErrRPCUnavailable       = errors.New("chain: rpc unavailable")
	ErrRPCBadResponse       = errors.New("chain: malformed rpc response")
	ErrRPCResponseTooLarge  = errors.New("chain: rpc response too large")
	ErrRPCRequestTooLarge   = errors.New("chain: rpc request too large")
	ErrChainIDMismatch      = errors.New("chain: rpc chain id does not match configuration")
	ErrReceiptTimeout       = errors.New("chain: receipt not available before timeout")
	ErrBatchCreatedNotFound = errors.New("chain: BatchCreated event not found")
	ErrBatchCreatedMismatch = errors.New("chain: BatchCreated event does not match request")
	ErrBatchCreatedDecode   = errors.New("chain: BatchCreated event could not be decoded")
	// ErrTransactionAlreadyKnown and ErrTransactionReplacementUnderpriced are
	// the two idempotent eth_sendRawTransaction outcomes for identical bytes:
	// the transaction is already in the mempool (or an identical replacement
	// was rejected as underpriced). Callers must treat both as broadcast
	// success and continue to receipt polling.
	ErrTransactionAlreadyKnown           = errors.New("chain: transaction already known")
	ErrTransactionReplacementUnderpriced = errors.New("chain: transaction replacement underpriced")
	// ErrTransactionNonceTooLow means the sender nonce is already used: the
	// identical transaction may already be mined. Callers must prove it with a
	// transaction-by-hash lookup before treating it as broadcast.
	ErrTransactionNonceTooLow = errors.New("chain: transaction nonce too low")
	errInvalidAmount          = errors.New("chain: amount must be positive")
	errInvalidConfig          = errors.New("chain: invalid configuration")
)

// Client is the bounded JSON-RPC read client. It is safe for concurrent use.
type Client struct {
	cfg               Config
	endpoint          string
	postage           common.Address
	bzz               common.Address
	batchCreatedTopic common.Hash
	httpClient        *http.Client
	nextID            atomic.Uint64
}

// NewClient validates cfg and returns a read client. It dials nothing; the
// first call opens a connection lazily. The validated endpoint is captured as
// an immutable string so later mutation of the caller's URL cannot change
// where requests go or race with calls.
func NewClient(cfg Config) (*Client, error) {
	return NewClientWithHTTPClient(cfg, &http.Client{})
}

// NewClientWithHTTPClient is the same production JSON-RPC client with an
// explicit transport seam. Production callers use NewClient; deterministic
// local integration tests use this constructor to route the exact HTTP
// protocol through an in-process scripted handler.
func NewClientWithHTTPClient(cfg Config, client *http.Client) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errors.New("chain: http client is required")
	}
	return &Client{
		cfg:               cfg,
		endpoint:          cfg.RPCURL.String(),
		postage:           cfg.PostageContract,
		bzz:               cfg.BZZToken,
		batchCreatedTopic: postageABI.Events["BatchCreated"].ID,
		httpClient:        client,
	}, nil
}

// Validate rejects a chain configuration that could not be used safely, before
// any RPC call. Errors name the offending field and never echo a value.
func (c Config) Validate() error {
	if c.ChainID == 0 {
		return errors.New("chain: chain id must be positive")
	}
	if !safeChainName(c.Name) {
		return errors.New("chain: name must be a lowercase alphanumeric/hyphen token")
	}
	if err := validateRPCEndpoint(c.RPCURL); err != nil {
		return err
	}
	if c.BZZToken == (common.Address{}) {
		return errors.New("chain: BZZ token address is required")
	}
	if c.PostageContract == (common.Address{}) {
		return errors.New("chain: postage contract address is required")
	}
	if err := validateExplorerEndpoint(c.ExplorerURL); err != nil {
		return err
	}
	if !safeNativeSymbol(c.NativeSymbol) {
		return errors.New("chain: native symbol must be a short alphanumeric token")
	}
	if c.BlockTime <= 0 {
		return errors.New("chain: block time must be positive")
	}
	if c.QuoteTTL <= 0 {
		return errors.New("chain: quote TTL must be positive")
	}
	if c.ReceiptTimeout <= 0 {
		return errors.New("chain: receipt timeout must be positive")
	}
	if c.GasMarginBPS == 0 || c.GasMarginBPS > 10_000 {
		return errors.New("chain: gas margin must be in (0, 10000] basis points")
	}
	return nil
}

func safeChainName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	if name[0] == '-' || name[len(name)-1] == '-' {
		return false
	}
	for i := 0; i < len(name); i++ {
		ch := name[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '-' {
			continue
		}
		return false
	}
	return true
}

func safeNativeSymbol(sym string) bool {
	if sym == "" || len(sym) > 16 {
		return false
	}
	for i := 0; i < len(sym); i++ {
		ch := sym[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') {
			continue
		}
		return false
	}
	return true
}

func validateRPCEndpoint(u *url.URL) error {
	if u == nil {
		return errors.New("chain: rpc url is required")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return errors.New("chain: rpc url must be http or https")
	}
	if u.Host == "" || u.Hostname() == "" {
		return errors.New("chain: rpc url must carry a host")
	}
	if u.User != nil {
		return errors.New("chain: rpc url must not contain userinfo")
	}
	if u.Fragment != "" {
		return errors.New("chain: rpc url must not contain a fragment")
	}
	return nil
}

func validateExplorerEndpoint(u *url.URL) error {
	if u == nil {
		return errors.New("chain: explorer url is required")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return errors.New("chain: explorer url must be http or https")
	}
	if u.Host == "" || u.Hostname() == "" {
		return errors.New("chain: explorer url must carry a host")
	}
	if u.User != nil {
		return errors.New("chain: explorer url must not contain userinfo")
	}
	if u.Fragment != "" {
		return errors.New("chain: explorer url must not contain a fragment")
	}
	return nil
}

// ---------------------------------------------------------------------------
// JSON-RPC transport
// ---------------------------------------------------------------------------

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      uint64 `json:"id"`
	Method  string `json:"method"`
	// Params is omitted entirely for no-argument methods, matching go-ethereum
	// and Bee (which send no "params" key rather than "params":null).
	Params []any `json:"params,omitempty"`
}

// rpcResponse keeps the raw result and error so presence (absent / null /
// non-null) is observable; go-ethereum/Bee send exactly one of them.
type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   json.RawMessage `json:"error"`
}

// callObject is the canonical eth_call transaction object: "to" + "input".
type callObject struct {
	To    common.Address `json:"to"`
	Input hexutil.Bytes  `json:"input"`
}

// estimateGasObject is the canonical eth_estimateGas transaction object. It
// carries the funding/sender address as "from" and is sent on its own, with no
// trailing "latest" block tag.
type estimateGasObject struct {
	From  common.Address `json:"from"`
	To    common.Address `json:"to"`
	Input hexutil.Bytes  `json:"input"`
}

type rpcErrorObject struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// call performs one bounded, cancellable JSON-RPC request and returns the raw
// result. The outbound body and inbound response are hard-bounded before use.
// An RPC-level error is collapsed to the fixed ErrRPCError sentinel.
func (c *Client) call(ctx context.Context, method string, params []any) (json.RawMessage, error) {
	result, rpcErr, err := c.callEnvelope(ctx, method, params)
	if err != nil {
		return nil, err
	}
	if rpcErr != nil {
		return nil, ErrRPCError
	}
	return result, nil
}

// callEnvelope is call plus the decoded RPC error object. Only broadcast needs
// the message (to classify already-known/underpriced); every other caller uses
// call's fixed sentinel.
func (c *Client) callEnvelope(ctx context.Context, method string, params []any) (json.RawMessage, *rpcErrorObject, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
	}

	id := c.nextID.Add(1)
	body, err := json.Marshal(rpcRequest{JSONRPC: "2.0", ID: id, Method: method, Params: params})
	if err != nil {
		return nil, nil, ErrRPCBadResponse
	}
	if len(body) > maxRPCRequestBytes {
		return nil, nil, ErrRPCRequestTooLarge
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, nil, errInvalidConfig
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, nil, ctxErr
		}
		return nil, nil, ErrRPCUnavailable
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, nil, ErrRPCUnavailable
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxRPCResponseBytes+1))
	if err != nil {
		return nil, nil, ErrRPCUnavailable
	}
	if len(data) > maxRPCResponseBytes {
		return nil, nil, ErrRPCResponseTooLarge
	}
	var env rpcResponse
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, nil, ErrRPCBadResponse
	}
	if env.JSONRPC != "2.0" {
		return nil, nil, ErrRPCBadResponse
	}
	hasResult := len(env.Result) > 0
	hasError := len(env.Error) > 0 && !isNullResult(env.Error)
	if hasResult == hasError {
		// Both present, or neither present: not a valid single-result envelope.
		return nil, nil, ErrRPCBadResponse
	}
	if !jsonIDEquals(env.ID, id) {
		return nil, nil, ErrRPCBadResponse
	}
	if hasError {
		var rpcErr rpcErrorObject
		if err := json.Unmarshal(env.Error, &rpcErr); err != nil {
			// Preserve call's historical ErrRPCError classification for any
			// non-null error shape we cannot decode.
			return nil, &rpcErrorObject{}, nil
		}
		return nil, &rpcErr, nil
	}
	return env.Result, nil, nil
}

func jsonIDEquals(raw json.RawMessage, want uint64) bool {
	var got uint64
	if err := json.Unmarshal(raw, &got); err != nil {
		return false
	}
	return got == want
}

// parseQuantity decodes a canonical JSON-RPC quantity: 0x-prefixed lowercase
// hex, no leading zeros ("0x0" is the sole zero form).
func parseQuantity(raw json.RawMessage) (*big.Int, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, ErrRPCBadResponse
	}
	if len(s) < 3 || !strings.HasPrefix(s, "0x") {
		return nil, ErrRPCBadResponse
	}
	body := s[2:]
	for i := 0; i < len(body); i++ {
		ch := body[i]
		if (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') {
			continue
		}
		return nil, ErrRPCBadResponse
	}
	if len(body) > 1 && body[0] == '0' {
		return nil, ErrRPCBadResponse
	}
	v, ok := new(big.Int).SetString(body, 16)
	if !ok {
		return nil, ErrRPCBadResponse
	}
	return v, nil
}

func (c *Client) ethCall(ctx context.Context, to common.Address, data []byte) ([]byte, error) {
	raw, err := c.call(ctx, "eth_call", []any{callObject{To: to, Input: data}, "latest"})
	if err != nil {
		return nil, err
	}
	if isNullResult(raw) {
		return nil, ErrRPCBadResponse
	}
	var out hexutil.Bytes
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, ErrRPCBadResponse
	}
	return out, nil
}

// verifyChain proves the endpoint serves the configured chain before any other
// data from it is trusted. Every public operation calls it exactly once.
func (c *Client) verifyChain(ctx context.Context) error {
	_, err := c.ChainID(ctx)
	return err
}

// ---------------------------------------------------------------------------
// Reads
// ---------------------------------------------------------------------------

// ChainID reads eth_chainId and requires it to match the configured chain.
func (c *Client) ChainID(ctx context.Context) (uint64, error) {
	raw, err := c.call(ctx, "eth_chainId", nil)
	if err != nil {
		return 0, err
	}
	v, err := parseQuantity(raw)
	if err != nil {
		return 0, err
	}
	if !v.IsUint64() || v.Uint64() != c.cfg.ChainID {
		return 0, ErrChainIDMismatch
	}
	return v.Uint64(), nil
}

// Economics reads lastPrice, minimumValidityBlocks, paused, and the current
// block, after verifying the RPC endpoint serves the configured chain.
func (c *Client) Economics(ctx context.Context) (Economics, error) {
	if err := c.verifyChain(ctx); err != nil {
		return Economics{}, err
	}
	lastPrice, err := c.uint64Property(ctx, "lastPrice")
	if err != nil {
		return Economics{}, err
	}
	minValidity, err := c.uint64Property(ctx, "minimumValidityBlocks")
	if err != nil {
		return Economics{}, err
	}
	paused, err := c.boolProperty(ctx, "paused")
	if err != nil {
		return Economics{}, err
	}
	block, err := c.currentBlock(ctx)
	if err != nil {
		return Economics{}, err
	}
	return Economics{
		LastPrice:             lastPrice,
		MinimumValidityBlocks: minValidity,
		Paused:                paused,
		BlockNumber:           block,
	}, nil
}

func (c *Client) uint64Property(ctx context.Context, name string) (uint64, error) {
	calldata, err := postageABI.Pack(name)
	if err != nil {
		return 0, ErrRPCBadResponse
	}
	out, err := c.ethCall(ctx, c.postage, calldata)
	if err != nil {
		return 0, err
	}
	results, err := postageABI.Unpack(name, out)
	if err != nil || len(results) != 1 {
		return 0, ErrRPCBadResponse
	}
	v, ok := results[0].(uint64)
	if !ok {
		return 0, ErrRPCBadResponse
	}
	return v, nil
}

func (c *Client) boolProperty(ctx context.Context, name string) (bool, error) {
	calldata, err := postageABI.Pack(name)
	if err != nil {
		return false, ErrRPCBadResponse
	}
	out, err := c.ethCall(ctx, c.postage, calldata)
	if err != nil {
		return false, err
	}
	results, err := postageABI.Unpack(name, out)
	if err != nil || len(results) != 1 {
		return false, ErrRPCBadResponse
	}
	v, ok := results[0].(bool)
	if !ok {
		return false, ErrRPCBadResponse
	}
	return v, nil
}

// GasPrice reads the node's current gas price after verifying the endpoint
// serves the configured chain.
func (c *Client) GasPrice(ctx context.Context) (*big.Int, error) {
	if err := c.verifyChain(ctx); err != nil {
		return nil, err
	}
	raw, err := c.call(ctx, "eth_gasPrice", nil)
	if err != nil {
		return nil, err
	}
	v, err := parseQuantity(raw)
	if err != nil {
		return nil, err
	}
	if v.Sign() <= 0 {
		return nil, ErrRPCBadResponse
	}
	return v, nil
}

func (c *Client) currentBlock(ctx context.Context) (uint64, error) {
	raw, err := c.call(ctx, "eth_blockNumber", nil)
	if err != nil {
		return 0, err
	}
	v, err := parseQuantity(raw)
	if err != nil {
		return 0, err
	}
	if !v.IsUint64() {
		return 0, ErrRPCBadResponse
	}
	return v.Uint64(), nil
}

// Balances reads the native gas balance and the ERC-20 BZZ balance of owner.
func (c *Client) Balances(ctx context.Context, owner common.Address) (Balances, error) {
	if err := c.verifyChain(ctx); err != nil {
		return Balances{}, err
	}
	nativeRaw, err := c.call(ctx, "eth_getBalance", []any{owner, "latest"})
	if err != nil {
		return Balances{}, err
	}
	native, err := parseQuantity(nativeRaw)
	if err != nil {
		return Balances{}, err
	}
	calldata, err := EncodeBalanceOf(owner)
	if err != nil {
		return Balances{}, err
	}
	out, err := c.ethCall(ctx, c.bzz, calldata)
	if err != nil {
		return Balances{}, err
	}
	results, err := erc20ABI.Unpack("balanceOf", out)
	if err != nil || len(results) != 1 {
		return Balances{}, ErrRPCBadResponse
	}
	bzz, ok := results[0].(*big.Int)
	if !ok {
		return Balances{}, ErrRPCBadResponse
	}
	return Balances{Native: native, BZZ: bzz}, nil
}

// Batch reads batches(bytes32) for id.
func (c *Client) Batch(ctx context.Context, id [32]byte) (BatchState, error) {
	if err := c.verifyChain(ctx); err != nil {
		return BatchState{}, err
	}
	calldata, err := postageABI.Pack("batches", common.BytesToHash(id[:]))
	if err != nil {
		return BatchState{}, ErrRPCBadResponse
	}
	out, err := c.ethCall(ctx, c.postage, calldata)
	if err != nil {
		return BatchState{}, err
	}
	var res struct {
		Owner                  common.Address
		Depth                  uint8
		BucketDepth            uint8
		ImmutableFlag          bool
		NormalisedBalance      *big.Int
		LastUpdatedBlockNumber *big.Int
	}
	if err := postageABI.UnpackIntoInterface(&res, "batches", out); err != nil {
		return BatchState{}, ErrRPCBadResponse
	}
	return BatchState{
		Owner:                  res.Owner,
		Depth:                  res.Depth,
		BucketDepth:            res.BucketDepth,
		Immutable:              res.ImmutableFlag,
		NormalisedBalance:      res.NormalisedBalance,
		LastUpdatedBlockNumber: res.LastUpdatedBlockNumber,
	}, nil
}

// EstimateGas estimates gas for a call from the funding/sender address to to
// with data via eth_estimateGas.
func (c *Client) EstimateGas(ctx context.Context, from common.Address, to common.Address, data []byte) (uint64, error) {
	if err := c.verifyChain(ctx); err != nil {
		return 0, err
	}
	raw, err := c.call(ctx, "eth_estimateGas", []any{estimateGasObject{From: from, To: to, Input: data}})
	if err != nil {
		return 0, err
	}
	v, err := parseQuantity(raw)
	if err != nil {
		return 0, err
	}
	if !v.IsUint64() {
		return 0, ErrRPCBadResponse
	}
	return v.Uint64(), nil
}

// Broadcast sends an already-signed raw transaction via
// eth_sendRawTransaction after verifying the endpoint serves the configured
// chain. The returned hash must equal the locally computed transaction hash;
// identical-byte already-known/underpriced errors are exposed as the fixed
// idempotent sentinels. It never signs, mutates the bytes, or retries here.
func (c *Client) Broadcast(ctx context.Context, raw []byte) error {
	if len(raw) == 0 {
		return ErrRPCBadResponse
	}
	if len(raw) > maxRPCRequestBytes {
		return ErrRPCRequestTooLarge
	}
	var tx types.Transaction
	if err := tx.UnmarshalBinary(raw); err != nil {
		return ErrRPCBadResponse
	}
	if tx.ChainId() == nil || !tx.ChainId().IsUint64() || tx.ChainId().Uint64() != c.cfg.ChainID {
		return ErrRPCBadResponse
	}
	if to := tx.To(); to == nil || (*to != c.bzz && *to != c.postage) {
		return ErrRPCBadResponse
	}
	if tx.Value().Sign() != 0 {
		return ErrRPCBadResponse
	}
	if err := c.verifyChain(ctx); err != nil {
		return err
	}
	result, rpcErr, err := c.callEnvelope(ctx, "eth_sendRawTransaction", []any{hexutil.Encode(raw)})
	if err != nil {
		return err
	}
	if rpcErr != nil {
		msg := strings.ToLower(rpcErr.Message)
		switch {
		case strings.Contains(msg, "already known"),
			strings.Contains(msg, "known transaction"),
			strings.Contains(msg, "alreadyknown"):
			return ErrTransactionAlreadyKnown
		case strings.Contains(msg, "replacement transaction underpriced"),
			strings.Contains(msg, "replacement underpriced"):
			return ErrTransactionReplacementUnderpriced
		case strings.Contains(msg, "nonce too low"):
			return ErrTransactionNonceTooLow
		default:
			return ErrRPCError
		}
	}
	var got common.Hash
	if err := json.Unmarshal(result, &got); err != nil {
		return ErrRPCBadResponse
	}
	if got != tx.Hash() {
		return ErrRPCBadResponse
	}
	return nil
}

// TransactionByHash reports whether the exact transaction is known to the
// endpoint. A null result is absent, not an error. A non-null result must carry
// the requested hash, decode canonically to a transaction whose computed hash
// and chain id match the request; anything else is rejected as malformed.
func (c *Client) TransactionByHash(ctx context.Context, hash common.Hash) (bool, error) {
	if hash == (common.Hash{}) {
		return false, ErrRPCBadResponse
	}
	if err := c.verifyChain(ctx); err != nil {
		return false, err
	}
	raw, err := c.call(ctx, "eth_getTransactionByHash", []any{hash})
	if err != nil {
		return false, err
	}
	if isNullResult(raw) {
		return false, nil
	}
	var identity struct {
		Hash common.Hash `json:"hash"`
	}
	if err := json.Unmarshal(raw, &identity); err != nil || identity.Hash != hash {
		return false, ErrRPCBadResponse
	}
	var tx types.Transaction
	if err := json.Unmarshal(raw, &tx); err != nil {
		return false, ErrRPCBadResponse
	}
	if tx.Hash() != hash {
		return false, ErrRPCBadResponse
	}
	if tx.ChainId() == nil || !tx.ChainId().IsUint64() || tx.ChainId().Uint64() != c.cfg.ChainID {
		return false, ErrRPCBadResponse
	}
	return true, nil
}

// ---------------------------------------------------------------------------
// Receipts
// ---------------------------------------------------------------------------

// Receipt verifies the chain id once, then polls eth_getTransactionReceipt
// until the client-owned timeout. A null result is pending; a successful
// receipt carries its logs; a reverted receipt carries none. A caller
// cancellation or deadline is returned as the caller's context error, never as
// ErrReceiptTimeout.
func (c *Client) Receipt(ctx context.Context, tx common.Hash) (ReceiptState, error) {
	parent := ctx
	if err := c.verifyChain(parent); err != nil {
		return ReceiptState{}, err
	}

	ctx, cancel := context.WithTimeout(parent, c.cfg.ReceiptTimeout)
	defer cancel()

	interval := c.cfg.BlockTime / 2
	if interval <= 0 || interval > time.Second {
		interval = time.Second
	}
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	}

	for {
		raw, err := c.call(ctx, "eth_getTransactionReceipt", []any{tx})
		if err != nil {
			if parentErr := parent.Err(); parentErr != nil {
				return ReceiptState{}, parentErr
			}
			if ctx.Err() != nil {
				return ReceiptState{}, ErrReceiptTimeout
			}
			return ReceiptState{}, err
		}
		if isNullResult(raw) {
			select {
			case <-ctx.Done():
				if parentErr := parent.Err(); parentErr != nil {
					return ReceiptState{}, parentErr
				}
				return ReceiptState{}, ErrReceiptTimeout
			case <-time.After(interval):
			}
			continue
		}
		return decodeReceipt(raw, tx)
	}
}

func isNullResult(raw json.RawMessage) bool {
	return string(bytes.TrimSpace(raw)) == "null"
}

type rpcLog struct {
	Address     common.Address `json:"address"`
	Topics      []common.Hash  `json:"topics"`
	Data        hexutil.Bytes  `json:"data"`
	BlockNumber hexutil.Uint64 `json:"blockNumber"`
	TxHash      common.Hash    `json:"transactionHash"`
	TxIndex     hexutil.Uint   `json:"transactionIndex"`
	BlockHash   common.Hash    `json:"blockHash"`
	Index       hexutil.Uint   `json:"logIndex"`
	Removed     bool           `json:"removed"`
}

type rpcReceipt struct {
	TxHash      json.RawMessage `json:"transactionHash"`
	BlockNumber json.RawMessage `json:"blockNumber"`
	Status      json.RawMessage `json:"status"`
	Logs        []rpcLog        `json:"logs"`
}

// decodeReceipt requires the transaction hash, block number, and status to be
// present and non-null, and requires the returned hash to equal the requested
// one. A successful receipt (status 1) carries its logs; a reverted receipt
// (status 0) carries none; any other status is malformed.
func decodeReceipt(raw json.RawMessage, want common.Hash) (ReceiptState, error) {
	var r rpcReceipt
	if err := json.Unmarshal(raw, &r); err != nil {
		return ReceiptState{}, ErrRPCBadResponse
	}
	if !receiptFieldPresent(r.TxHash) || !receiptFieldPresent(r.BlockNumber) || !receiptFieldPresent(r.Status) {
		return ReceiptState{}, ErrRPCBadResponse
	}
	var gotTx common.Hash
	if err := json.Unmarshal(r.TxHash, &gotTx); err != nil {
		return ReceiptState{}, ErrRPCBadResponse
	}
	if gotTx != want {
		return ReceiptState{}, ErrRPCBadResponse
	}
	block, err := parseQuantity(r.BlockNumber)
	if err != nil || !block.IsUint64() {
		return ReceiptState{}, ErrRPCBadResponse
	}
	status, err := parseQuantity(r.Status)
	if err != nil || !status.IsUint64() {
		return ReceiptState{}, ErrRPCBadResponse
	}

	switch status.Uint64() {
	case 1:
		logs := make([]types.Log, 0, len(r.Logs))
		for _, l := range r.Logs {
			logs = append(logs, types.Log{
				Address:     l.Address,
				Topics:      l.Topics,
				Data:        l.Data,
				BlockNumber: uint64(l.BlockNumber),
				TxHash:      l.TxHash,
				TxIndex:     uint(l.TxIndex),
				BlockHash:   l.BlockHash,
				Index:       uint(l.Index),
				Removed:     l.Removed,
			})
		}
		return ReceiptState{Status: ReceiptSuccess, TxHash: gotTx, BlockNumber: block.Uint64(), Logs: logs}, nil
	case 0:
		return ReceiptState{Status: ReceiptReverted, TxHash: gotTx, BlockNumber: block.Uint64()}, nil
	default:
		return ReceiptState{}, ErrRPCBadResponse
	}
}

// receiptFieldPresent reports whether a raw JSON field was present and not the
// JSON null literal.
func receiptFieldPresent(raw json.RawMessage) bool {
	return len(raw) > 0 && !isNullResult(raw)
}

// DecodeBatchCreated finds a BatchCreated event emitted by the configured
// postage contract with the matching event topic and returns it, requiring the
// owner/depth/bucketDepth/immutable fields to match expected. A candidate log
// from the right contract and topic whose fields do not match is rejected, not
// skipped.
func (c *Client) DecodeBatchCreated(logs []types.Log, expected BatchCreatedExpectation) (BatchCreated, error) {
	for _, l := range logs {
		if l.Address != c.postage {
			continue
		}
		if len(l.Topics) == 0 || l.Topics[0] != c.batchCreatedTopic {
			continue
		}
		created, err := decodeBatchCreatedEvent(l)
		if err != nil {
			return BatchCreated{}, err
		}
		if created.Owner != expected.Owner ||
			created.Depth != expected.Depth ||
			created.BucketDepth != expected.BucketDepth ||
			created.Immutable != expected.Immutable {
			return BatchCreated{}, ErrBatchCreatedMismatch
		}
		return created, nil
	}
	return BatchCreated{}, ErrBatchCreatedNotFound
}

func decodeBatchCreatedEvent(l types.Log) (BatchCreated, error) {
	if len(l.Data) == 0 {
		return BatchCreated{}, ErrBatchCreatedDecode
	}
	var ev struct {
		BatchId           [32]byte
		TotalAmount       *big.Int
		NormalisedBalance *big.Int
		Owner             common.Address
		Depth             uint8
		BucketDepth       uint8
		ImmutableFlag     bool
	}
	if err := postageABI.UnpackIntoInterface(&ev, "BatchCreated", l.Data); err != nil {
		return BatchCreated{}, ErrBatchCreatedDecode
	}
	var indexed abi.Arguments
	for _, arg := range postageABI.Events["BatchCreated"].Inputs {
		if arg.Indexed {
			indexed = append(indexed, arg)
		}
	}
	if err := abi.ParseTopics(&ev, indexed, l.Topics[1:]); err != nil {
		return BatchCreated{}, ErrBatchCreatedDecode
	}
	return BatchCreated{
		BatchID:           ev.BatchId,
		TotalAmount:       ev.TotalAmount,
		NormalisedBalance: ev.NormalisedBalance,
		Owner:             ev.Owner,
		Depth:             ev.Depth,
		BucketDepth:       ev.BucketDepth,
		Immutable:         ev.ImmutableFlag,
	}, nil
}
