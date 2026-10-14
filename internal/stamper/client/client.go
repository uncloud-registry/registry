// Package client is the registry-side HTTP client for the control plane's
// batch stamp service. It implements chunkstore.Stamper so the windowed putter
// (Task 2.6) can stamp a whole chunk window with one StampMany round trip.
//
// Error contract: every failure reduces to a fixed sentinel with no secret,
// batch, address, stamp, or URL material. The permanent status classes wrap
// chunkstore.ErrPermanent so downstream gateway/putter retry logic treats them
// as terminal; the transient class (ErrUnavailable) is retried by this client
// and remains retryable to callers. ErrBadResponse is not retried by the client
// but is deliberately NOT permanent-wrapped: a malformed response is a distinct
// class from a server rejection. Callers must not retry non-permanent errors
// blindly: only ErrUnavailable is safe to retry.
package client

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/publish"
)

// maxPageItems is the server's per-request item cap and the default page size.
const maxPageItems = 2048

// maxResponseBytes bounds a success response. A full page is 2048 stamps of
// 113 bytes: base64 is ceil(113/3)*4 = 152 chars, plus JSON quoting and
// separators, about 160 bytes each (~320 KiB); 4 KiB of slack covers the
// envelope and small pages. Anything larger is ErrBadResponse.
const maxResponseBytes = maxPageItems*160 + 4096

// errorBodyMax bounds the error body read for status classification.
const errorBodyMax = 4096

// drainMax bounds the extra read after a bounded read so a normal error or
// oversize response leaves the connection reusable. A body beyond this plus the
// initial read is simply abandoned.
const drainMax = 64 * 1024

// maxAttempts is the per-page attempt bound (the first try plus two retries).
const maxAttempts = 3

// defaultTimeout is the per-request deadline applied when ctx has no deadline.
const defaultTimeout = 30 * time.Second

// Sentinels. The permanent class wraps chunkstore.ErrPermanent so the
// gateway/putter retry logic can treat it as terminal:
//
//	ErrBadRequest, ErrPaymentRequired, ErrUnauthorized, ErrForbidden,
//	ErrBatchUnknown, ErrBucketFull, ErrIDConflict, ErrBatchExpired,
//	ErrTooManyItems.
//
// ErrUnavailable (retryable) and ErrBadResponse (not retried) do not.
var (
	ErrBadRequest      = fmt.Errorf("stamper client: bad request: %w", chunkstore.ErrPermanent)
	ErrPaymentRequired = fmt.Errorf("stamper client: payment required: %w", chunkstore.ErrPermanent)
	ErrUnauthorized    = fmt.Errorf("stamper client: unauthorized: %w", chunkstore.ErrPermanent)
	ErrForbidden       = fmt.Errorf("stamper client: forbidden: %w", chunkstore.ErrPermanent)
	ErrBatchUnknown    = fmt.Errorf("stamper client: batch unknown: %w", chunkstore.ErrPermanent)
	ErrBucketFull      = fmt.Errorf("stamper client: bucket full: %w", chunkstore.ErrPermanent)
	ErrIDConflict      = fmt.Errorf("stamper client: id conflict: %w", chunkstore.ErrPermanent)
	ErrBatchExpired    = fmt.Errorf("stamper client: batch expired: %w", chunkstore.ErrPermanent)
	ErrTooManyItems    = fmt.Errorf("stamper client: too many items: %w", chunkstore.ErrPermanent)

	// ErrUnavailable is the retryable class: 5xx, transport failures, and
	// response read failures.
	ErrUnavailable = errors.New("stamper client: service unavailable")
	// ErrBadResponse is a malformed or wrong-shaped response. It is never
	// retried and never contributes a stamp.
	ErrBadResponse = errors.New("stamper client: malformed response")
	// ErrInvalidConfig is returned by New for a rejected configuration.
	ErrInvalidConfig = errors.New("stamper client: invalid configuration")
)

// Item is one reservation request. ID zero (swarm.ZeroAddress) means id ==
// addr: no "id" field is sent.
type Item struct{ Addr, ID swarm.Address }

// Config configures a Client. BaseURL, Secret, RegistryID, BatchID and Owner
// are required.
type Config struct {
	BaseURL    string
	Secret     []byte
	RegistryID int64
	// BatchID is the batch whose stamps are expected. Every returned stamp's
	// batch-ID prefix must equal it.
	BatchID swarm.Address
	// Owner is the batch owner's Ethereum address. Required: New rejects the
	// zero address. Every returned stamp's signature must recover to it for the
	// requested chunk address.
	Owner common.Address
	// HTTPClient is used as-is except that redirects are always disabled; nil
	// uses a client with redirects disabled.
	HTTPClient *http.Client
	// Logger, when set, carries only a class/attempt, never request material.
	Logger *slog.Logger
	// PageSize is the items per request; 0 means 2048. Values < 0 or > 2048 are
	// rejected by New.
	PageSize int
	// Timeout is the per-request deadline used only when ctx has no deadline;
	// 0 means 30s.
	Timeout time.Duration
	// Backoff returns the wait before retry attempt (1-based). nil means
	// 100ms, 400ms.
	Backoff func(attempt int) time.Duration
}

// Client is safe for concurrent use; it holds no per-call mutable state.
type Client struct {
	baseURL    string
	secret     []byte
	registryID int64
	batchID    [32]byte
	owner      common.Address
	httpClient *http.Client
	pageSize   int
	timeout    time.Duration
	backoff    func(attempt int) time.Duration
	logger     *slog.Logger
}

var _ chunkstore.Stamper = (*Client)(nil)

// New validates and copies the configuration. It never includes the URL or
// secret in an error.
func New(cfg Config) (*Client, error) {
	// The base URL is validated by publish.ParseControlPlaneOrigin, the SAME
	// exported validator the feed committer and cmd/registry use: absolute
	// http(s), non-empty host, no userinfo/path/query/fragment, and plaintext
	// http only for a loopback host. Reusing it keeps the policies identical.
	origin, err := publish.ParseControlPlaneOrigin(cfg.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid base URL", ErrInvalidConfig)
	}
	if len(cfg.Secret) == 0 {
		return nil, fmt.Errorf("%w: empty secret", ErrInvalidConfig)
	}
	if cfg.RegistryID <= 0 {
		return nil, fmt.Errorf("%w: registry id must be positive", ErrInvalidConfig)
	}
	if !cfg.BatchID.IsValidNonEmpty() {
		return nil, fmt.Errorf("%w: batch id must be 32 non-zero bytes", ErrInvalidConfig)
	}
	if cfg.Owner == (common.Address{}) {
		return nil, fmt.Errorf("%w: owner address must be non-zero", ErrInvalidConfig)
	}
	pageSize := cfg.PageSize
	if pageSize == 0 {
		pageSize = maxPageItems
	}
	if pageSize < 0 || pageSize > maxPageItems {
		return nil, fmt.Errorf("%w: page size out of range", ErrInvalidConfig)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	backoff := cfg.Backoff
	if backoff == nil {
		backoff = defaultBackoff
	}
	var batchID [32]byte
	copy(batchID[:], cfg.BatchID.Bytes())

	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{}
	} else {
		clone := *hc
		hc = &clone
	}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Client{
		baseURL:    origin.String(),
		secret:     append([]byte(nil), cfg.Secret...),
		registryID: cfg.RegistryID,
		batchID:    batchID,
		owner:      cfg.Owner,
		httpClient: hc,
		pageSize:   pageSize,
		timeout:    timeout,
		backoff:    backoff,
		logger:     cfg.Logger,
	}, nil
}

// StampMany pages items into sequential requests of at most PageSize each, in
// order, and returns one stamp per item. Empty input returns an empty result
// with no request.
//
// A failure on page k returns the stamps already completed from pages before k
// (length a multiple of the page size) together with a *PartialError carrying
// Stamped and the sentinel; a page-1 failure returns the plain sentinel. The
// earlier items stay reserved server-side, which is safe: a retry reuses them.
func (c *Client) StampMany(ctx context.Context, items []Item) ([]swarm.Stamp, error) {
	if len(items) == 0 {
		return nil, nil
	}
	out := make([]swarm.Stamp, 0, len(items))
	for start := 0; start < len(items); start += c.pageSize {
		end := start + c.pageSize
		if end > len(items) {
			end = len(items)
		}
		stamps, err := c.stampPage(ctx, items[start:end])
		if err != nil {
			if start == 0 {
				return nil, err
			}
			return out, &PartialError{Stamped: len(out), Err: err}
		}
		out = append(out, stamps...)
	}
	return out, nil
}

// Stamp issues one stamp for one chunk, satisfying chunkstore.Stamper. When
// idAddr is zero or equals addr no "id" is sent. This is one round trip per
// chunk: the windowed putter (Task 2.6) is the efficient path for bulk writes.
func (c *Client) Stamp(ctx context.Context, addr, idAddr swarm.Address) (swarm.Stamp, error) {
	id := idAddr
	if idAddr.IsZero() || idAddr.Equal(addr) {
		id = swarm.ZeroAddress
	}
	stamps, err := c.StampMany(ctx, []Item{{Addr: addr, ID: id}})
	if err != nil {
		return nil, err
	}
	return stamps[0], nil
}

// PartialError reports how many earlier items were stamped before a later page
// failed.
type PartialError struct {
	Stamped int
	Err     error
}

func (e *PartialError) Error() string { return e.Err.Error() }
func (e *PartialError) Unwrap() error { return e.Err }

// stampPage performs one page with bounded retries, retrying ONLY the
// ErrUnavailable class. Retrying the same page is safe because the server
// reuses reserved items.
func (c *Client) stampPage(ctx context.Context, items []Item) ([]swarm.Stamp, error) {
	var last error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, contextError(err)
		}
		stamps, err := c.doPage(ctx, items)
		if err == nil {
			return stamps, nil
		}
		if !errors.Is(err, ErrUnavailable) {
			return nil, err
		}
		last = err
		if attempt == maxAttempts {
			if cerr := ctx.Err(); cerr != nil {
				return nil, contextError(cerr)
			}
			break
		}
		c.logf("stamp page unavailable", "attempt", attempt)
		if werr := c.waitBackoff(ctx, attempt); werr != nil {
			return nil, contextError(werr)
		}
	}
	return nil, last
}

func (c *Client) waitBackoff(ctx context.Context, attempt int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d := c.backoff(attempt)
	if d <= 0 {
		// A non-positive backoff retries immediately; the context was checked
		// above, so a live context yields nil (not a bogus wrapped error).
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (c *Client) doPage(ctx context.Context, items []Item) ([]swarm.Stamp, error) {
	body, err := c.marshalRequest(items)
	if err != nil {
		return nil, ErrBadRequest
	}
	reqCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		reqCtx, cancel = context.WithTimeout(ctx, c.timeout)
		defer cancel()
	}
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.baseURL+publish.InternalStampsPath, bytes.NewReader(body))
	if err != nil {
		return nil, ErrBadRequest
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set(publish.InternalAuthHeader, string(c.secret))

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, contextError(ctxErr)
		}
		return nil, ErrUnavailable
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyMax+1))
		drainRemainder(resp.Body)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, contextError(ctxErr)
		}
		return nil, classifyStatus(resp.StatusCode, data)
	}
	data, over, err := readBounded(resp.Body, maxResponseBytes)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, contextError(ctxErr)
		}
		return nil, ErrUnavailable
	}
	if over {
		drainRemainder(resp.Body)
		return nil, ErrBadResponse
	}
	return c.decodeStamps(data, items)
}

type wireItem struct {
	Addr string `json:"addr"`
	ID   string `json:"id,omitempty"`
}

type wireRequest struct {
	RegistryID int64      `json:"registry_id"`
	BatchID    string     `json:"batch_id"`
	Items      []wireItem `json:"items"`
}

func (c *Client) marshalRequest(items []Item) ([]byte, error) {
	wire := wireRequest{
		RegistryID: c.registryID,
		BatchID:    hex.EncodeToString(c.batchID[:]),
		Items:      make([]wireItem, len(items)),
	}
	for i, it := range items {
		wire.Items[i] = wireItem{Addr: hex.EncodeToString(it.Addr.Bytes())}
		if !it.ID.IsZero() {
			wire.Items[i].ID = hex.EncodeToString(it.ID.Bytes())
		}
	}
	return json.Marshal(wire)
}

type wireResponse struct {
	Stamps []string `json:"stamps"`
}

// decodeStamps strictly decodes a success body: exactly the stamps array, no
// unknown top-level fields, no duplicate members, no trailing data, standard
// base64, exactly one entry per item, each exactly StampSize bytes whose
// batch-ID prefix equals the configured batch, and each whose signature recovers
// to the configured owner for that item's chunk ADDRESS. Any violation is
// ErrBadResponse and the whole page contributes nothing.
func (c *Client) decodeStamps(data []byte, items []Item) ([]swarm.Stamp, error) {
	if err := rejectDuplicateMembers(data); err != nil {
		return nil, ErrBadResponse
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var resp wireResponse
	if err := dec.Decode(&resp); err != nil {
		return nil, ErrBadResponse
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, ErrBadResponse
	}
	if len(resp.Stamps) != len(items) {
		return nil, ErrBadResponse
	}
	out := make([]swarm.Stamp, len(resp.Stamps))
	for i, enc := range resp.Stamps {
		raw, err := base64.StdEncoding.DecodeString(enc)
		if err != nil || len(raw) != postage.StampSize {
			return nil, ErrBadResponse
		}
		var stamp postage.Stamp
		if err := stamp.UnmarshalBinary(raw); err != nil {
			return nil, ErrBadResponse
		}
		// Stamp layout is batchID[32]|index[8]|timestamp[8]|sig[65]; verify the
		// prefix through Bee's own unmarshaller rather than assuming an offset.
		if !bytes.Equal(stamp.BatchID(), c.batchID[:]) {
			return nil, ErrBadResponse
		}
		// The signature covers the chunk ADDRESS (not the id); a stamp for any
		// other address, key, or a tampered signature must fail the whole page.
		recovered, err := postage.RecoverBatchOwner(items[i].Addr, &stamp)
		if err != nil || !bytes.Equal(recovered, c.owner[:]) {
			return nil, ErrBadResponse
		}
		out[i] = &stamp
	}
	return out, nil
}

func classificationFor409(code string) error {
	switch code {
	case "bucket_full":
		return ErrBucketFull
	case "id_conflict":
		return ErrIDConflict
	default:
		return ErrBadResponse
	}
}

// classifyStatus maps a non-200 status and its body to a sentinel. The
// documented body code is REQUIRED for every status that has one: a bare, HTML,
// or wrong-code body is ErrBadResponse (a protocol/deployment mismatch, not a
// server rejection) and is never retried. 401 is the exception: the real server
// sends an empty body. Only 5xx is the retryable ErrUnavailable class;
// transport and response-read failures also map there. Unlisted 4xx (418, 422,
// 429, ...) and 3xx (never followed) are ErrBadResponse, never retried.
func classifyStatus(status int, body []byte) error {
	code := parseErrorCode(body)
	switch status {
	case http.StatusBadRequest:
		if code == "bad_request" {
			return ErrBadRequest
		}
		return ErrBadResponse
	case http.StatusPaymentRequired:
		// Payment Required is a permanent postage/batch rejection: like the
		// chunk gateway's own 402 classification, retrying cannot help.
		return ErrPaymentRequired
	case http.StatusUnauthorized:
		return ErrUnauthorized
	case http.StatusForbidden:
		if code == "forbidden" {
			return ErrForbidden
		}
		return ErrBadResponse
	case http.StatusNotFound:
		if code == "batch_unknown" {
			return ErrBatchUnknown
		}
		return ErrBadResponse
	case http.StatusConflict:
		return classificationFor409(code)
	case http.StatusGone:
		if code == "batch_expired" {
			return ErrBatchExpired
		}
		return ErrBadResponse
	case http.StatusRequestEntityTooLarge:
		if code == "too_many_items" || code == "body_too_large" {
			return ErrTooManyItems
		}
		return ErrBadResponse
	}
	if status >= 500 && status <= 599 {
		return ErrUnavailable
	}
	return ErrBadResponse
}

// parseErrorCode strictly decodes the fixed {"error":"<code>"} body. It returns
// "" for any malformed shape, which callers treat as unknown.
func parseErrorCode(data []byte) string {
	if rejectDuplicateMembers(data) != nil {
		return ""
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var body struct {
		Error string `json:"error"`
	}
	if err := dec.Decode(&body); err != nil {
		return ""
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return ""
	}
	return body.Error
}

func readBounded(r io.Reader, limit int) ([]byte, bool, error) {
	data, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, false, err
	}
	if len(data) > limit {
		return nil, true, nil
	}
	return data, false, nil
}

// drainRemainder reads up to drainMax more bytes to end-of-stream so a normal
// error or oversize response leaves the connection reusable; a larger body is
// abandoned. Errors are irrelevant to the caller, which already has its status.
func drainRemainder(r io.Reader) {
	_, _ = io.Copy(io.Discard, io.LimitReader(r, drainMax))
}

func contextError(err error) error {
	return fmt.Errorf("stamper client: request canceled: %w", err)
}

func (c *Client) logf(msg string, args ...any) {
	if c.logger != nil {
		c.logger.Warn(msg, args...)
	}
}

func defaultBackoff(attempt int) time.Duration {
	switch attempt {
	case 1:
		return 100 * time.Millisecond
	default:
		return 400 * time.Millisecond
	}
}

// rejectDuplicateMembers rejects a duplicate member name anywhere in a JSON
// object so encoding/json's last-wins behaviour cannot hide a doubled field.
// It is a local copy of the same walk used by internal/publish (that helper is
// unexported and must not be modified or exported).
func rejectDuplicateMembers(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	return walkJSON(dec)
}

func walkJSON(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '{':
			members := make(map[string]struct{})
			for dec.More() {
				keyTok, err := dec.Token()
				if err != nil {
					return err
				}
				key, ok := keyTok.(string)
				if !ok {
					return errors.New("invalid object key")
				}
				if _, dup := members[key]; dup {
					return fmt.Errorf("duplicate object member %q", key)
				}
				members[key] = struct{}{}
				if err := walkJSON(dec); err != nil {
					return err
				}
			}
			_, err := dec.Token()
			return err
		case '[':
			for dec.More() {
				if err := walkJSON(dec); err != nil {
					return err
				}
			}
			_, err := dec.Token()
			return err
		default:
			return errors.New("unexpected delimiter")
		}
	case string, json.Number, bool, nil:
		return nil
	default:
		return errors.New("unexpected token")
	}
}
