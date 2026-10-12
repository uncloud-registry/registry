package chunkstore

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

const (
	// maxChunkResp caps a GET body: one byte over the largest valid chunk.
	maxChunkResp = swarm.SocMaxChunkSize + 1
	// drainLimit bounds the unread remainder discarded before closing.
	drainLimit = 1 << 20
)

var _ Store = (*Gateway)(nil)

// Gateway is a single Bee HTTP gateway: CAC via POST /chunks, SOC via POST /soc, reads via GET /chunks/{addr}.
type Gateway struct {
	base string
	hc   *http.Client
}

func NewGateway(baseURL string, hc *http.Client) *Gateway {
	// Copy the client so we never follow redirects: a gateway must answer the
	// request (or fail over), never hand it to an unvetted Location.
	c := http.Client{}
	if hc != nil {
		c = *hc
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Gateway{base: strings.TrimRight(baseURL, "/"), hc: &c}
}

func (g *Gateway) URL() string { return g.base }

func (g *Gateway) Put(ctx context.Context, ch swarm.Chunk) error {
	if ch.Stamp() == nil {
		return ErrNoStamp
	}
	// Bee parses POST /chunks as a CAC first, so an SOC sent there gets a wrong
	// address and its stamp fails; SOCs must go to POST /soc instead.
	url, body, err := putTarget(g.base, ch)
	if err != nil {
		return err
	}
	sb, err := ch.Stamp().MarshalBinary()
	if err != nil {
		return fmt.Errorf("marshal stamp: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return requestBuildErr(err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Swarm-Postage-Stamp", hex.EncodeToString(sb))
	req.Header.Set("Swarm-Deferred-Upload", "false")
	resp, err := g.hc.Do(req)
	if err != nil {
		return requestErr(ctx, err)
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	drainAndClose(resp)
	return classify(resp.StatusCode, respBody, http.StatusCreated)
}

// putTarget maps a chunk to Bee's POST endpoint and body. Only cac.Valid and
// soc.Valid chunks are accepted; anything else is permanent with no request.
func putTarget(base string, ch swarm.Chunk) (string, []byte, error) {
	switch {
	case cac.Valid(ch):
		return fmt.Sprintf("%s/chunks", base), ch.Data(), nil
	case soc.Valid(ch):
		s, err := soc.FromChunk(ch)
		if err != nil {
			return "", nil, fmt.Errorf("%w: %v", ErrPermanent, err)
		}
		return fmt.Sprintf("%s/soc/%s/%s?sig=%s", base,
			hex.EncodeToString(s.OwnerAddress()),
			hex.EncodeToString(s.ID()),
			hex.EncodeToString(s.Signature())), s.WrappedChunk().Data(), nil
	default:
		return "", nil, fmt.Errorf("%w: chunk is neither a valid CAC nor SOC", ErrPermanent)
	}
}

func (g *Gateway) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/chunks/%s", g.base, a), nil)
	if err != nil {
		return nil, requestBuildErr(err)
	}
	resp, err := g.hc.Do(req)
	if err != nil {
		return nil, requestErr(ctx, err)
	}
	if resp.StatusCode == http.StatusNotFound {
		drainAndClose(resp)
		return nil, storage.ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		drainAndClose(resp)
		return nil, classify(resp.StatusCode, body, http.StatusOK)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxChunkResp))
	drainAndClose(resp)
	if err != nil {
		return nil, requestErr(ctx, err)
	}
	if len(data) > swarm.SocMaxChunkSize {
		return nil, fmt.Errorf("%w: response exceeds %d bytes", ErrUnavailable, swarm.SocMaxChunkSize)
	}
	ch := swarm.NewChunk(a, data)
	if !cac.Valid(ch) && !soc.Valid(ch) {
		return nil, fmt.Errorf("%w: content does not match address %s", ErrUnavailable, a)
	}
	return ch, nil
}

// requestBuildErr reports a malformed request URL without leaking the base URL
// (which may carry userinfo or a query). http.NewRequest wraps url.Parse errors
// in *url.Error whose string embeds the URL, so unwrap to the bare cause.
func requestBuildErr(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%w: build request: %w", ErrPermanent, ue.Err)
	}
	return fmt.Errorf("%w: build request", ErrPermanent)
}

// requestErr keeps context cancellation in its own class, never ErrUnavailable.
// Transport errors wrap both ErrUnavailable and the original error so the net
// error stays inspectable.
func requestErr(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("gateway request: %w", ctxErr)
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		// net/http embeds the full request URL, which may carry userinfo or a
		// query; keep the type but strip the URL so it never leaks.
		clone := *ue
		clone.URL = sanitizeURL(ue.URL)
		err = &clone
	}
	return fmt.Errorf("%w: %w", ErrUnavailable, err)
}

// drainAndClose discards a bounded remainder so the connection can be reused.
func drainAndClose(resp *http.Response) {
	io.Copy(io.Discard, io.LimitReader(resp.Body, drainLimit))
	resp.Body.Close()
}

func classify(code int, body []byte, ok int) error {
	switch code {
	case ok:
		return nil
	case http.StatusBadRequest, http.StatusUnauthorized,
		http.StatusPaymentRequired, http.StatusRequestEntityTooLarge:
		return fmt.Errorf("%w: %d %s", ErrPermanent, code, strings.TrimSpace(string(body)))
	default:
		// Batch visibility and policy are per gateway: a gateway that has not
		// synced a new batch answers 404/422, so failing over is useful.
		return fmt.Errorf("%w: %d %s", ErrUnavailable, code, strings.TrimSpace(string(body)))
	}
}
