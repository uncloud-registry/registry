package chunkstore

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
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

// Gateway is a single Bee HTTP gateway (POST /chunks, GET /chunks/{addr}).
type Gateway struct {
	base string
	hc   *http.Client
}

func NewGateway(baseURL string, hc *http.Client) *Gateway {
	if hc == nil {
		hc = http.DefaultClient
	}
	return &Gateway{base: strings.TrimRight(baseURL, "/"), hc: hc}
}

func (g *Gateway) URL() string { return g.base }

func (g *Gateway) Put(ctx context.Context, ch swarm.Chunk) error {
	if ch.Stamp() == nil {
		return ErrNoStamp
	}
	sb, err := ch.Stamp().MarshalBinary()
	if err != nil {
		return fmt.Errorf("marshal stamp: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.base+"/chunks", bytes.NewReader(ch.Data()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Swarm-Postage-Stamp", hex.EncodeToString(sb))
	req.Header.Set("Swarm-Deferred-Upload", "false")
	resp, err := g.hc.Do(req)
	if err != nil {
		return requestErr(ctx, err)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	drainAndClose(resp)
	return classify(resp.StatusCode, body, http.StatusCreated)
}

func (g *Gateway) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.base+"/chunks/"+a.String(), nil)
	if err != nil {
		return nil, err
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

// requestErr keeps context cancellation in its own class, never ErrUnavailable.
func requestErr(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("gateway request: %w", ctxErr)
	}
	return fmt.Errorf("%w: %v", ErrUnavailable, err)
}

// drainAndClose discards a bounded remainder so the connection can be reused.
func drainAndClose(resp *http.Response) {
	io.Copy(io.Discard, io.LimitReader(resp.Body, drainLimit))
	resp.Body.Close()
}

func classify(code int, body []byte, ok int) error {
	switch {
	case code == ok:
		return nil
	case code == http.StatusBadRequest || code == http.StatusPaymentRequired:
		return fmt.Errorf("%w: %d %s", ErrPermanent, code, strings.TrimSpace(string(body)))
	default:
		return fmt.Errorf("%w: %d %s", ErrUnavailable, code, strings.TrimSpace(string(body)))
	}
}
