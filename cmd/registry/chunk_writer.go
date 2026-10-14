package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/resolve"
	stamperclient "github.com/uncloud-registry/registry/internal/stamper/client"
)

// chunkWriteTimeout bounds the WHOLE chunk-mode upload (the stamp round trips
// and the gateway chunk puts) when the caller's request context carries no
// deadline of its own. Registry blob uploads stream for minutes, so the bound
// is generous but finite; a caller with its own deadline keeps it. It is a var
// so tests may shrink it.
var chunkWriteTimeout = 10 * time.Minute

// chunkWriteClientBound caps the number of cached stamp clients. Clients are
// goroutine-safe and hold no per-upload state, so evicting an arbitrary entry
// on overflow is safe. The key space is (registry, batch, owner), which is
// tiny in practice; the bound is a backstop against unbounded growth.
const chunkWriteClientBound = 256

// window/concurrency match the Phase 1 WindowedPutter production defaults.
const (
	chunkWriteWindow      = 512
	chunkWriteConcurrency = 8
)

// chunkClientKey identifies a reusable stamp client. Clients are stateless and
// goroutine-safe, so one instance serves every upload for the same registry,
// batch and owner.
type chunkClientKey struct {
	registryID int64
	batchID    string
	owner      string
}

// chunkWriter stamps chunk-mode uploads with the registry's own postage batch
// through the control-plane HTTP stamp client. It owns the same
// chunkstore.Gateways instance used for reads: the windowed putter uploads
// stamped chunks back through that store.
type chunkWriter struct {
	gateways *chunkstore.Gateways
	baseURL  string
	secret   []byte
	client   *http.Client

	mu      sync.Mutex
	clients map[chunkClientKey]*stamperclient.Client
}

func newChunkWriter(gateways *chunkstore.Gateways, baseURL string, secret []byte, client *http.Client) *chunkWriter {
	return &chunkWriter{
		gateways: gateways,
		baseURL:  baseURL,
		secret:   append([]byte(nil), secret...),
		client:   client,
		clients:  make(map[chunkClientKey]*stamperclient.Client),
	}
}

// newPutter is the docstore.Files per-batch putter factory. Every failure here
// is PRE-SIDE-EFFECT: it happens before any chunk is handed to the store, so
// the error wraps resolve.ErrUploaderPreSideEffect and the registry may safely
// release a finalization claim.
func (w *chunkWriter) newPutter(ctx context.Context, batchID string) (docstore.BatchPutter, error) {
	identity, ok := resolve.RegistryIdentityFromContext(ctx)
	if !ok {
		return nil, fmt.Errorf("%w: registry identity is missing from the request context", resolve.ErrUploaderPreSideEffect)
	}
	if identity.RegistryID <= 0 {
		return nil, fmt.Errorf("%w: registry id must be positive", resolve.ErrUploaderPreSideEffect)
	}
	owner, err := parseChunkOwner(identity.Owner)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", resolve.ErrUploaderPreSideEffect, err)
	}
	batch, err := parseChunkBatchID(batchID)
	if err != nil {
		return nil, err
	}
	client, err := w.clientFor(identity.RegistryID, batch, owner)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", resolve.ErrUploaderPreSideEffect, err)
	}

	putCtx := ctx
	cancel := func() {}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		putCtx, cancel = context.WithTimeout(ctx, chunkWriteTimeout)
	}
	// The pinned ctx is the putter's PARENT: the background gateway uploads end
	// with the deadline too, not only the Put/Flush calls (Phase 2 precondition
	// 10). Request VALUES do not matter to uploads; only its end does.
	putter := chunkstore.NewWindowedPutterContext(putCtx, w.gateways, client.BatchStamper(), chunkWriteWindow, chunkWriteConcurrency)
	return &chunkBatchPutter{WindowedPutter: putter, ctx: putCtx, cancel: cancel}, nil
}

// clientFor returns the cached stamp client for the identity, building it (and
// evicting an arbitrary entry on overflow) under the mutex. The error is
// data-free; stamperclient.New never names the URL or secret.
func (w *chunkWriter) clientFor(registryID int64, batch swarm.Address, owner common.Address) (*stamperclient.Client, error) {
	key := chunkClientKey{
		registryID: registryID,
		batchID:    hex.EncodeToString(batch.Bytes()),
		owner:      owner.Hex(),
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if c, ok := w.clients[key]; ok {
		return c, nil
	}
	if len(w.clients) >= chunkWriteClientBound {
		for k := range w.clients {
			delete(w.clients, k)
			break
		}
	}
	c, err := stamperclient.New(stamperclient.Config{
		BaseURL:    w.baseURL,
		Secret:     w.secret,
		RegistryID: registryID,
		BatchID:    batch,
		Owner:      owner,
		HTTPClient: w.client,
	})
	if err != nil {
		return nil, err
	}
	w.clients[key] = c
	return c, nil
}

// chunkBatchPutter pins the upload to a context that always carries a deadline
// (the caller's own, or chunkWriteTimeout when it has none) and releases that
// context on Close. Put and Flush use the pinned context rather than the one
// they are handed, so the deadline governs the whole upload even though the
// putter's background uploads run on their own lifetime.
type chunkBatchPutter struct {
	*chunkstore.WindowedPutter
	ctx    context.Context
	cancel context.CancelFunc
}

var _ docstore.BatchPutter = (*chunkBatchPutter)(nil)

func (p *chunkBatchPutter) Put(_ context.Context, ch swarm.Chunk) error {
	return p.WindowedPutter.Put(p.ctx, ch)
}

func (p *chunkBatchPutter) Flush(_ context.Context) error {
	return p.WindowedPutter.Flush(p.ctx)
}

func (p *chunkBatchPutter) Close() error {
	err := p.WindowedPutter.Close()
	p.cancel()
	return err
}

// parseChunkBatchID validates a 64-hex postage batch id. The error is data-free
// and pre-side-effect.
func parseChunkBatchID(s string) (swarm.Address, error) {
	if len(s) != 2*swarm.HashSize {
		return swarm.ZeroAddress, fmt.Errorf("%w: postage batch id must be exactly 64 hex characters", resolve.ErrUploaderPreSideEffect)
	}
	raw, err := hex.DecodeString(s)
	if err != nil || len(raw) != swarm.HashSize {
		return swarm.ZeroAddress, fmt.Errorf("%w: postage batch id must be exactly 64 hex characters", resolve.ErrUploaderPreSideEffect)
	}
	return swarm.NewAddress(raw), nil
}

// parseChunkOwner validates the registry feed-owner address. The zero address
// is rejected by the stamp client too, but a bad address string is rejected
// here first so the failure is unambiguously pre-side-effect.
func parseChunkOwner(s string) (common.Address, error) {
	if !common.IsHexAddress(s) {
		return common.Address{}, errors.New("registry owner is not an ethereum address")
	}
	owner := common.HexToAddress(s)
	if owner == (common.Address{}) {
		return common.Address{}, errors.New("registry owner address must be non-zero")
	}
	return owner, nil
}
