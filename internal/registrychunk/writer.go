package registrychunk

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

var ChunkWriteTimeout = 10 * time.Minute

const (
	chunkWriteClientBound = 256
	chunkWriteWindow      = 512
	chunkWriteConcurrency = 8
)

type ControlPlane struct {
	BaseURL    string
	Secret     []byte
	HTTPClient *http.Client
}

type ChunkWriter struct {
	gateways *chunkstore.Gateways
	baseURL  string
	secret   []byte
	client   *http.Client
	mu       sync.Mutex
	clients  map[chunkClientKey]*stamperclient.Client
}

type chunkClientKey struct {
	registryID     int64
	batchID, owner string
}

func NewWriter(gateways *chunkstore.Gateways, cp ControlPlane) *ChunkWriter {
	return &ChunkWriter{gateways: gateways, baseURL: cp.BaseURL, secret: append([]byte(nil), cp.Secret...), client: cp.HTTPClient, clients: make(map[chunkClientKey]*stamperclient.Client)}
}

func (w *ChunkWriter) NewPutter(ctx context.Context, batchID string) (docstore.BatchPutter, error) {
	identity, ok := resolve.RegistryIdentityFromContext(ctx)
	if !ok {
		return nil, fmt.Errorf("%w: registry identity is missing from the request context", resolve.ErrUploaderPreSideEffect)
	}
	if identity.RegistryID <= 0 {
		return nil, fmt.Errorf("%w: registry id must be positive", resolve.ErrUploaderPreSideEffect)
	}
	owner, err := ParseOwner(identity.Owner)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", resolve.ErrUploaderPreSideEffect, err)
	}
	batch, err := ParseBatchID(batchID)
	if err != nil {
		return nil, err
	}
	client, err := w.clientFor(identity.RegistryID, batch, owner)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", resolve.ErrUploaderPreSideEffect, err)
	}
	putCtx, cancel := context.WithCancel(ctx)
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		putCtx, cancel = context.WithTimeout(ctx, ChunkWriteTimeout)
	}
	putter := chunkstore.NewWindowedPutterContext(putCtx, w.gateways, client.BatchStamper(), chunkWriteWindow, chunkWriteConcurrency)
	return &BatchPutter{WindowedPutter: putter, ctx: putCtx, cancel: cancel}, nil
}

func (w *ChunkWriter) clientFor(registryID int64, batch swarm.Address, owner common.Address) (*stamperclient.Client, error) {
	key := chunkClientKey{registryID: registryID, batchID: hex.EncodeToString(batch.Bytes()), owner: owner.Hex()}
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
	c, err := stamperclient.New(stamperclient.Config{BaseURL: w.baseURL, Secret: w.secret, RegistryID: registryID, BatchID: batch, Owner: owner, HTTPClient: w.client})
	if err != nil {
		return nil, err
	}
	w.clients[key] = c
	return c, nil
}

func (w *ChunkWriter) ClientFor(registryID int64, batch swarm.Address, owner common.Address) (*stamperclient.Client, error) {
	return w.clientFor(registryID, batch, owner)
}

type BatchPutter struct {
	*chunkstore.WindowedPutter
	ctx    context.Context
	cancel context.CancelFunc
}

var _ docstore.BatchPutter = (*BatchPutter)(nil)

func (p *BatchPutter) Put(_ context.Context, ch swarm.Chunk) error {
	return p.WindowedPutter.Put(p.ctx, ch)
}
func (p *BatchPutter) Flush(_ context.Context) error { return p.WindowedPutter.Flush(p.ctx) }
func (p *BatchPutter) Close() error                  { err := p.WindowedPutter.Close(); p.cancel(); return err }

func ParseBatchID(s string) (swarm.Address, error) {
	if len(s) != 2*swarm.HashSize {
		return swarm.ZeroAddress, fmt.Errorf("%w: postage batch id must be exactly 64 hex characters", resolve.ErrUploaderPreSideEffect)
	}
	raw, err := hex.DecodeString(s)
	if err != nil || len(raw) != swarm.HashSize {
		return swarm.ZeroAddress, fmt.Errorf("%w: postage batch id must be exactly 64 hex characters", resolve.ErrUploaderPreSideEffect)
	}
	return swarm.NewAddress(raw), nil
}

func ParseOwner(s string) (common.Address, error) {
	if !common.IsHexAddress(s) {
		return common.Address{}, errors.New("registry owner is not an ethereum address")
	}
	owner := common.HexToAddress(s)
	if owner == (common.Address{}) {
		return common.Address{}, errors.New("registry owner address must be non-zero")
	}
	return owner, nil
}
