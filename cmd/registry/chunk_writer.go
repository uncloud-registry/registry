package main

import (
	"context"
	"net/http"
	"sync"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/registrychunk"
	stamperclient "github.com/uncloud-registry/registry/internal/stamper/client"
)

type chunkWriter struct {
	*registrychunk.ChunkWriter
	mu      sync.Mutex
	clients map[chunkClientKey]*stamperclient.Client
}
type chunkClientKey struct {
	registryID     int64
	batchID, owner string
}

var chunkWriteTimeout = registrychunk.ChunkWriteTimeout

const chunkWriteClientBound = 256

func newChunkWriter(gateways *chunkstore.Gateways, baseURL string, secret []byte, client *http.Client) *chunkWriter {
	return &chunkWriter{ChunkWriter: registrychunk.NewWriter(gateways, registrychunk.ControlPlane{BaseURL: baseURL, Secret: secret, HTTPClient: client}), clients: make(map[chunkClientKey]*stamperclient.Client)}
}
func (w *chunkWriter) newPutter(ctx context.Context, batchID string) (docstore.BatchPutter, error) {
	registrychunk.ChunkWriteTimeout = chunkWriteTimeout
	return w.NewPutter(ctx, batchID)
}
func parseChunkBatchID(s string) (swarm.Address, error) { return registrychunk.ParseBatchID(s) }
func parseChunkOwner(s string) (common.Address, error)  { return registrychunk.ParseOwner(s) }
func (w *chunkWriter) clientFor(registryID int64, batch swarm.Address, owner common.Address) (*stamperclient.Client, error) {
	c, err := w.ClientFor(registryID, batch, owner)
	if err == nil {
		w.mu.Lock()
		if len(w.clients) >= chunkWriteClientBound {
			for key := range w.clients {
				delete(w.clients, key)
				break
			}
		}
		w.clients[chunkClientKey{registryID, string(batch.Bytes()), owner.Hex()}] = c
		w.mu.Unlock()
	}
	return c, err
}
