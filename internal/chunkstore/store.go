package chunkstore

import (
	"context"
	"errors"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// Store is Bee's chunk put and get; the stamp travels on the chunk.
type Store interface {
	storage.Putter
	storage.Getter
}

var ErrNoStamp = errors.New("chunkstore: chunk has no stamp")

// Stamper issues a stamp for a chunk address (control plane client, Phase 2).
type Stamper interface {
	Stamp(ctx context.Context, addr swarm.Address) (swarm.Stamp, error)
}
