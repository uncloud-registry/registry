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

// Stamper issues a stamp for a chunk (control plane client, Phase 2). addr is
// the chunk address the stamp's signature covers; idAddr is the identity
// address Bee keys its local stamp slots by, so distinct SOC revisions of one
// identity get distinct slots.
type Stamper interface {
	Stamp(ctx context.Context, addr, idAddr swarm.Address) (swarm.Stamp, error)
}
