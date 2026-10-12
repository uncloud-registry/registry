package chunkstore

import (
	"context"
	"fmt"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

type stampingPutter struct {
	next storage.Putter
	s    Stamper
}

// NewStampingPutter stamps each chunk before handing it to next.
func NewStampingPutter(next storage.Putter, s Stamper) storage.Putter {
	return &stampingPutter{next: next, s: s}
}

func (p *stampingPutter) Put(ctx context.Context, ch swarm.Chunk) error {
	// Bee signs addr but keys its stamp slots by idAddr; for a SOC the chunk
	// address is not unique per revision, so the identity address is required.
	idAddr, err := storage.IdentityAddress(ch)
	if err != nil {
		return fmt.Errorf("identity address %s: %w", ch.Address(), err)
	}
	st, err := p.s.Stamp(ctx, ch.Address(), idAddr)
	if err != nil {
		return fmt.Errorf("stamp %s: %w", ch.Address(), err)
	}
	// The shell is copied so downstream putters cannot alias the caller's chunk.
	stamped := swarm.NewChunk(ch.Address().Clone(), append([]byte(nil), ch.Data()...)).
		WithTagID(ch.TagID()).
		WithBatch(ch.Depth(), ch.BucketDepth(), ch.Immutable()).
		WithStamp(st)
	return p.next.Put(ctx, stamped)
}
