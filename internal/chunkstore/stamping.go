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
	st, err := p.s.Stamp(ctx, ch.Address())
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
