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
	return p.next.Put(ctx, ch.WithStamp(st))
}
