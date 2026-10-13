package client

import (
	"context"

	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/chunkstore"
)

// batchAdapter adapts *Client to chunkstore.BatchStamper for the windowed
// putter. It only translates items; stamps and errors (including *PartialError)
// pass through unchanged, so the putter's sticky-error and permanent-error
// handling sees exactly what StampMany produced.
type batchAdapter struct{ c *Client }

var _ chunkstore.BatchStamper = (*batchAdapter)(nil)

// BatchStamper returns the client as a chunkstore.BatchStamper.
func (c *Client) BatchStamper() chunkstore.BatchStamper { return &batchAdapter{c: c} }

func (a *batchAdapter) StampMany(ctx context.Context, items []chunkstore.Item) ([]swarm.Stamp, error) {
	out := make([]Item, len(items))
	for i, it := range items {
		id := it.ID
		if id.IsZero() || id.Equal(it.Addr) {
			id = swarm.ZeroAddress
		}
		out[i] = Item{Addr: it.Addr, ID: id}
	}
	return a.c.StampMany(ctx, out)
}
