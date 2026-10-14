package controlplane

import (
	"context"
	"errors"
	"fmt"

	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// LocalBatchStamper adapts a control-plane stamper.Service to the chunkstore
// stamping contracts WITHOUT going through the HTTP stamp client: the control
// plane already owns the Service and stamps its own documents/feed updates in
// process (Phase 3 decision 4). It implements both chunkstore.BatchStamper (one
// StampMany call per window) and chunkstore.Stamper (a single chunk).
//
// The registry key is obtained by the Service's own KeySource on every
// StampMany call and is never retained here. Stamp errors are passed through
// unchanged so the putter classifies them exactly as the Service produced them;
// the only errors this adapter adds are a nil-service guard and the strict
// structural checks on what the Service returned (one stamp per item, each a
// 113-byte stamp that Bee's own unmarshaller accepts).
type LocalBatchStamper struct {
	Svc        *stamper.Service
	RegistryID int64
	BatchID    [32]byte
}

var (
	_ chunkstore.BatchStamper = LocalBatchStamper{}
	_ chunkstore.Stamper      = LocalBatchStamper{}
)

// StampMany stamps every item in one Service call and decodes each 113-byte
// stamp into a swarm.Stamp. A wrong stamp count or a stamp that is not exactly
// StampSize bytes (or that Bee cannot unmarshal) is a data-free error; the
// Service's own errors pass through unchanged.
func (l LocalBatchStamper) StampMany(ctx context.Context, items []chunkstore.Item) ([]swarm.Stamp, error) {
	if l.Svc == nil {
		return nil, errors.New("local batch stamper: stamper service is not configured")
	}
	converted := make([]stamper.Item, len(items))
	for i, it := range items {
		converted[i] = stamper.Item{Addr: addrBytes(it.Addr), ID: addrBytes(it.ID)}
	}
	raws, err := l.Svc.StampMany(ctx, l.RegistryID, l.BatchID, converted)
	if err != nil {
		return nil, err
	}
	if len(raws) != len(items) {
		return nil, fmt.Errorf("local batch stamper: got %d stamps for %d items", len(raws), len(items))
	}
	out := make([]swarm.Stamp, len(raws))
	for i, raw := range raws {
		if len(raw) != postage.StampSize {
			return nil, fmt.Errorf("local batch stamper: stamp %d is %d bytes, want %d", i, len(raw), postage.StampSize)
		}
		var stamp postage.Stamp
		if err := stamp.UnmarshalBinary(raw); err != nil {
			return nil, fmt.Errorf("local batch stamper: decode stamp %d: %w", i, err)
		}
		out[i] = &stamp
	}
	return out, nil
}

// Stamp stamps one chunk by delegating to StampMany, satisfying the
// chunkstore.Stamper contract the stamping putter uses for a single chunk.
func (l LocalBatchStamper) Stamp(ctx context.Context, addr, idAddr swarm.Address) (swarm.Stamp, error) {
	stamps, err := l.StampMany(ctx, []chunkstore.Item{{Addr: addr, ID: idAddr}})
	if err != nil {
		return nil, err
	}
	return stamps[0], nil
}

// addrBytes renders a swarm.Address as the fixed-size [32]byte the stamper
// Service uses. A zero address stays all-zero.
func addrBytes(a swarm.Address) [32]byte {
	var out [32]byte
	copy(out[:], a.Bytes())
	return out
}
