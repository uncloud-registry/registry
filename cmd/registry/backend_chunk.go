package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/observability"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// noopUnpinner satisfies staging.Unpinner for the chunk backend: there is no
// pin on the chunk network (content lives until the postage batch expires), so
// unpinning anything is a no-op.
type noopUnpinner struct{}

func (noopUnpinner) Unpin(context.Context, string) error { return nil }

// chunkObjects is the chunk-network object store: docstore.Files (over the
// gateways) plus the no-op Unpinner. Its write path is intentionally not
// configured in this task (Task 3.6 wires the HTTP stamp client and
// WindowedPutter), so Put/PutStream fail before any side effect.
type chunkObjects struct {
	*docstore.Files
	noopUnpinner
}

// newChunkBackend builds the chunk-store backend from CHUNKSTORE_GATEWAYS. All
// reads — documents, blobs and feeds — go through the gateways. Writes are not
// configured yet, so Put/PutStream fail cleanly wrapping
// resolve.ErrUploaderPreSideEffect. A bad gateway list (unset, empty entry,
// unsupported scheme, ...) is an error that never names a URL.
func newChunkBackend() (storageBackend, error) {
	gws, err := chunkstore.GatewaysFromEnv()
	if err != nil {
		return storageBackend{}, err
	}
	store := chunkstore.NewGateways(gws, chunkstore.DefaultConfig())
	files := &docstore.Files{
		Getter: store,
		NewPutter: func(context.Context, string) (docstore.BatchPutter, error) {
			return nil, fmt.Errorf("chunk write path not configured (Task 3.6): %w", resolve.ErrUploaderPreSideEffect)
		},
	}
	return storageBackend{
		docs:    files,
		objects: chunkObjects{Files: files},
		feeds:   &docstore.FeedReader{Store: store, LookupTimeout: 10 * time.Second},
		probe:   chunkGatewayProbe(store),
		// Cleanup is OFF in chunk mode: the periodic reaper also needs the
		// committed-state provider and blob lifecycle ownership (Task 3.6).
		cleanupEnabled: false,
	}, nil
}

// errChunkGatewaysCooling is the fixed, data-free readiness failure for the
// chunk backend: every configured gateway is cooling down. It names no URL.
var errChunkGatewaysCooling = errors.New("all chunk gateways are cooling down")

// errChunkGatewaysUnreachable is the fixed, data-free failure when the probe
// lookup got no usable answer from any gateway.
var errChunkGatewaysUnreachable = errors.New("no chunk gateway answered the readiness lookup")

// chunkProbeTimeout bounds one readiness check. A lookup of an absent chunk
// can be slow on a real node (Task 3.0 measures how slow), so the bound is
// generous but finite: readiness must never hang.
const chunkProbeTimeout = 3 * time.Second

// chunkProbeAddr is a fixed address no one stores a chunk at (the BMT hash of
// no data is never served as a 4096-byte-span-0 chunk of this content).
var chunkProbeAddr = swarm.NewAddress(bytes.Repeat([]byte{0xA5}, swarm.HashSize))

// chunkGatewayProbe is a bounded ACTIVE readiness check: not ready when every
// gateway is cooling down; otherwise it looks up a fixed absent chunk, and a
// clean "not found" (or a found chunk) proves some gateway answered. Any other
// failure (connect error, 5xx, timeout) is not ready, so a gateway that was
// never reachable does not pass readiness just because no traffic has failed
// yet. A hostile gateway can still answer 404 to everything: readiness shows
// reachability, not honesty.
func chunkGatewayProbe(store *chunkstore.Gateways) observability.Probe {
	return func(ctx context.Context) error {
		cooling := true
		for _, h := range store.Health() {
			if !h.CoolingUntil.After(time.Now()) {
				cooling = false
				break
			}
		}
		if cooling {
			return errChunkGatewaysCooling
		}
		ctx, cancel := context.WithTimeout(ctx, chunkProbeTimeout)
		defer cancel()
		if _, err := store.Get(ctx, chunkProbeAddr); err != nil && !errors.Is(err, storage.ErrNotFound) {
			return errChunkGatewaysUnreachable
		}
		return nil
	}
}
