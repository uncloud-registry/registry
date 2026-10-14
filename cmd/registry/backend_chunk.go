package main

import (
	"context"
	"errors"
	"fmt"
	"time"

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

// chunkGatewayProbe is a PASSIVE readiness check: it reads the in-process
// gateway health snapshot and reports ready when at least one gateway is not
// cooling down. It issues no network request — readiness must not add load —
// gateway health is maintained by real read/write traffic.
func chunkGatewayProbe(store *chunkstore.Gateways) observability.Probe {
	return func(context.Context) error {
		for _, h := range store.Health() {
			if !h.CoolingUntil.After(time.Now()) {
				return nil
			}
		}
		return errChunkGatewaysCooling
	}
}
