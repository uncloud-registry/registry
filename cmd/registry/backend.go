package main

import (
	"os"
	"strings"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/observability"
	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/staging"
)

// objectStore is the combined immutable-storage contract the registry handler
// needs from a storage backend. It is satisfied by the chunk-store
// docstore.Files (plus a no-op Unpinner).
type objectStore interface {
	registry.ObjectStore
	registry.BoundedBytesReader
	registry.BoundedObjectStreamer
	registry.ObjectUploader
	staging.Unpinner
}

// storageBackend bundles the read/write adapters the registry handler is built
// from, independent of the underlying storage (the chunk gateways). It carries
// only the pieces the handler needs; the control-plane wiring (feed commits)
// stays in buildChunkHandler and is backend-independent.
type storageBackend struct {
	docs    resolve.Reader
	objects objectStore
	feeds   resolve.FeedResolver
	probe   observability.Probe
	// cleanupEnabled reports whether the periodic staging cleanup loop may run
	// for this backend. The chunk backend enables it: the reaper unpins through
	// the no-op Unpinner and gates eligibility on the committed-state provider,
	// so a published blob is never unpinned or removed.
	cleanupEnabled bool
	close          func() error
}

// chunkBackendConfigured reports whether CHUNKSTORE_GATEWAYS selects the chunk
// backend. A blank value (including whitespace-only) does not select it.
func chunkBackendConfigured() bool {
	return strings.TrimSpace(os.Getenv(chunkstore.EnvGateways)) != ""
}
