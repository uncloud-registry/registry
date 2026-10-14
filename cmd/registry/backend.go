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
// needs from a storage backend. It is satisfied by the legacy Bee object store
// and by the chunk-store docstore.Files (plus a no-op Unpinner).
type objectStore interface {
	registry.ObjectStore
	registry.BoundedBytesReader
	registry.BoundedObjectStreamer
	registry.ObjectUploader
	staging.Unpinner
}

// storageBackend bundles the read/write adapters the registry handler is built
// from, independent of the underlying storage (the Bee node HTTP API or chunk
// gateways). It carries only the pieces the handler needs; the control-plane
// wiring (feed commits) stays in buildBeeHandler and is backend-independent.
type storageBackend struct {
	docs    resolve.Reader
	objects objectStore
	feeds   resolve.FeedResolver
	probe   observability.Probe
	// cleanupEnabled reports whether the periodic staging cleanup loop may run
	// for this backend. The chunk backend leaves it OFF: the reaper additionally
	// needs the committed-state provider and blob lifecycle ownership, which
	// Task 3.6 provides.
	cleanupEnabled bool
}

// chunkBackendConfigured reports whether CHUNKSTORE_GATEWAYS selects the chunk
// backend. A blank value (including whitespace-only) does not select it.
func chunkBackendConfigured() bool {
	return strings.TrimSpace(os.Getenv(chunkstore.EnvGateways)) != ""
}
