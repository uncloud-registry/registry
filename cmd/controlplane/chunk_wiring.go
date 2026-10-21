package main

import (
	"fmt"
	"sync"
	"time"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/controlplane"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// chunkComponents holds the chunk-network backend components assembled when
// CHUNKSTORE_GATEWAYS selects the chunk backend. The concrete types are
// exposed (unexported) so wiring tests can prove the one-stamper and
// one-feed-updater invariants; production code does not read them.
type chunkComponents struct {
	gateways  chunkstore.Store
	stamps    *stamper.Service
	gate      sync.Locker
	publisher *controlplane.Publisher
	signer    *controlplane.FeedSigner
	updater   *controlplane.ChunkRegistryFeedUpdater
	repoIndex *controlplane.RepoIndexWriter
	snapshot  *controlplane.ChunkSnapshotSink
	// maxTail is the unsnapshotted-tail bound the Service was built with; the
	// runtime derives the restore margin from it with MarginForTail.
	maxTail uint64
	// runtime owns the one Snapshotter and the startup recovery / snapshot
	// loop. It is non-nil exactly in chunk mode.
	runtime *controlplane.StamperRuntime
}

// wireChunkBackend builds the chunk-network backend from CHUNKSTORE_GATEWAYS:
// the gateway list, the ONE shared WriteGate and stamper.Service for this
// database, the ONE shared feed updater/reader, the Publisher and the
// FeedSigner. It creates exactly one stamper.Service per database and installs
// one WriteGate on the store, so the feed updater, the Publisher, and the
// internal stamps route all serialise on the same lock.
//
// Note: no production path writes stamp_batches rows yet (tests seed them).
// Until Phase 4 adds a batch registration/import path a real deployment cannot
// select an owning batch through this backend.
func wireChunkBackend(cfg *config.ControlPlaneConfig, store *controlplane.Store, service *controlplane.Service) (*chunkComponents, error) {
	gws, err := chunkstore.ParseGateways(cfg.ChunkGateways)
	if err != nil {
		return nil, fmt.Errorf("%s is invalid: %w", chunkstore.EnvGateways, err)
	}
	gateways := chunkstore.NewGateways(gws, chunkstore.DefaultConfig())

	// ONE WriteGate + ONE stamper.Service per database, created before the
	// Publisher/reconciler and reused by the internal stamps route. MaxTail is
	// the maximum stamp request (2048), so the restore margin is exactly
	// MarginForTail(2048) = 5 and the snapshotter's due count clamps to half.
	gate := &sync.Mutex{}
	store.WriteGate = gate
	maxTail := uint64(stamper.MaxItemsPerRequest)
	stampSvc := stamper.NewService(store.DB, stamper.Options{
		Keys:      &controlplane.FeedKeySource{Service: service},
		WriteGate: gate,
		MaxTail:   maxTail,
	})

	// ONE shared feed reader and feed updater: the per-feed writer mutex lives
	// on the ChunkRegistryFeedUpdater INSTANCE, so the Publisher, the Reconciler
	// AND the FeedSigner must all share this one instance.
	reader := &docstore.FeedReader{Store: gateways, LookupTimeout: 10 * time.Second}
	updater := &controlplane.ChunkRegistryFeedUpdater{
		Keys:   service,
		Store:  store,
		Chunks: gateways,
		Stamps: stampSvc,
		Reader: reader,
	}
	objects := controlplane.NewChunkObjectStore(store, gateways, stampSvc)

	boot := &controlplane.BootstrapFeedUpdater{Inner: updater, Store: store}
	service.Publisher = &controlplane.Publisher{
		Documents:   objects,
		Feeds:       boot,
		FeedsReader: reader,
	}
	// A registry may only set or create with a postage batch it owns.
	service.BatchOwnerCheck = controlplane.StampBatchOwnerCheck(store)

	// ONE RepoIndexWriter maintains the registry's v1:repos index: it writes
	// the index document through the registry-scoped object store the
	// Publisher uses, creates the index feed on first use through the SAME
	// bootstrap wrapper (the index feed has no feed_created record yet),
	// resolves it through the signer's shared FeedReader, and guards the head
	// against staleness in the one Store.
	repoIndex := &controlplane.RepoIndexWriter{
		Documents:    objects,
		Feeds:        boot,
		Resolve:      reader,
		Heads:        store,
		MaxRepos:     controlplane.DefaultMaxReposPerRegistry,
		Reservations: store,
		NameClaims:   store,
	}

	// The signer passes an explicit create flag, so it uses the RAW updater,
	// never the bootstrap wrapper. Its generation-zero create path registers
	// the repository in the index before the first state-feed write.
	signer := &controlplane.FeedSigner{
		Store:        store,
		Feeds:        updater,
		ResolveFeeds: reader,
		Docs:         &docstore.Files{Getter: gateways},
		Bytes:        objects,
		RepoIndex:    repoIndex,
	}
	// ONE snapshot sink reusing the exact components above: the registry-scoped
	// object store, the shared bootstrap feed updater (so first publication and
	// hidden-head retries get the same create/advance guarantees), and the
	// shared FeedReader. The Snapshotter itself is wired in 3.9b.
	snapshot := &controlplane.ChunkSnapshotSink{
		Store:   store,
		Objects: objects,
		Feeds:   boot,
		Resolve: reader,
	}
	return &chunkComponents{
		gateways:  gateways,
		stamps:    stampSvc,
		gate:      gate,
		publisher: service.Publisher,
		signer:    signer,
		updater:   updater,
		repoIndex: repoIndex,
		snapshot:  snapshot,
		maxTail:   maxTail,
	}, nil
}
