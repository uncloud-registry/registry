package main

import (
	"context"
	"errors"
	"net/http"

	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/swarm"
)

// newBeeBackend builds the legacy Bee-node HTTP adapters, exactly as the
// registry wired them before the chunk backend existed. beeURL is already
// validated as an absolute http(s) origin; depClient is this process's bounded
// dependency client, shared by every adapter so none falls back to the bare
// http.DefaultClient.
//
// Production Bee read layering (Task 13): repository/auth/stamp feeds are
// resolved through the BeeFeedResolver — GET /feeds/{owner}/{topic} returns the
// 32 RAW BINARY payload bytes (with the required index headers), which it
// decodes to the canonical immutable 64-hex reference. The BeeDocumentStore
// serves ONLY immutable document reads, and BeeObjectStore serves objects.
// IdentityFeedResolver is NEVER used in Bee mode.
func newBeeBackend(beeURL string, depClient *http.Client) storageBackend {
	docs := swarm.NewBeeDocumentStore(beeURL, depClient)
	objects := swarm.NewBeeObjectStore(beeURL, depClient)
	// The post-commit verification reads artifact BODIES through an explicit
	// bounded byte reader; the compile-time assertion pins the object store to
	// that reader so a future store that stops implementing it fails to build
	// (startup) rather than silently running without it.
	var _ registry.BoundedBytesReader = objects
	// The repo-index resolver reads its immutable document through an explicit
	// bounded byte reader; the compile-time assertion pins the document store to
	// resolve.BoundedReader so a future store that stops implementing it fails
	// to build rather than silently disabling the bounded index read.
	var _ resolve.BoundedReader = docs
	feeds := swarm.NewBeeFeedResolver(beeURL, depClient)
	return storageBackend{
		docs:           docs,
		objects:        objects,
		feeds:          feeds,
		probe:          swarm.ProbeHealth(beeURL, depClient),
		cleanupEnabled: true,
	}
}

// committedRefProvider resolves the Bee refs currently referenced by committed
// repository state for a repo, across every registry identity the resolver
// serves. A repo's committed state document's Blobs are the contents a live
// publication references; their refs must never be unpinned. A conclusive
// absent feed yields no refs; any resolution error FAILS CLOSED so the cleanup
// refuses to unpin without authoritative committed-state knowledge. No
// configured identity also fails closed (an empty committed set would silently
// permit unpinning published blobs).
type committedRefProvider struct {
	resolver   resolve.RegistryResolver
	identities []resolve.RegistryIdentity
}

func (p *committedRefProvider) CommittedRefs(ctx context.Context, repo string) (map[string]struct{}, error) {
	if len(p.identities) == 0 {
		return nil, errors.New("cleanup committed-state provider has no registry identity")
	}
	refs := make(map[string]struct{})
	for _, id := range p.identities {
		doc, found, err := p.resolver.ResolveRepoStateOptional(ctx, id, repo)
		if err != nil {
			// Fail closed: without authoritative committed-state knowledge we
			// must not unpin anything this pass.
			return nil, err
		}
		if !found {
			continue
		}
		for _, blob := range doc.Blobs {
			if blob.SwarmRef != "" {
				refs[swarm.CanonicalObjectRef(blob.SwarmRef)] = struct{}{}
			}
		}
	}
	return refs, nil
}
