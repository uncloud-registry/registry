package main

import (
	"context"
	"errors"

	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/spec"
)

// committedRefProvider resolves the object refs currently referenced by
// committed repository state for a repo, across every registry identity the
// resolver serves. A repo's committed state document's Blobs are the contents a
// live publication references; their refs must never be unpinned. A conclusive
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
				refs[spec.CanonicalObjectRef(blob.SwarmRef)] = struct{}{}
			}
		}
	}
	return refs, nil
}
