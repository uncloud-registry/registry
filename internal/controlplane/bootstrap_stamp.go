package controlplane

import "context"

// bootstrapStampCapability is the UNEXPORTED, typed context key that grants the
// control plane's own bootstrap publication path permission to sign stamps for
// exactly ONE still-provisioning registry.
//
// The ready gate on FeedKeySource.SignerFor exists so that a registry with no
// published policy yet can never sign stamps in response to an external request
// (the internal stamps HTTP route, the feed signer, and any other ready-registry
// operation keep the fail-closed gate). Bootstrap reconciliation is the one
// legitimate exception: the reconciler must upload and feed-publish the very
// objects that let a registry become ready, and it does so in process, after the
// control plane has already validated the registry's key material at creation.
// Without the exception the ready gate is a deadlock: signing is refused until
// ready, and the registry cannot become ready until it has signed.
//
// The capability is BOUND to a single registry ID (the value stored under the
// key, asserted against SignerFor's own registry ID): a bootstrap context minted
// for one job can never sign for a different registry. The key is a struct type
// declared in this package and never exported, so no external caller — and in
// particular no request-derived context — can attach it, and it is asserted with
// an exact type, so an unrelated value under a same-shaped key cannot forge it.
// SignerFor additionally requires the target row be ProvisioningStateProvisioning
// (see stamper_keys.go), so a failed/other registry is denied even WITH a
// capability.
type bootstrapStampCapability struct{}

// withBootstrapStamp returns a child context carrying the bootstrap stamping
// capability for exactly registryID. It must only be used around the
// reconciler's own bootstrap publication (upload and feed write) for that same
// registry, never on a context that also serves an external request.
func withBootstrapStamp(ctx context.Context, registryID int64) context.Context {
	return context.WithValue(ctx, bootstrapStampCapability{}, registryID)
}

// allowBootstrapStamp reports whether ctx carries the bootstrap stamping
// capability AND it is bound to registryID. A capability minted for a different
// registry never authorizes this one.
func allowBootstrapStamp(ctx context.Context, registryID int64) bool {
	granted, ok := ctx.Value(bootstrapStampCapability{}).(int64)
	return ok && granted == registryID
}
