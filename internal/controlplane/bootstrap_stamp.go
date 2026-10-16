package controlplane

import "context"

// bootstrapStampCapability is the UNEXPORTED, typed context key that grants the
// control plane's own bootstrap publication path permission to sign stamps while
// the target registry is still 'provisioning'.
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
// The key is a struct type declared in this package and never exported, so no
// external caller — and in particular no request-derived context — can attach
// it. It is asserted with an exact type, so an unrelated value under a
// same-shaped key cannot forge it.
type bootstrapStampCapability struct{}

// withBootstrapStamp returns a child context carrying the bootstrap stamping
// capability. It must only be used around the reconciler's own bootstrap
// publication (upload and feed write), never on a context that also serves an
// external request.
func withBootstrapStamp(ctx context.Context) context.Context {
	return context.WithValue(ctx, bootstrapStampCapability{}, true)
}

// allowBootstrapStamp reports whether ctx carries the bootstrap stamping
// capability.
func allowBootstrapStamp(ctx context.Context) bool {
	granted, _ := ctx.Value(bootstrapStampCapability{}).(bool)
	return granted
}
