package resolve

import "context"

// registryIdentityCtxKey is the unexported context key type for the resolved
// registry identity. An unexported struct type (rather than a string) keeps the
// key collision-free across packages.
type registryIdentityCtxKey struct{}

// WithRegistryIdentity returns a context carrying the resolved registry
// identity. The registry request boundary attaches the identity once, right
// after a successful ResolveRegistry, so every downstream write can recover the
// RegistryID and feed-owner address without threading extra parameters through
// the ObjectUploader interface.
func WithRegistryIdentity(ctx context.Context, identity RegistryIdentity) context.Context {
	return context.WithValue(ctx, registryIdentityCtxKey{}, identity)
}

// RegistryIdentityFromContext returns the registry identity attached by
// WithRegistryIdentity. ok is false when none is present.
func RegistryIdentityFromContext(ctx context.Context) (RegistryIdentity, bool) {
	identity, ok := ctx.Value(registryIdentityCtxKey{}).(RegistryIdentity)
	return identity, ok
}
