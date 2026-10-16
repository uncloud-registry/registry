package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// writeSecretFile writes a strong-enough internal credential to a scratch file.
func writeSecretFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "internal-secret")
	if err := os.WriteFile(path, []byte("0123456789abcdefghijklmnopqrstuvwxyzABCDEF"), 0o600); err != nil {
		t.Fatalf("write secret: %v", err)
	}
	return path
}

// chunkAuthEnv configures the minimal authenticator config used by buildChunkHandler.
func chunkAuthEnv(t *testing.T) {
	t.Helper()
	key := newConfigTestKey(t)
	t.Setenv("REGISTRY_TOKEN_PUBLIC_KEYS_FILE", writeConfigJWKS(t, key))
	t.Setenv("REGISTRY_TOKEN_ISSUER", configIssuer)
	t.Setenv("REGISTRY_TOKEN_AUDIENCE", configAudience)
}

// TestChunkRegistryCannotSignLocally proves the chunk-backend registry path can
// ONLY commit repository-state feeds through the control plane: there is no
// local feed-owner signing key in the registry process, and the control-plane
// URL + the shared internal credential are mandatory. It fails closed before
// building a handler.
func TestChunkRegistryCannotSignLocally(t *testing.T) {
	t.Setenv("REGISTRY_BACKEND", "chunk")
	t.Setenv("CHUNKSTORE_GATEWAYS", "http://127.0.0.1:1")
	t.Setenv("REGISTRY_OWNER_MAP", "registry.test=0xabcdefabcdefabcdefabcdefabcdefabcdefabcdef")
	t.Setenv("REGISTRY_ID_MAP", "registry.test=7")
	chunkAuthEnv(t)
	setupRegistryStagingEnv(t)

	// The registry NEVER holds a feed-owner signing key: without the
	// control-plane URL the handler fails closed.
	t.Setenv("CONTROLPLANE_URL", "")
	t.Setenv("CONTROLPLANE_INTERNAL_SECRET_FILE", "")
	if _, err := buildChunkHandler(); err == nil {
		t.Fatal("expected chunk handler to fail closed without CONTROLPLANE_URL")
	}

	// With the URL but no shared secret file, it still fails closed.
	t.Setenv("CONTROLPLANE_URL", "http://127.0.0.1:8080")
	if _, err := buildChunkHandler(); err == nil {
		t.Fatal("expected chunk handler to fail closed without CONTROLPLANE_INTERNAL_SECRET_FILE")
	}

	// With the secret but no REGISTRY_ID_MAP, it fails closed (no unambiguous
	// host→RegistryID mapping for routing commits).
	t.Setenv("CONTROLPLANE_INTERNAL_SECRET_FILE", writeSecretFile(t))
	t.Setenv("REGISTRY_ID_MAP", "")
	if _, err := buildChunkHandler(); err == nil {
		t.Fatal("expected chunk handler to fail closed without REGISTRY_ID_MAP")
	}

	// Fully configured, the handler builds WITHOUT a feed-owner signing key:
	// the control plane signs; the registry never holds a key.
	t.Setenv("REGISTRY_ID_MAP", "registry.test=7")
	h, err := buildChunkHandler()
	if err != nil {
		t.Fatalf("fully configured chunk handler must build: %v", err)
	}
	if h == nil {
		t.Fatal("expected a non-nil handler")
	}
}

// TestChunkHandlerRejectsNonLoopbackHTTPControlPlane proves the STARTUP origin
// validation fails closed: a plaintext http control-plane URL for a
// NON-LOOPBACK host is rejected before a handler (and therefore before the
// registry listener) is ever built — same policy as the request-time committer.
func TestChunkHandlerRejectsNonLoopbackHTTPControlPlane(t *testing.T) {
	t.Setenv("REGISTRY_BACKEND", "chunk")
	t.Setenv("CHUNKSTORE_GATEWAYS", "http://127.0.0.1:1")
	t.Setenv("REGISTRY_OWNER_MAP", "registry.test=0xabcdefabcdefabcdefabcdefabcdefabcdefabcdef")
	t.Setenv("REGISTRY_ID_MAP", "registry.test=7")
	t.Setenv("CONTROLPLANE_INTERNAL_SECRET_FILE", writeSecretFile(t))
	t.Setenv("CONTROLPLANE_CA_BUNDLE_FILE", "")
	t.Setenv("CONTROLPLANE_USE_SYSTEM_ROOTS", "")
	chunkAuthEnv(t)
	setupRegistryStagingEnv(t)

	t.Setenv("CONTROLPLANE_URL", "http://controlplane.internal:8080")
	if _, err := buildChunkHandler(); err == nil {
		t.Fatal("expected startup to reject a non-loopback plaintext http control-plane URL")
	}

	// The same origin over https is a valid URL shape (trust mode decided
	// separately), and a loopback http origin is accepted.
	t.Setenv("CONTROLPLANE_URL", "https://controlplane.internal:8080")
	if _, err := buildChunkHandler(); err == nil {
		t.Fatal("expected startup to require exactly one trust mode for an https control-plane URL")
	}
	t.Setenv("CONTROLPLANE_USE_SYSTEM_ROOTS", "1")
	if _, err := buildChunkHandler(); err != nil {
		t.Fatalf("expected https origin with explicit system-roots trust to build: %v", err)
	}
	t.Setenv("CONTROLPLANE_URL", "http://127.0.0.1:8080")
	t.Setenv("CONTROLPLANE_USE_SYSTEM_ROOTS", "")
	if _, err := buildChunkHandler(); err != nil {
		t.Fatalf("expected loopback http origin to build: %v", err)
	}
}

// TestRequireRegistryIDsFailClosed covers the resolver-side ID gate that routes
// chunk-mode feed commits by an unambiguous control-plane RegistryID.
func TestRequireRegistryIDsFailClosed(t *testing.T) {
	// A static resolver with a missing/zero ID is rejected.
	if err := requireRegistryIDs(resolve.StaticRegistryIdentityResolver{Hosts: map[string]resolve.RegistryIdentity{
		"a.test": {Host: "a.test", Owner: "0xaaa", RegistryID: 0},
	}}); err == nil {
		t.Fatal("expected missing registryID to fail closed")
	}
	// A non-static resolver (ENS) is rejected: it yields a feed-owner, never a
	// control-plane RegistryID.
	if err := requireRegistryIDs(resolve.RegistryResolver{}); err == nil {
		t.Fatal("expected non-static resolution to fail closed")
	}
	// A fully-mapped multi-host resolver passes.
	if err := requireRegistryIDs(resolve.StaticRegistryIdentityResolver{Hosts: map[string]resolve.RegistryIdentity{
		"a.test": {Host: "a.test", Owner: "0xaaa", RegistryID: 1},
		"b.test": {Host: "b.test", Owner: "0xbbb", RegistryID: 2},
	}}); err != nil {
		t.Fatalf("expected fully-mapped multi-host resolver to pass, got %v", err)
	}
}

// TestOperationPreflightWiring pins the preflight binding wiring at the
// process boundary: the chunk-mode handler is built with a durable
// ControlPlaneOperationBinder aimed at the control-plane origin (so keyed
// conflicts are rejected BEFORE object writes via the durable store), while
// the memory-mode handler runs WITHOUT a preflight (no control plane) and
// keeps the feed read-back retry recognition as its only idempotency rule.
// Neither mode ever places a signing key in the registry process.
func TestOperationPreflightWiring(t *testing.T) {
	// Chunk mode: the handler carries a control-plane binder.
	t.Setenv("REGISTRY_BACKEND", "chunk")
	t.Setenv("CHUNKSTORE_GATEWAYS", "http://127.0.0.1:1")
	t.Setenv("REGISTRY_OWNER_MAP", "registry.test=0xabcdefabcdefabcdefabcdefabcdefabcdefabcdef")
	t.Setenv("REGISTRY_ID_MAP", "registry.test=7")
	t.Setenv("CONTROLPLANE_URL", "http://127.0.0.1:8080")
	t.Setenv("CONTROLPLANE_INTERNAL_SECRET_FILE", writeSecretFile(t))
	t.Setenv("CONTROLPLANE_CA_BUNDLE_FILE", "")
	t.Setenv("CONTROLPLANE_USE_SYSTEM_ROOTS", "")
	chunkAuthEnv(t)
	setupRegistryStagingEnv(t)
	h, err := buildChunkHandler()
	if err != nil {
		t.Fatalf("build chunk handler: %v", err)
	}
	chunkReg, ok := h.(*registry.Handler)
	if !ok {
		t.Fatalf("expected *registry.Handler, got %T", h)
	}
	if chunkReg.Preflight == nil {
		t.Fatal("chunk-mode handler must wire the durable operation preflight")
	}
	binder, ok := chunkReg.Preflight.(*publish.ControlPlaneOperationBinder)
	if !ok {
		t.Fatalf("expected *publish.ControlPlaneOperationBinder preflight, got %T", chunkReg.Preflight)
	}
	if binder.BaseURL != "http://127.0.0.1:8080" {
		t.Fatalf("binder must target the control-plane origin, got %q", binder.BaseURL)
	}
	if chunkReg.Publisher.Commits == nil {
		t.Fatal("chunk-mode handler must wire the control-plane committer")
	}

	// Memory mode (REGISTRY_BACKEND unset or "memory"): no control plane, no
	// preflight, and no signing key.
	t.Setenv("REGISTRY_BACKEND", "memory")
	t.Setenv("CONTROLPLANE_URL", "")
	t.Setenv("CONTROLPLANE_INTERNAL_SECRET_FILE", "")
	ih, err := buildHandler()
	if err != nil {
		t.Fatalf("build memory handler: %v", err)
	}
	memReg, ok := ih.(*registry.Handler)
	if !ok {
		t.Fatalf("expected *registry.Handler, got %T", ih)
	}
	if memReg.Preflight != nil {
		t.Fatal("memory-mode handler must run without a durable preflight (no control plane)")
	}
}
