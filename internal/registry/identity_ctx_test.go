package registry

import (
	"context"
	"fmt"
	"io"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// identityRecorder wraps the in-memory object store and records the registry
// identity it observes on the write context of every Put/PutStream call. It
// proves the request-scoped identity survives to the exact uploader seam.
type identityRecorder struct {
	*resolve.MemoryDocumentStore
	mu        sync.Mutex
	puts      []resolve.RegistryIdentity
	putStream []resolve.RegistryIdentity
}

func (r *identityRecorder) record(ctx context.Context, dst *[]resolve.RegistryIdentity) {
	if id, ok := resolve.RegistryIdentityFromContext(ctx); ok {
		r.mu.Lock()
		*dst = append(*dst, id)
		r.mu.Unlock()
	}
}

func (r *identityRecorder) Put(ctx context.Context, data []byte, batchID string) (string, error) {
	r.record(ctx, &r.puts)
	return r.MemoryDocumentStore.Put(ctx, data, batchID)
}

func (r *identityRecorder) PutStream(ctx context.Context, src io.Reader, size int64, batchID string) (string, error) {
	r.record(ctx, &r.putStream)
	return r.MemoryDocumentStore.PutStream(ctx, src, size, batchID)
}

// TestRequestIdentityReachesUploader proves the registry identity resolved for
// the request reaches BOTH write seams: Uploader.PutStream on blob finalize and
// Publisher.Objects.Put on manifest publish. Both must observe the identity on
// the context the handler hands them.
func TestRequestIdentityReachesUploader(t *testing.T) {
	h, docs, _, issuer := newFirstPushWorld(t)
	want := resolve.RegistryIdentity{Host: testServiceHost, Owner: "0xaliceowner", RegistryID: 9}
	h.Resolver.Registries = resolve.StaticRegistryIdentityResolver{
		Hosts: map[string]resolve.RegistryIdentity{testServiceHost: want},
	}

	rec := &identityRecorder{MemoryDocumentStore: docs}
	h.Uploader = rec
	h.Publisher.Objects = rec

	server := httptest.NewServer(h)
	defer server.Close()

	configBytes := []byte(`{"architecture":"amd64"}`)
	configDigest := publish.ComputeDigest(configBytes)
	stageBlob(t, server.URL, issuer, configBytes, "application/vnd.oci.image.config.v1+json")

	manifestBody := []byte(fmt.Sprintf(`{"schemaVersion":2,"config":{"mediaType":"application/vnd.oci.image.config.v1+json","size":%d,"digest":%q},"layers":[]}`,
		len(configBytes), configDigest))
	resp := putManifest(t, server.URL, issuer, manifestBody)
	defer resp.Body.Close()
	if resp.StatusCode != 201 {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("manifest publish = %d, want 201: %s", resp.StatusCode, body)
	}

	assertAllEqual(t, "PutStream", rec.putStream, want)
	assertAllEqual(t, "Put", rec.puts, want)

	if len(rec.putStream) == 0 {
		t.Fatal("blob finalize never reached the uploader with an identity")
	}
	if len(rec.puts) == 0 {
		t.Fatal("manifest publish never reached Publisher.Objects with an identity")
	}
}

func assertAllEqual(t *testing.T, seam string, got []resolve.RegistryIdentity, want resolve.RegistryIdentity) {
	t.Helper()
	for i, id := range got {
		if id != want {
			t.Fatalf("%s call %d saw identity %+v, want %+v", seam, i, id, want)
		}
	}
}
