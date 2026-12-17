package main

import (
	"net/http"
	"os"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/registrychunk"
)

type noopUnpinner = registrychunk.NoopUnpinner
type chunkObjects = registrychunk.Objects
type chunkControlPlane struct {
	url    string
	secret []byte
	client *http.Client
}

func readOnlyChunkControlPlane() chunkControlPlane { return chunkControlPlane{} }

func newChunkBackend(cpc chunkControlPlane) (storageBackend, error) {
	b, err := registrychunk.NewBackend(os.Getenv(chunkstore.EnvGateways), registrychunk.ControlPlane{BaseURL: cpc.url, Secret: cpc.secret, HTTPClient: cpc.client})
	if err != nil {
		return storageBackend{}, err
	}
	return storageBackend{docs: b.Docs, objects: b.Objects, feeds: b.Feeds, probe: b.Probe, cleanupEnabled: b.CleanupEnabled, close: b.Close}, nil
}
