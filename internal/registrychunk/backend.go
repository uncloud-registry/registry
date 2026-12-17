package registrychunk

import (
	"context"
	"errors"
	"time"

	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/observability"
	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/staging"
)

type ObjectStore interface {
	registry.ObjectStore
	registry.BoundedBytesReader
	registry.BoundedObjectStreamer
	registry.ObjectUploader
	staging.Unpinner
}
type Backend struct {
	Docs           resolve.Reader
	Objects        ObjectStore
	Feeds          resolve.FeedResolver
	Probe          observability.Probe
	CleanupEnabled bool
	Close          func() error
}
type Objects struct {
	*docstore.Files
	NoopUnpinner
}
type NoopUnpinner struct{}

func (NoopUnpinner) Unpin(context.Context, string) error { return nil }

func NewBackend(gatewayURL string, cp ControlPlane) (Backend, error) {
	gws, err := chunkstore.ParseGateways(gatewayURL)
	if err != nil {
		return Backend{}, err
	}
	store := chunkstore.NewGateways(gws, chunkstore.DefaultConfig())
	writer := NewWriter(store, cp)
	files := &docstore.Files{Getter: store, NewPutter: writer.NewPutter}
	return Backend{Docs: files, Objects: Objects{Files: files}, Feeds: &docstore.FeedReader{Store: store, LookupTimeout: 10 * time.Second}, Probe: chunkGatewayProbe(store), CleanupEnabled: true, Close: store.Close}, nil
}

var errChunkGatewaysCooling = errors.New("all chunk gateways are cooling down")
var errChunkGatewaysUnreachable = errors.New("no chunk gateway answered the readiness lookup")

const chunkProbeTimeout = 3 * time.Second

func chunkGatewayProbe(store *chunkstore.Gateways) observability.Probe {
	return func(ctx context.Context) error {
		cooling := true
		for _, h := range store.Health() {
			if !h.CoolingUntil.After(time.Now()) {
				cooling = false
				break
			}
		}
		if cooling {
			return errChunkGatewaysCooling
		}
		ctx, cancel := context.WithTimeout(ctx, chunkProbeTimeout)
		defer cancel()
		if err := store.Ping(ctx); err != nil {
			return errChunkGatewaysUnreachable
		}
		return nil
	}
}
