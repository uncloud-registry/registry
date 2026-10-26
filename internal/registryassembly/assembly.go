// Package registryassembly contains the dependency-injected production
// registry handler assembly shared by the registry command and integration
// tests. Environment parsing and backend construction remain at the command
// boundary; this package only assembles the handler graph.
package registryassembly

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/uncloud-registry/registry/internal/observability"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/staging"
)

// Config is the complete production handler dependency graph. Callers are
// responsible for validating environment configuration and constructing the
// explicit production dependencies before calling Assemble.
type Config struct {
	Resolver       resolve.RegistryResolver
	Objects        registry.ObjectStore
	Uploader       registry.ObjectUploader
	PullAuthorizer registry.PullAuthorizer
	PushAuthorizer registry.PushAuthorizer
	Authenticator  registry.Authenticator
	Staging        staging.RegistryStore
	Publisher      publish.Publisher
	Preflight      publish.OperationBinder
	AuthRealm      string
	MaxUploadBytes int64
	SessionTTL     time.Duration
	Metrics        *observability.Instrumentation
	Logger         *slog.Logger
	BeeProbe       observability.Probe
}

// Result is the concrete handler returned by Assemble. Keeping the result
// concrete lets production lifecycle code close and inspect the same handler
// it serves without exposing a second construction path.
type Result struct {
	Handler *registry.Handler
}

// Assemble constructs the production registry handler from explicit
// dependencies. It does not read environment variables, open storage, or
// create control-plane signing components.
func Assemble(cfg Config) (*Result, error) {
	handler := registry.NewHandler(
		cfg.Resolver,
		cfg.Objects,
		cfg.Uploader,
		cfg.PullAuthorizer,
		cfg.PushAuthorizer,
		cfg.Authenticator,
		cfg.Staging,
		cfg.Publisher,
		cfg.Preflight,
		cfg.AuthRealm,
	)
	h, ok := handler.(*registry.Handler)
	if !ok {
		return nil, fmt.Errorf("registry constructor returned %T", handler)
	}
	h.MaxUploadBytes = cfg.MaxUploadBytes
	h.SessionTTL = cfg.SessionTTL
	h.Metrics = cfg.Metrics
	h.Logger = cfg.Logger
	h.BeeProbe = cfg.BeeProbe
	return &Result{Handler: h}, nil
}
