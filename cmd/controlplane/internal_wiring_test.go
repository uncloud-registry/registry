package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/controlplane"
	"github.com/uncloud-registry/registry/internal/publish"
)

// TestPrepareWiresStampsRouteAndSharedGate proves the production wiring: the
// internal handler answers POST /internal/v1/stamps with 401 (not 404) for a
// missing credential, the store's WriteGate is non-nil, and it is the SAME
// instance recorded on comps (the one handed to the stamper service).
func TestPrepareWiresStampsRouteAndSharedGate(t *testing.T) {
	cfg := testCfg(config.ModeProduction, config.TLSTermTrustedProxy)
	beeURL, err := url.Parse("https://bee.example.test")
	if err != nil {
		t.Fatalf("parse bee url: %v", err)
	}
	cfg.BeeAPIURL = beeURL
	cfg.InternalAddr = "127.0.0.1:8089"
	cfg.InternalSecretFile = "/run/secrets/internal"

	var opened *controlplane.Store
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.loadInternalSecret = func(string) ([]byte, error) {
		return []byte("K7#q2!vL9@dR4$wX8%zP1&nM6^tY3*eB"), nil
	}
	deps.openStore = func(string) (*controlplane.Store, error) {
		store, err := controlplane.OpenSQLite(filepath.Join(t.TempDir(), "cp.sqlite"))
		if err != nil {
			return nil, err
		}
		opened = store
		return store, nil
	}
	t.Cleanup(func() {
		if opened != nil && opened.DB != nil {
			_ = opened.DB.Close()
		}
	})

	comps, err := prepareControlPlane(cfg, deps)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if comps.internalHandler == nil {
		t.Fatal("internal handler must be wired in Bee mode")
	}
	if opened == nil || opened.WriteGate == nil {
		t.Fatal("store WriteGate must be non-nil")
	}
	if comps.stampGate == nil {
		t.Fatal("comps must record the shared stamp gate")
	}
	if opened.WriteGate != comps.stampGate {
		t.Fatal("store WriteGate and the recorded stamp gate must be the SAME instance")
	}
	ifs, ok := comps.internalHandler.(*controlplane.InternalFeedServer)
	if !ok {
		t.Fatalf("internal handler is %T, want *controlplane.InternalFeedServer", comps.internalHandler)
	}
	if ifs.Stamps == nil {
		t.Fatal("the stamper service must be assigned to the internal server")
	}

	req := httptest.NewRequest(http.MethodPost, publish.InternalStampsPath, strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	comps.internalHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing credential on stamps route: got %d want 401 (route must be wired)", rec.Code)
	}
}
