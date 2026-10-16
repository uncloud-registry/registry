package main

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/controlplane"
)

type fakeGate struct {
	started chan struct{}
	release chan struct{}
	err     error
}

func (g *fakeGate) Start(context.Context) error {
	if g.started != nil {
		close(g.started)
	}
	if g.release != nil {
		<-g.release
	}
	return g.err
}

// TestStartAfterReadinessBlocksBackgroundUntilStartCompletes proves the
// reconciler and snapshot loop cannot start while synchronous readiness (which
// includes Prewarm) is still blocked.
func TestStartAfterReadinessBlocksBackgroundUntilStartCompletes(t *testing.T) {
	gate := &fakeGate{started: make(chan struct{}), release: make(chan struct{})}
	var backgroundRan int32
	done := make(chan error, 1)
	go func() {
		done <- startAfterReadiness(context.Background(), gate, func() {
			atomic.StoreInt32(&backgroundRan, 1)
		})
	}()

	<-gate.started
	select {
	case <-done:
		t.Fatal("startAfterReadiness returned before readiness completed")
	case <-time.After(100 * time.Millisecond):
	}
	if atomic.LoadInt32(&backgroundRan) != 0 {
		t.Fatal("background/listeners started while readiness was blocked")
	}

	close(gate.release)
	if err := <-done; err != nil {
		t.Fatalf("startAfterReadiness: %v", err)
	}
	if atomic.LoadInt32(&backgroundRan) != 1 {
		t.Fatal("background must start after readiness succeeds")
	}
}

// TestStartAfterReadinessFailureSkipsBackground proves a readiness failure
// means zero reconciler/snapshot/listener activity.
func TestStartAfterReadinessFailureSkipsBackground(t *testing.T) {
	gate := &fakeGate{err: errors.New("readiness failed")}
	var backgroundRan int32
	err := startAfterReadiness(context.Background(), gate, func() {
		atomic.StoreInt32(&backgroundRan, 1)
	})
	if err == nil {
		t.Fatal("expected the readiness error")
	}
	if atomic.LoadInt32(&backgroundRan) != 0 {
		t.Fatal("background must not start when readiness fails")
	}
}

// TestStartAfterReadinessNilGateStartsBackground proves Bee-only and
// no-backend modes (no runtime) skip straight to the background loops.
func TestStartAfterReadinessNilGateStartsBackground(t *testing.T) {
	var backgroundRan int32
	if err := startAfterReadiness(context.Background(), nil, func() {
		atomic.StoreInt32(&backgroundRan, 1)
	}); err != nil {
		t.Fatalf("nil gate: %v", err)
	}
	if atomic.LoadInt32(&backgroundRan) != 1 {
		t.Fatal("nil gate must still start the background loops")
	}
}

// TestStartAfterConfigValidationRejectsBeforeReadiness proves a malformed
// server timeout causes no stamper readiness or background side effect.
func TestStartAfterConfigValidationRejectsBeforeReadiness(t *testing.T) {
	t.Setenv(envControlPlaneReadTimeout, "not-a-duration")
	gate := &fakeGate{started: make(chan struct{})}
	var backgroundRan int32

	_, err := startAfterConfigValidation(context.Background(), "127.0.0.1:0", gate, func() {
		atomic.StoreInt32(&backgroundRan, 1)
	})
	if err == nil {
		t.Fatal("expected invalid server configuration")
	}
	select {
	case <-gate.started:
		t.Fatal("readiness started before server configuration was valid")
	default:
	}
	if atomic.LoadInt32(&backgroundRan) != 0 {
		t.Fatal("background started despite invalid server configuration")
	}
}

// TestPrepareNoBackendHasNoStamperLifecycle proves a control plane with neither
// Bee nor chunk backend builds no stamper Service, runtime, or gate.
func TestPrepareNoBackendHasNoStamperLifecycle(t *testing.T) {
	cfg := testCfg(config.ModeProduction, config.TLSTermTrustedProxy)

	var opened *controlplane.Store
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.openStore = func(string, string) (*controlplane.Store, error) {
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
		t.Fatalf("prepare no-backend: %v", err)
	}
	if comps.chunk != nil || comps.stamperRuntime != nil {
		t.Fatal("no-backend mode must not build chunk components or a stamper runtime")
	}
	if comps.stampGate != nil {
		t.Fatal("no-backend mode must not create a stamper gate")
	}
	if opened != nil && opened.WriteGate != nil {
		t.Fatal("no-backend mode must not install a WriteGate on the store")
	}
}
