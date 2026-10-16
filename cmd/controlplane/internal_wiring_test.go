package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethersphere/bee/v2/pkg/crypto"

	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/controlplane"
	"github.com/uncloud-registry/registry/internal/publish"
)

// TestPrepareBeeModeDoesNotInstallStampsRoute proves the legacy Bee backend
// signs feeds itself and does NOT build the local guarded stamper: no runtime,
// no shared gate, and the internal stamps route is absent (a generic 404), so
// no second unguarded Service can exist.
func TestPrepareBeeModeDoesNotInstallStampsRoute(t *testing.T) {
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
		t.Fatalf("prepare: %v", err)
	}
	if comps.internalHandler == nil {
		t.Fatal("internal handler must be wired in Bee mode for feed signing")
	}
	if comps.stamperRuntime != nil {
		t.Fatal("Bee mode must not build a stamper runtime")
	}
	if comps.stampGate != nil {
		t.Fatal("Bee mode must not create a stamper write gate")
	}
	if opened != nil && opened.WriteGate != nil {
		t.Fatal("Bee mode must not install a WriteGate on the store")
	}
	ifs, ok := comps.internalHandler.(*controlplane.InternalFeedServer)
	if !ok {
		t.Fatalf("internal handler is %T, want *controlplane.InternalFeedServer", comps.internalHandler)
	}
	if ifs.Stamps != nil {
		t.Fatal("Bee mode must not install the local stamps route")
	}

	req := httptest.NewRequest(http.MethodPost, publish.InternalStampsPath, strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	comps.internalHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("stamps route in Bee mode: got %d want 404 (route must not exist)", rec.Code)
	}
}

// TestChunkStamperWaitsOnTheStoreWriteGate proves chunk-mode assembly gives the
// single guarded stamper the SAME gate as the store: a valid stamps request is
// built exactly as the running process would serve it, and with
// store.WriteGate held it must stay blocked, then complete with 200 once the
// gate is released.
func TestChunkStamperWaitsOnTheStoreWriteGate(t *testing.T) {
	const internalSecret = "K7#q2!vL9@dR4$wX8%zP1&nM6^tY3*eB"
	// The registry's feed key is encrypted under the SAME cipher the master-key
	// loader hands the assembled Service, the only way SignerFor can succeed.
	cipher, err := controlplane.NewFeedKeyCipher(map[int][]byte{1: bytes.Repeat([]byte{0x42}, 32)}, 1)
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	gws := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unused", http.StatusBadGateway)
	}))
	defer gws.Close()

	cfg := testCfg(config.ModeProduction, config.TLSTermTrustedProxy)
	cfg.ChunkGateways = gws.URL
	cfg.InternalAddr = "127.0.0.1:8089"
	cfg.InternalSecretFile = "/run/secrets/internal"

	var opened *controlplane.Store
	deps := defaultDeps()
	deps.loadMasterKey = func(string) (*controlplane.FeedKeyCipher, error) { return cipher, nil }
	deps.loadInternalSecret = func(string) ([]byte, error) { return []byte(internalSecret), nil }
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
		t.Fatalf("prepare: %v", err)
	}
	if opened == nil || opened.WriteGate == nil {
		t.Fatal("store WriteGate must be non-nil in chunk mode")
	}
	if comps.stamperRuntime == nil {
		t.Fatal("chunk mode must build the stamper runtime")
	}

	// A ready registry with an encrypted feed key, then a stamp_batches row it
	// owns (internal/stamper schema): the exact rows the stamper needs to reach
	// its WriteGate wait.
	ctx := context.Background()
	user, err := opened.CreateUser(ctx, "wiring-owner@example.test", "hash")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	raw, err := crypto.EncodeSecp256k1PrivateKey(key)
	if err != nil {
		t.Fatalf("encode key: %v", err)
	}
	addr, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		t.Fatalf("ethereum address: %v", err)
	}
	reg, err := opened.CreateRegistry(ctx, controlplane.Registry{
		Slug: "wiring", Host: "wiring.test", OwnerUserID: user.ID,
		FeedOwnerAddress: "0x" + hex.EncodeToString(addr), DefaultStampBatchID: "batch-1",
		AnonymousPull: true,
	}, cipher, raw)
	if err != nil {
		t.Fatalf("create registry: %v", err)
	}
	var batchID [32]byte
	batchID[0] = 0x77
	if _, err := opened.DB.Exec(`insert into stamp_batches
		(batch_id, registry_id, depth, bucket_depth, immutable, expires_at, created_at)
		values (?, ?, 20, 16, 1, null, '2026-01-01T00:00:00Z')`, batchID[:], reg.ID); err != nil {
		t.Fatalf("insert batch: %v", err)
	}
	// One resident item skips the empty-batch restore guard (which would hit the
	// unused gateway), so the request reaches the shared write gate.
	var residentAddr [32]byte
	residentAddr[0] = 0x01
	if _, err := opened.DB.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
		values (?, 1, ?, ?, 0, 0)`, batchID[:], residentAddr[:], residentAddr[:]); err != nil {
		t.Fatalf("insert resident item: %v", err)
	}
	var itemAddr [32]byte
	itemAddr[0] = 0x11
	body := fmt.Sprintf(`{"registry_id":%d,"batch_id":"%s","items":[{"addr":"%s"}]}`,
		reg.ID, hex.EncodeToString(batchID[:]), hex.EncodeToString(itemAddr[:]))

	done := make(chan *httptest.ResponseRecorder, 1)
	send := func() {
		req := httptest.NewRequest(http.MethodPost, publish.InternalStampsPath, strings.NewReader(body))
		req.Header.Set(publish.InternalAuthHeader, internalSecret)
		rec := httptest.NewRecorder()
		comps.internalHandler.ServeHTTP(rec, req)
		done <- rec
	}

	// Release the gate exactly once, with a deferred safety net so an early
	// t.Fatal can never leave it held.
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { opened.WriteGate.Unlock() }) }
	defer release()
	opened.WriteGate.Lock()

	go send()
	select {
	case rec := <-done:
		t.Fatalf("request completed while the store write gate was held: %d %s", rec.Code, rec.Body.String())
	case <-time.After(300 * time.Millisecond):
	}

	release()
	select {
	case rec := <-done:
		if rec.Code != http.StatusOK {
			t.Fatalf("after releasing the gate: got %d %s want 200", rec.Code, rec.Body.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("request did not complete within 10s of releasing the gate")
	}
}
