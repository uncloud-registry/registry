package main

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"

	"github.com/uncloud-registry/registry/internal/config"
	"github.com/uncloud-registry/registry/internal/controlplane"
	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/stamper"
)

// TestPrepareWiresChunkBackend proves chunk mode assembles the chunk-network
// backend from CHUNKSTORE_GATEWAYS: the Publisher writes through a
// ChunkObjectStore, feeds go through the BootstrapFeedUpdater, exactly ONE
// stamper.Service is shared by the feed updater and the internal stamps route,
// the signer writes through the raw (non-bootstrap) updater, and the stamps
// route exists without a Bee URL. Gateways are only dialled on use, so the
// httptest server is never actually called during assembly.
func TestPrepareWiresChunkBackend(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unused", http.StatusBadGateway)
	}))
	defer srv.Close()

	cfg := testCfg(config.ModeProduction, config.TLSTermTrustedProxy)
	cfg.ChunkGateways = srv.URL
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
		t.Fatalf("prepare chunk mode: %v", err)
	}
	if comps.chunk == nil {
		t.Fatal("chunk components must be wired when CHUNKSTORE_GATEWAYS is set")
	}
	if comps.internalHandler == nil {
		t.Fatal("the internal signer must be wired in chunk mode without a Bee URL")
	}
	if opened == nil || opened.WriteGate == nil {
		t.Fatal("the store's WriteGate must be installed in chunk mode")
	}
	if comps.stampGate == nil || opened.WriteGate != comps.stampGate || comps.chunk.gate != comps.stampGate {
		t.Fatal("exactly one shared WriteGate must be installed on the store and recorded")
	}
	if _, ok := comps.chunk.publisher.Documents.(*controlplane.ChunkObjectStore); !ok {
		t.Fatalf("Publisher.Documents = %T, want *controlplane.ChunkObjectStore", comps.chunk.publisher.Documents)
	}
	if _, ok := comps.chunk.publisher.Feeds.(*controlplane.BootstrapFeedUpdater); !ok {
		t.Fatalf("Publisher.Feeds = %T, want *controlplane.BootstrapFeedUpdater", comps.chunk.publisher.Feeds)
	}
	if comps.chunk.publisher.FeedsReader != controlplane.FeedResolver(comps.chunk.updater.Reader) {
		t.Fatal("Publisher.FeedsReader must be the shared FeedReader")
	}
	// Exactly one stamper.Service: the feed updater and the internal stamps
	// route must share the SAME instance built for this database.
	if comps.chunk.updater.Stamps != comps.chunk.stamps {
		t.Fatal("the feed updater must use the one shared stamper.Service")
	}
	if comps.chunk.signer.Feeds != controlplane.RegistryFeedUpdater(comps.chunk.updater) {
		t.Fatal("the signer must use the raw ChunkRegistryFeedUpdater, not the bootstrap wrapper")
	}
	// Exactly one snapshot sink, reusing the exact existing objects: the
	// Publisher's registry-scoped object store, the shared bootstrap updater,
	// and the shared FeedReader.
	if comps.chunk.snapshot == nil {
		t.Fatal("chunk mode must build one ChunkSnapshotSink")
	}
	snapObjs, ok := comps.chunk.snapshot.Objects.(*controlplane.ChunkObjectStore)
	if !ok {
		t.Fatalf("snapshot sink Objects = %T, want *controlplane.ChunkObjectStore", comps.chunk.snapshot.Objects)
	}
	docsObj, ok := comps.chunk.publisher.Documents.(*controlplane.ChunkObjectStore)
	if !ok || snapObjs != docsObj {
		t.Fatal("the snapshot sink must reuse the Publisher's registry-scoped object store")
	}
	if comps.chunk.snapshot.Feeds != comps.chunk.publisher.Feeds {
		t.Fatal("the snapshot sink must reuse the shared bootstrap feed updater")
	}
	if comps.chunk.snapshot.Resolve != controlplane.FeedResolver(comps.chunk.updater.Reader) {
		t.Fatal("the snapshot sink must resolve through the shared FeedReader")
	}
	// Exactly one RepoIndexWriter is built, installed on the signer, and its
	// index feed is created on first use through the bootstrap wrapper around
	// the SAME raw updater the signer uses.
	if comps.chunk.repoIndex == nil {
		t.Fatal("chunk mode must build one RepoIndexWriter")
	}
	ri, ok := comps.chunk.signer.RepoIndex.(*controlplane.RepoIndexWriter)
	if !ok {
		t.Fatalf("signer.RepoIndex = %T, want *controlplane.RepoIndexWriter", comps.chunk.signer.RepoIndex)
	}
	if ri != comps.chunk.repoIndex {
		t.Fatal("the signer must use the one RepoIndexWriter built for the chunk backend")
	}
	if ri.Documents != comps.chunk.publisher.Documents {
		t.Fatal("the repo index must write through the Publisher's registry-scoped object store")
	}
	if ri.Resolve != controlplane.FeedResolver(comps.chunk.updater.Reader) {
		t.Fatal("the repo index must resolve through the signer's shared FeedReader")
	}
	riBoot, ok := ri.Feeds.(*controlplane.BootstrapFeedUpdater)
	if !ok {
		t.Fatalf("repo index Feeds = %T, want *controlplane.BootstrapFeedUpdater", ri.Feeds)
	}
	if riBoot.Inner != controlplane.RegistryFeedUpdater(comps.chunk.updater) {
		t.Fatal("the repo index's bootstrap wrapper must wrap the same raw updater the signer uses")
	}
	// The bootstrap wrapper must wrap the SAME updater the signer uses: the
	// per-feed mutex lives on that instance.
	boot := comps.chunk.publisher.Feeds.(*controlplane.BootstrapFeedUpdater)
	if boot.Inner != controlplane.RegistryFeedUpdater(comps.chunk.updater) {
		t.Fatal("the bootstrap wrapper must wrap the one shared ChunkRegistryFeedUpdater")
	}
	if comps.reconciler == nil || comps.reconciler.Feeds != controlplane.RegistryFeedUpdater(boot) {
		t.Fatal("the reconciler must use the Publisher's bootstrap wrapper")
	}
	if comps.reconciler.Documents != comps.chunk.publisher.Documents {
		t.Fatal("the reconciler must upload through the Publisher's object store")
	}
	ifs, ok := comps.internalHandler.(*controlplane.InternalFeedServer)
	if !ok {
		t.Fatalf("internal handler is %T, want *controlplane.InternalFeedServer", comps.internalHandler)
	}
	if ifs.Stamps != comps.chunk.stamps {
		t.Fatal("the internal stamps route must reuse the one shared stamper.Service")
	}
	if comps.service == nil || comps.service.RepoIndex != comps.chunk.repoIndex || comps.service.Stamps != comps.chunk.stamps {
		t.Fatal("the Service must receive the exact repo-index and stamper instances built for the chunk backend")
	}
	if ri.NameClaims != opened || ri.Reservations != opened {
		t.Fatal("the repo index must use the store for both durable name claims and reservations")
	}
	if comps.service.Postage != nil || comps.service.Funding != nil || comps.service.Quotes != nil ||
		comps.service.TopUpQuotes != nil || comps.service.ChainExecutor != nil {
		t.Fatal("no-chain mode must leave every chain storage dependency nil")
	}

	req := httptest.NewRequest(http.MethodPost, publish.InternalStampsPath, strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	comps.internalHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing credential on stamps route: got %d want 401 (route must be wired)", rec.Code)
	}

	// MaxTail is exactly the maximum stamp request and the runtime derives the
	// restore margin from it, never a hardcoded 3.
	if comps.chunk.maxTail != uint64(stamper.MaxItemsPerRequest) {
		t.Fatalf("chunk maxTail = %d, want %d", comps.chunk.maxTail, stamper.MaxItemsPerRequest)
	}
	if got := stamper.MarginForTail(comps.chunk.maxTail); got != 5 {
		t.Fatalf("MarginForTail(%d) = %d, want 5", comps.chunk.maxTail, got)
	}
	// Exactly one runtime / Snapshotter over the same Service, sink and lister.
	if comps.chunk.runtime == nil {
		t.Fatal("chunk mode must build the stamper runtime")
	}
	if comps.stamperRuntime != comps.chunk.runtime {
		t.Fatal("comps must record the chunk runtime")
	}
	if comps.chunk.runtime.Snapshotter == nil {
		t.Fatal("runtime must own exactly one Snapshotter")
	}
	if comps.chunk.runtime.Sink != stamper.SegmentSink(comps.chunk.snapshot) {
		t.Fatal("runtime sink must be the one ChunkSnapshotSink")
	}
	if comps.chunk.runtime.States != controlplane.StamperBatchStateReader(opened) {
		t.Fatal("runtime lister must be the store")
	}
	if comps.chunk.runtime.MaxTail != comps.chunk.maxTail {
		t.Fatal("runtime MaxTail must equal the Service's MaxTail")
	}
	if comps.chunk.runtime.SnapshotOptions.OnError == nil {
		t.Fatal("the snapshot loop OnError reporter must be non-nil")
	}
}

func TestPrepareWiresEveryStorageDependency(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unused", http.StatusBadGateway)
	}))
	defer srv.Close()

	cfg := testCfg(config.ModeProduction, config.TLSTermDirect)
	cfg.ChunkGateways = srv.URL
	cfg.InternalAddr = "127.0.0.1:8089"
	cfg.InternalSecretFile = "/run/secrets/internal"
	cfg.ChainID = 100
	cfg.ChainName = "gnosis"
	cfg.ChainRPCURL = "https://rpc.example.test"
	cfg.ChainExplorerURL = "https://explorer.example.test"
	cfg.ChainNativeSymbol = "xDAI"
	cfg.ChainBZZToken = common.HexToAddress("0x543ddb01ba47acb11de34891cd86b675f04840db")
	cfg.ChainPostageContract = common.HexToAddress("0xcdfdc3752caaa826fe62531e0000c40546ec56a6")
	cfg.ChainBlockTime = 5 * time.Second
	cfg.ChainQuoteTTL = time.Minute
	cfg.ChainReceiptTimeout = time.Minute
	cfg.ChainGasMarginBPS = 100

	var opened *controlplane.Store
	deps := defaultDeps()
	deps.loadMasterKey = fakeMasterKey(t)
	deps.loadTLSKeyPair = func(_, _ string) (tls.Certificate, error) { return tls.Certificate{}, nil }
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
		t.Fatalf("prepare complete storage wiring: %v", err)
	}
	svc := comps.service
	if svc == nil || comps.chunk == nil {
		t.Fatal("complete configuration must expose the assembled service and chunk components")
	}
	if svc.RepoIndex != comps.chunk.repoIndex || svc.Stamps != comps.chunk.stamps {
		t.Fatal("Service must receive the exact repo-index and stamper instances")
	}
	client, postageOK := svc.Postage.(*chainpkg.Client)
	funding, fundingOK := svc.Funding.(*chainpkg.Client)
	if !postageOK || !fundingOK || client == nil || client != funding {
		t.Fatal("one chain client must back both Postage and Funding")
	}
	quotes, quotesOK := svc.Quotes.(*controlplane.ChainQuoteSource)
	topUpQuotes, topUpOK := svc.TopUpQuotes.(*controlplane.ChainQuoteSource)
	if !quotesOK || !topUpOK || quotes == nil || quotes != topUpQuotes {
		t.Fatal("one ChainQuoteSource must price both registry purchases and top-ups")
	}
	if svc.BlockTime != cfg.ChainBlockTime || svc.ChainExecutor == nil {
		t.Fatal("chain block time and executor must be wired")
	}
}

func TestValidateStorageServiceWiringRejectsPartialAssemblies(t *testing.T) {
	client := &chainpkg.Client{}
	quote := &controlplane.ChainQuoteSource{}
	chunk := &chunkComponents{repoIndex: &controlplane.RepoIndexWriter{}, stamps: &stamper.Service{}}
	newSvc := func() *controlplane.Service {
		return &controlplane.Service{
			ChainExecutor: &controlplane.ChainExecutor{}, Postage: client, Funding: client,
			Quotes: quote, TopUpQuotes: quote, BlockTime: time.Second,
			RepoIndex: chunk.repoIndex, Stamps: chunk.stamps,
		}
	}
	if err := validateStorageServiceWiring(newSvc(), client, chunk); err != nil {
		t.Fatalf("complete wiring rejected: %v", err)
	}
	if err := validateStorageServiceWiring(nil, nil, nil); err == nil {
		t.Fatal("nil service must be rejected")
	}
	cases := []struct {
		name   string
		mutate func(*controlplane.Service)
	}{
		{"missing chain executor", func(s *controlplane.Service) { s.ChainExecutor = nil }},
		{"missing postage", func(s *controlplane.Service) { s.Postage = nil }},
		{"missing funding", func(s *controlplane.Service) { s.Funding = nil }},
		{"missing quotes", func(s *controlplane.Service) { s.Quotes = nil }},
		{"missing top-up quotes", func(s *controlplane.Service) { s.TopUpQuotes = nil }},
		{"missing block time", func(s *controlplane.Service) { s.BlockTime = 0 }},
		{"foreign repo index", func(s *controlplane.Service) { s.RepoIndex = &controlplane.RepoIndexWriter{} }},
		{"foreign stamper", func(s *controlplane.Service) { s.Stamps = &stamper.Service{} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			candidate := newSvc()
			tc.mutate(candidate)
			if err := validateStorageServiceWiring(candidate, client, chunk); err == nil {
				t.Fatalf("partial wiring %q was accepted", tc.name)
			}
		})
	}
	if err := validateStorageServiceWiring(newSvc(), nil, chunk); err == nil {
		t.Fatal("chain lifecycle dependencies without a chain assembly marker were accepted")
	}
	if err := validateStorageServiceWiring(newSvc(), client, nil); err == nil {
		t.Fatal("chunk lifecycle dependencies without a chunk assembly marker were accepted")
	}
}
