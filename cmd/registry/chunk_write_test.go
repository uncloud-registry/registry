package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	"github.com/ethersphere/bee/v2/pkg/cac"
	beecrypto "github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/publish"
	"github.com/uncloud-registry/registry/internal/registry"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/staging"
	stamperclient "github.com/uncloud-registry/registry/internal/stamper/client"
)

const (
	chunkWriteHost  = "chunkwrite.test"
	chunkSecret     = "chunk-write-secret-0123456789abcdef"
	chunkLayerType  = "application/vnd.oci.image.layer.v1.tar+gzip"
	chunkConfigType = "application/vnd.oci.image.config.v1+json"
	chunkManifest   = "application/vnd.oci.image.manifest.v1+json"
)

// dummyStamp is a structurally valid, non-nil postage stamp. Nothing on the
// read path interprets it; chunkstore.Memory only requires it to be present.
func dummyStamp() swarm.Stamp {
	return postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65))
}

// ---------------------------------------------------------------------------
// Fake gateway: stores POSTed CAC chunks in a chunkstore.Memory and serves them
// back on GET /chunks/{addr}. Every request is counted; anything that is not a
// chunk PUT/GET is counted as unexpected.
// ---------------------------------------------------------------------------

type writeGateway struct {
	mem *chunkstore.Memory
	srv *httptest.Server

	mu         sync.Mutex
	puts       int
	gets       int
	unexpected int
}

func newWriteGateway(t *testing.T) *writeGateway {
	t.Helper()
	g := &writeGateway{mem: chunkstore.NewMemory()}
	g.srv = httptest.NewServer(http.HandlerFunc(g.handle))
	t.Cleanup(g.srv.Close)
	return g
}

func (g *writeGateway) handle(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/chunks/"):
		raw, err := hex.DecodeString(strings.TrimPrefix(r.URL.Path, "/chunks/"))
		if err != nil || len(raw) != swarm.HashSize {
			g.noteUnexpected()
			http.NotFound(w, r)
			return
		}
		ch, err := g.mem.Get(r.Context(), swarm.NewAddress(raw))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		g.mu.Lock()
		g.gets++
		g.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(ch.Data())
	case r.Method == http.MethodPost && r.URL.Path == "/chunks":
		body, _ := io.ReadAll(r.Body)
		ch, err := cac.NewWithDataSpan(body)
		if err != nil {
			http.Error(w, "bad chunk", http.StatusBadRequest)
			return
		}
		if err := g.mem.Put(r.Context(), ch.WithStamp(dummyStamp())); err != nil {
			http.Error(w, "store", http.StatusInternalServerError)
			return
		}
		g.mu.Lock()
		g.puts++
		g.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	default:
		g.noteUnexpected()
		http.NotFound(w, r)
	}
}

func (g *writeGateway) noteUnexpected() {
	g.mu.Lock()
	g.unexpected++
	g.mu.Unlock()
}

func (g *writeGateway) putCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.puts
}

func (g *writeGateway) unexpectedCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.unexpected
}

// ---------------------------------------------------------------------------
// Fake control-plane stamps endpoint: signs each requested chunk with a real
// secp256k1 owner key, exactly as the real stamper service would.
// ---------------------------------------------------------------------------

type fakeStamps struct {
	srv    *httptest.Server
	signer beecrypto.Signer
	owner  common.Address
	batch  [32]byte
	secret string

	mu         sync.Mutex
	requests   int
	unexpected int

	status atomic.Int32
	hang   atomic.Bool
	done   chan struct{}
}

func newFakeStamps(t *testing.T) *fakeStamps {
	t.Helper()
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatalf("generate owner key: %v", err)
	}
	signer := beecrypto.NewDefaultSigner(key)
	owner, err := signer.EthereumAddress()
	if err != nil {
		t.Fatalf("owner address: %v", err)
	}
	f := &fakeStamps{
		signer: signer,
		owner:  owner,
		secret: chunkSecret,
		done:   make(chan struct{}),
	}
	for i := range f.batch {
		f.batch[i] = 0x11
	}
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(func() {
		close(f.done)
		f.srv.Close()
	})
	return f
}

func (f *fakeStamps) ownerHex() string { return "0x" + hex.EncodeToString(f.owner.Bytes()) }
func (f *fakeStamps) batchHex() string { return hex.EncodeToString(f.batch[:]) }

func (f *fakeStamps) requestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests
}

func (f *fakeStamps) unexpectedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.unexpected
}

func (f *fakeStamps) handle(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != publish.InternalStampsPath {
		f.mu.Lock()
		f.unexpected++
		f.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	if f.hang.Load() {
		select {
		case <-r.Context().Done():
		case <-f.done:
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	f.mu.Lock()
	f.requests++
	f.mu.Unlock()

	if s := f.status.Load(); s != 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(int(s))
		code := "unavailable"
		if int(s) == http.StatusPaymentRequired {
			code = "payment_required"
		}
		_, _ = io.WriteString(w, `{"error":`+strconvQuote(code)+`}`)
		return
	}

	var req struct {
		RegistryID int64  `json:"registry_id"`
		BatchID    string `json:"batch_id"`
		Items      []struct {
			Addr string `json:"addr"`
			ID   string `json:"id"`
		} `json:"items"`
	}
	data, _ := io.ReadAll(r.Body)
	if err := json.Unmarshal(data, &req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	batch, err := hex.DecodeString(req.BatchID)
	if err != nil || len(batch) != 32 {
		http.Error(w, "bad batch", http.StatusBadRequest)
		return
	}
	out := make([]string, len(req.Items))
	for i, it := range req.Items {
		addr, err := hex.DecodeString(it.Addr)
		if err != nil || len(addr) != swarm.HashSize {
			http.Error(w, "bad addr", http.StatusBadRequest)
			return
		}
		index := make([]byte, 8)
		binary.BigEndian.PutUint64(index, uint64(i))
		ts := make([]byte, 8)
		binary.BigEndian.PutUint64(ts, uint64(time.Now().Unix()))
		digest, err := postage.ToSignDigest(addr, batch, index, ts)
		if err != nil {
			http.Error(w, "digest", http.StatusInternalServerError)
			return
		}
		sig, err := f.signer.Sign(digest)
		if err != nil {
			http.Error(w, "sign", http.StatusInternalServerError)
			return
		}
		raw, err := postage.NewStamp(batch, index, ts, sig).MarshalBinary()
		if err != nil {
			http.Error(w, "marshal", http.StatusInternalServerError)
			return
		}
		out[i] = base64.StdEncoding.EncodeToString(raw)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"stamps": out})
}

func strconvQuote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// ---------------------------------------------------------------------------
// World: a real registry.Handler over the chunk backend writer.
// ---------------------------------------------------------------------------

type chunkWriteStack struct {
	gw       *writeGateway
	stamps   *fakeStamps
	store    *chunkstore.Gateways
	files    *docstore.Files
	writer   *chunkWriter
	objects  *chunkObjects
	feeds    *resolve.MemoryFeedStore
	identity resolve.RegistryIdentity
	batchHex string
}

func newChunkWriteStack(t *testing.T) *chunkWriteStack {
	t.Helper()
	gw := newWriteGateway(t)
	fs := newFakeStamps(t)
	store := chunkstore.NewGateways([]*chunkstore.Gateway{chunkstore.NewGateway(gw.srv.URL, nil)}, chunkstore.DefaultConfig())
	files := &docstore.Files{Getter: store}
	writer := newChunkWriter(store, fs.srv.URL, []byte(fs.secret), nil)
	files.NewPutter = writer.newPutter
	return &chunkWriteStack{
		gw:       gw,
		stamps:   fs,
		store:    store,
		files:    files,
		writer:   writer,
		objects:  &chunkObjects{Files: files},
		feeds:    resolve.NewMemoryFeedStore(),
		identity: resolve.RegistryIdentity{Host: chunkWriteHost, Owner: fs.ownerHex(), RegistryID: 7},
		batchHex: fs.batchHex(),
	}
}

func (s *chunkWriteStack) identityCtx() context.Context {
	return resolve.WithRegistryIdentity(context.Background(), s.identity)
}

func (s *chunkWriteStack) newHandler() *registry.Handler {
	reg := resolve.StaticRegistryIdentityResolver{
		Hosts: map[string]resolve.RegistryIdentity{chunkWriteHost: s.identity},
	}
	h := registry.NewHandler(
		resolve.RegistryResolver{Registries: reg, Docs: s.files, Feeds: s.feeds},
		s.objects,
		s.objects,
		stubPullAuthorizer{},
		stubPushAuthorizer{batch: s.batchHex},
		stubAuthenticator{},
		staging.NewMemoryStore(),
		publish.Publisher{Builder: publish.DefaultBuilder{}, Objects: s.objects, Feeds: s.feeds},
		nil,
		"https://auth.uncloud-registry.com/token",
	)
	return h.(*registry.Handler)
}

type stubAuthenticator struct{}

func (stubAuthenticator) Authenticate(context.Context, string, string, string, auth.Action) (auth.Principal, error) {
	return auth.Principal{Subject: "user:alice"}, nil
}

type stubPullAuthorizer struct{}

func (stubPullAuthorizer) Authorize(context.Context, resolve.RegistryIdentity, string, auth.Principal) (bool, error) {
	return true, nil
}

type stubPushAuthorizer struct{ batch string }

func (a stubPushAuthorizer) Authorize(context.Context, resolve.RegistryIdentity, string, auth.Principal) (string, bool, error) {
	return a.batch, true, nil
}

// ---------------------------------------------------------------------------
// HTTP helpers against the full handler.
// ---------------------------------------------------------------------------

func chunkRequest(t *testing.T, method, url string, body io.Reader) *http.Request {
	t.Helper()
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Host = chunkWriteHost
	return req
}

func chunkPushBlob(t *testing.T, serverURL string, body []byte, contentType string) string {
	t.Helper()
	digest := publish.ComputeDigest(body)
	start, err := http.DefaultClient.Do(chunkRequest(t, http.MethodPost, serverURL+"/v2/backend/api/blobs/uploads/", nil))
	if err != nil {
		t.Fatalf("start upload: %v", err)
	}
	start.Body.Close()
	if start.StatusCode != http.StatusAccepted {
		t.Fatalf("start upload = %d, want 202", start.StatusCode)
	}
	uploadURL := serverURL + start.Header.Get("Location")

	patch, err := http.DefaultClient.Do(chunkRequest(t, http.MethodPatch, uploadURL, bytes.NewReader(body)))
	if err != nil {
		t.Fatalf("patch upload: %v", err)
	}
	patch.Body.Close()
	if patch.StatusCode != http.StatusAccepted {
		t.Fatalf("patch upload = %d, want 202", patch.StatusCode)
	}

	fin, err := http.DefaultClient.Do(chunkRequest(t, http.MethodPut, uploadURL+"?digest="+digest, nil))
	if err != nil {
		t.Fatalf("finalize upload: %v", err)
	}
	defer fin.Body.Close()
	if fin.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(fin.Body)
		t.Fatalf("finalize upload = %d, want 201: %s", fin.StatusCode, b)
	}
	return digest
}

func chunkPutManifest(t *testing.T, serverURL string, body []byte) {
	t.Helper()
	req := chunkRequest(t, http.MethodPut, serverURL+"/v2/backend/api/manifests/latest", bytes.NewReader(body))
	req.Header.Set("Content-Type", chunkManifest)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("manifest put: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("manifest put = %d, want 201: %s", resp.StatusCode, b)
	}
}

func chunkGet(t *testing.T, serverURL, path string) []byte {
	t.Helper()
	resp, err := http.DefaultClient.Do(chunkRequest(t, http.MethodGet, serverURL+path, nil))
	if err != nil {
		t.Fatalf("get %s: %v", path, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get %s = %d, want 200: %s", path, resp.StatusCode, body)
	}
	return body
}

// ---------------------------------------------------------------------------
// (a) Full multi-layer push then pull, byte-for-byte, over the fake gateway and
// fake stamps endpoint only.
// ---------------------------------------------------------------------------

func TestChunkWriteFullPushPull(t *testing.T) {
	st := newChunkWriteStack(t)
	server := httptest.NewServer(st.newHandler())
	defer server.Close()

	mkBytes := func(seed byte, n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(i)*seed + seed
		}
		return b
	}
	layer1 := mkBytes(3, 5*4096+123) // multi-chunk
	layer2 := mkBytes(7, 4096)
	config := []byte(`{"architecture":"amd64","os":"linux"}`)

	d1 := chunkPushBlob(t, server.URL, layer1, chunkLayerType)
	d2 := chunkPushBlob(t, server.URL, layer2, chunkLayerType)
	dc := chunkPushBlob(t, server.URL, config, chunkConfigType)

	manifest := []byte(fmt.Sprintf(`{"schemaVersion":2,"config":{"mediaType":%q,"size":%d,"digest":%q},"layers":[{"mediaType":%q,"size":%d,"digest":%q},{"mediaType":%q,"size":%d,"digest":%q}]}`,
		chunkConfigType, len(config), dc,
		chunkLayerType, len(layer1), d1,
		chunkLayerType, len(layer2), d2))
	chunkPutManifest(t, server.URL, manifest)

	if got := chunkGet(t, server.URL, "/v2/backend/api/manifests/latest"); !bytes.Equal(got, manifest) {
		t.Fatalf("pulled manifest = %q, want %q", got, manifest)
	}
	for _, blob := range []struct {
		digest string
		body   []byte
	}{{d1, layer1}, {d2, layer2}, {dc, config}} {
		if got := chunkGet(t, server.URL, "/v2/backend/api/blobs/"+blob.digest); !bytes.Equal(got, blob.body) {
			t.Fatalf("pulled blob %s = %d bytes, want %d identical", blob.digest, len(got), len(blob.body))
		}
	}

	if st.gw.putCount() == 0 {
		t.Fatal("gateway saw no chunk PUTs")
	}
	if st.stamps.requestCount() == 0 {
		t.Fatal("fake stamps endpoint saw no requests")
	}
	if n := st.gw.unexpectedCount(); n != 0 {
		t.Fatalf("gateway saw %d unexpected requests, want 0", n)
	}
	if n := st.stamps.unexpectedCount(); n != 0 {
		t.Fatalf("stamps endpoint saw %d unexpected requests, want 0", n)
	}
}

// ---------------------------------------------------------------------------
// (b) Stamp failures classify: 402 permanent, 5xx retryable; no retry storm.
// ---------------------------------------------------------------------------

func TestChunkWriteStampFailureClassification(t *testing.T) {
	t.Run("402 is permanent and not retried", func(t *testing.T) {
		st := newChunkWriteStack(t)
		st.stamps.status.Store(http.StatusPaymentRequired)
		_, err := st.objects.PutStream(st.identityCtx(), bytes.NewReader([]byte("hello")), 5, st.batchHex)
		if err == nil {
			t.Fatal("expected the push to fail")
		}
		if !errors.Is(err, chunkstore.ErrPermanent) {
			t.Fatalf("402 classification = %v, want chunkstore.ErrPermanent", err)
		}
		if n := st.stamps.requestCount(); n != 1 {
			t.Fatalf("stamps requests = %d, want 1 (no retry storm)", n)
		}
		if n := st.gw.putCount(); n != 0 {
			t.Fatalf("gateway puts = %d, want 0", n)
		}
	})

	t.Run("5xx is retryable and bounded", func(t *testing.T) {
		st := newChunkWriteStack(t)
		st.stamps.status.Store(http.StatusServiceUnavailable)
		_, err := st.objects.PutStream(st.identityCtx(), bytes.NewReader([]byte("hello")), 5, st.batchHex)
		if err == nil {
			t.Fatal("expected the push to fail")
		}
		if !errors.Is(err, stamperclient.ErrUnavailable) {
			t.Fatalf("5xx classification = %v, want the stamper client retryable class", err)
		}
		if n := st.stamps.requestCount(); n != 3 {
			t.Fatalf("stamps requests = %d, want 3 (bounded retries)", n)
		}
		if n := st.gw.putCount(); n != 0 {
			t.Fatalf("gateway puts = %d, want 0", n)
		}
	})

	t.Run("handler push fails and references nothing", func(t *testing.T) {
		st := newChunkWriteStack(t)
		st.stamps.status.Store(http.StatusPaymentRequired)
		server := httptest.NewServer(st.newHandler())
		defer server.Close()
		body := []byte("some blob bytes")
		digest := publish.ComputeDigest(body)

		start, err := http.DefaultClient.Do(chunkRequest(t, http.MethodPost, server.URL+"/v2/backend/api/blobs/uploads/", nil))
		if err != nil {
			t.Fatalf("start: %v", err)
		}
		uploadURL := server.URL + start.Header.Get("Location")
		start.Body.Close()
		patch, err := http.DefaultClient.Do(chunkRequest(t, http.MethodPatch, uploadURL, bytes.NewReader(body)))
		if err != nil {
			t.Fatalf("patch: %v", err)
		}
		patch.Body.Close()
		fin, err := http.DefaultClient.Do(chunkRequest(t, http.MethodPut, uploadURL+"?digest="+digest, nil))
		if err != nil {
			t.Fatalf("finalize: %v", err)
		}
		fin.Body.Close()
		if fin.StatusCode == http.StatusCreated {
			t.Fatalf("finalize with a permanent stamp failure = %d, want failure", fin.StatusCode)
		}
		if len(st.feeds.Feeds) != 0 {
			t.Fatalf("failed push wrote %d feed entries, want 0", len(st.feeds.Feeds))
		}
		if n := st.gw.putCount(); n != 0 {
			t.Fatalf("gateway puts = %d, want 0", n)
		}
	})
}

// ---------------------------------------------------------------------------
// (c) A hanging stamps endpoint is bounded by the upload deadline.
// ---------------------------------------------------------------------------

func TestChunkWriteStampHangDeadline(t *testing.T) {
	old := chunkWriteTimeout
	chunkWriteTimeout = 200 * time.Millisecond
	t.Cleanup(func() { chunkWriteTimeout = old })

	st := newChunkWriteStack(t)
	st.stamps.hang.Store(true)

	done := make(chan error, 1)
	go func() {
		_, err := st.objects.PutStream(st.identityCtx(), bytes.NewReader([]byte("hang")), 4, st.batchHex)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected the hung stamp request to fail")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("hang error = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("hung stamp request was not bounded by the deadline")
	}
	if n := st.gw.putCount(); n != 0 {
		t.Fatalf("gateway puts = %d, want 0", n)
	}
}

// ---------------------------------------------------------------------------
// (d) Missing identity / RegistryID 0 / bad owner fail pre-side-effect.
// ---------------------------------------------------------------------------

func TestChunkWriteMissingIdentityPreSideEffect(t *testing.T) {
	cases := []struct {
		name string
		ctx  func(*chunkWriteStack) context.Context
	}{
		{name: "no identity", ctx: func(*chunkWriteStack) context.Context { return context.Background() }},
		{name: "registry id zero", ctx: func(s *chunkWriteStack) context.Context {
			id := s.identity
			id.RegistryID = 0
			return resolve.WithRegistryIdentity(context.Background(), id)
		}},
		{name: "bad owner", ctx: func(s *chunkWriteStack) context.Context {
			id := s.identity
			id.Owner = "not-an-address"
			return resolve.WithRegistryIdentity(context.Background(), id)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := newChunkWriteStack(t)
			_, err := st.objects.PutStream(tc.ctx(st), bytes.NewReader([]byte("data")), 4, st.batchHex)
			if !errors.Is(err, resolve.ErrUploaderPreSideEffect) {
				t.Fatalf("err = %v, want ErrUploaderPreSideEffect", err)
			}
			if n := st.stamps.requestCount(); n != 0 {
				t.Fatalf("stamps requests = %d, want 0", n)
			}
			if n := st.gw.putCount(); n != 0 {
				t.Fatalf("gateway puts = %d, want 0", n)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// (e) An interrupted push leaves nothing referenced.
// ---------------------------------------------------------------------------

type blockingReader struct {
	ctx  context.Context
	sent bool
}

func (r *blockingReader) Read(p []byte) (int, error) {
	if !r.sent {
		r.sent = true
		return copy(p, "hello"), nil
	}
	<-r.ctx.Done()
	return 0, r.ctx.Err()
}

func TestChunkWriteInterruptedPushReferencesNothing(t *testing.T) {
	st := newChunkWriteStack(t)
	ctx, cancel := context.WithCancel(context.Background())
	idctx := resolve.WithRegistryIdentity(ctx, st.identity)
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	_, err := st.objects.PutStream(idctx, &blockingReader{ctx: ctx}, 1024, st.batchHex)
	if err == nil {
		t.Fatal("expected the interrupted push to fail")
	}
	if len(st.feeds.Feeds) != 0 {
		t.Fatalf("interrupted push wrote %d feed entries, want 0", len(st.feeds.Feeds))
	}
	if n := st.gw.putCount(); n != 0 {
		t.Fatalf("gateway puts = %d, want 0", n)
	}
	if n := st.stamps.requestCount(); n != 0 {
		t.Fatalf("stamps requests = %d, want 0", n)
	}
}

// ---------------------------------------------------------------------------
// (f) Mixed config fails startup before listeners, data-free.
// ---------------------------------------------------------------------------

func TestChunkWriteRequiresControlPlaneAtStartup(t *testing.T) {
	f := newWriteGateway(t)
	t.Setenv("REGISTRY_BACKEND", "bee")
	t.Setenv("CHUNKSTORE_GATEWAYS", f.srv.URL)
	t.Setenv("BEE_API_URL", "")
	t.Setenv("CONTROLPLANE_URL", "")
	t.Setenv("CONTROLPLANE_INTERNAL_SECRET_FILE", "")
	_, err := buildBeeHandler()
	if err == nil {
		t.Fatal("chunk mode without CONTROLPLANE_URL must fail startup")
	}
	if strings.Contains(err.Error(), f.srv.URL) || strings.Contains(err.Error(), "127.0.0.1") {
		t.Fatalf("startup error leaked a URL: %v", err)
	}
}
