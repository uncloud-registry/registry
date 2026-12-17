package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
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
	"github.com/ethersphere/bee/v2/pkg/api/pb"
	beecrypto "github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/file/redundancy"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/gorilla/websocket"
	"github.com/uncloud-registry/registry/internal/beeharness"
	"github.com/uncloud-registry/registry/internal/chunkstore"
	"github.com/uncloud-registry/registry/internal/docstore"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// newChunkSecpSigner generates a fresh secp256k1 signer and its Ethereum owner
// address, used as the feed-owner identity in the chunk-backend tests.
func newChunkSecpSigner(t *testing.T) (beecrypto.Signer, common.Address) {
	t.Helper()
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	signer := beecrypto.NewDefaultSigner(key)
	owner, err := signer.EthereumAddress()
	if err != nil {
		t.Fatalf("ethereum address: %v", err)
	}
	return signer, owner
}

// stampingMemory stores chunks with a dummy non-nil stamp: chunkstore.Memory
// rejects stamp-less chunks, but nothing on the read path interprets the stamp.
type stampingMemory struct{ *chunkstore.Memory }

func (s stampingMemory) Put(ctx context.Context, ch swarm.Chunk) error {
	st := postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65))
	return s.Memory.Put(ctx, ch.WithStamp(st))
}

// seedObject writes data as a content-addressed object into mem and returns its
// root address.
func seedObject(t *testing.T, mem *chunkstore.Memory, data []byte) swarm.Address {
	t.Helper()
	root, err := chunkstore.Split(context.Background(), stampingMemory{mem}, bytes.NewReader(data), redundancy.NONE)
	if err != nil {
		t.Fatalf("split object: %v", err)
	}
	return root
}

// seedFeed writes a create-only sequence feed update at topic pointing at ref.
func seedFeed(t *testing.T, mem *chunkstore.Memory, signer beecrypto.Signer, owner common.Address, topic []byte, ref swarm.Address) {
	t.Helper()
	w := &docstore.FeedWriter{
		Reader: &docstore.FeedReader{Store: mem},
		Putter: stampingMemory{mem},
		Signer: signer,
	}
	feed := canonicalChunkFeed(owner, topic)
	if err := w.Update(context.Background(), docstore.FeedUpdate{
		Feed:       feed,
		Ref:        hex.EncodeToString(ref.Bytes()),
		CreateOnly: true,
	}); err != nil {
		t.Fatalf("seed feed %s: %v", feed, err)
	}
}

func canonicalChunkFeed(owner common.Address, topic []byte) string {
	return "feed://" + hex.EncodeToString(owner.Bytes()) + "/" + hex.EncodeToString(topic)
}

// chunkGatewayFixture is intentionally retained as a narrow transport fixture:
// these tests exercise backend selection and read-only failure/counting
// behavior, not the production Bee chunk/SOC contract. Full contract coverage
// uses internal/beeharness in the Phase 4 round trip.
//
// chunkGatewayFixture is a tiny Bee gateway that serves chunks from an
// in-memory store via GET /chunks/{addr}. A non-zero status overrides every
// response; POST requests are counted so a test can prove no write happened.
type chunkGatewayFixture struct {
	mem    *chunkstore.Memory
	mu     sync.Mutex
	posts  int
	status atomic.Int32
	srv    *httptest.Server
}

func newChunkGatewayFixture(t *testing.T) *chunkGatewayFixture {
	t.Helper()
	f := &chunkGatewayFixture{mem: chunkstore.NewMemory()}
	f.srv = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *chunkGatewayFixture) handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != "/chunks/stream" {
		http.NotFound(w, r)
		return
	}
	if s := f.status.Load(); s != 0 {
		w.WriteHeader(int(s))
		return
	}
	upgrader := websocket.Upgrader{
		CheckOrigin:  func(*http.Request) bool { return true },
		Subprotocols: []string{"bee-chunk-stream-v1"},
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	for {
		mt, msg, err := conn.ReadMessage()
		if err != nil || mt != websocket.BinaryMessage {
			return
		}
		req := &pb.Request{}
		if err := req.Unmarshal(msg); err != nil {
			return
		}
		var resp *pb.Response
		switch body := req.GetBody().(type) {
		case *pb.Request_Get:
			if s := f.status.Load(); s != 0 {
				resp = &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
					Address: body.Get.Address,
					Status:  pb.Status_STATUS_UNAVAILABLE,
					Error:   "injected status",
				}}}
				break
			}
			if len(body.Get.Address) != swarm.HashSize {
				resp = &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
					Address: body.Get.Address,
					Status:  pb.Status_STATUS_BAD_REQUEST,
					Error:   "invalid address",
				}}}
				break
			}
			ch, err := f.mem.Get(r.Context(), swarm.NewAddress(body.Get.Address))
			if err != nil {
				resp = &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
					Address: body.Get.Address,
					Status:  pb.Status_STATUS_NOT_FOUND,
					Error:   "not found",
				}}}
				break
			}
			resp = &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
				Address: body.Get.Address,
				Status:  pb.Status_STATUS_OK,
				Data:    ch.Data(),
			}}}
		case *pb.Request_Put:
			f.mu.Lock()
			f.posts++
			f.mu.Unlock()
			st := pb.Status_STATUS_OK
			if s := f.status.Load(); s != 0 {
				st = pb.Status_STATUS_UNAVAILABLE
			}
			resp = &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
				Address: body.Put.Address,
				Status:  st,
			}}}
		default:
			return
		}
		out, err := resp.Marshal()
		if err != nil {
			return
		}
		if err := conn.WriteMessage(websocket.BinaryMessage, out); err != nil {
			return
		}
	}
}

func (f *chunkGatewayFixture) postCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.posts
}

// TestChunkBackendSelection pins the env-driven backend selection: the chunk
// gateway backend is the sole production backend, so in `chunk` mode
// CHUNKSTORE_GATEWAYS is REQUIRED, and a malformed gateway list fails closed
// without naming a URL.
func TestChunkBackendSelection(t *testing.T) {
	for _, tc := range []struct {
		name string
		gws  string
	}{
		{name: "empty entry", gws: "http://gw.example,,https://gw2.example"},
		{name: "ftp scheme", gws: "ftp://gw.example"},
	} {
		tc := tc
		t.Run("bad gateways: "+tc.name, func(t *testing.T) {
			t.Setenv("CHUNKSTORE_GATEWAYS", tc.gws)
			_, err := buildChunkHandler()
			if err == nil {
				t.Fatalf("bad gateways %q must fail", tc.gws)
			}
			if strings.Contains(err.Error(), "gw.example") || strings.Contains(err.Error(), "ftp://") {
				t.Fatalf("gateway error must not name a URL: %v", err)
			}
		})
	}

	t.Run("whitespace-only gateways is absent", func(t *testing.T) {
		t.Setenv("CHUNKSTORE_GATEWAYS", "  \t ")
		_, err := buildChunkHandler()
		if err == nil || !strings.Contains(err.Error(), "CHUNKSTORE_GATEWAYS is required") {
			t.Fatalf("blank gateways: err = %v, want the CHUNKSTORE_GATEWAYS-required error", err)
		}
	})

	t.Run("missing gateways is required", func(t *testing.T) {
		t.Setenv("CHUNKSTORE_GATEWAYS", "")
		_, err := buildChunkHandler()
		if err == nil || !strings.Contains(err.Error(), "CHUNKSTORE_GATEWAYS is required") {
			t.Fatalf("no gateways: err = %v, want the CHUNKSTORE_GATEWAYS-required error", err)
		}
	})

	t.Run("chunk backend enables cleanup", func(t *testing.T) {
		f := newChunkGatewayFixture(t)
		t.Setenv("CHUNKSTORE_GATEWAYS", f.srv.URL)
		b, err := newChunkBackend(readOnlyChunkControlPlane())
		if err != nil {
			t.Fatalf("newChunkBackend: %v", err)
		}
		if !b.cleanupEnabled {
			t.Fatal("chunk mode must run the staging reaper (no-op unpinner + committed-state guard)")
		}
	})
}

// TestChunkBackendReads proves the chunk backend reads documents, blobs and
// feeds over the HTTP gateway from a chunkstore.Memory, and classifies absence.
func TestChunkBackendReads(t *testing.T) {
	signer, owner := newChunkSecpSigner(t)
	f := newChunkGatewayFixture(t)

	docBody := []byte(`{"version":1,"repo":"backend/api","generation":5}`)
	docRef := seedObject(t, f.mem, docBody)

	blob := bytes.Repeat([]byte("manifest-payload-"), 1500) // > 4096 => multi-chunk
	blobRef := seedObject(t, f.mem, blob)

	topic := bytes.Repeat([]byte{0x42}, 32)
	seedFeed(t, f.mem, signer, owner, topic, docRef)

	t.Setenv("CHUNKSTORE_GATEWAYS", f.srv.URL)
	backend, err := newChunkBackend(readOnlyChunkControlPlane())
	if err != nil {
		t.Fatalf("newChunkBackend: %v", err)
	}

	ctx := context.Background()

	got, err := backend.feeds.ResolveFeed(ctx, canonicalChunkFeed(owner, topic))
	if err != nil {
		t.Fatalf("ResolveFeed: %v", err)
	}
	if got != docRef.String() {
		t.Fatalf("ResolveFeed ref = %s, want %s", got, docRef)
	}

	gotDoc, err := backend.docs.Read(ctx, docRef.String())
	if err != nil {
		t.Fatalf("docs.Read: %v", err)
	}
	if !bytes.Equal(gotDoc, docBody) {
		t.Fatalf("docs.Read = %q, want %q", gotDoc, docBody)
	}

	gotObj, err := backend.objects.ReadBounded(ctx, blobRef.String(), 1<<20)
	if err != nil {
		t.Fatalf("ReadBounded: %v", err)
	}
	if !bytes.Equal(gotObj, blob) {
		t.Fatalf("ReadBounded returned %d bytes, want %d", len(gotObj), len(blob))
	}

	rc, err := backend.objects.OpenObject(ctx, blobRef.String(), 1<<20)
	if err != nil {
		t.Fatalf("OpenObject: %v", err)
	}
	streamed, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("OpenObject read: %v", err)
	}
	if !bytes.Equal(streamed, blob) {
		t.Fatalf("OpenObject returned %d bytes, want %d", len(streamed), len(blob))
	}

	// Absent feed: a canonical feed never written.
	absentTopic := bytes.Repeat([]byte{0x77}, 32)
	if _, err := backend.feeds.ResolveFeed(ctx, canonicalChunkFeed(owner, absentTopic)); !errors.Is(err, resolve.ErrFeedNotFound) {
		t.Fatalf("absent feed err = %v, want ErrFeedNotFound", err)
	}

	// Absent document: a well-formed ref with no chunk behind it.
	absentRef := hex.EncodeToString(bytes.Repeat([]byte{0xAB}, swarm.HashSize))
	if _, err := backend.docs.Read(ctx, absentRef); !errors.Is(err, resolve.ErrDocumentNotFound) {
		t.Fatalf("absent document err = %v, want ErrDocumentNotFound", err)
	}
}

// TestChunkBackendWiresChunkWriter proves the chunk backend's write path is
// configured from the control-plane connection: a PutStream through
// newChunkBackend stamps via the stub service and uploads through the SAME
// gateway store used for reads, and the object round-trips back through the
// backend.
func TestChunkBackendWiresChunkWriter(t *testing.T) {
	fs := newFakeStamps(t)
	bee := beeharness.New(beeharness.Options{BatchID: fs.batch, BatchOwner: fs.owner})
	t.Cleanup(bee.Close)
	t.Setenv("CHUNKSTORE_GATEWAYS", bee.URL())
	backend, err := newChunkBackend(chunkControlPlane{url: fs.srv.URL, secret: []byte(fs.secret)})
	if err != nil {
		t.Fatalf("newChunkBackend: %v", err)
	}

	data := bytes.Repeat([]byte("chunk-writer-"), 200)
	ctx := resolve.WithRegistryIdentity(context.Background(), resolve.RegistryIdentity{
		Host: chunkWriteHost, Owner: fs.ownerHex(), RegistryID: 7,
	})
	ref, err := backend.objects.PutStream(ctx, bytes.NewReader(data), int64(len(data)), fs.batchHex())
	if err != nil {
		t.Fatalf("PutStream err = %v, want success", err)
	}
	if ref == "" {
		t.Fatal("PutStream returned an empty reference")
	}
	requests := bee.Requests()
	if len(requests) == 0 {
		t.Fatal("gateway saw no requests")
	}
	for _, request := range requests {
		if request.Method != http.MethodPost || request.Path != "/chunks" {
			continue
		}
		if request.Status != http.StatusCreated {
			t.Fatalf("chunk PUT status = %d, want 201", request.Status)
		}
		if request.StampHeader == "" {
			t.Fatal("chunk PUT missing Swarm-Postage-Stamp header")
		}
		if request.DeferredUpload != "false" {
			t.Fatalf("Swarm-Deferred-Upload = %q, want false", request.DeferredUpload)
		}
	}
	if n := countChunkPuts(requests); n == 0 {
		t.Fatal("gateway saw no successful chunk PUTs")
	}
	if n := fs.requestCount(); n == 0 {
		t.Fatal("stamps endpoint saw no requests")
	}
	got, err := backend.objects.ReadBounded(context.Background(), ref, 1<<20)
	if err != nil {
		t.Fatalf("ReadBounded: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("round trip returned %d bytes, want %d identical", len(got), len(data))
	}
}

func countChunkPuts(requests []beeharness.Request) int {
	n := 0
	for _, request := range requests {
		if request.Method == http.MethodPost && request.Path == "/chunks" && request.Status == http.StatusCreated {
			n++
		}
	}
	return n
}

// TestChunkBackendProbe pins the passive readiness probe: ready when a gateway
// is up, not ready once every gateway is cooling.
func TestChunkBackendProbe(t *testing.T) {
	t.Run("ready when a gateway is up", func(t *testing.T) {
		f := newChunkGatewayFixture(t)
		t.Setenv("CHUNKSTORE_GATEWAYS", f.srv.URL)
		backend, err := newChunkBackend(readOnlyChunkControlPlane())
		if err != nil {
			t.Fatalf("newChunkBackend: %v", err)
		}
		if err := backend.probe(context.Background()); err != nil {
			t.Fatalf("probe = %v, want ready", err)
		}
	})

	t.Run("not ready when no gateway was ever reachable", func(t *testing.T) {
		f := newChunkGatewayFixture(t)
		url := f.srv.URL
		f.srv.Close() // nothing listens: a fresh process has never seen a success
		t.Setenv("CHUNKSTORE_GATEWAYS", url)
		backend, err := newChunkBackend(readOnlyChunkControlPlane())
		if err != nil {
			t.Fatalf("newChunkBackend: %v", err)
		}
		if err := backend.probe(context.Background()); err == nil {
			t.Fatal("probe = ready with an unreachable gateway and no traffic yet")
		}
	})

	t.Run("not ready when every gateway is cooling", func(t *testing.T) {
		f := newChunkGatewayFixture(t)
		f.status.Store(http.StatusInternalServerError)
		t.Setenv("CHUNKSTORE_GATEWAYS", f.srv.URL)
		backend, err := newChunkBackend(readOnlyChunkControlPlane())
		if err != nil {
			t.Fatalf("newChunkBackend: %v", err)
		}
		// Default FailAfter is 3: three failing lookups trip the cooldown.
		feed := canonicalChunkFeed(common.HexToAddress("0x1234"), bytes.Repeat([]byte{0x55}, 32))
		for i := 0; i < 3; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, _ = backend.feeds.ResolveFeed(ctx, feed)
			cancel()
		}
		if err := backend.probe(context.Background()); err == nil {
			t.Fatal("probe = ready, want not ready when every gateway is cooling")
		}
	})
}
