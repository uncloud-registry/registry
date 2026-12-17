package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/api/pb"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/gorilla/websocket"

	"github.com/uncloud-registry/registry/internal/beeharness"
)

func testStreamServer(t *testing.T, fn func(*pb.Request) *pb.Response) (*httptest.Server, *Gateway) {
	t.Helper()
	return streamTestServer(t, fn)
}

func testHTTPServer(t *testing.T, h http.HandlerFunc) (*httptest.Server, *Gateway) {
	t.Helper()
	srv := httptest.NewServer(h)
	g := NewGateway(srv.URL, srv.Client())
	t.Cleanup(func() {
		_ = g.Close()
		srv.Close()
	})
	return srv, g
}

func signedSOCOf(t *testing.T, payload []byte) swarm.Chunk {
	t.Helper()
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err := cac.New(payload)
	if err != nil {
		t.Fatal(err)
	}
	id := make([]byte, swarm.HashSize)
	for i := range id {
		id[i] = byte(i + 1)
	}
	sch, err := soc.New(soc.ID(id), wrapped).Sign(crypto.NewDefaultSigner(key))
	if err != nil {
		t.Fatal(err)
	}
	if !soc.Valid(sch) {
		t.Fatal("precondition: signed SOC is not valid")
	}
	return sch
}

func signedSOC(t *testing.T) swarm.Chunk {
	t.Helper()
	return signedSOCOf(t, []byte("soc payload"))
}

func TestGatewayPutSendsCorrectRequest(t *testing.T) {
	captured := make(chan *pb.PutRequest, 1)
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		p := req.GetPut()
		captured <- p
		return &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
			Address: p.Address,
			Status:  pb.Status_STATUS_OK,
		}}}
	})

	ch := newStampedChunk(t, "body-check")
	if err := g.Put(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
	p := <-captured

	if !bytes.Equal(p.Address, ch.Address().Bytes()) {
		t.Errorf("address = %x, want %x", p.Address, ch.Address().Bytes())
	}
	if !bytes.Equal(p.Data, ch.Data()) {
		t.Errorf("data = %x, want %x", p.Data, ch.Data())
	}
	sb, err := ch.Stamp().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p.Stamp, sb) {
		t.Errorf("stamp = %x, want %x", p.Stamp, sb)
	}
	if len(p.Stamp) != 113 {
		t.Fatalf("stamp length = %d, want 113", len(p.Stamp))
	}
}

func TestGatewayPutNilStampNoRequest(t *testing.T) {
	var calls int32
	_, g := testHTTPServer(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusCreated)
	})

	ch, err := cac.New([]byte("no-stamp"))
	if err != nil {
		t.Fatal(err)
	}
	err = g.Put(context.Background(), ch)
	if !errors.Is(err, ErrNoStamp) {
		t.Fatalf("want ErrNoStamp, got %v", err)
	}
	if n := atomic.LoadInt32(&calls); n != 0 {
		t.Fatalf("server saw %d requests, want 0", n)
	}
}

func TestGatewayPutPermanent(t *testing.T) {
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		return &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
			Address: req.GetPut().Address,
			Status:  pb.Status_STATUS_BAD_REQUEST,
			Error:   "bad chunk",
		}}}
	})
	err := g.Put(context.Background(), newStampedChunk(t, "perm"))
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("want ErrPermanent, got %v", err)
	}
	if errors.Is(err, ErrUnavailable) {
		t.Fatalf("permanent error marked unavailable: %v", err)
	}
}

func TestGatewayPutUnavailable(t *testing.T) {
	for _, st := range []pb.Status{
		pb.Status_STATUS_BUSY,
		pb.Status_STATUS_UNAVAILABLE,
		pb.Status_STATUS_ERROR,
	} {
		t.Run(st.String(), func(t *testing.T) {
			_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
				return &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
					Address: req.GetPut().Address,
					Status:  st,
					Error:   "transient",
				}}}
			})
			err := g.Put(context.Background(), newStampedChunk(t, "unavail"))
			if !errors.Is(err, ErrUnavailable) {
				t.Fatalf("want ErrUnavailable, got %v", err)
			}
			if errors.Is(err, ErrPermanent) {
				t.Fatalf("transient error marked permanent: %v", err)
			}
		})
	}
}

func TestClassifyStatuses(t *testing.T) {
	permanent := map[int]bool{
		http.StatusBadRequest:            true,
		http.StatusUnauthorized:          true,
		http.StatusPaymentRequired:       true,
		http.StatusRequestEntityTooLarge: true,
	}
	codes := []int{
		http.StatusOK,
		http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusPaymentRequired,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusRequestEntityTooLarge,
		http.StatusUnprocessableEntity,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
		http.StatusMovedPermanently,
		http.StatusTemporaryRedirect,
	}
	for _, code := range codes {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			err := classify(code, []byte("body"), http.StatusOK)
			if code == http.StatusOK {
				if err != nil {
					t.Fatalf("ok status returned %v, want nil", err)
				}
				return
			}
			if permanent[code] {
				if !errors.Is(err, ErrPermanent) {
					t.Fatalf("code %d: want ErrPermanent, got %v", code, err)
				}
				if errors.Is(err, ErrUnavailable) {
					t.Fatalf("code %d: permanent marked unavailable: %v", code, err)
				}
				return
			}
			if !errors.Is(err, ErrUnavailable) {
				t.Fatalf("code %d: want ErrUnavailable, got %v", code, err)
			}
			if errors.Is(err, ErrPermanent) {
				t.Fatalf("code %d: unavailable marked permanent: %v", code, err)
			}
		})
	}
}

func TestGatewayGetValidCAC(t *testing.T) {
	ch := newStampedChunk(t, "get-me")
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		gr := req.GetGet()
		if !bytes.Equal(gr.Address, ch.Address().Bytes()) {
			t.Errorf("address = %x, want %x", gr.Address, ch.Address().Bytes())
		}
		return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
			Address: gr.Address,
			Status:  pb.Status_STATUS_OK,
			Data:    ch.Data(),
		}}}
	})

	got, err := g.Get(context.Background(), ch.Address())
	if err != nil {
		t.Fatal(err)
	}
	if !got.Address().Equal(ch.Address()) {
		t.Fatalf("address = %s, want %s", got.Address(), ch.Address())
	}
	if !bytes.Equal(got.Data(), ch.Data()) {
		t.Fatalf("data = %x, want %x", got.Data(), ch.Data())
	}
}

func TestGatewayGetWrongContent(t *testing.T) {
	other := newStampedChunk(t, "some-other-content")
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
			Address: req.GetGet().Address,
			Status:  pb.Status_STATUS_OK,
			Data:    other.Data(),
		}}}
	})

	_, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if errors.Is(err, ErrPermanent) {
		t.Fatalf("wrong content marked permanent: %v", err)
	}
}

func TestGatewayGetNotFound(t *testing.T) {
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
			Address: req.GetGet().Address,
			Status:  pb.Status_STATUS_NOT_FOUND,
		}}}
	})
	_, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestGatewayGetRejectsZeroAddress(t *testing.T) {
	var calls int32
	_, g := testHTTPServer(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
	})
	for _, addr := range []swarm.Address{
		swarm.ZeroAddress,
		swarm.NewAddress(make([]byte, swarm.HashSize)),
	} {
		_, err := g.Get(context.Background(), addr)
		if !errors.Is(err, ErrPermanent) {
			t.Fatalf("addr %v: want ErrPermanent, got %v", addr, err)
		}
	}
	if n := atomic.LoadInt32(&calls); n != 0 {
		t.Fatalf("server saw %d requests, want 0", n)
	}
}

func TestGatewayGetSOC(t *testing.T) {
	sch := signedSOC(t)
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
			Address: req.GetGet().Address,
			Status:  pb.Status_STATUS_OK,
			Data:    sch.Data(),
		}}}
	})

	got, err := g.Get(context.Background(), sch.Address())
	if err != nil {
		t.Fatal(err)
	}
	if !got.Address().Equal(sch.Address()) {
		t.Fatalf("address = %s, want %s", got.Address(), sch.Address())
	}
	if !bytes.Equal(got.Data(), sch.Data()) {
		t.Fatalf("data = %x, want %x", got.Data(), sch.Data())
	}
	if !soc.Valid(got) {
		t.Fatal("returned chunk is not a valid SOC")
	}
}

func TestGatewayPutSOCSendsFullSOCData(t *testing.T) {
	captured := make(chan *pb.PutRequest, 1)
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		p := req.GetPut()
		captured <- p
		return &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
			Address: p.Address,
			Status:  pb.Status_STATUS_OK,
		}}}
	})

	signed := signedSOC(t)
	sch := signed.WithStamp(fixedStamp())
	if err := g.Put(context.Background(), sch); err != nil {
		t.Fatal(err)
	}
	p := <-captured
	if !bytes.Equal(p.Address, sch.Address().Bytes()) {
		t.Errorf("address = %x, want %x", p.Address, sch.Address().Bytes())
	}
	if !bytes.Equal(p.Data, sch.Data()) {
		t.Fatalf("data = %x, want full SOC data %x", p.Data, sch.Data())
	}
	sb, err := sch.Stamp().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(p.Stamp, sb) {
		t.Errorf("stamp = %x, want %x", p.Stamp, sb)
	}
}

func TestGatewayPutContextCanceled(t *testing.T) {
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		return &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
			Address: req.GetPut().Address,
			Status:  pb.Status_STATUS_OK,
		}}}
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := g.Put(ctx, newStampedChunk(t, "cancel-put"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if errors.Is(err, ErrUnavailable) {
		t.Fatalf("context cancellation classified as ErrUnavailable: %v", err)
	}
}

func TestGatewayGetContextCanceled(t *testing.T) {
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
			Address: req.GetGet().Address,
			Status:  pb.Status_STATUS_NOT_FOUND,
		}}}
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := g.Get(ctx, swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if errors.Is(err, ErrUnavailable) {
		t.Fatalf("context cancellation classified as ErrUnavailable: %v", err)
	}
}

func TestGatewayPutClientTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(300 * time.Millisecond):
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(srv.Close)

	g := NewGateway(srv.URL, &http.Client{Timeout: 50 * time.Millisecond})
	t.Cleanup(func() { _ = g.Close() })
	ctx := context.Background()
	err := g.Put(ctx, newStampedChunk(t, "timeout"))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if errors.Is(err, ErrPermanent) {
		t.Fatalf("timeout marked permanent: %v", err)
	}
	if ctx.Err() != nil {
		t.Fatalf("caller context should still be live, got %v", ctx.Err())
	}
	var netErr net.Error
	if !errors.As(err, &netErr) {
		t.Fatalf("underlying net error not inspectable, got %v", err)
	}
}

func TestGatewayPutRejectsRedirect(t *testing.T) {
	var bHits int32
	serverB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&bHits, 1)
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(serverB.Close)
	serverA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, serverB.URL+"/chunks/stream", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(serverA.Close)

	g := NewGateway(serverA.URL, serverA.Client())
	t.Cleanup(func() { _ = g.Close() })
	err := g.Put(context.Background(), newStampedChunk(t, "redirect"))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("redirect: want ErrUnavailable, got %v", err)
	}
	if errors.Is(err, ErrPermanent) {
		t.Fatalf("redirect marked permanent: %v", err)
	}
	if n := atomic.LoadInt32(&bHits); n != 0 {
		t.Fatalf("server B received %d requests, want 0", n)
	}
}

func TestGatewayGetRejectsRedirect(t *testing.T) {
	var bHits int32
	serverB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&bHits, 1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(serverB.Close)
	serverA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, serverB.URL+"/chunks/stream", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(serverA.Close)

	g := NewGateway(serverA.URL, serverA.Client())
	t.Cleanup(func() { _ = g.Close() })
	_, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("redirect: want ErrUnavailable, got %v", err)
	}
	if errors.Is(err, ErrPermanent) {
		t.Fatalf("redirect marked permanent: %v", err)
	}
	if n := atomic.LoadInt32(&bHits); n != 0 {
		t.Fatalf("server B received %d requests, want 0", n)
	}
}

func TestGatewayRejectsMissingSubprotocol(t *testing.T) {
	_, g := testHTTPServer(t, func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_, _, _ = conn.ReadMessage()
	})
	err := g.Put(context.Background(), newStampedChunk(t, "old-bee"))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("missing subprotocol: want ErrUnavailable, got %v", err)
	}
}

func TestGatewayGetRejectsOversizedBody(t *testing.T) {
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
			Address: req.GetGet().Address,
			Status:  pb.Status_STATUS_OK,
			Data:    make([]byte, swarm.SocMaxChunkSize+1),
		}}}
	})

	_, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if errors.Is(err, ErrPermanent) {
		t.Fatalf("oversized response marked permanent: %v", err)
	}
}

func TestGatewayReusesConnection(t *testing.T) {
	var newConns int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{
			CheckOrigin:  func(*http.Request) bool { return true },
			Subprotocols: []string{chunkStreamSubprotocol},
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
			resp := &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
				Address: req.GetPut().Address,
				Status:  pb.Status_STATUS_OK,
			}}}
			out, _ := resp.Marshal()
			_ = conn.WriteMessage(websocket.BinaryMessage, out)
		}
	}))
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			atomic.AddInt32(&newConns, 1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	g := NewGateway(srv.URL, srv.Client())
	t.Cleanup(func() { _ = g.Close() })
	ch := newStampedChunk(t, "reuse")
	for i := 0; i < 5; i++ {
		if err := g.Put(context.Background(), ch); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if n := atomic.LoadInt32(&newConns); n != 1 {
		t.Fatalf("server saw %d connections for 5 puts, want 1", n)
	}
}

func TestGatewayReconnectsAfterDrop(t *testing.T) {
	var conns int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := atomic.AddInt32(&conns, 1)
		upgrader := websocket.Upgrader{
			CheckOrigin:  func(*http.Request) bool { return true },
			Subprotocols: []string{chunkStreamSubprotocol},
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		mt, msg, err := conn.ReadMessage()
		if err != nil || mt != websocket.BinaryMessage {
			return
		}
		if c == 1 {
			// Drop the first connection immediately before replying.
			return
		}
		req := &pb.Request{}
		if err := req.Unmarshal(msg); err != nil {
			return
		}
		resp := &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
			Address: req.GetPut().Address,
			Status:  pb.Status_STATUS_OK,
		}}}
		out, _ := resp.Marshal()
		_ = conn.WriteMessage(websocket.BinaryMessage, out)
	}))
	t.Cleanup(srv.Close)

	g := NewGateway(srv.URL, srv.Client())
	t.Cleanup(func() { _ = g.Close() })
	if err := g.Put(context.Background(), newStampedChunk(t, "reconnect")); err != nil {
		t.Fatalf("Put after drop failed: %v", err)
	}
	if got := atomic.LoadInt32(&conns); got != 2 {
		t.Fatalf("connections = %d, want 2", got)
	}
}

func TestGatewaySameAddressSerializedOnWire(t *testing.T) {
	var inFlight, maxInFlight int32
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		cur := atomic.AddInt32(&inFlight, 1)
		for {
			m := atomic.LoadInt32(&maxInFlight)
			if cur <= m || atomic.CompareAndSwapInt32(&maxInFlight, m, cur) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		atomic.AddInt32(&inFlight, -1)
		return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
			Address: req.GetGet().Address,
			Status:  pb.Status_STATUS_NOT_FOUND,
		}}}
	})

	addr := swarm.NewAddress(bytes.Repeat([]byte{0xcd}, swarm.HashSize))
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = g.Get(context.Background(), addr)
		}()
	}
	wg.Wait()
	if m := atomic.LoadInt32(&maxInFlight); m != 1 {
		t.Fatalf("max concurrent same-address Gets on wire = %d, want 1", m)
	}
}

func TestGatewayCloseRejectsSubsequentCalls(t *testing.T) {
	_, g := testStreamServer(t, func(req *pb.Request) *pb.Response {
		return &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
			Address: req.GetPut().Address,
			Status:  pb.Status_STATUS_OK,
		}}}
	})
	if err := g.Put(context.Background(), newStampedChunk(t, "before-close")); err != nil {
		t.Fatal(err)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if err := g.Put(context.Background(), newStampedChunk(t, "after-close")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("after Close Put err = %v, want ErrUnavailable", err)
	}
}

func newBeeHarness(t *testing.T) (*beeharness.Server, crypto.Signer, [32]byte) {
	t.Helper()
	key, err := crypto.DecodeSecp256k1PrivateKey(bytes.Repeat([]byte{0x2b}, 32))
	if err != nil {
		t.Fatalf("decode secp256k1 key: %v", err)
	}
	owner, err := crypto.NewEthereumAddress(key.PublicKey)
	if err != nil {
		t.Fatalf("owner address: %v", err)
	}
	var batchID [32]byte
	for i := range batchID {
		batchID[i] = byte(0x30 + i)
	}
	h := beeharness.New(beeharness.Options{BatchID: batchID, BatchOwner: common.BytesToAddress(owner)})
	t.Cleanup(h.Close)
	return h, crypto.NewDefaultSigner(key), batchID
}

func harnessStamp(t *testing.T, signer crypto.Signer, batchID [32]byte, addr swarm.Address) swarm.Stamp {
	t.Helper()
	index := make([]byte, 8)
	ts := make([]byte, 8)
	digest, err := postage.ToSignDigest(addr.Bytes(), batchID[:], index, ts)
	if err != nil {
		t.Fatalf("sign digest: %v", err)
	}
	sig, err := signer.Sign(digest)
	if err != nil {
		t.Fatalf("sign stamp: %v", err)
	}
	return postage.NewStamp(batchID[:], index, ts, sig)
}

func TestBeeContractCACPut(t *testing.T) {
	h, signer, batchID := newBeeHarness(t)
	ch, err := cac.New([]byte("bee-cac-contract"))
	if err != nil {
		t.Fatal(err)
	}
	put := ch.WithStamp(harnessStamp(t, signer, batchID, ch.Address()))

	g := NewGateway(h.URL(), nil)
	t.Cleanup(func() { _ = g.Close() })
	if err := g.Put(context.Background(), put); err != nil {
		t.Fatalf("harness rejected CAC: %v", err)
	}
	got, err := g.Get(context.Background(), ch.Address())
	if err != nil {
		t.Fatalf("get CAC back: %v", err)
	}
	if !got.Address().Equal(ch.Address()) {
		t.Fatalf("Bee would compute address %s, but chunk address is %s", got.Address(), ch.Address())
	}
	if !bytes.Equal(got.Data(), ch.Data()) {
		t.Fatal("returned CAC data differs from the uploaded chunk")
	}
	reqs := h.Requests()
	if len(reqs) != 2 || reqs[0].Method != http.MethodPost || reqs[0].Path != "/chunks" {
		t.Fatalf("harness requests = %+v, want POST /chunks then GET", reqs)
	}
}

func TestBeeContractSOCPut(t *testing.T) {
	h, signer, batchID := newBeeHarness(t)
	payload := bytes.Repeat([]byte("p"), 100)
	wrapped, err := cac.New(payload)
	if err != nil {
		t.Fatal(err)
	}
	id := bytes.Repeat([]byte{0x03}, swarm.HashSize)
	sch, err := soc.New(soc.ID(id), wrapped).Sign(signer)
	if err != nil {
		t.Fatal(err)
	}
	if !soc.Valid(sch) {
		t.Fatal("precondition: signed SOC is not valid")
	}
	put := sch.WithStamp(harnessStamp(t, signer, batchID, sch.Address()))

	g := NewGateway(h.URL(), nil)
	t.Cleanup(func() { _ = g.Close() })
	if err := g.Put(context.Background(), put); err != nil {
		t.Fatalf("harness rejected SOC: %v", err)
	}
	got, err := g.Get(context.Background(), sch.Address())
	if err != nil {
		t.Fatalf("get SOC back: %v", err)
	}
	if !got.Address().Equal(sch.Address()) {
		t.Fatalf("Bee would compute address %s, but chunk address is %s", got.Address(), sch.Address())
	}
	if !bytes.Equal(got.Data(), sch.Data()) {
		t.Fatal("returned SOC data differs from the uploaded chunk")
	}
	if !soc.Valid(got) {
		t.Fatal("returned chunk is not a valid SOC")
	}
	reqs := h.Requests()
	if len(reqs) != 2 || reqs[0].Method != http.MethodPost || !strings.HasPrefix(reqs[0].Path, "/soc/") {
		t.Fatalf("harness requests = %+v, want POST /soc/... then GET", reqs)
	}
}

func TestGatewayRequestBuildErrorRedactsURL(t *testing.T) {
	g := NewGateway("http://user:secret@exa mple.com/p?key=abc", nil)
	err := g.Put(context.Background(), newStampedChunk(t, "redact-build"))
	if err == nil {
		t.Fatal("expected a request-build error")
	}
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("want ErrPermanent, got %v", err)
	}
	if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "abc") {
		t.Fatalf("put build error leaks URL secrets: %v", err)
	}
	_, gerr := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
	if !errors.Is(gerr, ErrPermanent) {
		t.Fatalf("get: want ErrPermanent build error, got %v", gerr)
	}
	if strings.Contains(gerr.Error(), "secret") || strings.Contains(gerr.Error(), "abc") {
		t.Fatalf("get build error leaks URL secrets: %v", gerr)
	}
}

func TestGatewayPutInvalidChunkNoRequest(t *testing.T) {
	var calls int32
	_, g := testHTTPServer(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusCreated)
	})
	badData := newStampedChunk(t, "mismatched-data").Data()
	bad := swarm.NewChunk(
		swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)),
		badData,
	).WithStamp(fixedStamp())

	err := g.Put(context.Background(), bad)
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("want ErrPermanent, got %v", err)
	}
	if errors.Is(err, ErrUnavailable) {
		t.Fatalf("invalid chunk marked unavailable: %v", err)
	}
	if n := atomic.LoadInt32(&calls); n != 0 {
		t.Fatalf("server saw %d requests for an invalid chunk, want 0", n)
	}
}
