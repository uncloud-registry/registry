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

	"github.com/ethersphere/bee/v2/pkg/api/pb"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/gorilla/websocket"
)

// beeServer is a Bee-compatible in-memory chunk-stream gateway. status, when
// non-zero, overrides every operation with that status; flap makes every other
// operation answer STATUS_UNAVAILABLE.
type beeServer struct {
	srv    *httptest.Server
	gw     *Gateway
	status atomic.Int32
	hits   atomic.Int32
	flap   atomic.Bool
	mu     sync.Mutex
	chunks map[string][]byte
}

func newBee(t *testing.T) *beeServer {
	t.Helper()
	b := &beeServer{chunks: map[string][]byte{}}
	b.srv = httptest.NewServer(http.HandlerFunc(b.handle))
	b.gw = NewGateway(b.srv.URL, b.srv.Client())
	t.Cleanup(func() {
		_ = b.gw.Close()
		b.srv.Close()
	})
	return b
}

func (b *beeServer) handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != chunkStreamPath {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	upgrader := websocket.Upgrader{
		CheckOrigin:  func(*http.Request) bool { return true },
		Subprotocols: []string{chunkStreamSubprotocol},
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	var writeMu sync.Mutex
	send := func(resp *pb.Response) {
		out, err := resp.Marshal()
		if err != nil {
			return
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.WriteMessage(websocket.BinaryMessage, out)
	}

	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		mt, msg, err := conn.ReadMessage()
		if err != nil || mt != websocket.BinaryMessage {
			return
		}
		req := &pb.Request{}
		if err := req.Unmarshal(msg); err != nil {
			return
		}
		wg.Add(1)
		go func(req *pb.Request) {
			defer wg.Done()
			n := b.hits.Add(1)
			var override pb.Status
			errMsg := "injected status"
			if b.flap.Load() && n%2 == 0 {
				override = pb.Status_STATUS_UNAVAILABLE
				errMsg = "503"
			} else if s := b.status.Load(); s != 0 {
				errMsg = fmt.Sprintf("%d", s)
				switch int(s) {
				case http.StatusBadRequest, http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusRequestEntityTooLarge:
					override = pb.Status_STATUS_BAD_REQUEST
				case http.StatusNotFound:
					override = pb.Status_STATUS_NOT_FOUND
				default:
					override = pb.Status_STATUS_UNAVAILABLE
				}
			}

			switch body := req.GetBody().(type) {
			case *pb.Request_Get:
				if override != 0 {
					send(&pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
						Address: body.Get.Address,
						Status:  override,
						Error:   errMsg,
					}}})
					return
				}
				addr := swarm.NewAddress(body.Get.Address).String()
				b.mu.Lock()
				data, ok := b.chunks[addr]
				b.mu.Unlock()
				if !ok {
					send(&pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
						Address: body.Get.Address,
						Status:  pb.Status_STATUS_NOT_FOUND,
						Error:   "not found",
					}}})
					return
				}
				send(&pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
					Address: body.Get.Address,
					Status:  pb.Status_STATUS_OK,
					Data:    data,
				}}})
			case *pb.Request_Put:
				if override != 0 {
					send(&pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
						Address: body.Put.Address,
						Status:  override,
						Error:   errMsg,
					}}})
					return
				}
				ch, err := cac.NewWithDataSpan(body.Put.Data)
				if err != nil {
					send(&pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
						Address: body.Put.Address,
						Status:  pb.Status_STATUS_BAD_REQUEST,
						Error:   "invalid cac",
					}}})
					return
				}
				b.mu.Lock()
				b.chunks[ch.Address().String()] = body.Put.Data
				b.mu.Unlock()
				send(&pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
					Address: body.Put.Address,
					Status:  pb.Status_STATUS_OK,
				}}})
			}
		}(req)
	}
}

func (b *beeServer) putDirect(t *testing.T, ch swarm.Chunk) {
	t.Helper()
	if err := b.gw.Put(context.Background(), ch); err != nil {
		t.Fatalf("direct put to %s: %v", b.srv.URL, err)
	}
}

// classified reports whether err is one of the documented outcomes.
func classified(err error) bool {
	return errors.Is(err, ErrUnavailable) || errors.Is(err, ErrPermanent) ||
		errors.Is(err, ErrNoStamp) || errors.Is(err, storage.ErrNotFound) ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func TestGatewaysPutFirstHealthy(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{})
	if err := g.Put(context.Background(), newStampedChunk(t, "first")); err != nil {
		t.Fatal(err)
	}
	if g0.hits.Load() != 1 || g1.hits.Load() != 0 {
		t.Fatalf("hits g0=%d g1=%d, want 1/0", g0.hits.Load(), g1.hits.Load())
	}
}

func TestGatewaysPutFailover(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g0.status.Store(http.StatusServiceUnavailable)
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{Backoff: time.Millisecond})
	ch := newStampedChunk(t, "failover")
	if err := g.Put(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
	if g0.hits.Load() != 1 || g1.hits.Load() != 1 {
		t.Fatalf("hits g0=%d g1=%d, want 1/1", g0.hits.Load(), g1.hits.Load())
	}
	if h := g.Health(); h[0].Fails != 1 || h[1].Fails != 0 {
		t.Fatalf("health = %+v, want fails 1/0", h)
	}
	if _, err := g1.gw.Get(context.Background(), ch.Address()); err != nil {
		t.Fatalf("chunk not stored on failover gateway: %v", err)
	}
}

func TestGatewaysHealthCooldown(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g0.status.Store(http.StatusServiceUnavailable)
	cur := time.Now()
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{
		FailAfter: 3, Cooldown: time.Minute, Backoff: time.Millisecond, Attempts: 3,
	})
	g.now = func() time.Time { return cur }

	for i := 0; i < 3; i++ {
		if err := g.Put(context.Background(), newStampedChunk(t, fmt.Sprintf("h-%d", i))); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	h := g.Health()
	if h[0].Fails != 3 || h[0].CoolingUntil.IsZero() {
		t.Fatalf("after 3 failures: %+v, want fails 3 and cooling", h[0])
	}

	hits0 := g0.hits.Load()
	if err := g.Put(context.Background(), newStampedChunk(t, "skip")); err != nil {
		t.Fatal(err)
	}
	if g0.hits.Load() != hits0 {
		t.Fatalf("cooling gateway received a request: hits=%d want %d", g0.hits.Load(), hits0)
	}

	g0.status.Store(0)
	cur = cur.Add(2 * time.Minute)
	if err := g.Put(context.Background(), newStampedChunk(t, "probe")); err != nil {
		t.Fatal(err)
	}
	if g0.hits.Load() != hits0+1 {
		t.Fatalf("gateway not probed after cooldown: hits=%d want %d", g0.hits.Load(), hits0+1)
	}
	if h := g.Health(); h[0].Fails != 0 || !h[0].CoolingUntil.IsZero() {
		t.Fatalf("health not restored: %+v", h[0])
	}
}

func TestGatewaysPutPermanentNoFailover(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g0.status.Store(http.StatusPaymentRequired)
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{})
	err := g.Put(context.Background(), newStampedChunk(t, "perm"))
	if !errors.Is(err, ErrPermanent) {
		t.Fatalf("want ErrPermanent, got %v", err)
	}
	if g1.hits.Load() != 0 {
		t.Fatalf("second gateway received a request on permanent error: %d", g1.hits.Load())
	}
}

func TestGatewaysGetFailover(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	ch := newStampedChunk(t, "get-failover")
	g1.putDirect(t, ch)
	before := g1.hits.Load()
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{})
	// Seed a failure so the 404 must actively reset the count, not just leave
	// it at zero.
	g.fail(0)
	if h := g.Health(); h[0].Fails != 1 {
		t.Fatalf("seed: fails = %d, want 1", h[0].Fails)
	}
	got, err := g.Get(context.Background(), ch.Address())
	if err != nil {
		t.Fatal(err)
	}
	if !got.Address().Equal(ch.Address()) {
		t.Fatalf("address = %s, want %s", got.Address(), ch.Address())
	}
	if g0.hits.Load() != 1 || g1.hits.Load() != before+1 {
		t.Fatalf("hits g0=%d g1=%d, want 1/%d", g0.hits.Load(), g1.hits.Load(), before+1)
	}
	if h := g.Health(); h[0].Fails != 0 {
		t.Fatalf("404 did not reset health: %+v", h[0])
	}
}

func TestGatewaysGetAllNotFound(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{})
	_, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestGatewaysGetWrongContentFailover(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	want := newStampedChunk(t, "wanted")
	other := newStampedChunk(t, "some-other")
	g1.putDirect(t, want)
	g0.mu.Lock()
	g0.chunks[want.Address().String()] = append([]byte(nil), other.Data()...)
	g0.mu.Unlock()

	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{})
	got, err := g.Get(context.Background(), want.Address())
	if err != nil {
		t.Fatal(err)
	}
	if !got.Address().Equal(want.Address()) {
		t.Fatalf("address = %s, want %s", got.Address(), want.Address())
	}
	if h := g.Health(); h[0].Fails != 1 {
		t.Fatalf("wrong content did not count as a failure: %+v", h[0])
	}
}

func TestGatewaysAllCoolingStillRequests(t *testing.T) {
	s := newBee(t)
	s.status.Store(http.StatusServiceUnavailable)
	g := NewGateways([]*Gateway{s.gw}, Config{
		FailAfter: 1, Attempts: 1, Backoff: time.Millisecond, Cooldown: time.Hour,
	})
	if err := g.Put(context.Background(), newStampedChunk(t, "cool")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if h := g.Health(); h[0].CoolingUntil.IsZero() {
		t.Fatal("gateway should be cooling")
	}
	s.status.Store(0)
	hits := s.hits.Load()
	if err := g.Put(context.Background(), newStampedChunk(t, "still")); err != nil {
		t.Fatalf("all-cooling put: %v", err)
	}
	if s.hits.Load() != hits+1 {
		t.Fatalf("no request made while all cooling: hits=%d want %d", s.hits.Load(), hits+1)
	}
}

func streamTestServer(t *testing.T, fn func(*pb.Request) *pb.Response) (*httptest.Server, *Gateway) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != chunkStreamPath {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		upgrader := websocket.Upgrader{
			CheckOrigin:  func(*http.Request) bool { return true },
			Subprotocols: []string{chunkStreamSubprotocol},
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		var writeMu sync.Mutex
		var wg sync.WaitGroup
		defer wg.Wait()
		for {
			mt, msg, err := conn.ReadMessage()
			if err != nil || mt != websocket.BinaryMessage {
				return
			}
			req := &pb.Request{}
			if err := req.Unmarshal(msg); err != nil {
				return
			}
			wg.Add(1)
			go func(req *pb.Request) {
				defer wg.Done()
				resp := fn(req)
				if resp == nil {
					return
				}
				out, err := resp.Marshal()
				if err != nil {
					return
				}
				writeMu.Lock()
				_ = conn.WriteMessage(websocket.BinaryMessage, out)
				writeMu.Unlock()
			}(req)
		}
	}))
	gw := NewGateway(srv.URL, srv.Client())
	t.Cleanup(func() {
		_ = gw.Close()
		srv.Close()
	})
	return srv, gw
}

func TestGatewaysMaxConcurrent(t *testing.T) {
	var inFlight, max int32
	var releaseOnce sync.Once
	release := make(chan struct{})
	_, gw := streamTestServer(t, func(req *pb.Request) *pb.Response {
		n := atomic.AddInt32(&inFlight, 1)
		for {
			m := atomic.LoadInt32(&max)
			if n <= m || atomic.CompareAndSwapInt32(&max, m, n) {
				break
			}
		}
		if n >= 2 {
			releaseOnce.Do(func() { close(release) })
		}
		<-release
		atomic.AddInt32(&inFlight, -1)
		return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
			Address: req.GetGet().Address,
			Status:  pb.Status_STATUS_NOT_FOUND,
		}}}
	})
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	g := NewGateways([]*Gateway{gw}, Config{MaxConcurrent: 2})
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _ = g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{byte(0x10 + i)}, swarm.HashSize)))
		}(i)
	}
	waitOrFatal(t, &wg, 5*time.Second)
	if m := atomic.LoadInt32(&max); m != 2 {
		t.Fatalf("max in flight = %d, want 2", m)
	}
}

func TestGatewaysPutAttemptsTotal(t *testing.T) {
	g0 := newBee(t)
	g0.status.Store(http.StatusInternalServerError)
	g := NewGateways([]*Gateway{g0.gw}, Config{Attempts: 3, Backoff: time.Millisecond})
	err := g.Put(context.Background(), newStampedChunk(t, "all-500"))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if errors.Is(err, ErrPermanent) {
		t.Fatalf("500 marked permanent: %v", err)
	}
	if g0.hits.Load() != 3 {
		t.Fatalf("requests = %d, want exactly Attempts (3)", g0.hits.Load())
	}
}

func TestGatewaysCancelDuringBackoff(t *testing.T) {
	started := make(chan struct{}, 1)
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		select {
		case started <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	g := NewGateways([]*Gateway{NewGateway(srv.URL, srv.Client())},
		Config{Attempts: 3, Backoff: 10 * time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	begin := time.Now()
	go func() { errCh <- g.Put(ctx, newStampedChunk(t, "cancel-backoff")) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("put did not start a request")
	}
	cancel()
	var err error
	select {
	case err = <-errCh:
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not interrupt backoff within 5s")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if elapsed := time.Since(begin); elapsed > 2*time.Second {
		t.Fatalf("returned after %v, want prompt cancellation", elapsed)
	}
	if n := atomic.LoadInt32(&hits); n != 1 {
		t.Fatalf("requests = %d, want 1 (no request after cancel)", n)
	}
}

func TestGatewaysPermanentNoHealthPenalty(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g0.status.Store(http.StatusPaymentRequired)
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{})
	for i := 0; i < 3; i++ {
		if err := g.Put(context.Background(), newStampedChunk(t, fmt.Sprintf("perm-%d", i))); !errors.Is(err, ErrPermanent) {
			t.Fatalf("put %d: want ErrPermanent, got %v", i, err)
		}
	}
	if h := g.Health(); h[0].Fails != 0 {
		t.Fatalf("permanent errors penalised health: %+v", h[0])
	}
	if order := g.tryOrder(); len(order) == 0 || order[0] != 0 {
		t.Fatalf("gateway no longer first in order: %v", order)
	}
	if g0.hits.Load() != 3 || g1.hits.Load() != 0 {
		t.Fatalf("hits g0=%d g1=%d, want 3/0", g0.hits.Load(), g1.hits.Load())
	}
}

func TestGatewaysGetNotFoundVsUnavailable(t *testing.T) {
	t.Run("all-404", func(t *testing.T) {
		a, b := newBee(t), newBee(t)
		g := NewGateways([]*Gateway{a.gw, b.gw}, Config{})
		if _, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize))); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("want ErrNotFound, got %v", err)
		}
	})
	t.Run("503-and-404", func(t *testing.T) {
		c, d := newBee(t), newBee(t)
		c.status.Store(http.StatusServiceUnavailable)
		g := NewGateways([]*Gateway{c.gw, d.gw}, Config{})
		_, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
		if !errors.Is(err, ErrUnavailable) {
			t.Fatalf("want ErrUnavailable, got %v", err)
		}
		if errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("absence not proven but got ErrNotFound: %v", err)
		}
	})
}

func TestGatewaysRace(t *testing.T) {
	s1, s2, s3 := newBee(t), newBee(t), newBee(t)
	s3.flap.Store(true)
	g := NewGateways([]*Gateway{s1.gw, s2.gw, s3.gw},
		Config{MaxConcurrent: 4, Attempts: 3, Backoff: time.Millisecond})

	chunks := make([]swarm.Chunk, 8)
	for i := range chunks {
		chunks[i] = newStampedChunk(t, fmt.Sprintf("race-%d", i))
	}

	const workers = 50
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				ch := chunks[(i+j)%len(chunks)]
				if (i+j)%2 == 0 {
					if err := g.Put(context.Background(), ch); err != nil && !classified(err) {
						t.Errorf("put: unclassified error %v", err)
					}
				} else {
					if _, err := g.Get(context.Background(), ch.Address()); err != nil && !classified(err) {
						t.Errorf("get: unclassified error %v", err)
					}
				}
			}
		}(i)
	}
	waitOrFatal(t, &wg, 5*time.Second)
}

// hangingServer blocks every request until the test ends, so calls can only
// finish via their own timeout/cancellation; the release channel keeps
// httptest Close from hanging.
func hangingServer(t *testing.T) (*httptest.Server, *int32) {
	t.Helper()
	var hits int32
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		<-release
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	return srv, &hits
}

func TestGatewaysRequestTimeoutPut(t *testing.T) {
	srv, hits := hangingServer(t)
	g := NewGateways([]*Gateway{NewGateway(srv.URL, srv.Client())}, Config{
		RequestTimeout: 100 * time.Millisecond, Backoff: time.Millisecond,
	})
	err := g.Put(context.Background(), newStampedChunk(t, "timeout"))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if errors.Is(err, ErrPermanent) {
		t.Fatalf("timeout marked permanent: %v", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("original deadline error not reachable: %v", err)
	}
	if n := atomic.LoadInt32(hits); n != 3 {
		t.Fatalf("requests = %d, want exactly Attempts (3)", n)
	}
	if h := g.Health(); h[0].Fails != 3 {
		t.Fatalf("health fails = %d, want 3", h[0].Fails)
	}
}

func TestGatewaysRequestTimeoutGet(t *testing.T) {
	srv, _ := hangingServer(t)
	g1 := newBee(t)
	ch := newStampedChunk(t, "timeout-get")
	g1.putDirect(t, ch)

	g := NewGateways([]*Gateway{NewGateway(srv.URL, srv.Client()), g1.gw}, Config{
		RequestTimeout: 100 * time.Millisecond,
	})
	got, err := g.Get(context.Background(), ch.Address())
	if err != nil {
		t.Fatalf("get did not fall through to the healthy gateway: %v", err)
	}
	if !got.Address().Equal(ch.Address()) {
		t.Fatalf("address = %s, want %s", got.Address(), ch.Address())
	}
	if h := g.Health(); h[0].Fails != 1 {
		t.Fatalf("timed-out gateway fails = %d, want 1", h[0].Fails)
	}
}

// TestGatewaysStalledBodyTimeout: a 200 whose body stalls must be cut off by
// the per-request timeout and counted as a gateway failure, not hang.
func TestGatewaysStalledBodyTimeout(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte{0x01, 0x02, 0x03})
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })

	g := NewGateways([]*Gateway{NewGateway(srv.URL, srv.Client())}, Config{
		RequestTimeout: 100 * time.Millisecond,
	})
	begin := time.Now()
	_, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
	if elapsed := time.Since(begin); elapsed > 2*time.Second {
		t.Fatalf("stalled body took %v, want bounded by the request timeout", elapsed)
	}
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if h := g.Health(); h[0].Fails != 1 {
		t.Fatalf("stalled body not counted as a failure: %+v", h[0])
	}
}

func TestGatewaysParentCancelDuringHang(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
	}))
	t.Cleanup(func() { close(release); srv.Close() })

	// A long per-request timeout so only the parent cancel can end the call.
	g := NewGateways([]*Gateway{NewGateway(srv.URL, srv.Client())}, Config{RequestTimeout: time.Hour})
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	begin := time.Now()
	go func() { errCh <- g.Put(ctx, newStampedChunk(t, "parent-cancel")) }()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("request did not start")
	}
	cancel()

	var err error
	select {
	case err = <-errCh:
	case <-time.After(5 * time.Second):
		t.Fatal("parent cancel did not interrupt the hung request")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if elapsed := time.Since(begin); elapsed > 2*time.Second {
		t.Fatalf("returned after %v, want prompt cancellation", elapsed)
	}
	if h := g.Health(); h[0].Fails != 0 {
		t.Fatalf("parent cancel penalised health: %+v", h[0])
	}
}

func TestGatewaysEmptyList(t *testing.T) {
	g := NewGateways(nil, Config{})
	if err := g.Put(context.Background(), newStampedChunk(t, "none")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("put: want ErrUnavailable, got %v", err)
	}
	if _, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize))); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("get: want ErrUnavailable, got %v", err)
	}
}

func TestGatewaysDefaultsFilled(t *testing.T) {
	d := DefaultConfig()
	want := Config{FailAfter: 3, Cooldown: 30 * time.Second, MaxConcurrent: 8, Attempts: 3, Backoff: 100 * time.Millisecond, RequestTimeout: 30 * time.Second}
	if d != want {
		t.Fatalf("DefaultConfig = %+v, want %+v", d, want)
	}
	if g := NewGateways([]*Gateway{NewGateway("http://example.invalid", nil)}, Config{}); g.cfg != want {
		t.Fatalf("zero Config not defaulted: %+v", g.cfg)
	}
	if g := NewGateways(nil, Config{FailAfter: -1}); g.cfg != want {
		t.Fatalf("non-positive Config not defaulted: %+v", g.cfg)
	}
}

func TestGatewaysHealth(t *testing.T) {
	s := newBee(t)
	s.status.Store(http.StatusServiceUnavailable)
	g := NewGateways([]*Gateway{s.gw}, Config{
		FailAfter: 2, Attempts: 1, Backoff: time.Millisecond, Cooldown: time.Hour,
	})
	h := g.Health()
	if len(h) != 1 || h[0].URL != s.srv.URL || h[0].Fails != 0 || !h[0].CoolingUntil.IsZero() {
		t.Fatalf("initial health = %+v", h)
	}
	_ = g.Put(context.Background(), newStampedChunk(t, "h1"))
	if h := g.Health(); h[0].Fails != 1 || !h[0].CoolingUntil.IsZero() {
		t.Fatalf("after 1 failure: %+v", h[0])
	}
	_ = g.Put(context.Background(), newStampedChunk(t, "h2"))
	if h := g.Health(); h[0].Fails != 2 || h[0].CoolingUntil.IsZero() {
		t.Fatalf("after 2 failures: %+v, want cooling", h[0])
	}
}

// roundTripFunc adapts a function to http.RoundTripper for fault injection.
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestGatewaysPanicSafeSemaphore ensures a panicking transport does not leak a
// concurrency slot: after MaxConcurrent+1 panics a normal call must complete.
func TestGatewaysPanicSafeSemaphore(t *testing.T) {
	b := newBee(t)
	var panics atomic.Bool
	panics.Store(true)
	hc := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if panics.Load() {
				panic("transport boom")
			}
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
	}}
	gw := NewGateway(b.srv.URL, hc)
	t.Cleanup(func() { _ = gw.Close() })
	g := NewGateways([]*Gateway{gw}, Config{MaxConcurrent: 2, Attempts: 1, Backoff: time.Millisecond})

	chunks := make([]swarm.Chunk, 3)
	for i := range chunks {
		chunks[i] = newStampedChunk(t, fmt.Sprintf("panic-%d", i))
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < len(chunks); i++ { // MaxConcurrent+1
			func() {
				defer func() { _ = recover() }()
				_ = g.Put(context.Background(), chunks[i])
			}()
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("concurrency slot leaked after transport panic (deadlock)")
	}

	panics.Store(false)
	if err := g.Put(context.Background(), newStampedChunk(t, "after-panics")); err != nil {
		t.Fatalf("normal call after panics: %v", err)
	}
}

// TestGatewaysNotFoundResetsFailureCount: a 404 proves the gateway answered,
// so it must reset fails/until and stop a fail-404-fail sequence from cooling.
func TestGatewaysNotFoundResetsFailureCount(t *testing.T) {
	var calls atomic.Int32
	_, gw := streamTestServer(t, func(req *pb.Request) *pb.Response {
		c := calls.Add(1)
		switch body := req.GetBody().(type) {
		case *pb.Request_Put:
			st := pb.Status_STATUS_UNAVAILABLE
			if c == 2 {
				st = pb.Status_STATUS_OK
			}
			return &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
				Address: body.Put.Address,
				Status:  st,
			}}}
		case *pb.Request_Get:
			st := pb.Status_STATUS_UNAVAILABLE
			if c == 2 {
				st = pb.Status_STATUS_NOT_FOUND
			}
			return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
				Address: body.Get.Address,
				Status:  st,
			}}}
		}
		return nil
	})

	g := NewGateways([]*Gateway{gw}, Config{
		FailAfter: 2, Attempts: 1, Backoff: time.Millisecond, Cooldown: time.Hour,
	})
	if err := g.Put(context.Background(), newStampedChunk(t, "nr-1")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("put 1: want ErrUnavailable, got %v", err)
	}
	if _, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize))); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("get 2: want ErrNotFound, got %v", err)
	}
	if err := g.Put(context.Background(), newStampedChunk(t, "nr-2")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("put 3: want ErrUnavailable, got %v", err)
	}
	h := g.Health()
	if h[0].Fails != 1 || !h[0].CoolingUntil.IsZero() {
		t.Fatalf("404 did not reset the stale failure count: %+v", h[0])
	}
}

// assertNoURLSecrets fails if a diagnostic embeds userinfo or a query value.
func assertNoURLSecrets(t *testing.T, where, s string) {
	t.Helper()
	if strings.Contains(s, "secret") || strings.Contains(s, "key=abc") {
		t.Fatalf("%s leaks URL secrets: %q", where, s)
	}
}

func TestGatewaysNoURLSecrets(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	base := "http://user:secret@" + strings.TrimPrefix(srv.URL, "http://") + "/path?key=abc"
	g := NewGateways([]*Gateway{NewGateway(base, srv.Client())}, Config{Attempts: 2, Backoff: time.Millisecond})

	if err := g.Put(context.Background(), newStampedChunk(t, "secrets")); err == nil {
		t.Fatal("expected a status error")
	} else {
		assertNoURLSecrets(t, "status error", err.Error())
	}

	// Transport errors arrive as *url.Error, which embeds the request URL.
	srv.Close()
	if err := g.Put(context.Background(), newStampedChunk(t, "secrets-2")); err == nil {
		t.Fatal("expected a transport error")
	} else {
		assertNoURLSecrets(t, "transport error", err.Error())
	}

	h := g.Health()
	if len(h) != 1 {
		t.Fatalf("health len = %d, want 1", len(h))
	}
	assertNoURLSecrets(t, "health url", h[0].URL)
	want := "http://" + strings.TrimPrefix(srv.URL, "http://") + "/path"
	if h[0].URL != want {
		t.Fatalf("health url = %q, want %q", h[0].URL, want)
	}
}

func TestGatewaysPutErrorChain(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g0.status.Store(http.StatusServiceUnavailable)
	g1.status.Store(http.StatusInternalServerError)
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{Attempts: 3, Backoff: time.Millisecond})
	err := g.Put(context.Background(), newStampedChunk(t, "chain"))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if msg := err.Error(); !strings.Contains(msg, "503") || !strings.Contains(msg, "500") {
		t.Fatalf("per-attempt causes missing from %q", msg)
	}
}

func TestGatewaysPutErrorChainCapped(t *testing.T) {
	g0 := newBee(t)
	g0.status.Store(http.StatusServiceUnavailable)
	g := NewGateways([]*Gateway{g0.gw}, Config{Attempts: 7, Backoff: time.Millisecond})
	err := g.Put(context.Background(), newStampedChunk(t, "chain-cap"))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if n := strings.Count(err.Error(), "503"); n != 5 {
		t.Fatalf("joined %d causes, want the last 5 only: %v", n, err)
	}
}

func TestGatewaysGetErrorOutcomes(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g0.status.Store(http.StatusServiceUnavailable)
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{})
	_, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	msg := err.Error()
	if !strings.Contains(msg, "gateway 0:") || !strings.Contains(msg, "gateway 1: not found") {
		t.Fatalf("per-gateway outcomes missing from %q", msg)
	}
}

func TestGatewaysPutRotation(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g0.status.Store(http.StatusServiceUnavailable)
	g1.status.Store(http.StatusServiceUnavailable)
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{Attempts: 3, Backoff: time.Millisecond})
	if err := g.Put(context.Background(), newStampedChunk(t, "rotate")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if h0, h1 := g0.hits.Load(), g1.hits.Load(); h0 != 2 || h1 != 1 {
		t.Fatalf("hits g0=%d g1=%d, want 2/1 (g1,g2,g1 order)", h0, h1)
	}
}

func TestGatewaysGetPermanentFailover(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g0.status.Store(http.StatusBadRequest)
	ch := newStampedChunk(t, "perm-get")
	g1.putDirect(t, ch)
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{})
	got, err := g.Get(context.Background(), ch.Address())
	if err != nil {
		t.Fatal(err)
	}
	if !got.Address().Equal(ch.Address()) {
		t.Fatalf("address = %s, want %s", got.Address(), ch.Address())
	}
	if h := g.Health(); h[0].Fails != 1 {
		t.Fatalf("permanent GET error did not count as a failure: %+v", h[0])
	}
}

// TestGatewaysPerGatewayConcurrency: the cap is per gateway, so three gateways
// each capped at 2 can exceed 2 in flight overall while no single gateway
// exceeds 2. Callers rotate across the gateways to exercise every cap.
func TestGatewaysPerGatewayConcurrency(t *testing.T) {
	type gauge struct{ inFlight, peak atomic.Int32 }
	enter := func(x *gauge) {
		n := x.inFlight.Add(1)
		for {
			m := x.peak.Load()
			if n <= m || x.peak.CompareAndSwap(m, n) {
				return
			}
		}
	}
	var overall gauge
	var releaseOnce sync.Once
	release := make(chan struct{})
	server := func(s *gauge) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			enter(s)
			enter(&overall)
			if overall.inFlight.Load() > 2 {
				releaseOnce.Do(func() { close(release) })
			}
			<-release
			overall.inFlight.Add(-1)
			s.inFlight.Add(-1)
			w.WriteHeader(http.StatusNotFound)
		}
	}
	var srvs []*httptest.Server
	var gws []*Gateway
	gauges := make([]gauge, 3)
	for i := 0; i < 3; i++ {
		srv := httptest.NewServer(server(&gauges[i]))
		srvs = append(srvs, srv)
		gws = append(gws, NewGateway(srv.URL, srv.Client()))
	}
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		for _, s := range srvs {
			s.Close()
		}
	})

	g := NewGateways(gws, Config{MaxConcurrent: 2})
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _ = g.attemptGet(context.Background(), i%3,
				swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
		}(i)
	}
	waitOrFatal(t, &wg, 5*time.Second)
	if m := overall.peak.Load(); m <= 2 {
		t.Fatalf("overall peak = %d, per-gateway caps should allow > 2", m)
	}
	for i := range gauges {
		if m := gauges[i].peak.Load(); m > 2 {
			t.Fatalf("gateway %d peak = %d, want <= 2", i, m)
		}
	}
}

// waitOrFatal runs wg.Wait in a goroutine and fails the test instead of hanging
// forever if the goroutines never finish.
func waitOrFatal(t *testing.T, wg *sync.WaitGroup, d time.Duration) {
	t.Helper()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatal("wait timed out")
	}
}

func TestGatewaysCopiesSlice(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	in := []*Gateway{g0.gw}
	g := NewGateways(in, Config{})
	in[0] = g1.gw
	if g.gws[0] != g0.gw {
		t.Fatal("NewGateways did not copy the input slice")
	}
}

// TestGatewaysCooldownHerdBounded: after a cooldown expires many callers may
// all probe at once, but the per-gateway limiter caps the herd at MaxConcurrent.
// The server blocks every request, so with the limiter only MaxConcurrent can
// ever be in flight; without it all herd callers pile up.
func TestGatewaysCooldownHerdBounded(t *testing.T) {
	const herd = 12
	const limit = 3
	var inFlight, peak int32
	var releaseOnce sync.Once
	release := make(chan struct{})
	phase := atomic.Int32{} // 0 = unavailable, 1 = block until released
	_, gw := streamTestServer(t, func(req *pb.Request) *pb.Response {
		if phase.Load() == 0 {
			return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
				Address: req.GetGet().Address,
				Status:  pb.Status_STATUS_UNAVAILABLE,
			}}}
		}
		n := atomic.AddInt32(&inFlight, 1)
		for {
			m := atomic.LoadInt32(&peak)
			if n <= m || atomic.CompareAndSwapInt32(&peak, m, n) {
				break
			}
		}
		<-release
		atomic.AddInt32(&inFlight, -1)
		return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
			Address: req.GetGet().Address,
			Status:  pb.Status_STATUS_NOT_FOUND,
		}}}
	})
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	cur := time.Now()
	g := NewGateways([]*Gateway{gw}, Config{
		FailAfter: 1, Cooldown: time.Hour, MaxConcurrent: limit,
	})
	g.now = func() time.Time { return cur }

	if _, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize))); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("prime failure: want ErrUnavailable, got %v", err)
	}
	if h := g.Health(); h[0].Fails != 1 || h[0].CoolingUntil.IsZero() {
		t.Fatalf("prime: gateway not cooling: %+v", h[0])
	}

	cur = cur.Add(2 * time.Hour) // past the cooldown
	phase.Store(1)

	var wg sync.WaitGroup
	for i := 0; i < herd; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{byte(0x10 + i)}, swarm.HashSize))); err == nil {
				t.Errorf("get returned a chunk, want a result error")
			}
		}(i)
	}

	// Wait (bounded) until the limiter admits its cap, then let any surplus
	// pile up before sampling the peak; release so all 12 can finish.
	deadline := time.After(5 * time.Second)
	for atomic.LoadInt32(&inFlight) < limit {
		select {
		case <-deadline:
			releaseOnce.Do(func() { close(release) })
			waitOrFatal(t, &wg, 5*time.Second)
			t.Fatal("limiter never admitted its cap")
		case <-time.After(5 * time.Millisecond):
		}
	}
	time.Sleep(200 * time.Millisecond)
	got := atomic.LoadInt32(&peak)
	releaseOnce.Do(func() { close(release) })
	waitOrFatal(t, &wg, 5*time.Second)
	if got != limit {
		t.Fatalf("peak concurrent requests = %d, want %d (MaxConcurrent)", got, limit)
	}
}

// TestGatewaysRecooldownAfterOneFailure: once a cooldown expires, one failure
// re-cools the gateway immediately (the old fails count is not reset on
// expiry), so later calls skip it while a healthy alternative exists.
func TestGatewaysRecooldownAfterOneFailure(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g0.status.Store(http.StatusServiceUnavailable)
	cur := time.Now()
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{
		FailAfter: 1, Cooldown: time.Hour, Attempts: 2, Backoff: time.Millisecond,
	})
	g.now = func() time.Time { return cur }
	g.mu.Lock()
	g.health[0] = health{fails: 1, until: cur.Add(-time.Minute)}
	g.mu.Unlock()

	if err := g.Put(context.Background(), newStampedChunk(t, "re-cool")); err != nil {
		t.Fatalf("put: %v", err)
	}
	if h := g.Health(); !h[0].CoolingUntil.After(cur) {
		t.Fatalf("one failure after expiry did not re-cool: %+v", h[0])
	}
	if g0.hits.Load() != 1 {
		t.Fatalf("first gateway hits = %d, want 1", g0.hits.Load())
	}

	hits0 := g0.hits.Load()
	if err := g.Put(context.Background(), newStampedChunk(t, "skip")); err != nil {
		t.Fatalf("second put: %v", err)
	}
	if g0.hits.Load() != hits0 {
		t.Fatalf("re-cooling gateway received a request: hits=%d want %d", g0.hits.Load(), hits0)
	}
}

// TestGatewaysPutAlwaysMakesRequests: a cooling gateway is skipped while a
// healthy alternative exists, but every attempt still makes exactly one
// request; with all gateways cooling the request is made anyway.
func TestGatewaysPutAlwaysMakesRequests(t *testing.T) {
	t.Run("cooling-with-alternative", func(t *testing.T) {
		g0, g1 := newBee(t), newBee(t)
		cur := time.Now()
		g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{
			FailAfter: 1, Cooldown: time.Hour, Attempts: 1, Backoff: time.Millisecond,
		})
		g.now = func() time.Time { return cur }
		g.mu.Lock()
		g.health[0] = health{fails: 1, until: cur.Add(time.Hour)}
		g.mu.Unlock()

		if err := g.Put(context.Background(), newStampedChunk(t, "alt")); err != nil {
			t.Fatal(err)
		}
		if g0.hits.Load() != 0 || g1.hits.Load() != 1 {
			t.Fatalf("hits g0=%d g1=%d, want 0/1", g0.hits.Load(), g1.hits.Load())
		}
	})

	t.Run("all-cooling", func(t *testing.T) {
		g0, g1 := newBee(t), newBee(t)
		g0.status.Store(http.StatusServiceUnavailable)
		g1.status.Store(http.StatusServiceUnavailable)
		cur := time.Now()
		g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{
			FailAfter: 1, Cooldown: time.Hour, Attempts: 1, Backoff: time.Millisecond,
		})
		g.now = func() time.Time { return cur }
		cooling := cur.Add(time.Hour)
		g.mu.Lock()
		g.health[0] = health{fails: 1, until: cooling}
		g.health[1] = health{fails: 1, until: cooling}
		g.mu.Unlock()

		if err := g.Put(context.Background(), newStampedChunk(t, "all")); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("want ErrUnavailable, got %v", err)
		}
		if total := g0.hits.Load() + g1.hits.Load(); total != 1 {
			t.Fatalf("requests = %d, want exactly 1 while all cooling", total)
		}
	})
}

// TestGatewaysGetNotFoundOnlyIfAllAsked: NotFound is returned only when every
// tried gateway answered 404; any other outcome is ErrUnavailable.
func TestGatewaysGetNotFoundOnlyIfAllAsked(t *testing.T) {
	t.Run("both-404", func(t *testing.T) {
		g0, g1 := newBee(t), newBee(t)
		g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{})
		if _, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize))); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("want ErrNotFound, got %v", err)
		}
	})
	t.Run("503-then-404", func(t *testing.T) {
		g0, g1 := newBee(t), newBee(t)
		g0.status.Store(http.StatusServiceUnavailable)
		g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{})
		_, err := g.Get(context.Background(), swarm.NewAddress(bytes.Repeat([]byte{0xab}, swarm.HashSize)))
		if !errors.Is(err, ErrUnavailable) {
			t.Fatalf("want ErrUnavailable, got %v", err)
		}
		if errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("NotFound returned though presence was not disproven: %v", err)
		}
	})
}
