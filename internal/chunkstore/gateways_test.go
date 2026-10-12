package chunkstore

import (
	"context"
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

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// beeServer is a Bee-compatible in-memory gateway: CACs are stored via
// POST /chunks and served via GET /chunks/{addr}. status, when non-zero,
// overrides every response with that status; flap makes every other request
// answer 503.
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
	t.Cleanup(b.srv.Close)
	b.gw = NewGateway(b.srv.URL, b.srv.Client())
	return b
}

func (b *beeServer) handle(w http.ResponseWriter, r *http.Request) {
	n := b.hits.Add(1)
	if b.flap.Load() && n%2 == 0 {
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if s := b.status.Load(); s != 0 {
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(int(s))
		return
	}
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/chunks":
		body, _ := io.ReadAll(r.Body)
		ch, err := cac.NewWithDataSpan(body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		b.mu.Lock()
		b.chunks[ch.Address().String()] = body
		b.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/chunks/"):
		addr := strings.TrimPrefix(r.URL.Path, "/chunks/")
		b.mu.Lock()
		data, ok := b.chunks[addr]
		b.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write(data)
	default:
		w.WriteHeader(http.StatusNotFound)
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
		t.Fatalf("404 penalised health: %+v", h[0])
	}
}

func TestGatewaysGetAllNotFound(t *testing.T) {
	g0, g1 := newBee(t), newBee(t)
	g := NewGateways([]*Gateway{g0.gw, g1.gw}, Config{})
	_, err := g.Get(context.Background(), swarm.ZeroAddress)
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

func TestGatewaysMaxConcurrent(t *testing.T) {
	var inFlight, max int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&inFlight, 1)
		for {
			m := atomic.LoadInt32(&max)
			if n <= m || atomic.CompareAndSwapInt32(&max, m, n) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		atomic.AddInt32(&inFlight, -1)
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)

	g := NewGateways([]*Gateway{NewGateway(srv.URL, srv.Client())}, Config{MaxConcurrent: 2})
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = g.Get(context.Background(), swarm.NewAddress(make([]byte, swarm.HashSize)))
		}()
	}
	wg.Wait()
	if m := atomic.LoadInt32(&max); m > 2 {
		t.Fatalf("max in flight = %d, want <= 2", m)
	} else if m < 2 {
		t.Fatalf("max in flight = %d, want the cap to be exercised (2)", m)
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
	<-started
	cancel()
	err := <-errCh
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
		if _, err := g.Get(context.Background(), swarm.ZeroAddress); !errors.Is(err, storage.ErrNotFound) {
			t.Fatalf("want ErrNotFound, got %v", err)
		}
	})
	t.Run("503-and-404", func(t *testing.T) {
		c, d := newBee(t), newBee(t)
		c.status.Store(http.StatusServiceUnavailable)
		g := NewGateways([]*Gateway{c.gw, d.gw}, Config{})
		_, err := g.Get(context.Background(), swarm.ZeroAddress)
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
	wg.Wait()
}

func TestGatewaysEmptyList(t *testing.T) {
	g := NewGateways(nil, Config{})
	if err := g.Put(context.Background(), newStampedChunk(t, "none")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("put: want ErrUnavailable, got %v", err)
	}
	if _, err := g.Get(context.Background(), swarm.ZeroAddress); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("get: want ErrUnavailable, got %v", err)
	}
}

func TestGatewaysDefaultsFilled(t *testing.T) {
	d := DefaultConfig()
	want := Config{FailAfter: 3, Cooldown: 30 * time.Second, MaxConcurrent: 8, Attempts: 3, Backoff: 100 * time.Millisecond}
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
