package chunkstore

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

func testServer(t *testing.T, h http.HandlerFunc) (*httptest.Server, *Gateway) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, NewGateway(srv.URL, srv.Client())
}

// signedSOC builds a real signed single-owner chunk with a throwaway key.
func signedSOC(t *testing.T) swarm.Chunk {
	t.Helper()
	key, err := crypto.GenerateSecp256k1Key()
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err := cac.New([]byte("soc payload"))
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

type putCapture struct {
	method  string
	path    string
	body    []byte
	ctype   string
	stamp   string
	deferRq string
}

func TestGatewayPutSendsCorrectRequest(t *testing.T) {
	captured := make(chan putCapture, 1)
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		captured <- putCapture{
			method:  r.Method,
			path:    r.URL.Path,
			body:    b,
			ctype:   r.Header.Get("Content-Type"),
			stamp:   r.Header.Get("Swarm-Postage-Stamp"),
			deferRq: r.Header.Get("Swarm-Deferred-Upload"),
		}
		w.WriteHeader(http.StatusCreated)
	})

	ch := newStampedChunk(t, "body-check")
	if err := g.Put(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
	c := <-captured

	if c.method != http.MethodPost {
		t.Errorf("method = %s, want POST", c.method)
	}
	if c.path != "/chunks" {
		t.Errorf("path = %s, want /chunks", c.path)
	}
	if !bytes.Equal(c.body, ch.Data()) {
		t.Errorf("body = %x, want %x", c.body, ch.Data())
	}
	if c.ctype != "application/octet-stream" {
		t.Errorf("Content-Type = %q, want application/octet-stream", c.ctype)
	}
	if c.deferRq != "false" {
		t.Errorf("Swarm-Deferred-Upload = %q, want false", c.deferRq)
	}
	sb, err := ch.Stamp().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if c.stamp != hex.EncodeToString(sb) {
		t.Errorf("stamp header = %s, want %s", c.stamp, hex.EncodeToString(sb))
	}
	dec, err := hex.DecodeString(c.stamp)
	if err != nil {
		t.Fatal(err)
	}
	if len(dec) != 113 {
		t.Fatalf("stamp header decodes to %d bytes, want 113", len(dec))
	}
}

func TestGatewayPutNilStampNoRequest(t *testing.T) {
	var calls int32
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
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
	for _, code := range []int{http.StatusBadRequest, http.StatusPaymentRequired} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				w.WriteHeader(code)
			})
			err := g.Put(context.Background(), newStampedChunk(t, "perm"))
			if !errors.Is(err, ErrPermanent) {
				t.Fatalf("want ErrPermanent, got %v", err)
			}
			if errors.Is(err, ErrUnavailable) {
				t.Fatalf("permanent error marked unavailable: %v", err)
			}
		})
	}
}

func TestGatewayPutUnavailable(t *testing.T) {
	for _, code := range []int{http.StatusInternalServerError, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				w.WriteHeader(code)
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

func TestGatewayGetValidCAC(t *testing.T) {
	ch := newStampedChunk(t, "get-me")
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		if want := "/chunks/" + ch.Address().String(); r.URL.Path != want {
			t.Errorf("path = %s, want %s", r.URL.Path, want)
		}
		w.WriteHeader(http.StatusOK)
		w.Write(ch.Data())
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
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write(other.Data())
	})

	_, err := g.Get(context.Background(), swarm.NewAddress(make([]byte, swarm.HashSize)))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if errors.Is(err, ErrPermanent) {
		t.Fatalf("wrong content marked permanent: %v", err)
	}
}

func TestGatewayGetNotFound(t *testing.T) {
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	_, err := g.Get(context.Background(), swarm.NewAddress(make([]byte, swarm.HashSize)))
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestGatewayGetSOC(t *testing.T) {
	sch := signedSOC(t)
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write(sch.Data())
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

func TestGatewayPutSendsSOCBody(t *testing.T) {
	bodyCh := make(chan []byte, 1)
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodyCh <- b
		w.WriteHeader(http.StatusCreated)
	})

	signed := signedSOC(t)
	sch := signed.WithStamp(fixedStamp())
	if err := g.Put(context.Background(), sch); err != nil {
		t.Fatal(err)
	}
	body := <-bodyCh
	if !bytes.Equal(body, signed.Data()) {
		t.Fatalf("body = %x, want SOC data %x", body, signed.Data())
	}
}

func TestGatewayPutContextCanceled(t *testing.T) {
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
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
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := g.Get(ctx, swarm.NewAddress(make([]byte, swarm.HashSize)))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if errors.Is(err, ErrUnavailable) {
		t.Fatalf("context cancellation classified as ErrUnavailable: %v", err)
	}
}

func TestGatewayGetRejectsOversizedBody(t *testing.T) {
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		buf := make([]byte, 32*1024)
		for remaining := swarm.SocMaxChunkSize + 4096; remaining > 0; {
			n := len(buf)
			if n > remaining {
				n = remaining
			}
			if _, err := w.Write(buf[:n]); err != nil {
				return
			}
			remaining -= n
		}
	})

	_, err := g.Get(context.Background(), swarm.NewAddress(make([]byte, swarm.HashSize)))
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
		io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusCreated)
	}))
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			atomic.AddInt32(&newConns, 1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	g := NewGateway(srv.URL, srv.Client())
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
