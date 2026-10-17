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
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/crypto"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"

	"github.com/uncloud-registry/registry/internal/beeharness"
)

func testServer(t *testing.T, h http.HandlerFunc) (*httptest.Server, *Gateway) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv, NewGateway(srv.URL, srv.Client())
}

// signedSOCOf builds a real signed single-owner chunk with a throwaway key.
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

type putCapture struct {
	method  string
	path    string
	rawq    string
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
			rawq:    r.URL.RawQuery,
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

// TestGatewayPutSOCSendsWrappedBody replaces the old /chunks SOC assertion:
// SOCs must go to POST /soc with the wrapped chunk data, not the full SOC bytes.
func TestGatewayPutSOCSendsWrappedBody(t *testing.T) {
	captured := make(chan putCapture, 1)
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		captured <- putCapture{
			method:  r.Method,
			path:    r.URL.Path,
			rawq:    r.URL.RawQuery,
			body:    b,
			stamp:   r.Header.Get("Swarm-Postage-Stamp"),
			deferRq: r.Header.Get("Swarm-Deferred-Upload"),
		}
		w.WriteHeader(http.StatusCreated)
	})

	signed := signedSOC(t)
	sch := signed.WithStamp(fixedStamp())
	if err := g.Put(context.Background(), sch); err != nil {
		t.Fatal(err)
	}
	c := <-captured
	s, err := soc.FromChunk(sch)
	if err != nil {
		t.Fatal(err)
	}
	if c.method != http.MethodPost {
		t.Errorf("method = %s, want POST", c.method)
	}
	wantPath := "/soc/" + hex.EncodeToString(s.OwnerAddress()) + "/" + hex.EncodeToString(s.ID())
	if c.path != wantPath {
		t.Errorf("path = %s, want %s", c.path, wantPath)
	}
	if wantQ := "sig=" + hex.EncodeToString(s.Signature()); c.rawq != wantQ {
		t.Errorf("query = %s, want %s", c.rawq, wantQ)
	}
	if !bytes.Equal(c.body, s.WrappedChunk().Data()) {
		t.Fatalf("body = %x, want wrapped data %x", c.body, s.WrappedChunk().Data())
	}
	if bytes.Equal(c.body, sch.Data()) {
		t.Fatal("body is the full SOC, want the wrapped chunk data")
	}
	if c.deferRq != "false" {
		t.Errorf("Swarm-Deferred-Upload = %q, want false", c.deferRq)
	}
	sb, err := sch.Stamp().MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if c.stamp != hex.EncodeToString(sb) {
		t.Errorf("stamp header = %s, want %s", c.stamp, hex.EncodeToString(sb))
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

func TestGatewayPutClientTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(300 * time.Millisecond):
		}
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(srv.Close)

	g := NewGateway(srv.URL, &http.Client{Timeout: 50 * time.Millisecond})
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
	var uerr *url.Error
	if !errors.As(err, &uerr) {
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
		http.Redirect(w, r, serverB.URL+"/chunks", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(serverA.Close)

	g := NewGateway(serverA.URL, serverA.Client())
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
		http.Redirect(w, r, serverB.URL+"/chunks/x", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(serverA.Close)

	g := NewGateway(serverA.URL, serverA.Client())
	_, err := g.Get(context.Background(), swarm.NewAddress(make([]byte, swarm.HashSize)))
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

func TestGatewayGetRejectsOversizedBody(t *testing.T) {
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		buf := make([]byte, 1024)
		for remaining := swarm.SocMaxChunkSize + 1; remaining > 0; {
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
	if !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("error %q does not come from the explicit size check (missing %q)", err, "exceeds")
	}
}

func TestGatewayReusesConnection(t *testing.T) {
	var newConns int32
	respBody := bytes.Repeat([]byte("x"), 2000)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		w.Write(respBody)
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

// newBeeHarness starts the in-process Bee chunk harness with a deterministic
// batch owned by a deterministic secp256k1 key, and returns the signer that
// can produce valid stamps for it.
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

// harnessStamp signs a stamp the harness accepts for addr under batchID.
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

// TestBeeContractCACPut puts a stamped CAC through the production Gateway
// client at the Bee harness and reads it back: the harness parses POST /chunks
// with cac.NewWithDataSpan exactly as Bee does, so a matching address proves the
// client's request is Bee-shaped.
func TestBeeContractCACPut(t *testing.T) {
	h, signer, batchID := newBeeHarness(t)
	ch, err := cac.New([]byte("bee-cac-contract"))
	if err != nil {
		t.Fatal(err)
	}
	put := ch.WithStamp(harnessStamp(t, signer, batchID, ch.Address()))

	g := NewGateway(h.URL(), nil)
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

// TestBeeContractSOCPut mirrors Bee's POST /soc against the harness: the client
// sends owner/id/sig and the wrapped body, the harness rebuilds the SOC with
// soc.NewSigned, and reading it back yields the same valid SOC address.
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

// TestBeeContractSOCBytesToChunksDifferentAddress documents the bug that forces
// SOCs onto /soc: sending the full SOC bytes to /chunks parses them as a CAC
// with a completely different address.
func TestBeeContractSOCBytesToChunksDifferentAddress(t *testing.T) {
	sch := signedSOC(t)
	if len(sch.Data()) > swarm.ChunkSize+swarm.SpanSize {
		t.Fatalf("precondition: SOC longer than a CAC (%d bytes)", len(sch.Data()))
	}
	asCAC, err := cac.NewWithDataSpan(sch.Data())
	if err != nil {
		t.Fatal(err)
	}
	if asCAC.Address().Equal(sch.Address()) {
		t.Fatal("expected the CAC parse of SOC bytes to yield a different address")
	}
	if !cac.Valid(asCAC) {
		t.Fatal("parsed CAC should be internally valid, which is exactly why Bee misaccepts it")
	}
}

// TestGatewayRequestBuildErrorRedactsURL: a malformed base URL must yield a
// request-build error that never embeds the base (userinfo or query).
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
	_, gerr := g.Get(context.Background(), swarm.NewAddress(make([]byte, swarm.HashSize)))
	if !errors.Is(gerr, ErrPermanent) {
		t.Fatalf("get: want ErrPermanent build error, got %v", gerr)
	}
	if strings.Contains(gerr.Error(), "secret") || strings.Contains(gerr.Error(), "abc") {
		t.Fatalf("get build error leaks URL secrets: %v", gerr)
	}
}

func TestGatewayPutInvalidChunkNoRequest(t *testing.T) {
	var calls int32
	_, g := testServer(t, func(w http.ResponseWriter, r *http.Request) {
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
