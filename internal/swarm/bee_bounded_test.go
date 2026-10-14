package swarm

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/uncloud-registry/registry/internal/resolve"
)

// beeTestRefExact / beeTestRefOversize / beeTestRefError / beeTestRefMissing
// are distinct genuine 64-hex Swarm object references used to exercise the
// /bytes wire contract. ReadBounded and OpenObject accept ONLY the canonical
// 64-hex form; symbolic in-memory test refs never flow through the production
// object store (tests that need symbolic refs use a BoundedBytesReader fake).
const (
	beeTestRefExact    = "1111111111111111111111111111111111111111111111111111111111111111"
	beeTestRefOversize = "2222222222222222222222222222222222222222222222222222222222222222"
	beeTestRefError    = "3333333333333333333333333333333333333333333333333333333333333333"
	beeTestRefMissing  = "4444444444444444444444444444444444444444444444444444444444444444"
)

// TestBeeObjectStoreReadBounded proves the signer's bounded immutable /bytes
// artifact reader wire contract: GET /bytes/<ref> with an EXPLICIT upper
// bound, overflow detection at maxBytes+1 (never unbounded buffering), a
// strictly data-free non-200 response, and data-free missing-object failures —
// the exact contract the feed signer depends on to prove an operated manifest
// body without ever buffering unbounded bytes.
func TestBeeObjectStoreReadBounded(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || !strings.HasPrefix(r.URL.Path, "/bytes/") {
			http.NotFound(w, r)
			return
		}
		ref := strings.TrimPrefix(r.URL.Path, "/bytes/")
		switch ref {
		case beeTestRefExact:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("0123456789")) // 10 bytes, exact
		case beeTestRefOversize:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("0123456789ABCDEF")) // 16 bytes
		case beeTestRefError:
			w.WriteHeader(http.StatusInternalServerError)
			// An untrusted error body: the client must never echo it.
			_, _ = w.Write([]byte("internal detail secret"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	store := NewBeeObjectStore(server.URL, server.Client())
	ctx := context.Background()

	// Exact-size read within the bound returns the full body unchanged.
	data, err := store.ReadBounded(ctx, beeTestRefExact, 10)
	if err != nil {
		t.Fatalf("bounded exact read: %v", err)
	}
	if string(data) != "0123456789" {
		t.Fatalf("bounded read returned corrupted data: %q", data)
	}

	// A LARGER bound still returns the exact object (the bound is an upper
	// limit, not a size estimate).
	data, err = store.ReadBounded(ctx, beeTestRefExact, 100)
	if err != nil {
		t.Fatalf("bounded read under generous bound: %v", err)
	}
	if string(data) != "0123456789" {
		t.Fatalf("generous bound corrupted data: %q", data)
	}

	// Overflow detection: the object exceeds the bound -> data-free failure,
	// never a truncated payload that could masquerade as the artifact.
	if _, err = store.ReadBounded(ctx, beeTestRefOversize, 10); err == nil {
		t.Fatal("oversize object must fail the bounded read")
	}
	if strings.Contains(err.Error(), beeTestRefOversize) {
		t.Fatalf("oversize failure must be data-free, got %v", err)
	}

	// Missing object -> data-free failure (the 404 reason is a Bee-internal
	// detail; the signer treats it as backend).
	if _, err = store.ReadBounded(ctx, beeTestRefMissing, 1024); err == nil {
		t.Fatal("missing object must fail the bounded read")
	}
	if strings.Contains(err.Error(), beeTestRefMissing) {
		t.Fatalf("missing-object failure must be data-free, got %v", err)
	}

	// Non-200 with an attacker-controlled body: the body is drained only up
	// to a tiny bound and NEVER surfaced.
	if _, err = store.ReadBounded(ctx, beeTestRefError, 1024); err == nil {
		t.Fatal("error status must fail the bounded read")
	}
	if e := err.Error(); strings.Contains(e, "internal detail secret") || strings.Contains(e, beeTestRefError) {
		t.Fatalf("error-status failure must be data-free: %v", e)
	}

	// A negative bound is rejected before any network access.
	if _, err = store.ReadBounded(ctx, beeTestRefExact, -1); err == nil {
		t.Fatal("negative bound must be rejected")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("negative bound must not hit the network, got %v", err)
	}
}

// TestBeeObjectStoreReadBoundedValidation proves the fail-closed pre-flight
// contract of ReadBounded: a nil receiver, an empty BaseURL, a nil
// HTTPClient, and a non-canonical (non-64-hex) ref are rejected with
// data-free errors BEFORE any network I/O, and a bound at math.MaxInt64
// (whose maxBytes+1 overflow probe would wrap negative and disable the
// limit) is rejected BEFORE the hostile oversized body is ever read.
func TestBeeObjectStoreReadBoundedValidation(t *testing.T) {
	t.Parallel()

	t.Run("nil receiver", func(t *testing.T) {
		t.Parallel()
		var store *BeeObjectStore
		if _, err := store.ReadBounded(context.Background(), beeTestRefExact, 10); err == nil {
			t.Fatal("nil receiver must fail closed")
		}
	})

	t.Run("empty base url", func(t *testing.T) {
		t.Parallel()
		store := &BeeObjectStore{BaseURL: "   ", HTTPClient: http.DefaultClient}
		_, err := store.ReadBounded(context.Background(), beeTestRefExact, 10)
		if err == nil {
			t.Fatal("empty base url must be rejected")
		}
		if strings.Contains(err.Error(), beeTestRefExact) {
			t.Fatalf("empty-base-url error must be data-free: %v", err)
		}
	})

	t.Run("nil http client", func(t *testing.T) {
		t.Parallel()
		store := &BeeObjectStore{BaseURL: "http://bee.invalid", HTTPClient: nil}
		if _, err := store.ReadBounded(context.Background(), beeTestRefExact, 10); err == nil {
			t.Fatal("nil http client must be rejected")
		}
	})

	t.Run("non-canonical ref", func(t *testing.T) {
		t.Parallel()
		store := &BeeObjectStore{BaseURL: "http://bee.invalid", HTTPClient: http.DefaultClient}
		for _, ref := range []string{
			"",
			"short",
			strings.Repeat("z", 64), // 64 non-hex characters
			strings.Repeat("1", 63), // too short
			strings.Repeat("1", 65), // too long
		} {
			if _, err := store.ReadBounded(context.Background(), ref, 10); err == nil {
				t.Fatalf("non-canonical ref %q must be rejected", ref)
			}
		}
	})

	t.Run("max int64 bound", func(t *testing.T) {
		t.Parallel()
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			w.WriteHeader(http.StatusOK)
			// A hostile oversized body: it must never be read.
			_, _ = w.Write([]byte(strings.Repeat("x", 1<<20)))
		}))
		defer server.Close()

		store := NewBeeObjectStore(server.URL, server.Client())
		if _, err := store.ReadBounded(context.Background(), beeTestRefExact, math.MaxInt64); err == nil {
			t.Fatal("a math.MaxInt64 bound must be rejected")
		}
		if got := requests.Load(); got != 0 {
			t.Fatalf("a math.MaxInt64 bound must be rejected before any I/O; server saw %d requests", got)
		}
	})
}

// The distinct genuine 64-hex refs the document-store bounded read is exercised
// against: exact-size success, a definitive 404, and a hostile non-200 error.
const (
	docTestRefExact   = "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"
	docTestRefMissing = "abcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcd"
)

// TestBeeDocumentStoreReadBounded proves the production repo-index reader
// capability (resolve.BoundedReader): ReadBounded resolves ref to the SAME Bee
// path Read uses (a 64-hex content address reads the exact /bytes/<ref> object,
// a feed:// ref reads /feeds/<owner>/<topic>, any other name reads /bzz), reads
// the response under an EXPLICIT bound with overflow detection at maxBytes+1
// (never a truncated success), preserves the resolve.ErrDocumentNotFound 404
// class, and never leaks the response body, ref, or transport text into an
// error.
func TestBeeDocumentStoreReadBounded(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/bytes/"+docTestRefExact:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("0123456789")) // 10 bytes
		case r.URL.Path == "/bytes/"+docTestRefMissing:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("SECRET-404-BODY-must-never-leak"))
		case r.URL.Path == "/feeds/alice/topic":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"feed":true}`))
		case strings.HasPrefix(r.URL.Path, "/bzz/"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"bzz":true}`))
		default:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("SECRET-ERROR-BODY-must-never-leak"))
		}
	}))
	defer server.Close()

	store := NewBeeDocumentStore(server.URL, server.Client())
	ctx := context.Background()

	// A canonical 64-hex content address reads the exact /bytes object.
	data, err := store.ReadBounded(ctx, docTestRefExact, 10)
	if err != nil {
		t.Fatalf("bounded /bytes read: %v", err)
	}
	if string(data) != "0123456789" {
		t.Fatalf("bounded /bytes data = %q", data)
	}

	// A feed reference keeps Read's feed-path selection.
	data, err = store.ReadBounded(ctx, "feed://alice/topic", 64)
	if err != nil {
		t.Fatalf("bounded feed read: %v", err)
	}
	if string(data) != `{"feed":true}` {
		t.Fatalf("bounded feed data = %q", data)
	}

	// A non-hex name keeps Read's /bzz path selection.
	data, err = store.ReadBounded(ctx, "alice.eth", 64)
	if err != nil {
		t.Fatalf("bounded bzz read: %v", err)
	}
	if string(data) != `{"bzz":true}` {
		t.Fatalf("bounded bzz data = %q", data)
	}

	// Overflow detection: an object beyond the bound fails closed with the
	// bounded-read classification and never returns a truncated payload.
	if _, err = store.ReadBounded(ctx, docTestRefExact, 5); err == nil {
		t.Fatal("bound+1 overflow must fail the bounded read")
	} else if !strings.Contains(err.Error(), "exceeded the bound") {
		t.Fatalf("overflow must be the bounded-read classification, got %v", err)
	}

	// A definitive 404 preserves the resolve.ErrDocumentNotFound class and
	// never echoes the body or ref.
	_, err = store.ReadBounded(ctx, docTestRefMissing, 64)
	if !errors.Is(err, resolve.ErrDocumentNotFound) {
		t.Fatalf("404 must preserve resolve.ErrDocumentNotFound, got %v", err)
	}
	if e := err.Error(); strings.Contains(e, "SECRET-404-BODY") || strings.Contains(e, docTestRefMissing) {
		t.Fatalf("404 failure must be data-free, got %v", e)
	}
}

// TestBeeDocumentStoreReadBoundedValidation proves the fail-closed pre-flight
// contract: nil receiver, empty base URL, nil HTTP client, a negative bound,
// and a bound at math.MaxInt64 are all rejected with data-free errors BEFORE
// any network I/O.
func TestBeeDocumentStoreReadBoundedValidation(t *testing.T) {
	t.Parallel()

	t.Run("nil receiver", func(t *testing.T) {
		t.Parallel()
		var store *BeeDocumentStore
		if _, err := store.ReadBounded(context.Background(), docTestRefExact, 10); err == nil {
			t.Fatal("nil receiver must fail closed")
		}
	})

	t.Run("empty base url", func(t *testing.T) {
		t.Parallel()
		store := &BeeDocumentStore{BaseURL: "   ", HTTPClient: http.DefaultClient}
		if _, err := store.ReadBounded(context.Background(), docTestRefExact, 10); err == nil {
			t.Fatal("empty base url must be rejected")
		}
	})

	t.Run("nil http client", func(t *testing.T) {
		t.Parallel()
		store := &BeeDocumentStore{BaseURL: "http://bee.invalid", HTTPClient: nil}
		if _, err := store.ReadBounded(context.Background(), docTestRefExact, 10); err == nil {
			t.Fatal("nil http client must be rejected")
		}
	})

	t.Run("invalid bounds issue zero requests", func(t *testing.T) {
		t.Parallel()
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(strings.Repeat("x", 1<<20)))
		}))
		defer server.Close()

		store := NewBeeDocumentStore(server.URL, server.Client())
		for _, bound := range []int64{-1, math.MaxInt64} {
			if _, err := store.ReadBounded(context.Background(), docTestRefExact, bound); err == nil {
				t.Fatalf("bound %d must be rejected", bound)
			}
		}
		if got := requests.Load(); got != 0 {
			t.Fatalf("invalid bounds must be rejected before any I/O; server saw %d requests", got)
		}
	})
}

// TestBeeDocumentStoreReadBoundedClosesBody proves ReadBounded always closes
// the response body on the success, definitive-404, and error paths.
func TestBeeDocumentStoreReadBoundedClosesBody(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		code int
	}{
		{"success", http.StatusOK},
		{"not found", http.StatusNotFound},
		{"error", http.StatusInternalServerError},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			closed := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.code)
				_, _ = w.Write([]byte("body"))
			}))
			defer server.Close()

			client := &http.Client{Transport: &bodyTrackingTransport{
				base:   &http.Transport{Proxy: http.ProxyFromEnvironment},
				closed: closed,
			}}
			store := NewBeeDocumentStore(server.URL, client)
			_, _ = store.ReadBounded(context.Background(), docTestRefExact, 64)
			select {
			case <-closed:
			case <-time.After(2 * time.Second):
				t.Fatal("ReadBounded must close the response body")
			}
		})
	}
}

// TestBeeDocumentStoreReadBoundedDataFreeTransport proves a transport failure
// surfaces a data-free error: the ref and the configured base URL never appear.
func TestBeeDocumentStoreReadBoundedDataFreeTransport(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	store := NewBeeDocumentStore(server.URL, server.Client())
	server.Close() // force a transport failure

	_, err := store.ReadBounded(context.Background(), docTestRefExact, 64)
	if err == nil {
		t.Fatal("a transport failure must fail the bounded read")
	}
	if e := err.Error(); strings.Contains(e, docTestRefExact) || strings.Contains(e, store.BaseURL) {
		t.Fatalf("transport failure must be data-free, got %v", e)
	}
}
