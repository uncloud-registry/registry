// Package beeharness implements a local, in-process Bee-compatible chunk HTTP
// server for tests. It serves only the HTTP surface this repository uses:
// POST /chunks, POST /soc/{owner}/{id}?sig=..., and GET /chunks/{address}.
//
// It is test infrastructure, not a production backend. It models the request
// contract the gateway client speaks and nothing else: no postage economics,
// bucket accounting, propagation, routing, or stock-Bee compatibility is
// claimed. New starts no goroutine; URL lazily starts one httptest.Server and
// Close joins it.
package beeharness

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// Options fixes the single postage batch the harness accepts. A request stamp
// must carry this batch ID and recover to BatchOwner, exactly as the gateway
// client's configured batch does.
type Options struct {
	BatchID    [32]byte
	BatchOwner common.Address
}

// Request is a copy of one served request, recorded in arrival order.
type Request struct {
	Method, Path, RawQuery string
	DeferredUpload         string
	StampHeader            string
	BodyLength, Status     int
}

// Fault injects a deterministic failure for matching requests. A request
// matches when Method is empty or equal and Path is empty or prefixed by
// PathPrefix. The first After matching requests pass; every matching request
// from then on returns Status (default 500), optionally after Delay.
type Fault struct {
	Method, PathPrefix string
	After              int
	Status             int
	Delay              time.Duration
}

// Server is one in-process Bee-compatible chunk store.
type Server struct {
	opts   Options
	optsMu sync.RWMutex

	mu        sync.Mutex
	chunks    map[string]swarm.Chunk
	requests  []Request
	fault     *Fault
	faultHits int

	urlMu sync.Mutex
	srv   *httptest.Server
}

// SetBatch changes the identity accepted by this deterministic harness. It is
// used by lifecycle tests whose real chain chooses the batch nonce at runtime.
func (s *Server) SetBatch(batchID [32]byte, owner common.Address) {
	s.optsMu.Lock()
	s.opts.BatchID, s.opts.BatchOwner = batchID, owner
	s.optsMu.Unlock()
}

// New returns a Server holding opts. It starts no goroutine.
func New(opts Options) *Server {
	return &Server{opts: opts, chunks: make(map[string]swarm.Chunk)}
}

// Handler returns the http.Handler, usable without starting a listener.
func (s *Server) Handler() http.Handler { return http.HandlerFunc(s.serve) }

// URL lazily starts the backing httptest.Server and returns its base URL.
func (s *Server) URL() string {
	s.urlMu.Lock()
	defer s.urlMu.Unlock()
	if s.srv == nil {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			panic(err)
		}
		s.srv = &httptest.Server{Listener: listener, Config: &http.Server{Handler: s.Handler()}}
		s.srv.Start()
	}
	return s.srv.URL
}

// Close joins the backing httptest.Server, if URL started one. It is safe to
// call when no server was started.
func (s *Server) Close() {
	s.urlMu.Lock()
	srv := s.srv
	s.srv = nil
	s.urlMu.Unlock()
	if srv != nil {
		srv.Close()
	}
}

// Requests copies the recorded requests in arrival order.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Request, len(s.requests))
	copy(out, s.requests)
	return out
}

// SetFault installs f and resets the matching request counter. An empty Fault
// matches every request immediately and returns 500.
func (s *Server) SetFault(f Fault) {
	s.mu.Lock()
	s.fault = &f
	s.faultHits = 0
	s.mu.Unlock()
}

// ClearFault removes any installed fault and resets the matching request
// counter.
func (s *Server) ClearFault() {
	s.mu.Lock()
	s.fault = nil
	s.faultHits = 0
	s.mu.Unlock()
}

// takeFault reports the fault to apply to the next matching request and counts
// the match. It never returns a fault for a request matching fewer than After
// preceding matching requests.
func (s *Server) takeFault(method, path string) (Fault, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.fault
	if f == nil {
		return Fault{}, false
	}
	if f.Method != "" && f.Method != method {
		return Fault{}, false
	}
	if f.PathPrefix != "" && !strings.HasPrefix(path, f.PathPrefix) {
		return Fault{}, false
	}
	matched := s.faultHits
	s.faultHits++
	if matched < f.After {
		return Fault{}, false
	}
	return *f, true
}

// applyFault returns the injected status and true when a fault applies. When the
// caller cancels during Delay it returns without writing, honoring cancellation.
func (s *Server) applyFault(w http.ResponseWriter, r *http.Request) (int, bool) {
	f, ok := s.takeFault(r.Method, r.URL.Path)
	if !ok {
		return 0, false
	}
	status := f.Status
	if status == 0 {
		status = http.StatusInternalServerError
	}
	if f.Delay > 0 {
		timer := time.NewTimer(f.Delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
			return status, true
		}
	}
	return writeStatus(w, status), true
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	// Reserve the request-log slot on entry so Requests stays in arrival order
	// even when a later request completes first.
	idx := s.beginRequest(r)

	body, tooLarge := readBody(r)
	s.setBodyLength(idx, len(body))

	var status int
	switch {
	case r.Method == http.MethodPost && r.URL.Path == chunksPath:
		status = s.putCAC(w, r, body, tooLarge)
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, socPath+"/"):
		status = s.putSOC(w, r, body, tooLarge)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, chunksPath+"/"):
		status = s.getChunk(w, r)
	default:
		status = writeStatus(w, http.StatusNotFound)
	}

	s.setStatus(idx, status)
}

// putCAC validates and persists a content-addressed chunk. Any rejection occurs
// before storage mutation.
func (s *Server) putCAC(w http.ResponseWriter, r *http.Request, body []byte, tooLarge bool) int {
	if tooLarge {
		return writeStatus(w, http.StatusBadRequest)
	}
	if !deferredUploadOK(r) {
		return writeStatus(w, http.StatusBadRequest)
	}
	raw, ok := stampBytes(r)
	if !ok {
		return writeStatus(w, http.StatusBadRequest)
	}
	ch, err := cac.NewWithDataSpan(body)
	if err != nil {
		return writeStatus(w, http.StatusBadRequest)
	}
	st, ok := s.validateStamp(raw, ch.Address())
	if !ok {
		return writeStatus(w, http.StatusBadRequest)
	}
	if status, faulted := s.applyFault(w, r); faulted {
		return status
	}
	s.store(ch.WithStamp(st))
	return writeStatus(w, http.StatusCreated)
}

// putSOC reconstructs a single-owner chunk from owner/id/sig plus a wrapped CAC
// body and persists it under its SOC address. Any rejection occurs before
// storage mutation.
func (s *Server) putSOC(w http.ResponseWriter, r *http.Request, body []byte, tooLarge bool) int {
	if tooLarge {
		return writeStatus(w, http.StatusBadRequest)
	}
	if !deferredUploadOK(r) {
		return writeStatus(w, http.StatusBadRequest)
	}
	raw, ok := stampBytes(r)
	if !ok {
		return writeStatus(w, http.StatusBadRequest)
	}
	owner, id, sig, ok := parseSOCRoute(r.URL.Path, r.URL.Query())
	if !ok {
		return writeStatus(w, http.StatusBadRequest)
	}
	wrapped, err := cac.NewWithDataSpan(body)
	if err != nil {
		return writeStatus(w, http.StatusBadRequest)
	}
	ss, err := soc.NewSigned(soc.ID(id), wrapped, owner, sig)
	if err != nil {
		return writeStatus(w, http.StatusBadRequest)
	}
	ch, err := ss.Chunk()
	if err != nil {
		return writeStatus(w, http.StatusBadRequest)
	}
	if !soc.Valid(ch) {
		return writeStatus(w, http.StatusBadRequest)
	}
	st, ok := s.validateStamp(raw, ch.Address())
	if !ok {
		return writeStatus(w, http.StatusBadRequest)
	}
	if status, faulted := s.applyFault(w, r); faulted {
		return status
	}
	s.store(ch.WithStamp(st))
	return writeStatus(w, http.StatusCreated)
}

// getChunk returns a stored chunk by address, or 404 when absent.
func (s *Server) getChunk(w http.ResponseWriter, r *http.Request) int {
	addr := strings.TrimPrefix(r.URL.Path, chunksPath+"/")
	if !isLowercaseHex64(addr) {
		return writeStatus(w, http.StatusBadRequest)
	}
	if status, faulted := s.applyFault(w, r); faulted {
		return status
	}
	s.mu.Lock()
	ch, ok := s.chunks[addr]
	s.mu.Unlock()
	if !ok {
		return writeStatus(w, http.StatusNotFound)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(ch.Data())
	return http.StatusOK
}

func (s *Server) store(ch swarm.Chunk) {
	s.mu.Lock()
	s.chunks[ch.Address().String()] = ch
	s.mu.Unlock()
}

// beginRequest appends an arrival-ordered request-log entry and returns its
// index for later BodyLength and Status updates.
func (s *Server) beginRequest(r *http.Request) int {
	rec := Request{
		Method:         r.Method,
		Path:           r.URL.Path,
		RawQuery:       r.URL.RawQuery,
		DeferredUpload: r.Header.Get(deferredHeader),
		StampHeader:    r.Header.Get(stampHeader),
	}
	s.mu.Lock()
	s.requests = append(s.requests, rec)
	idx := len(s.requests) - 1
	s.mu.Unlock()
	return idx
}

func (s *Server) setBodyLength(idx, n int) {
	s.mu.Lock()
	s.requests[idx].BodyLength = n
	s.mu.Unlock()
}

func (s *Server) setStatus(idx, status int) {
	s.mu.Lock()
	s.requests[idx].Status = status
	s.mu.Unlock()
}
