// Package beeharness implements a local, in-process Bee-compatible chunk
// stream server for tests. It serves Bee's bidirectional WebSocket chunk
// stream endpoint: GET /chunks/stream (subprotocol bee-chunk-stream-v1).
//
// It is test infrastructure, not a production backend. It models the request
// contract the gateway client speaks and nothing else: no postage economics,
// bucket accounting, propagation, routing, or stock-Bee compatibility is
// claimed. New starts no goroutine; URL lazily starts one httptest.Server and
// Close joins it.
package beeharness

import (
	"context"
	"encoding/hex"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethersphere/bee/v2/pkg/api/pb"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/gorilla/websocket"
)

const (
	chunkStreamSubprotocol = "bee-chunk-stream-v1"
	maxStreamFrameSize     = 8 * 1024
	streamWriteDeadline    = 10 * time.Second
)

// Options fixes the single postage batch the harness accepts. A request stamp
// must carry this batch ID and recover to BatchOwner, exactly as the gateway
// client's configured batch does.
type Options struct {
	BatchID    [32]byte
	BatchOwner common.Address
}

// Request is a copy of one served chunk operation, recorded in arrival order.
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
	conns     map[*websocket.Conn]struct{}
	connWg    sync.WaitGroup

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
	return &Server{
		opts:   opts,
		chunks: make(map[string]swarm.Chunk),
		conns:  make(map[*websocket.Conn]struct{}),
	}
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

// Close closes any active stream connections and joins the backing
// httptest.Server, if URL started one.
func (s *Server) Close() {
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.connWg.Wait()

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

func (s *Server) applyFault(ctx context.Context, method, path string) (int, bool) {
	f, ok := s.takeFault(method, path)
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
		case <-ctx.Done():
			return status, true
		}
	}
	return status, true
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != streamPath {
		http.NotFound(w, r)
		return
	}
	if !websocket.IsWebSocketUpgrade(r) {
		http.Error(w, "not a websocket upgrade request", http.StatusBadRequest)
		return
	}
	upgrader := websocket.Upgrader{
		ReadBufferSize:  swarm.SocMaxChunkSize,
		WriteBufferSize: swarm.SocMaxChunkSize,
		CheckOrigin:     func(*http.Request) bool { return true },
		Subprotocols:    []string{chunkStreamSubprotocol},
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	conn.SetReadLimit(maxStreamFrameSize)

	s.mu.Lock()
	s.conns[conn] = struct{}{}
	s.connWg.Add(1)
	s.mu.Unlock()

	s.serveStream(r.Context(), conn)
}

func (s *Server) serveStream(ctx context.Context, conn *websocket.Conn) {
	defer func() {
		_ = conn.Close()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		s.connWg.Done()
	}()

	var writeMu sync.Mutex
	send := func(resp *pb.Response) error {
		data, err := resp.Marshal()
		if err != nil {
			return err
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(streamWriteDeadline))
		return conn.WriteMessage(websocket.BinaryMessage, data)
	}

	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		mt, msg, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if mt != websocket.BinaryMessage {
			return
		}
		req := &pb.Request{}
		if err := req.Unmarshal(msg); err != nil {
			return
		}
		switch body := req.GetBody().(type) {
		case *pb.Request_Get:
			wg.Add(1)
			go func(g *pb.GetRequest) {
				defer wg.Done()
				_ = send(s.handleGet(ctx, g))
			}(body.Get)
		case *pb.Request_Put:
			wg.Add(1)
			go func(p *pb.PutRequest) {
				defer wg.Done()
				_ = send(s.handlePut(ctx, p))
			}(body.Put)
		default:
			return
		}
	}
}

func (s *Server) handlePut(ctx context.Context, req *pb.PutRequest) *pb.Response {
	rec := Request{
		Method:         http.MethodPost,
		Path:           "/chunks",
		DeferredUpload: "false",
		StampHeader:    hex.EncodeToString(req.Stamp),
		BodyLength:     len(req.Data),
	}
	idx := s.recordRequest(rec)

	ch, path, rawQuery, ok := chunkForAddress(req.Address, req.Data)
	if !ok {
		s.setStatus(idx, http.StatusBadRequest)
		return putResp(req.Address, pb.Status_STATUS_BAD_REQUEST, "address does not match chunk data")
	}
	if path != "/chunks" {
		s.setTarget(idx, path, rawQuery)
	}
	st, ok := s.validateStamp(req.Stamp, ch.Address())
	if !ok {
		s.setStatus(idx, http.StatusBadRequest)
		return putResp(req.Address, pb.Status_STATUS_BAD_REQUEST, "invalid postage stamp")
	}
	if status, faulted := s.applyFault(ctx, http.MethodPost, path); faulted {
		s.setStatus(idx, status)
		return putResp(req.Address, pbStatusForHTTP(status), "injected fault")
	}
	s.store(ch.WithStamp(st))
	s.setStatus(idx, http.StatusCreated)
	return putResp(req.Address, pb.Status_STATUS_OK, "")
}

func (s *Server) handleGet(ctx context.Context, req *pb.GetRequest) *pb.Response {
	addrHex := hex.EncodeToString(req.Address)
	path := "/chunks/" + addrHex
	idx := s.recordRequest(Request{
		Method: http.MethodGet,
		Path:   path,
	})

	if len(req.Address) != swarm.HashSize {
		s.setStatus(idx, http.StatusBadRequest)
		return getResp(req.Address, pb.Status_STATUS_BAD_REQUEST, nil, "invalid chunk address length")
	}
	addr := swarm.NewAddress(req.Address)
	if addr.IsEmpty() {
		s.setStatus(idx, http.StatusBadRequest)
		return getResp(req.Address, pb.Status_STATUS_BAD_REQUEST, nil, "chunk address must not be all zeros")
	}
	if status, faulted := s.applyFault(ctx, http.MethodGet, path); faulted {
		s.setStatus(idx, status)
		return getResp(req.Address, pbStatusForHTTP(status), nil, "injected fault")
	}
	s.mu.Lock()
	ch, ok := s.chunks[addr.String()]
	s.mu.Unlock()
	if !ok {
		s.setStatus(idx, http.StatusNotFound)
		return getResp(req.Address, pb.Status_STATUS_NOT_FOUND, nil, "chunk not found")
	}
	s.setStatus(idx, http.StatusOK)
	return getResp(req.Address, pb.Status_STATUS_OK, ch.Data(), "")
}

func pbStatusForHTTP(status int) pb.Status {
	switch status {
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusRequestEntityTooLarge:
		return pb.Status_STATUS_BAD_REQUEST
	case http.StatusNotFound:
		return pb.Status_STATUS_NOT_FOUND
	case http.StatusTooManyRequests:
		return pb.Status_STATUS_BUSY
	case http.StatusServiceUnavailable:
		return pb.Status_STATUS_UNAVAILABLE
	default:
		return pb.Status_STATUS_ERROR
	}
}

func putResp(addr []byte, status pb.Status, errMsg string) *pb.Response {
	return &pb.Response{Body: &pb.Response_Put{Put: &pb.PutResponse{
		Address: addr,
		Status:  status,
		Error:   errMsg,
	}}}
}

func getResp(addr []byte, status pb.Status, data []byte, errMsg string) *pb.Response {
	return &pb.Response{Body: &pb.Response_Get{Get: &pb.GetResponse{
		Address: addr,
		Status:  status,
		Data:    data,
		Error:   errMsg,
	}}}
}

func (s *Server) store(ch swarm.Chunk) {
	s.mu.Lock()
	s.chunks[ch.Address().String()] = ch
	s.mu.Unlock()
}

func (s *Server) recordRequest(rec Request) int {
	s.mu.Lock()
	s.requests = append(s.requests, rec)
	idx := len(s.requests) - 1
	s.mu.Unlock()
	return idx
}

func (s *Server) setTarget(idx int, path, rawQuery string) {
	s.mu.Lock()
	s.requests[idx].Path = path
	s.requests[idx].RawQuery = rawQuery
	s.mu.Unlock()
}

func (s *Server) setStatus(idx, status int) {
	s.mu.Lock()
	s.requests[idx].Status = status
	s.mu.Unlock()
}
