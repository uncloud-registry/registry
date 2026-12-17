package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/ethersphere/bee/v2/pkg/api/pb"
	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
	"github.com/gorilla/websocket"
)

const (
	chunkStreamSubprotocol = "bee-chunk-stream-v1"
	chunkStreamPath        = "/chunks/stream"

	// maxStreamRespSize bounds a single incoming protobuf Response frame:
	// GetResponse wraps at most one SocMaxChunkSize chunk plus address/status/error.
	maxStreamRespSize = swarm.SocMaxChunkSize + 1024

	defaultHandshakeTimeout = 10 * time.Second
	streamWriteTimeout      = 10 * time.Second
)

var (
	_ Store     = (*Gateway)(nil)
	_ io.Closer = (*Gateway)(nil)

	errStreamClosed = errors.New("chunk stream closed")
)

type streamOp uint8

const (
	opGet streamOp = iota + 1
	opPut
)

type opKey struct {
	op   streamOp
	addr [swarm.HashSize]byte
}

type waiter struct {
	ch   chan *pb.Response
	done chan struct{}
}

type streamConn struct {
	ws      *websocket.Conn
	writeMu sync.Mutex

	mu      sync.Mutex
	waiters map[opKey]*waiter
	closed  bool
	done    chan struct{}
}

func newStreamConn(ws *websocket.Conn) *streamConn {
	ws.SetReadLimit(maxStreamRespSize)
	sc := &streamConn{
		ws:      ws,
		waiters: make(map[opKey]*waiter),
		done:    make(chan struct{}),
	}
	go sc.readLoop()
	return sc
}

func (sc *streamConn) readLoop() {
	defer func() {
		sc.close()
		close(sc.done)
	}()

	for {
		mt, msg, err := sc.ws.ReadMessage()
		if err != nil {
			return
		}
		if mt != websocket.BinaryMessage {
			return
		}
		resp := &pb.Response{}
		if err := resp.Unmarshal(msg); err != nil {
			return
		}
		var key opKey
		switch body := resp.GetBody().(type) {
		case *pb.Response_Get:
			if len(body.Get.Address) != swarm.HashSize {
				continue
			}
			key.op = opGet
			copy(key.addr[:], body.Get.Address)
		case *pb.Response_Put:
			if len(body.Put.Address) != swarm.HashSize {
				continue
			}
			key.op = opPut
			copy(key.addr[:], body.Put.Address)
		default:
			continue
		}

		sc.mu.Lock()
		w := sc.waiters[key]
		if w != nil {
			delete(sc.waiters, key)
		}
		sc.mu.Unlock()

		if w != nil {
			w.ch <- resp
			close(w.done)
		}
	}
}

func (sc *streamConn) close() {
	sc.mu.Lock()
	if sc.closed {
		sc.mu.Unlock()
		return
	}
	sc.closed = true
	waiters := sc.waiters
	sc.waiters = nil
	sc.mu.Unlock()

	for _, w := range waiters {
		close(w.done)
	}
	_ = sc.ws.Close()
}

// roundTrip sends req under key on sc, ensuring at most one in-flight request
// per (op, address) on this connection. If a prior caller's ctx cancelled while
// waiting, a new caller for the same (op, address) waits for the prior reply
// (or connection close) before sending.
func (sc *streamConn) roundTrip(ctx context.Context, key opKey, req *pb.Request) (*pb.Response, error) {
	data, err := req.Marshal()
	if err != nil {
		return nil, fmt.Errorf("%w: marshal request: %w", ErrPermanent, err)
	}

	var w *waiter
	for {
		sc.mu.Lock()
		if sc.closed {
			sc.mu.Unlock()
			return nil, errStreamClosed
		}
		existing := sc.waiters[key]
		if existing == nil {
			w = &waiter{
				ch:   make(chan *pb.Response, 1),
				done: make(chan struct{}),
			}
			sc.waiters[key] = w
			sc.mu.Unlock()
			break
		}
		sc.mu.Unlock()

		select {
		case <-existing.done:
		case <-sc.done:
			return nil, errStreamClosed
		case <-ctx.Done():
			return nil, requestErr(ctx, ctx.Err())
		}
	}

	deadline := time.Now().Add(streamWriteTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}

	sc.writeMu.Lock()
	err = sc.ws.SetWriteDeadline(deadline)
	if err == nil {
		err = sc.ws.WriteMessage(websocket.BinaryMessage, data)
	}
	sc.writeMu.Unlock()
	if err != nil {
		sc.mu.Lock()
		if sc.waiters[key] == w {
			delete(sc.waiters, key)
			close(w.done)
		}
		sc.mu.Unlock()
		sc.close()
		return nil, errStreamClosed
	}

	select {
	case resp := <-w.ch:
		return resp, nil
	case <-sc.done:
		return nil, errStreamClosed
	case <-ctx.Done():
		return nil, requestErr(ctx, ctx.Err())
	}
}

// Gateway is a single Bee chunk-stream gateway speaking bee-chunk-stream-v1
// over WebSocket (/chunks/stream) for both CAC/SOC puts and chunk gets.
type Gateway struct {
	base   string
	wsURL  string
	dialer websocket.Dialer

	dialMu sync.Mutex
	mu     sync.Mutex
	conn   *streamConn
	closed bool
}

func NewGateway(baseURL string, hc *http.Client) *Gateway {
	base := strings.TrimRight(baseURL, "/")
	dialer := websocket.Dialer{
		HandshakeTimeout: defaultHandshakeTimeout,
		Subprotocols:     []string{chunkStreamSubprotocol},
	}
	if hc != nil {
		if hc.Timeout > 0 {
			dialer.HandshakeTimeout = hc.Timeout
		}
		if tr, ok := hc.Transport.(*http.Transport); ok && tr != nil {
			dialer.TLSClientConfig = tr.TLSClientConfig
			dialer.NetDialContext = tr.DialContext
			dialer.Proxy = tr.Proxy
		}
	}
	return &Gateway{
		base:   base,
		wsURL:  toWebSocketURL(base) + chunkStreamPath,
		dialer: dialer,
	}
}

func toWebSocketURL(base string) string {
	switch {
	case strings.HasPrefix(base, "https://"):
		return "wss://" + strings.TrimPrefix(base, "https://")
	case strings.HasPrefix(base, "http://"):
		return "ws://" + strings.TrimPrefix(base, "http://")
	default:
		return base
	}
}

func (g *Gateway) URL() string { return g.base }

// Ping verifies that the gateway is reachable and speaks bee-chunk-stream-v1.
func (g *Gateway) Ping(ctx context.Context) error {
	_, err := g.getConn(ctx)
	return err
}

func (g *Gateway) Close() error {
	g.mu.Lock()
	g.closed = true
	sc := g.conn
	g.conn = nil
	g.mu.Unlock()
	if sc != nil {
		sc.close()
		<-sc.done
	}
	return nil
}

func (g *Gateway) getConn(ctx context.Context) (*streamConn, error) {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil, fmt.Errorf("%w: gateway closed", ErrUnavailable)
	}
	sc := g.conn
	g.mu.Unlock()
	if sc != nil {
		select {
		case <-sc.done:
		default:
			return sc, nil
		}
	}

	g.dialMu.Lock()
	defer g.dialMu.Unlock()

	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil, fmt.Errorf("%w: gateway closed", ErrUnavailable)
	}
	if g.conn != nil {
		select {
		case <-g.conn.done:
			g.conn = nil
		default:
			sc = g.conn
			g.mu.Unlock()
			return sc, nil
		}
	}
	g.mu.Unlock()

	if _, err := url.Parse(g.wsURL); err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			return nil, fmt.Errorf("%w: build request: %w", ErrPermanent, ue.Err)
		}
		return nil, fmt.Errorf("%w: build request", ErrPermanent)
	}

	dialer := g.dialer
	handshakeDone := make(chan struct{})
	baseDial := dialer.NetDialContext
	if baseDial == nil {
		baseDial = (&net.Dialer{}).DialContext
	}
	dialer.NetDialContext = func(dctx context.Context, network, addr string) (net.Conn, error) {
		c, err := baseDial(dctx, network, addr)
		if err != nil {
			return nil, err
		}
		go func() {
			select {
			case <-ctx.Done():
				_ = c.Close()
			case <-handshakeDone:
			}
		}()
		return c, nil
	}
	ws, resp, err := dialer.DialContext(ctx, g.wsURL, nil)
	close(handshakeDone)
	if err != nil {
		if ctx.Err() != nil {
			return nil, requestErr(ctx, ctx.Err())
		}
		if resp != nil {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			_ = resp.Body.Close()
			return nil, classify(resp.StatusCode, body, http.StatusSwitchingProtocols)
		}
		return nil, requestErr(ctx, err)
	}
	if ws.Subprotocol() != chunkStreamSubprotocol {
		_ = ws.Close()
		return nil, fmt.Errorf("%w: gateway did not negotiate %s", ErrUnavailable, chunkStreamSubprotocol)
	}

	sc = newStreamConn(ws)
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		sc.close()
		<-sc.done
		return nil, fmt.Errorf("%w: gateway closed", ErrUnavailable)
	}
	g.conn = sc
	g.mu.Unlock()
	return sc, nil
}

func (g *Gateway) dropConn(sc *streamConn) {
	g.mu.Lock()
	if g.conn == sc {
		g.conn = nil
	}
	g.mu.Unlock()
	sc.close()
}

func (g *Gateway) roundTrip(ctx context.Context, key opKey, req *pb.Request) (*pb.Response, error) {
	for attempt := 0; attempt < 2; attempt++ {
		sc, err := g.getConn(ctx)
		if err != nil {
			return nil, err
		}
		resp, err := sc.roundTrip(ctx, key, req)
		if errors.Is(err, errStreamClosed) {
			g.dropConn(sc)
			if attempt == 0 && ctx.Err() == nil {
				continue
			}
			return nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
		}
		return resp, err
	}
	return nil, fmt.Errorf("%w: %w", ErrUnavailable, errStreamClosed)
}

func (g *Gateway) Put(ctx context.Context, ch swarm.Chunk) error {
	if ch.Stamp() == nil {
		return ErrNoStamp
	}
	if !cac.Valid(ch) && !soc.Valid(ch) {
		return fmt.Errorf("%w: chunk is neither a valid CAC nor SOC", ErrPermanent)
	}
	sb, err := ch.Stamp().MarshalBinary()
	if err != nil {
		return fmt.Errorf("marshal stamp: %w", err)
	}
	var key opKey
	key.op = opPut
	copy(key.addr[:], ch.Address().Bytes())

	req := &pb.Request{Body: &pb.Request_Put{Put: &pb.PutRequest{
		Address: ch.Address().Bytes(),
		Data:    ch.Data(),
		Stamp:   sb,
	}}}
	resp, err := g.roundTrip(ctx, key, req)
	if err != nil {
		return err
	}
	p := resp.GetPut()
	if p == nil {
		return fmt.Errorf("%w: unexpected response type %T", ErrUnavailable, resp.GetBody())
	}
	return classifyStreamStatus(p.Status, p.Error)
}

func (g *Gateway) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	if len(a.Bytes()) != swarm.HashSize || a.IsEmpty() {
		return nil, fmt.Errorf("%w: invalid chunk address", ErrPermanent)
	}
	var key opKey
	key.op = opGet
	copy(key.addr[:], a.Bytes())

	req := &pb.Request{Body: &pb.Request_Get{Get: &pb.GetRequest{
		Address: a.Bytes(),
	}}}
	resp, err := g.roundTrip(ctx, key, req)
	if err != nil {
		return nil, err
	}
	gr := resp.GetGet()
	if gr == nil {
		return nil, fmt.Errorf("%w: unexpected response type %T", ErrUnavailable, resp.GetBody())
	}
	if gr.Status == pb.Status_STATUS_NOT_FOUND {
		return nil, storage.ErrNotFound
	}
	if err := classifyStreamStatus(gr.Status, gr.Error); err != nil {
		return nil, err
	}
	if len(gr.Data) > swarm.SocMaxChunkSize {
		return nil, fmt.Errorf("%w: response exceeds %d bytes", ErrUnavailable, swarm.SocMaxChunkSize)
	}
	ch := swarm.NewChunk(a, gr.Data)
	if !cac.Valid(ch) && !soc.Valid(ch) {
		return nil, fmt.Errorf("%w: content does not match address %s", ErrUnavailable, a)
	}
	return ch, nil
}

func classifyStreamStatus(status pb.Status, errMsg string) error {
	switch status {
	case pb.Status_STATUS_OK:
		return nil
	case pb.Status_STATUS_NOT_FOUND:
		return storage.ErrNotFound
	case pb.Status_STATUS_BAD_REQUEST:
		return fmt.Errorf("%w: %s", ErrPermanent, strings.TrimSpace(errMsg))
	default:
		return fmt.Errorf("%w: %s", ErrUnavailable, strings.TrimSpace(errMsg))
	}
}

// requestErr keeps context cancellation in its own class, never ErrUnavailable.
// Transport errors wrap both ErrUnavailable and the original error so the net
// error stays inspectable.
func requestErr(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("gateway request: %w", ctxErr)
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		// net/http embeds the full request URL, which may carry userinfo or a
		// query; keep the type but strip the URL so it never leaks.
		clone := *ue
		clone.URL = sanitizeURL(ue.URL)
		err = &clone
	}
	return fmt.Errorf("%w: %w", ErrUnavailable, err)
}

func classify(code int, body []byte, ok int) error {
	switch code {
	case ok:
		return nil
	case http.StatusBadRequest, http.StatusUnauthorized,
		http.StatusPaymentRequired, http.StatusRequestEntityTooLarge:
		return fmt.Errorf("%w: %d %s", ErrPermanent, code, strings.TrimSpace(string(body)))
	default:
		// Batch visibility and policy are per gateway: a gateway that has not
		// synced a new batch answers 404/422, so failing over is useful.
		return fmt.Errorf("%w: %d %s", ErrUnavailable, code, strings.TrimSpace(string(body)))
	}
}
