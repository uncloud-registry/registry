package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

var _ Store = (*Gateways)(nil)

// Config tunes failover, health and concurrency. A zero field means "use the
// DefaultConfig value".
type Config struct {
	FailAfter      int
	Cooldown       time.Duration
	MaxConcurrent  int
	Attempts       int
	Backoff        time.Duration
	RequestTimeout time.Duration
}

// DefaultConfig returns the production defaults.
func DefaultConfig() Config {
	return Config{
		FailAfter:      3,
		Cooldown:       30 * time.Second,
		MaxConcurrent:  8,
		Attempts:       3,
		Backoff:        100 * time.Millisecond,
		RequestTimeout: 30 * time.Second,
	}
}

func withDefaults(c Config) Config {
	d := DefaultConfig()
	if c.FailAfter <= 0 {
		c.FailAfter = d.FailAfter
	}
	if c.Cooldown <= 0 {
		c.Cooldown = d.Cooldown
	}
	if c.MaxConcurrent <= 0 {
		c.MaxConcurrent = d.MaxConcurrent
	}
	if c.Attempts <= 0 {
		c.Attempts = d.Attempts
	}
	if c.Backoff <= 0 {
		c.Backoff = d.Backoff
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = d.RequestTimeout
	}
	return c
}

type health struct {
	fails int
	until time.Time
}

// GatewayHealth is a read-only snapshot of one gateway's health for ops.
type GatewayHealth struct {
	URL          string
	Fails        int
	CoolingUntil time.Time
}

// errProbeBusy means the half-open probe for a gateway was already claimed by
// another caller; the attempt made no request and must not burn the probe.
var errProbeBusy = errors.New("half-open probe already in flight")

// Gateways is an ordered list of HTTP gateways with failover, health and a
// per-gateway concurrency cap. An empty list fails every call.
type Gateways struct {
	gws    []*Gateway
	cfg    Config
	sems   []chan struct{}
	mu     sync.Mutex
	health []health
	now    func() time.Time
}

// NewGateways builds the list. Zero Config fields take DefaultConfig values.
func NewGateways(gws []*Gateway, cfg Config) *Gateways {
	cfg = withDefaults(cfg)
	gws = slices.Clone(gws)
	sems := make([]chan struct{}, len(gws))
	for i := range sems {
		sems[i] = make(chan struct{}, cfg.MaxConcurrent)
	}
	return &Gateways{
		gws:    gws,
		cfg:    cfg,
		sems:   sems,
		health: make([]health, len(gws)),
		now:    time.Now,
	}
}

func (g *Gateways) Put(ctx context.Context, ch swarm.Chunk) error {
	if len(g.gws) == 0 {
		return fmt.Errorf("%w: no gateways configured", ErrUnavailable)
	}
	order := g.tryOrder()
	errs := make([]error, 0, g.cfg.Attempts)
	for attempt := 0; attempt < g.cfg.Attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		i := order[attempt%len(order)]
		err, _ := g.attemptPut(ctx, i, ch)
		if errors.Is(err, errProbeBusy) {
			continue
		}
		if err == nil {
			g.succeed(i)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// A permanent error is about the chunk or stamp, not the gateway.
		if errors.Is(err, ErrPermanent) || errors.Is(err, ErrNoStamp) {
			return err
		}
		if errors.Is(err, ErrUnavailable) {
			g.fail(i)
		}
		errs = append(errs, err)
		if attempt < g.cfg.Attempts-1 {
			if err := sleepCtx(ctx, g.cfg.Backoff); err != nil {
				return err
			}
		}
	}
	if len(errs) == 0 {
		return fmt.Errorf("%w: no gateway probe available", ErrUnavailable)
	}
	if len(errs) > 5 {
		errs = errs[len(errs)-5:]
	}
	return fmt.Errorf("%w: all %d attempts failed: %w", ErrUnavailable, g.cfg.Attempts, errors.Join(errs...))
}

func (g *Gateways) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	if len(g.gws) == 0 {
		return nil, fmt.Errorf("%w: no gateways configured", ErrUnavailable)
	}
	var sawFailure, sawOther bool
	notFound, tried := 0, 0
	var outcomes []string
	order := g.tryOrder()
	for _, i := range order {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ch, err, _ := g.attemptGet(ctx, i, a)
		if errors.Is(err, errProbeBusy) {
			continue
		}
		tried++
		if err == nil {
			g.succeed(i)
			return ch, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		switch {
		case errors.Is(err, storage.ErrNotFound):
			// The gateway answered; a 404 is not a health failure.
			g.succeed(i)
			notFound++
			outcomes = append(outcomes, fmt.Sprintf("gateway %d: not found", i))
		case errors.Is(err, ErrUnavailable), errors.Is(err, ErrPermanent):
			g.fail(i)
			sawFailure = true
			outcomes = append(outcomes, fmt.Sprintf("gateway %d: %v", i, err))
		default:
			sawOther = true
			outcomes = append(outcomes, fmt.Sprintf("gateway %d: %v", i, err))
		}
	}
	if sawFailure || sawOther || tried == 0 || notFound != tried {
		return nil, fmt.Errorf("%w: no gateway returned chunk %s (%s)", ErrUnavailable, a, strings.Join(outcomes, "; "))
	}
	return nil, storage.ErrNotFound
}

func (g *Gateways) Health() []GatewayHealth {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]GatewayHealth, len(g.gws))
	for i, gw := range g.gws {
		out[i] = GatewayHealth{URL: sanitizeURL(gw.URL()), Fails: g.health[i].fails, CoolingUntil: g.health[i].until}
	}
	return out
}

// tryOrder lists gateway indexes read-only: eligible ones (healthy, or cooldown
// expired) in order; when every gateway is cooling it returns them all in order
// so a call still makes a request (spec rule). Because the probe is claimed at
// attempt time, single-probe is guaranteed only while an eligible alternative
// exists.
func (g *Gateways) tryOrder() []int {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	order := make([]int, 0, len(g.gws))
	var cooling []int
	for i := range g.gws {
		if g.health[i].until.After(now) {
			cooling = append(cooling, i)
			continue
		}
		order = append(order, i)
	}
	if len(order) == 0 {
		return cooling
	}
	return order
}

// claim takes the single half-open probe for gateway i at attempt time. It
// returns a restore func that puts back the previous (expired) until value, so
// a request that ends without a health verdict does not burn the probe. proceed
// is false only when another caller already holds the probe and an eligible
// alternative exists; then the caller skips this gateway. When every gateway is
// cooling the request is sent regardless (spec rule).
func (g *Gateways) claim(i int) (restore func(), proceed bool) {
	noop := func() {}
	g.mu.Lock()
	defer g.mu.Unlock()
	h := &g.health[i]
	if h.fails < g.cfg.FailAfter {
		return noop, true
	}
	now := g.now()
	if h.until.After(now) {
		return noop, !g.eligibleAlternative(i, now)
	}
	prev := h.until
	h.until = now.Add(g.cfg.Cooldown)
	return func() {
		g.mu.Lock()
		g.health[i].until = prev
		g.mu.Unlock()
	}, true
}

// eligibleAlternative reports whether some gateway other than i is healthy or
// has an expired cooldown. Caller holds the lock.
func (g *Gateways) eligibleAlternative(i int, now time.Time) bool {
	for j := range g.gws {
		if j != i && !g.health[j].until.After(now) {
			return true
		}
	}
	return false
}

func (g *Gateways) succeed(i int) {
	g.mu.Lock()
	g.health[i] = health{}
	g.mu.Unlock()
}

func (g *Gateways) fail(i int) {
	g.mu.Lock()
	h := &g.health[i]
	h.fails++
	if h.fails >= g.cfg.FailAfter {
		h.until = g.now().Add(g.cfg.Cooldown)
	}
	g.mu.Unlock()
}

func (g *Gateways) attemptPut(ctx context.Context, i int, ch swarm.Chunk) (err error, verdict bool) {
	release, err := g.guard(ctx, i)
	if err != nil {
		return err, false
	}
	defer release()
	restore, proceed := g.claim(i)
	if !proceed {
		return errProbeBusy, false
	}
	defer func() {
		if !verdict {
			restore()
		}
	}()
	rctx, cancel := context.WithTimeout(ctx, g.cfg.RequestTimeout)
	defer cancel()
	err = g.timeoutErr(ctx, rctx, g.gws[i].Put(rctx, ch))
	// succeed() and fail() are the health verdicts; only those skip restore.
	verdict = err == nil || errors.Is(err, ErrUnavailable)
	return err, verdict
}

func (g *Gateways) attemptGet(ctx context.Context, i int, a swarm.Address) (ch swarm.Chunk, err error, verdict bool) {
	release, err := g.guard(ctx, i)
	if err != nil {
		return nil, err, false
	}
	defer release()
	restore, proceed := g.claim(i)
	if !proceed {
		return nil, errProbeBusy, false
	}
	defer func() {
		if !verdict {
			restore()
		}
	}()
	rctx, cancel := context.WithTimeout(ctx, g.cfg.RequestTimeout)
	defer cancel()
	ch, err = g.gws[i].Get(rctx, a)
	err = g.timeoutErr(ctx, rctx, err)
	verdict = err == nil || errors.Is(err, ErrUnavailable) ||
		errors.Is(err, ErrPermanent) || errors.Is(err, storage.ErrNotFound)
	return ch, err, verdict
}

// timeoutErr maps a per-request deadline onto ErrUnavailable when the caller's
// context is still live; a parent cancel or deadline stays a context error.
func (g *Gateways) timeoutErr(ctx, rctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() == nil && rctx.Err() != nil && errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: request timed out after %s: %w", ErrUnavailable, g.cfg.RequestTimeout, err)
	}
	return err
}

// guard holds one concurrency slot on gateway i for the duration of a single
// request and returns a release func; callers defer it so a panicking transport
// cannot leak the slot. It is released before any backoff sleep.
func (g *Gateways) guard(ctx context.Context, i int) (func(), error) {
	select {
	case g.sems[i] <- struct{}{}:
		return func() { <-g.sems[i] }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// sanitizeURL drops userinfo, query and fragment so diagnostics never leak
// credentials; an unparseable URL becomes a placeholder.
func sanitizeURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "invalid-url"
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	return u.Redacted()
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return ctx.Err()
	}
}
