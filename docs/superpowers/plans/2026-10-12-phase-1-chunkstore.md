# Phase 1: ChunkStore Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to
> implement this plan task by task. Steps use checkbox (`- [ ]`) syntax.

**Goal:** A `chunkstore` package: Bee's `storage.Putter` and `storage.Getter` backed by one or more
HTTP gateways, plus an in-memory store, a stamping decorator and a redundancy-aware read helper.

**Architecture:** `Store` is just `storage.Putter` + `storage.Getter`. The stamp rides on the chunk
(`ch.WithStamp`). An HTTP gateway client does `POST /chunks` and `GET /chunks/{addr}`; a `Gateways`
type orders several of them with health and failover. Everything else (splitter, joiner, feeds)
takes the two `storage` interfaces unchanged.

**Tech Stack:** Go, `github.com/ethersphere/bee/v2` v2.8.2 (`pkg/swarm`, `pkg/storage`, `pkg/cac`,
`pkg/soc`, `pkg/postage`), stdlib `net/http`, `httptest`.

**Spec:** `docs/superpowers/specs/2026-10-12-chunkstore-design.md`

## Global Constraints

- Every write sends `Swarm-Deferred-Upload: false` and the `Swarm-Postage-Stamp` header (hex of
  `Stamp.MarshalBinary()`, 113 bytes).
- CAC writes use `POST /chunks`; SOC (feed update) writes use `POST /soc/{owner}/{id}?sig=` with the
  wrapped chunk as body (`/chunks` misparses SOCs: see the chunkstore spec). Reads use
  `GET /chunks/{address}`. No `/bytes`, `/bzz` or `/feeds` calls.
- A missing chunk returns `storage.ErrNotFound` (`github.com/ethersphere/bee/v2/pkg/storage`).
- 400 and 402 are permanent. 5xx and transport errors retry on the next gateway, at most 3 attempts
  in total per call. A 500 that repeats on every attempt is returned as an error.
- A GET result is accepted only if `cac.Valid(ch) || soc.Valid(ch)`.
- Short comments only. No new dependency besides Bee's module.
- Plan code was written against Bee v2.8.2 source and is **not compiled**; the first step of each
  task that uses a Bee API checks the signature with `go doc` before relying on it.

## File Structure

```
internal/chunkstore/
  store.go          Store interface, ErrNoStamp, Stamper interface
  memory.go         in-memory Store
  stamping.go       NewStampingPutter decorator
  errors.go         ErrPermanent, ErrUnavailable helpers
  gateway.go        one HTTP gateway client (Put, Get)
  gateways.go       ordered list, health, retry
  join.go           helper: joiner over a Store, no-op putter
  *_test.go         one per file above
  integration_test.go   //go:build integration
```

---

### Task 1.1: Go 1.26 bump and Bee dependency

**Files:**
- Modify: `go.mod`, `go.sum`, `Dockerfile.controlplane:11`, `Dockerfile.registry:15`,
  `.github/dependabot.yml` (comment on the base image line only)
- Test: the full existing suite

**Interfaces:**
- Produces: a module that can import `github.com/ethersphere/bee/v2/pkg/...`

Bee's `go.mod` says `go 1.26`; this repo says `go 1.25.13`. Dry run earlier showed
`go get github.com/ethersphere/bee/v2@v2.8.2` builds `cac`, `soc`, `postage`, `feeds/sequence`,
`file/joiner` and `file/pipeline/builder`, and moves go-ethereum from v1.17.0 to v1.17.3.

- [ ] **Step 1: Baseline.** Run `go build ./... && go test ./internal/... ./cmd/... -count=1`.
  Expected: PASS (this is the reference).
- [ ] **Step 2: Add the module.**
  Run: `go get github.com/ethersphere/bee/v2@v2.8.2` (do NOT tidy yet: tidy drops Bee until a file
  imports it; tidy runs in step 4 after the test file exists).
  Expected: `go.mod` shows `go 1.26` (or higher) and go-ethereum v1.17.3.
- [ ] **Step 3: Pin a Go 1.26 image** in both Dockerfiles: replace `golang:1.25.13-alpine` with a PINNED
  `golang:1.26.x-alpine` tag (never the floating `1.26-alpine`; the repo pins exact patch versions).
  `docker manifest inspect` can hang here; check the tag on Docker Hub's tags API instead.
- [ ] **Step 4: Prove the import** with a throwaway test in `internal/chunkstore/deps_test.go`, then run `go mod tidy`:

```go
package chunkstore

import (
	"testing"

	_ "github.com/ethersphere/bee/v2/pkg/cac"
	_ "github.com/ethersphere/bee/v2/pkg/postage"
	_ "github.com/ethersphere/bee/v2/pkg/soc"
	_ "github.com/ethersphere/bee/v2/pkg/storage"
	_ "github.com/ethersphere/bee/v2/pkg/swarm"
)

func TestBeeDepsLink(t *testing.T) {}
```

- [ ] **Step 5: Full suite.** Run `go build ./... && go test ./internal/... ./cmd/... -count=1`.
  Expected: PASS, same as step 1. If a go-ethereum bump breaks something, fix only that.
- [ ] **Step 6: Docker build both images** (`DOCKER_CONTEXT=sakhali-linux docker compose -f
  compose.testnet.yaml --env-file $E build registry controlplane`). Expected: success. Needs user
  approval to run on pop-os.
- [ ] **Step 7: Commit** `chore: require Go 1.26 and Bee v2.8.2 for chunk libraries`. Delete
  `deps_test.go` once Task 1.2 imports the same packages.

---

### Task 1.2: Store, in-memory store, stamping decorator

**Files:**
- Create: `internal/chunkstore/store.go`, `memory.go`, `stamping.go`
- Test: `internal/chunkstore/memory_test.go`, `stamping_test.go`

**Interfaces:**
- Produces:
  - `type Store interface { storage.Putter; storage.Getter }`
  - `var ErrNoStamp = errors.New("chunkstore: chunk has no stamp")`
  - `type Stamper interface { Stamp(ctx context.Context, addr swarm.Address) (swarm.Stamp, error) }`
  - `func NewMemory() *Memory` (implements `Store`; also `Len() int`)
  - `func NewStampingPutter(next storage.Putter, s Stamper) storage.Putter`

- [ ] **Step 1: Write the failing tests** (`memory_test.go`):

```go
package chunkstore

import (
	"context"
	"errors"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/postage"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

func newStampedChunk(t *testing.T, payload string) swarm.Chunk {
	t.Helper()
	ch, err := cac.New([]byte(payload))
	if err != nil {
		t.Fatal(err)
	}
	st := postage.NewStamp(make([]byte, 32), make([]byte, 8), make([]byte, 8), make([]byte, 65))
	return ch.WithStamp(st)
}

func TestMemoryPutGet(t *testing.T) {
	m := NewMemory()
	ch := newStampedChunk(t, "hello")
	if err := m.Put(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
	got, err := m.Get(context.Background(), ch.Address())
	if err != nil || !got.Address().Equal(ch.Address()) {
		t.Fatalf("get: %v %v", got, err)
	}
}

func TestMemoryRejectsNilStamp(t *testing.T) {
	m := NewMemory()
	ch, _ := cac.New([]byte("x"))
	if err := m.Put(context.Background(), ch); !errors.Is(err, ErrNoStamp) {
		t.Fatalf("want ErrNoStamp, got %v", err)
	}
	if m.Len() != 0 {
		t.Fatal("nothing should be stored")
	}
}

func TestMemoryNotFound(t *testing.T) {
	_, err := NewMemory().Get(context.Background(), swarm.ZeroAddress)
	if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}
```

- [ ] **Step 2: Run to fail.** `go test ./internal/chunkstore -run Memory -v`. Expected: build
  failure, `NewMemory` undefined.
- [ ] **Step 3: Implement** `store.go`:

```go
package chunkstore

import (
	"context"
	"errors"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// Store is Bee's chunk put and get; the stamp travels on the chunk.
type Store interface {
	storage.Putter
	storage.Getter
}

var ErrNoStamp = errors.New("chunkstore: chunk has no stamp")

// Stamper issues a stamp for a chunk address (control plane client, Phase 2).
type Stamper interface {
	Stamp(ctx context.Context, addr swarm.Address) (swarm.Stamp, error)
}
```

`memory.go`:

```go
package chunkstore

import (
	"context"
	"sync"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

type Memory struct {
	mu sync.RWMutex
	m  map[string]swarm.Chunk
}

func NewMemory() *Memory { return &Memory{m: map[string]swarm.Chunk{}} }

func (s *Memory) Put(_ context.Context, ch swarm.Chunk) error {
	if ch.Stamp() == nil {
		return ErrNoStamp
	}
	s.mu.Lock()
	s.m[ch.Address().ByteString()] = ch
	s.mu.Unlock()
	return nil
}

func (s *Memory) Get(_ context.Context, a swarm.Address) (swarm.Chunk, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if ch, ok := s.m[a.ByteString()]; ok {
		return ch, nil
	}
	return nil, storage.ErrNotFound
}

func (s *Memory) Len() int { s.mu.RLock(); defer s.mu.RUnlock(); return len(s.m) }
```

`stamping.go`:

```go
package chunkstore

import (
	"context"
	"fmt"

	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

type stampingPutter struct {
	next storage.Putter
	s    Stamper
}

// NewStampingPutter stamps each chunk before handing it to next.
func NewStampingPutter(next storage.Putter, s Stamper) storage.Putter {
	return &stampingPutter{next: next, s: s}
}

func (p *stampingPutter) Put(ctx context.Context, ch swarm.Chunk) error {
	st, err := p.s.Stamp(ctx, ch.Address())
	if err != nil {
		return fmt.Errorf("stamp %s: %w", ch.Address(), err)
	}
	return p.next.Put(ctx, ch.WithStamp(st))
}
```

- [ ] **Step 4: Decorator test** (`stamping_test.go`): a fake `Stamper` returning a fixed stamp and a
  counter; assert the chunk reaching `NewMemory()` has `Stamp() != nil`, and that a stamper error
  surfaces wrapped and nothing is stored.
- [ ] **Step 5: Run.** `go test ./internal/chunkstore -v`. Expected: PASS.
- [ ] **Step 6: Commit** `feat(chunkstore): Store interface, memory store, stamping putter`.

---

### Task 1.3: HTTP gateway client

**Files:**
- Create: `internal/chunkstore/errors.go`, `gateway.go`
- Test: `internal/chunkstore/gateway_test.go`

**Interfaces:**
- Consumes: Task 1.2 `ErrNoStamp`.
- Produces:
  - `var ErrPermanent = errors.New("chunkstore: permanent gateway error")` and
    `var ErrUnavailable = errors.New("chunkstore: gateway unavailable")`
  - `type Gateway struct{ ... }`, `func NewGateway(baseURL string, hc *http.Client) *Gateway`
  - `(*Gateway).Put(ctx, ch swarm.Chunk) error`, `(*Gateway).Get(ctx, a swarm.Address)
    (swarm.Chunk, error)`, `(*Gateway).URL() string`

- [ ] **Step 1: Check Bee signatures.** `go doc github.com/ethersphere/bee/v2/pkg/soc Valid` and
  `go doc github.com/ethersphere/bee/v2/pkg/cac Valid`. Expected: both take a `swarm.Chunk`.
- [ ] **Step 2: Failing tests** (`gateway_test.go`) using `httptest.NewServer`. Cases, one test each:
  1. `Put` sends `POST /chunks`, header `Swarm-Postage-Stamp` equal to hex of
     `ch.Stamp().MarshalBinary()`, header `Swarm-Deferred-Upload: false`, body `ch.Data()`; server
     answers 201 -> nil.
  2. `Put` with a nil stamp returns `ErrNoStamp` and makes no request.
  3. 400 and 402 -> `errors.Is(err, ErrPermanent)`.
  4. 500 and 503 -> `errors.Is(err, ErrUnavailable)`.
  5. `Get` 200 with valid CAC bytes -> chunk equal; address verified.
  6. `Get` 200 with bytes that hash to a different address -> `ErrUnavailable`-class error (wrong
     data is treated as a failed gateway, not a permanent one).
  7. `Get` 404 -> `storage.ErrNotFound`.
  8. `Get` of an SOC: build one with `soc.New(id, wrapped).Sign(signer)`, serve `sch.Data()`, expect
     `soc.Valid` accepted.
- [ ] **Step 3: Run to fail** (`NewGateway` undefined).
- [ ] **Step 4: Implement** `errors.go` and `gateway.go`:

```go
package chunkstore

import "errors"

var (
	ErrPermanent   = errors.New("chunkstore: permanent gateway error")
	ErrUnavailable = errors.New("chunkstore: gateway unavailable")
)
```

```go
package chunkstore

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/ethersphere/bee/v2/pkg/cac"
	"github.com/ethersphere/bee/v2/pkg/soc"
	"github.com/ethersphere/bee/v2/pkg/storage"
	"github.com/ethersphere/bee/v2/pkg/swarm"
)

const maxChunkResp = swarm.SocMaxChunkSize + 1

type Gateway struct {
	base string
	hc   *http.Client
}

func NewGateway(baseURL string, hc *http.Client) *Gateway {
	if hc == nil {
		hc = http.DefaultClient
	}
	return &Gateway{base: strings.TrimRight(baseURL, "/"), hc: hc}
}

func (g *Gateway) URL() string { return g.base }

func (g *Gateway) Put(ctx context.Context, ch swarm.Chunk) error {
	if ch.Stamp() == nil {
		return ErrNoStamp
	}
	sb, err := ch.Stamp().MarshalBinary()
	if err != nil {
		return fmt.Errorf("marshal stamp: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.base+"/chunks", bytes.NewReader(ch.Data()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Swarm-Postage-Stamp", hex.EncodeToString(sb))
	req.Header.Set("Swarm-Deferred-Upload", "false")
	resp, err := g.hc.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return classify(resp.StatusCode, body, http.StatusCreated)
}

func (g *Gateway) Get(ctx context.Context, a swarm.Address) (swarm.Chunk, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, g.base+"/chunks/"+a.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := g.hc.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, storage.ErrNotFound
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, classify(resp.StatusCode, body, http.StatusOK)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxChunkResp))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	ch := swarm.NewChunk(a, data)
	if !cac.Valid(ch) && !soc.Valid(ch) {
		return nil, fmt.Errorf("%w: content does not match address %s", ErrUnavailable, a)
	}
	return ch, nil
}

func classify(code int, body []byte, ok int) error {
	switch {
	case code == ok:
		return nil
	case code == http.StatusBadRequest || code == http.StatusPaymentRequired:
		return fmt.Errorf("%w: %d %s", ErrPermanent, code, strings.TrimSpace(string(body)))
	default:
		return fmt.Errorf("%w: %d %s", ErrUnavailable, code, strings.TrimSpace(string(body)))
	}
}
```

- [ ] **Step 5: Run.** `go test ./internal/chunkstore -run Gateway -v`. Expected: PASS.
- [ ] **Step 6: Commit** `feat(chunkstore): HTTP gateway client for chunk put and get`.

---

### Task 1.4: Gateway list with health, failover and limits

**Files:**
- Create: `internal/chunkstore/gateways.go`
- Test: `internal/chunkstore/gateways_test.go`

**Interfaces:**
- Consumes: Task 1.3 `Gateway`, `ErrPermanent`, `ErrUnavailable`.
- Produces:
  - `type Config struct { FailAfter int; Cooldown time.Duration; MaxConcurrent int; Attempts int;
    Backoff time.Duration }` with `DefaultConfig()` (FailAfter 3, Cooldown 30s, MaxConcurrent 8,
    Attempts 3, Backoff 100ms)
  - `func NewGateways(gws []*Gateway, cfg Config) *Gateways` implementing `Store`
  - `now` is an unexported `func() time.Time` field so tests control the cooldown

Rules (from the spec):
- Put: try healthy gateways in order. `ErrPermanent` returns at once. `ErrUnavailable` marks a
  failure and tries the next gateway, up to `Attempts` tries in total.
- Get: try gateways in order; the first 200 wins. `storage.ErrNotFound` on one tries the rest, and
  only returns not found if all said so (or all unhealthy ones were skipped and the healthy ones
  said not found). Wrong-content and transport errors count as failures for health.
- A gateway with `FailAfter` consecutive failures is skipped until `Cooldown` passes, then probed
  by the next call. A success resets its count. If every gateway is cooling down, try them anyway
  in order rather than failing without a request.
- A buffered channel of size `MaxConcurrent` limits in-flight requests across the whole list.

- [ ] **Step 1: Failing tests**, with `httptest` servers and a fake clock:
  1. Put goes to the first gateway; the second sees no request.
  2. First returns 503 -> second gets the chunk; first's failure count is 1.
  3. Three 503s mark the first unhealthy; the next call skips it without a request; after the fake
     clock passes `Cooldown`, it is probed again; a success restores it.
  4. 402 from the first returns `ErrPermanent` and does not try the second.
  5. Get: 404 from the first and 200 from the second returns the chunk.
  6. Get: 404 from all returns `storage.ErrNotFound`.
  7. Get: first returns wrong content, second correct -> chunk, and first counts a failure.
  8. All gateways cooling down still makes a request.
  9. `MaxConcurrent: 2` with 10 parallel Gets never has more than 2 in flight (atomic counter on
     the server).
  10. A 500 on every attempt returns an error after exactly `Attempts` requests in total.
- [ ] **Step 2: Run to fail.**
- [ ] **Step 3: Implement** with a mutex-protected `[]health{fails int; until time.Time}`, a
  `sem chan struct{}`, and two private methods `tryOrder()` (returns indexes: healthy first in
  order, then cooling ones) and `record(i int, err error)`. Keep each method under about 40 lines.
- [ ] **Step 4: Run with the race detector.** `go test ./internal/chunkstore -race -count=1`.
  Expected: PASS.
- [ ] **Step 5: Commit** `feat(chunkstore): ordered gateway list with health, failover and limits`.

---

### Task 1.5: Read path helpers (joiner, redundancy, no-op putter)

**Files:**
- Create: `internal/chunkstore/join.go`
- Test: `internal/chunkstore/join_test.go`

**Interfaces:**
- Consumes: `Store`, `NewMemory`, `NewStampingPutter`, `Stamper`.
- Produces:
  - `type NoopPutter struct{}` with `Put(context.Context, swarm.Chunk) error { return nil }`
  - `func Join(ctx context.Context, g storage.Getter, root swarm.Address) (io.ReadCloser, int64, error)`
    (size from the span; uses Bee's joiner with `NoopPutter` and `redundancy.DefaultLevel`)
  - `func Split(ctx context.Context, p storage.Putter, data io.Reader, level redundancy.Level)
    (swarm.Address, error)` (Bee pipeline builder, unencrypted)

- [ ] **Step 1: Check signatures.** `go doc github.com/ethersphere/bee/v2/pkg/file/joiner New`,
  `go doc github.com/ethersphere/bee/v2/pkg/file/pipeline/builder NewPipelineBuilder`,
  `go doc github.com/ethersphere/bee/v2/pkg/file/redundancy Level`, and how a pipeline is driven
  (`go doc github.com/ethersphere/bee/v2/pkg/file/pipeline Interface`; the existing helper
  `builder.NewPipelineBuilder` is used with `file.SplitWriteAll` in Bee's api package, so confirm
  its home with `grep -rn "func SplitWriteAll" ~/dev/bee/pkg`).
- [ ] **Step 2: Failing test:** split 3 MB of random bytes through `NewStampingPutter(memory,
  fakeStamper)` at `redundancy.NONE`, then `Join` over the same memory store and compare bytes.
  Also assert every stored chunk has a stamp. A second test splits at `redundancy.MEDIUM`, deletes
  one data chunk from the memory store (add an unexported `delete` helper used only in tests),
  joins, and expects the bytes back through Bee's redundancy getter. If this second test fails
  because the joiner needs a different `rLevel` or strategy on the read side, record the exact
  `Level` and `getter.Config` that makes it pass in a code comment; do not weaken the test.
- [ ] **Step 3: Run to fail.**
- [ ] **Step 4: Implement** the three items over Bee's packages. `Join` wraps the joiner's
  `ReadCloser`; do not buffer the whole file.
- [ ] **Step 5: Run.** `go test ./internal/chunkstore -race -count=1`. Expected: PASS.
- [ ] **Step 6: Commit** `feat(chunkstore): split and join helpers over Store with redundancy reads`.

---

### Task 1.6: Integration test and configuration

**Files:**
- Create: `internal/chunkstore/integration_test.go` (`//go:build integration`),
  `internal/chunkstore/config.go`
- Modify: `.env.example`, `docs/compatibility.md` (one line on the env var)

**Interfaces:**
- Produces: `func ParseGateways(csv string) ([]*Gateway, error)` (comma separated, trims space,
  requires `http` or `https`, rejects empty) and the env name `CHUNKSTORE_GATEWAYS`.

- [ ] **Step 1: Failing test** for `ParseGateways`: empty, one URL, two with spaces, a non-HTTP
  scheme, a duplicate.
- [ ] **Step 2: Implement** `config.go`.
- [ ] **Step 3: Integration test** `TestGatewayRoundTrip` (build tag `integration`): reads
  `CHUNKSTORE_GATEWAYS`, `STAMP_BATCH_ID` and `STAMP_OWNER_KEY_FILE` from the environment, skips if
  any is missing, then signs 3 stamps with Bee's `postage` package (build `postage.NewStamper`
  with an in-memory `storage.Store` and a `postage.NewStampIssuer`; check the exact constructors
  with `go doc` first), puts 3 random CACs and 1 SOC through `Gateways`, and gets them back.
  Logs verbatim status text on failure. Run only with user approval, since it needs a funded
  immutable batch owned by `STAMP_OWNER_KEY_FILE`:
  `go test -tags integration ./internal/chunkstore -run GatewayRoundTrip -v`
- [ ] **Step 4: Run the unit tests and vet:** `go vet ./internal/chunkstore &&
  go test ./internal/chunkstore -race -count=1`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(chunkstore): gateway config parsing and integration test`.

---

## Phase 1 exit criteria

- `go test ./internal/... ./cmd/... -race -count=1` passes with the Go 1.26 toolchain.
- Docker images build on a Go 1.26 base.
- Nothing outside `internal/chunkstore` imports it yet; wiring into the registry and control plane
  belongs to Phases 2 and 3.
- The integration test is written. Its first real run (needs a funded batch and approval) is the
  acceptance check for the assumed gateway behaviour and is recorded in the Phase 6 release notes.
