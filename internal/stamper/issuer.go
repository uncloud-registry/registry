package stamper

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethersphere/bee/v2/pkg/swarm"
)

// MaxItemsPerRequest bounds one Reserve call; the client pages.
const MaxItemsPerRequest = 2048

var (
	ErrBucketFull   = errors.New("stamper: bucket full")
	ErrBatchUnknown = errors.New("stamper: batch unknown")
	ErrBatchExpired = errors.New("stamper: batch expired")
	ErrTooManyItems = errors.New("stamper: too many items")
	ErrIDConflict   = errors.New("stamper: id already reserved with a different address")
	// ErrBusyTimeout is returned after a busy/locked attempt when the soft
	// MaxWait budget is already spent at the between-attempts check. MaxWait is
	// soft (see Options.MaxWait), so it does not bound a single blocked BEGIN;
	// the call may return later than MaxWait by up to one connection
	// busy_timeout plus one backoff.
	ErrBusyTimeout = errors.New("stamper: write lock wait timed out")
	// ErrSnapshotBehind is returned when a reservation would grow the
	// unsnapshotted tail (rows with seq above the batch's snapshot_seq) past
	// Options.MaxTail. The transaction rolls back, so no row is inserted; a
	// snapshot must catch up first.
	ErrSnapshotBehind = errors.New("stamper: unsnapshotted tail exceeds the bound")
	// ErrRestoreRequired is returned when a batch has no rows and no floors but
	// the sink already holds a snapshot head for it. The database lost the
	// reservations the head names (a wiped DB, or a restore that failed before
	// commit), so handing out slot indexes from zero would reuse slots the lost
	// data used and a later snapshot would publish a new root over the old
	// chain, orphaning it. The batch must be restored before it can be reserved.
	ErrRestoreRequired = errors.New("stamper: batch is empty but a snapshot head exists: restore required")
)

// HeadReader reads the snapshot head a sink holds for a batch. SegmentSink
// satisfies it. Production wiring MUST set Options.Heads to the sink the
// Snapshotter writes to; a nil Heads disables the empty-batch restore guard.
type HeadReader interface {
	ReadHead(ctx context.Context, batchID [32]byte) (swarm.Address, bool, error)
}

// Item is one reservation request: the bucket comes from Addr, the dedupe key
// from ID. A CAC has ID == Addr.
type Item struct{ Addr, ID [32]byte }

// Reservation is the slot handed out for one Item. Index is the within-bucket
// counter. Reused means an existing (batch, ID) reservation was returned and no
// new row was written; Seq is then zero.
type Reservation struct {
	Addr, ID      [32]byte
	Bucket, Index uint32
	Seq           int64
	Reused        bool
}

// Options tunes a Service. Now defaults to time.Now, IdleEvict to 10 minutes,
// KeepWarm to 24 hours and MaxWait to 30 seconds.
type Options struct {
	Now       func() time.Time
	IdleEvict time.Duration
	// KeepWarm protects a recently used batch from idle eviction: a batch that
	// Prewarm loaded or that committed a successful reserve is never evicted by
	// idleness until KeepWarm has passed. It defaults to 24 hours (a warming
	// batch must survive a quiet period, or the cold-load stall returns). A
	// NEGATIVE value disables the protection and restores the plain IdleEvict
	// behaviour; the zero value selects the 24-hour default.
	KeepWarm time.Duration
	// MaxWait is a SOFT retry budget, checked only between attempts, not a hard
	// wall-clock bound. A single BEGIN IMMEDIATE may block for the connection's
	// busy_timeout before the loop can check MaxWait, and modernc does not
	// interrupt that wait on ctx cancellation, so lock acquisition can overshoot
	// MaxWait by about one connection busy_timeout plus one backoff. That figure
	// covers the retry loop only: waits for the per-batch mutex and WriteGate,
	// and the uncancellable body (cold-state load plus inserts), come on top. A
	// context deadline is checked before each attempt, right after BEGIN and
	// right before COMMIT; a COMMIT that succeeds after the deadline returns
	// success. Spending the budget returns ErrBusyTimeout.
	MaxWait time.Duration
	// WriteGate, when non-nil, is held for the whole transaction attempt loop so
	// callers (e.g. the HTTP wiring) can serialise this writer with other
	// writers through one shared gate.
	WriteGate sync.Locker
	// Keys yields the signer used to sign stamps for a registry. A nil Keys
	// makes StampMany fail with "no key source"; Reserve does not use it.
	Keys KeySource
	// Heads reads the snapshot head a batch's sink holds. Production wiring MUST
	// set it (to the same sink the Snapshotter publishes to): a nil Heads
	// disables the empty-batch restore guard, so a batch whose database was
	// wiped while its sink head survived could be reserved into again. Reserve
	// does not use Keys; SnapshotBatch reads the sink directly.
	Heads HeadReader
	// MaxTail bounds the unsnapshotted tail, the rows a batch holds above its
	// snapshot_seq. Zero (the default) is unlimited. When a Reserve would push
	// the tail past MaxTail it fails with ErrSnapshotBehind, inserts nothing
	// and leaves the batch's cached state reset (reloaded from the DB), so a
	// snapshot has to catch up before more new rows can be reserved. A call
	// that only reuses existing rows is never refused. The bound is what makes
	// a restore margin's guarantee hold. The check is on the resulting tail, so
	// the committed tail never exceeds MaxTail (a request larger than the
	// remaining allowance is refused whole): size the restore margin for MaxTail
	// with MarginForTail, and set MaxTail at least MaxItemsPerRequest or a
	// full-size request can never be accepted.
	MaxTail uint64
}

// headReader returns the guard's head reader, or nil when none is set.
func (s *Service) headReader() HeadReader {
	if p := s.heads.Load(); p != nil {
		return *p
	}
	return nil
}

// adoptHeadReader installs hr as the guard's head reader only if none is set
// yet (compare-and-swap, safe against concurrent Reserve). It never replaces an
// explicit Options.Heads or an earlier adoption.
func (s *Service) adoptHeadReader(hr HeadReader) {
	s.heads.CompareAndSwap(nil, &hr)
}

// slot is one in-memory reservation: bucket, within-bucket counter and the
// original address. The address is kept so a reused ID can only be honoured for
// the exact same address (+32 bytes per cached entry).
type slot struct {
	bucket, idx uint32
	addr        [32]byte
}

// batchState is the lazily built in-memory index for one batch. Its mutex is
// the per-batch single-writer lock, held across a whole Reserve call.
type batchState struct {
	mu      sync.Mutex
	loaded  bool
	counts  []uint32 // counts[b] = max(idx)+1 for bucket b
	byID    map[[32]byte]slot
	lastSeq int64
	// lastFloorEpoch is the highest stamp_floors epoch folded into counts. The
	// stale probe compares it too, so a floor appended behind the service's
	// back forces a reload even when max(seq) is unchanged.
	lastFloorEpoch int64
	lastUse        time.Time
	// warmUntil is the instant before which idle eviction must leave this state
	// resident. It is set by Prewarm for every batch it loads and, after a
	// SUCCESSFUL reserve commit only, to now+KeepWarm (a negative KeepWarm
	// yields a past instant and so disables the protection).
	warmUntil time.Time
}

// reset drops the cached derivation; the next Reserve rebuilds it from the DB.
// The mutex object is kept so the single-writer lock identity is stable.
func (b *batchState) reset() {
	b.loaded = false
	b.counts = nil
	b.byID = nil
	b.lastSeq = 0
	b.lastFloorEpoch = 0
}

// Service owns the reservation core for a set of batches over one *sql.DB.
type Service struct {
	db        *sql.DB
	now       func() time.Time
	idleEvict time.Duration
	keepWarm  time.Duration
	maxWait   time.Duration
	maxTail   uint64
	writeGate sync.Locker

	mu     sync.Mutex
	states map[[32]byte]*batchState

	// loads counts how many times ensureLoaded actually ran deriveState (a cold
	// or stale reload). It is unexported and only read for tests.
	loads atomic.Int64

	// snapMu guards snapBatches, the per-batch snapshot locks shared by every
	// Snapshotter built on this Service.
	snapMu      sync.Mutex
	snapBatches map[[32]byte]*snapshotBatch

	// keys is the signer source for StampMany (never used by Reserve).
	keys KeySource
	// heads is the snapshot-head reader for the empty-batch restore guard
	// (never used when nil).
	heads atomic.Pointer[HeadReader]
	// tsMu guards lastTS and clockLoaded: lastTS is the process-wide monotonic
	// nanosecond timestamp, and clockLoaded reports whether lastTS has been
	// seeded from the persisted high-water mark (stamp_clock).
	tsMu        sync.Mutex
	lastTS      int64
	clockLoaded bool

	// commitHook is TEST-ONLY: it runs immediately before COMMIT and, if it
	// returns an error, forces the commit to fail (nothing is durable). A
	// busy-classified error retries the whole closure. Production never sets it.
	commitHook func(c *sql.Conn) error
	// afterCommitHook is TEST-ONLY: it runs immediately AFTER a real COMMIT and
	// lets a test report an error even though the rows are durable, modelling a
	// commit whose outcome is unknown to the client. Production never sets it.
	afterCommitHook func(c *sql.Conn) error
	// reserveHook is TEST-ONLY: it runs at the start of the transaction closure.
	// Production never sets it.
	reserveHook func()
	// beforeTimestampHook is TEST-ONLY: with wantTS it runs AFTER the commit and
	// the fold but BEFORE the per-reservation timestamps are taken, while the
	// per-batch mutex (and WriteGate, if any) are still held. Production never
	// sets it.
	beforeTimestampHook func()
	// foldHook is TEST-ONLY: it runs at the start of the post-commit fold, after
	// COMMIT has made the rows durable, so a test can panic there. Production
	// never sets it.
	foldHook func()
	// commitExec is TEST-ONLY: when set it replaces the real COMMIT ExecContext,
	// so a test can exercise tx.go's commit-error branch directly (a busy error
	// returns without committing, then the retry may delegate to the real
	// commit). Production never sets it.
	commitExec func(ctx context.Context, c *sql.Conn) error
	// prewarmHook is TEST-ONLY: Prewarm calls it immediately before loading a
	// batch's state, while that batch's mutex is held, and runs the returned
	// callback (when non-nil) after the load. A test uses it to cancel a context
	// mid-load or to count how many loads overlap. Production never sets it.
	prewarmHook func() func()

	// clockLoadHook is TEST-ONLY: when set, loadClock returns its error instead
	// of reading the persisted mark. Production never sets it.
	clockLoadHook func() error
}

// NewService builds a reservation Service. Run exactly ONE Service per
// database: the timestamp high-water mark is read once per Service, so a second
// live Service on the same database can issue a timestamp at or below one the
// first already returned. Idle batches are evicted lazily by a
// sweep at the start of Reserve; there is no background goroutine.
func NewService(db *sql.DB, opts Options) *Service {
	s := &Service{
		db:        db,
		now:       opts.Now,
		idleEvict: opts.IdleEvict,
		keepWarm:  opts.KeepWarm,
		maxWait:   opts.MaxWait,
		maxTail:   opts.MaxTail,
		writeGate: opts.WriteGate,
		keys:      opts.Keys,
		states:    map[[32]byte]*batchState{},
	}
	if opts.Heads != nil {
		hr := opts.Heads
		s.heads.Store(&hr)
	}
	if s.now == nil {
		s.now = time.Now
	}
	if s.idleEvict <= 0 {
		s.idleEvict = 10 * time.Minute
	}
	if s.keepWarm == 0 {
		s.keepWarm = 24 * time.Hour
	}
	if s.maxWait <= 0 {
		s.maxWait = 30 * time.Second
	}
	return s
}

// PrewarmResult reports what a Prewarm call did. Batches and Rows count the
// batches successfully loaded and the reservation rows they cover; Failed
// counts batches whose load failed (their errors are joined into the returned
// error); Duration is the wall-clock time the call took.
type PrewarmResult struct {
	Batches  int
	Rows     int
	Failed   int
	Duration time.Duration
}

// Prewarm eagerly loads the in-memory state for every batch whose expires_at is
// NULL or still in the future, so the first Reserve on a batch never pays the
// cold-load cost inside the shared write gate. Batches are loaded ONE AT A TIME
// on a plain connection (a load is a read: no write gate and no writeTx), with
// the per-batch mutex held as for a reserve. A failure on one batch is recorded
// and joined with the others; it does not stop the rest. Context cancellation
// stops immediately with ctx.Err(). Prewarm never runs the restore guard and
// never touches the sink. A load it performs also sets the batch's warmUntil, so
// a prewarmed batch is not idle-evicted before KeepWarm passes.
func (s *Service) Prewarm(ctx context.Context) (PrewarmResult, error) {
	start := time.Now()
	var res PrewarmResult
	if err := ctx.Err(); err != nil {
		return res, err
	}
	batches, bad, err := s.listWarmBatches(ctx, s.now())
	if err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return res, cerr
		}
		return res, err
	}

	// Rows that cannot even be listed (bad id, unparsable expiry) are failures of
	// that batch, not of the whole call: the rest still warm.
	errs := append([]error(nil), bad...)
	res.Failed += len(bad)
	for _, b := range batches {
		if err := ctx.Err(); err != nil {
			res.Duration = time.Since(start)
			return res, err
		}
		rows, err := s.prewarmOne(ctx, b)
		if err != nil {
			if cerr := ctx.Err(); cerr != nil {
				res.Duration = time.Since(start)
				return res, cerr
			}
			res.Failed++
			errs = append(errs, fmt.Errorf("stamper: prewarm: batch %x: %w", b.ID, err))
			continue
		}
		res.Batches++
		res.Rows += rows
	}
	res.Duration = time.Since(start)
	// A cancellation that arrived while the last load ran is still reported: the
	// driver may finish a short query after its context is cancelled, so the
	// load itself cannot be relied on to surface it. The cached state is valid
	// either way (it is assigned only after a complete load).
	if err := ctx.Err(); err != nil {
		return res, err
	}
	return res, errors.Join(errs...)
}

// listWarmBatches returns every batch that is not expired as of now, ordered by
// batch id for determinism. An unparsable expires_at is a hard error, like
// readBatch treats it.
func (s *Service) listWarmBatches(ctx context.Context, now time.Time) ([]Batch, []error, error) {
	rows, err := s.db.QueryContext(ctx,
		`select batch_id, depth, bucket_depth, expires_at from stamp_batches order by batch_id`)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var out []Batch
	var bad []error
	for rows.Next() {
		var raw []byte
		var depth, bucketDepth int
		var expires sql.NullString
		if err := rows.Scan(&raw, &depth, &bucketDepth, &expires); err != nil {
			return nil, nil, err
		}
		if len(raw) != 32 {
			bad = append(bad, fmt.Errorf("stamper: prewarm: stored batch_id has length %d, want 32", len(raw)))
			continue
		}
		var id [32]byte
		copy(id[:], raw)
		b := Batch{ID: id, Depth: uint8(depth), BucketDepth: uint8(bucketDepth), Immutable: true}
		if expires.Valid {
			exp, perr := time.Parse(time.RFC3339, expires.String)
			if perr != nil {
				bad = append(bad, fmt.Errorf("stamper: prewarm: batch %x: unparsable expires_at %q: %w", id, expires.String, perr))
				continue
			}
			if !exp.After(now) {
				continue // expired: skip, do not warm
			}
			b.ExpiresAt = &exp
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	return out, bad, nil
}

// prewarmOne loads one batch's state and returns its cached row count. The
// per-batch mutex is held across the load, so a concurrent Reserve on the same
// batch blocks rather than observing a half-built state.
func (s *Service) prewarmOne(ctx context.Context, b Batch) (int, error) {
	now := s.now()
	st := s.acquire(b.ID, now)
	defer st.mu.Unlock()

	c, err := s.db.Conn(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = c.Close() }()

	var after func()
	if s.prewarmHook != nil {
		after = s.prewarmHook()
	}
	err = s.ensureLoaded(ctx, c, st, b)
	if after != nil {
		after()
	}
	if err != nil {
		return 0, err
	}
	st.warmUntil = now.Add(s.keepWarm)
	return len(st.byID), nil
}

// loadCount reports how many cold/stale state reloads have run. Test-only.
func (s *Service) loadCount() int { return int(s.loads.Load()) }

// snapshotBatchFor returns the per-batch snapshot state, creating it on first
// use. Entries are never removed, so callers may wait on its mutex without
// holding snapMu.
func (s *Service) snapshotBatchFor(batchID [32]byte) *snapshotBatch {
	s.snapMu.Lock()
	defer s.snapMu.Unlock()
	if s.snapBatches == nil {
		s.snapBatches = map[[32]byte]*snapshotBatch{}
	}
	sb := s.snapBatches[batchID]
	if sb == nil {
		sb = &snapshotBatch{}
		s.snapBatches[batchID] = sb
	}
	return sb
}

// toBucket returns the collision bucket for addr, matching Bee's stampissuer.
func toBucket(bucketDepth uint8, addr [32]byte) uint32 {
	return binary.BigEndian.Uint32(addr[:4]) >> (32 - bucketDepth)
}

// Reserve commits reservations for items, in order, in one transaction. It is
// all-or-nothing: any error leaves no rows and no in-memory change. It does not
// allocate timestamps; StampMany uses reserveStamped for that.
func (s *Service) Reserve(ctx context.Context, batchID [32]byte, items []Item) ([]Reservation, error) {
	res, _, err := s.reserveCore(ctx, batchID, items, false)
	return res, err
}

// reserveStamped is Reserve plus one strictly increasing nanosecond timestamp
// per reservation, allocated while the per-batch mutex (and WriteGate) are still
// held and only after a successful commit. A later call on the same batch (a
// reuse) therefore always observes a larger timestamp, so its re-stamp is never
// rejected as older by Bee's reserve (prev >= curr).
func (s *Service) reserveStamped(ctx context.Context, batchID [32]byte, items []Item) ([]Reservation, []int64, error) {
	return s.reserveCore(ctx, batchID, items, true)
}

// reserveCore is the one transaction path shared by Reserve and reserveStamped.
// With wantTS it takes timestamps under the batch mutex after the commit.
func (s *Service) reserveCore(ctx context.Context, batchID [32]byte, items []Item, wantTS bool) ([]Reservation, []int64, error) {
	if len(items) > MaxItemsPerRequest {
		return nil, nil, ErrTooManyItems
	}
	if len(items) == 0 {
		return []Reservation{}, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	now := s.now()
	s.sweepIdle(now)
	st := s.acquire(batchID, now)
	defer st.mu.Unlock()
	// A panic must not leave a half-derived batch cached; drop it while the
	// batch mutex is still held, then re-raise.
	defer func() {
		if r := recover(); r != nil {
			st.reset()
			panic(r)
		}
	}()

	// Restore guard: a batch whose database is empty but whose sink already
	// holds a snapshot head must be restored first. Reserving into it would
	// hand out slot indexes from zero again, reusing slots the lost data used,
	// and the next snapshot would publish a new root over the old chain. The
	// check runs before the WriteGate and never calls the sink while the gate
	// is held. It is skipped once the cached state proves the batch non-empty
	// (loaded with a positive max seq), so a busy batch costs one count query
	// only on its first reservation.
	heads := s.headReader()
	if heads != nil && (!st.loaded || st.lastSeq == 0) {
		var resident int64
		if err := s.db.QueryRowContext(ctx,
			`select (select count(*) from stamp_items where batch_id = ?) + (select count(*) from stamp_floors where batch_id = ?)`,
			batchID[:], batchID[:]).Scan(&resident); err != nil {
			return nil, nil, fmt.Errorf("stamper: reserve guard: batch %x: %w", batchID, err)
		}
		if resident == 0 {
			_, ok, err := heads.ReadHead(ctx, batchID)
			if err != nil {
				// Fail closed: an unreadable head is treated as one that may
				// exist, so an empty batch is never reserved into blindly.
				return nil, nil, fmt.Errorf("stamper: reserve guard: batch %x: %w", batchID, err)
			}
			if ok {
				return nil, nil, fmt.Errorf("%w: batch %x", ErrRestoreRequired, batchID)
			}
		}
	}

	if s.writeGate != nil {
		s.writeGate.Lock()
		defer s.writeGate.Unlock()
	}

	var out []Reservation
	err := s.writeTx(ctx, func(ctx context.Context, c *sql.Conn) (func(), error) {
		if s.reserveHook != nil {
			s.reserveHook()
		}
		// Sample the clock inside the attempt, right before reading the batch
		// row, so a wait on the batch mutex or a retry cannot serve a batch
		// that expired in the meantime.
		batch, err := readBatch(ctx, c, batchID, s.now())
		if err != nil {
			return nil, err
		}
		if err := s.ensureLoaded(ctx, c, st, batch); err != nil {
			return nil, err
		}
		res, fold, err := st.reserve(ctx, c, batch, items)
		if err != nil {
			return nil, err
		}
		// Tail bound: the unsnapshotted tail is the largest seq this call wrote
		// minus the batch's snapshot_seq, read here in the same transaction so a
		// concurrent snapshot that just committed is observed. A failure rolls
		// the transaction back, so no row is inserted and the cached state is
		// reset by the existing failure path. A pure-reuse call writes nothing
		// and is never refused.
		if s.maxTail > 0 {
			var maxNew, snapSeq int64
			anyNew := false
			for i := range res {
				if !res[i].Reused {
					anyNew = true
					if res[i].Seq > maxNew {
						maxNew = res[i].Seq
					}
				}
			}
			if anyNew {
				if err := c.QueryRowContext(ctx,
					`select snapshot_seq from stamp_batches where batch_id = ?`, batchID[:]).Scan(&snapSeq); err != nil {
					return nil, err
				}
				if maxNew > snapSeq && uint64(maxNew-snapSeq) > s.maxTail {
					return nil, fmt.Errorf("%w: batch %x: tail %d exceeds max %d",
						ErrSnapshotBehind, batchID, maxNew-snapSeq, s.maxTail)
				}
			}
		}
		out = res
		return func() {
			if s.foldHook != nil {
				s.foldHook()
			}
			fold()
			// A successful commit counts as "stamped recently": extend the
			// keep-warm window. A failed or refused reserve never reaches this
			// callback, so it does not extend the window.
			st.warmUntil = s.now().Add(s.keepWarm)
		}, nil
	})
	if err != nil {
		// Any failure (including an ambiguous commit) drops the cached state;
		// a reload from the DB resolves whatever actually happened.
		st.reset()
		return nil, nil, err
	}

	if !wantTS {
		return out, nil, nil
	}

	// Timestamps are taken under the per-batch mutex and the WriteGate AFTER the
	// commit: a later call on the same batch blocks here, so it cannot take a
	// smaller timestamp than one already handed out. A failure here leaves the
	// just-committed rows burned and resets the cache, like the other
	// post-commit failure paths; timestamps are only returned on success.
	if s.beforeTimestampHook != nil {
		s.beforeTimestampHook()
	}
	timestamps := make([]int64, len(out))
	for i := range out {
		ts, err := s.nextTS(ctx)
		if err != nil {
			st.reset()
			return nil, nil, err
		}
		timestamps[i] = ts
	}

	// Persist the high-water mark BEFORE any stamp is returned: one write per
	// request (the largest timestamp just assigned, never one per item), inside
	// the WriteGate and the per-batch mutex, so the persisted mark can never
	// regress below a timestamp already handed out. A failure resets the cache
	// and returns the error and NO timestamps; the just-committed rows stay
	// burned and a retry reuses the same indexes.
	maxTS := timestamps[0]
	for _, ts := range timestamps[1:] {
		if ts > maxTS {
			maxTS = ts
		}
	}
	if err := s.persistClock(ctx, maxTS); err != nil {
		st.reset()
		return nil, nil, err
	}
	return out, timestamps, nil
}

// persistClock raises the persisted timestamp high-water mark to highWater, the
// largest timestamp just assigned. It is called with the WriteGate and the
// per-batch mutex already held (by reserveCore), so it is serialised with the
// reservation commit and with every other Service stamped through the same
// gate. The single-row stamp_clock table is created by the first call. Because
// the schema's BEFORE INSERT guard aborts any insert while the row exists (it
// closes the INSERT OR REPLACE hole), the upsert is issued as an
// insert-only-when-absent followed by a conditional UPDATE that raises
// high_water only when the new value is strictly greater — exactly what the
// monotonic UPDATE trigger permits. One write per request, never per item.
func (s *Service) persistClock(ctx context.Context, highWater int64) error {
	return s.writeTx(ctx, func(ctx context.Context, c *sql.Conn) (func(), error) {
		res, err := c.ExecContext(ctx, `insert into stamp_clock (id, high_water)
			select 1, ? where not exists (select 1 from stamp_clock)`, highWater)
		if err != nil {
			return nil, err
		}
		if n, err := res.RowsAffected(); err != nil {
			return nil, err
		} else if n > 0 {
			return nil, nil
		}
		if _, err := c.ExecContext(ctx, `update stamp_clock set high_water = ?
			where id = 1 and high_water < ?`, highWater, highWater); err != nil {
			return nil, err
		}
		return nil, nil
	})
}

// sweepIdle drops cached batches whose last use is older than IdleEvict, except
// those still inside their keep-warm window (warmUntil). A batch that never
// stamps is evicted KeepWarm after start; a batch that stamped within KeepWarm
// is never evicted by idleness.
func (s *Service) sweepIdle(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, st := range s.states {
		if !st.mu.TryLock() {
			continue
		}
		if now.Sub(st.lastUse) >= s.idleEvict && !st.warmUntil.After(now) {
			delete(s.states, id)
		}
		st.mu.Unlock()
	}
}

// acquire returns the batch state with its mutex held. The lock is taken while
// s.mu is held so a concurrent sweep cannot delete the state underneath us.
func (s *Service) acquire(batchID [32]byte, now time.Time) *batchState {
	s.mu.Lock()
	st := s.states[batchID]
	if st == nil {
		st = &batchState{}
		s.states[batchID] = st
	}
	st.lastUse = now
	st.mu.Lock()
	s.mu.Unlock()
	return st
}

// readBatch reads the batch row fresh inside the transaction: expires_at can be
// extended by a top-up, while depth and bucket_depth are frozen by triggers.
func readBatch(ctx context.Context, c *sql.Conn, batchID [32]byte, now time.Time) (Batch, error) {
	var depth, bucketDepth, immutable int
	var expires sql.NullString
	err := c.QueryRowContext(ctx,
		`select depth, bucket_depth, immutable, expires_at from stamp_batches where batch_id = ?`,
		batchID[:]).Scan(&depth, &bucketDepth, &immutable, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return Batch{}, ErrBatchUnknown
	}
	if err != nil {
		return Batch{}, err
	}
	if immutable != 1 {
		return Batch{}, fmt.Errorf("stamper: batch %x: immutable flag is %d, want 1", batchID, immutable)
	}
	b := Batch{ID: batchID, Depth: uint8(depth), BucketDepth: uint8(bucketDepth), Immutable: true}
	if expires.Valid {
		exp, perr := time.Parse(time.RFC3339, expires.String)
		if perr != nil {
			return Batch{}, fmt.Errorf("stamper: batch %x: unparsable expires_at %q: %w", batchID, expires.String, perr)
		}
		if !exp.After(now) {
			return Batch{}, ErrBatchExpired
		}
		b.ExpiresAt = &exp
	}
	return b, nil
}

// ensureLoaded builds the cached state, or rebuilds it when the stored sequence
// has moved behind the service's back. The max(seq) and max(floor epoch) probes
// are the stale checks: a floor appended behind the service's back is noticed
// even when no reservation row changed. A rebuild (a cold or stale load) bumps
// the loads counter for tests.
func (s *Service) ensureLoaded(ctx context.Context, c *sql.Conn, st *batchState, batch Batch) error {
	var dbMax int64
	if err := c.QueryRowContext(ctx,
		`select coalesce(max(seq), 0) from stamp_items where batch_id = ?`, batch.ID[:]).Scan(&dbMax); err != nil {
		return err
	}
	var dbEpoch int64
	if err := c.QueryRowContext(ctx,
		`select coalesce(max(epoch), 0) from stamp_floors where batch_id = ?`, batch.ID[:]).Scan(&dbEpoch); err != nil {
		return err
	}
	if st.loaded && dbMax == st.lastSeq && dbEpoch == st.lastFloorEpoch {
		return nil
	}
	s.loads.Add(1)
	lastSeq, lastEpoch, counts, byID, err := deriveState(ctx, c, batch.ID, batch.BucketDepth, batch.Depth)
	if err != nil {
		return err
	}
	st.loaded = true
	st.lastSeq = lastSeq
	st.lastFloorEpoch = lastEpoch
	st.counts = counts
	st.byID = byID
	return nil
}

// deriveState is the ONE place bucket counters and the ID map are derived from
// the reservation log. It streams the rows rather than loading them into a
// slice, and refuses a stored idx that is out of the bucket's range instead of
// guessing. Every stamp_floors epoch is then folded in with an elementwise max:
// a floor is a lower bound on the next index, so it can only raise a counter
// (never lower it), and a floor above the bucket's capacity is accepted here
// and surfaces as ErrBucketFull at reservation time.
func deriveState(ctx context.Context, c *sql.Conn, batchID [32]byte, bucketDepth, depth uint8) (int64, int64, []uint32, map[[32]byte]slot, error) {
	counts := make([]uint32, 1<<bucketDepth)
	byID := map[[32]byte]slot{}
	upper := uint32(1) << (depth - bucketDepth)
	var lastSeq int64

	rows, err := c.QueryContext(ctx,
		`select seq, id_addr, addr, bucket, idx from stamp_items where batch_id = ?`, batchID[:])
	if err != nil {
		return 0, 0, nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var seq, bucket, idx int64
		var raw, rawAddr []byte
		if err := rows.Scan(&seq, &raw, &rawAddr, &bucket, &idx); err != nil {
			return 0, 0, nil, nil, err
		}
		if bucket < 0 || bucket >= int64(len(counts)) {
			return 0, 0, nil, nil, fmt.Errorf("stamper: batch %x: stored bucket %d out of range", batchID, bucket)
		}
		if idx < 0 || uint32(idx) >= upper {
			return 0, 0, nil, nil, fmt.Errorf("stamper: batch %x: stored idx %d out of range (upper bound %d)", batchID, idx, upper)
		}
		if len(raw) != 32 {
			return 0, 0, nil, nil, fmt.Errorf("stamper: batch %x: stored id_addr has length %d, want 32", batchID, len(raw))
		}
		if len(rawAddr) != 32 {
			return 0, 0, nil, nil, fmt.Errorf("stamper: batch %x: stored addr has length %d, want 32", batchID, len(rawAddr))
		}
		var id, a [32]byte
		copy(id[:], raw)
		copy(a[:], rawAddr)
		b := uint32(bucket)
		byID[id] = slot{bucket: b, idx: uint32(idx), addr: a}
		if uint32(idx)+1 > counts[b] {
			counts[b] = uint32(idx) + 1
		}
		if seq > lastSeq {
			lastSeq = seq
		}
	}
	if err := rows.Err(); err != nil {
		return 0, 0, nil, nil, err
	}

	lastEpoch, err := foldBucketFloors(ctx, c, batchID, counts)
	if err != nil {
		return 0, 0, nil, nil, err
	}
	return lastSeq, lastEpoch, counts, byID, nil
}

// rowQueryer is the query subset shared by *sql.DB and *sql.Conn, so the floor
// fold can run both inside a write transaction (deriveState) and directly on the
// pool (Usage).
type rowQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// foldBucketFloors folds every stamp_floors epoch for batchID into counts with an
// elementwise max and returns the highest epoch seen. A floor is a lower bound on
// the next index, so it can only raise a counter (never lower it); a floor above
// the bucket's capacity is accepted here and surfaces as ErrBucketFull at
// reservation time. This is the ONE copy of the floor logic, shared by
// deriveState (the reservation cache) and Usage (the dashboard read) so the two
// can never drift.
func foldBucketFloors(ctx context.Context, q rowQueryer, batchID [32]byte, counts []uint32) (int64, error) {
	floorRows, err := q.QueryContext(ctx,
		`select epoch, floors from stamp_floors where batch_id = ?`, batchID[:])
	if err != nil {
		return 0, err
	}
	defer floorRows.Close()
	wantLen := 4 * len(counts)
	var lastEpoch int64
	for floorRows.Next() {
		var epoch int64
		var blob []byte
		if err := floorRows.Scan(&epoch, &blob); err != nil {
			return 0, err
		}
		if len(blob) != wantLen {
			return 0, fmt.Errorf("stamper: batch %x: stored floor epoch %d has length %d, want %d", batchID, epoch, len(blob), wantLen)
		}
		for b := range counts {
			v := binary.LittleEndian.Uint32(blob[b*4:])
			if v > counts[b] {
				counts[b] = v
			}
		}
		if epoch > lastEpoch {
			lastEpoch = epoch
		}
	}
	if err := floorRows.Err(); err != nil {
		return 0, err
	}
	return lastEpoch, nil
}

// reserve computes reservations against the cached state plus a per-call
// overlay, inserting rows as it goes. The returned callback folds the overlay
// into the cached state; the caller runs it only after COMMIT succeeds, so
// memory never gets ahead of the database.
func (b *batchState) reserve(ctx context.Context, c *sql.Conn, batch Batch, items []Item) ([]Reservation, func(), error) {
	upper := uint32(1) << (batch.Depth - batch.BucketDepth)
	out := make([]Reservation, 0, len(items))
	pendingCount := map[uint32]uint32{}
	pendingID := map[[32]byte]slot{}
	nextSeq := b.lastSeq

	stmt, err := c.PrepareContext(ctx,
		`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return nil, nil, err
	}
	defer stmt.Close()

	for _, it := range items {
		bk := toBucket(batch.BucketDepth, it.Addr)
		if sl, ok := b.byID[it.ID]; ok {
			if sl.addr != it.Addr {
				return nil, nil, fmt.Errorf("%w: id %x stored with addr %x but presented addr %x", ErrIDConflict, it.ID, sl.addr, it.Addr)
			}
			out = append(out, Reservation{Addr: it.Addr, ID: it.ID, Bucket: sl.bucket, Index: sl.idx, Reused: true})
			continue
		}
		if sl, ok := pendingID[it.ID]; ok {
			if sl.addr != it.Addr {
				return nil, nil, fmt.Errorf("%w: id %x reserved earlier in this call with addr %x but presented addr %x", ErrIDConflict, it.ID, sl.addr, it.Addr)
			}
			out = append(out, Reservation{Addr: it.Addr, ID: it.ID, Bucket: sl.bucket, Index: sl.idx, Reused: true})
			continue
		}
		cnt := b.counts[bk] + pendingCount[bk]
		if cnt >= upper {
			return nil, nil, ErrBucketFull
		}
		nextSeq++
		if _, err := stmt.ExecContext(ctx, batch.ID[:], nextSeq, it.ID[:], it.Addr[:], int64(bk), int64(cnt)); err != nil {
			return nil, nil, err
		}
		pendingCount[bk]++
		pendingID[it.ID] = slot{bucket: bk, idx: cnt, addr: it.Addr}
		out = append(out, Reservation{Addr: it.Addr, ID: it.ID, Bucket: bk, Index: cnt, Seq: nextSeq})
	}

	fold := func() {
		for bucket, delta := range pendingCount {
			b.counts[bucket] += delta
		}
		for id, sl := range pendingID {
			b.byID[id] = sl
		}
		if nextSeq > b.lastSeq {
			b.lastSeq = nextSeq
		}
	}
	return out, fold, nil
}
