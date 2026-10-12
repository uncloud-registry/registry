package stamper

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"time"

	sqlite "modernc.org/sqlite"
)

// SQLite result codes used for busy/locked classification, mirroring the
// control plane's transaction helper (the stamper must not import it).
const (
	sqliteCodeBusy         = 5   // SQLITE_BUSY: database file is locked
	sqliteCodeLocked       = 6   // SQLITE_LOCKED: table in the database is locked
	sqliteCodeLockedShared = 262 // SQLITE_LOCKED | (1 << 8): shared-cache table lock
)

// isBusyOrLocked reports whether err is a SQLite busy/locked conflict that a
// retried write transaction can overcome. It classifies both the typed
// modernc.org/sqlite *Error and wrapped/stringified driver errors.
func isBusyOrLocked(err error) bool {
	if err == nil {
		return false
	}
	var se *sqlite.Error
	if errors.As(err, &se) {
		switch se.Code() {
		case sqliteCodeBusy, sqliteCodeLocked, sqliteCodeLockedShared:
			return true
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "sqlite_locked")
}

// waitBackoff sleeps a jittered exponential backoff (equal jitter: the delay is
// randomised within the upper half of base<<(attempt-1), capped at max) or
// returns ctx.Err() when the context is cancelled first. The jitter stops two
// writers that keep colliding from retrying in lockstep and starving each other.
func waitBackoff(ctx context.Context, attempt int, base, max time.Duration) error {
	shift := attempt - 1
	if shift > 16 {
		shift = 16
	}
	d := base << shift
	if d > max {
		d = max
	}
	if d > 0 {
		half := d / 2
		d = half + time.Duration(rand.Int63n(int64(half)+1))
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// commitError marks a failure in the commit phase, where the outcome is
// ambiguous: the caller must drop cached state and reload.
type commitError struct{ err error }

func (e *commitError) Error() string { return "stamper: commit: " + e.err.Error() }
func (e *commitError) Unwrap() error { return e.err }

// runAttempt executes ONE write transaction attempt on a pinned connection and
// reports whether the failure was retryable. A panic in fn, in the test hook or
// in the post-commit fold propagates only after the deferred cleanup has rolled
// the transaction back (best-effort) and closed the connection, so the physical
// connection is never returned to the pool mid-transaction and no write lock is
// left held.
func (s *Service) runAttempt(ctx context.Context, fn func(ctx context.Context, c *sql.Conn) (func(), error)) (retry bool, err error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return false, err
	}
	done := false
	defer func() {
		if done {
			return
		}
		// context.WithoutCancel so a cancelled/deadline ctx cannot skip the
		// rollback; the nested defer guarantees Close even if rollback panics.
		// Every query helper closes its Rows before returning (defer rows.Close
		// or Row.Scan's own deferred Close) and the body runs uncancellable, so
		// no Rows holds this conn's close lock and Close cannot block.
		defer func() { _ = conn.Close() }()
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), `rollback`)
	}()

	if _, err := conn.ExecContext(ctx, `begin immediate`); err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return false, cerr
		}
		return isBusyOrLocked(err), err
	}

	// BEGIN IMMEDIATE can block inside SQLite's busy handler until the lock is
	// released, by which time ctx may already be done. Never start work then:
	// returning ctx.Err() makes the deferred cleanup roll the empty
	// transaction back, so nothing durable is written.
	if cerr := ctx.Err(); cerr != nil {
		return false, cerr
	}

	// The body and the COMMIT run under a context that ignores cancellation:
	// the transaction is short (bounded by MaxItemsPerRequest), a cancel
	// mid-query is what panicked the driver, and COMMIT must not have an
	// ambiguous cancelled-during-COMMIT outcome. The ctx checks around this
	// block keep cancellation responsive.
	txctx := context.WithoutCancel(ctx)

	postCommit, fnErr := fn(txctx, conn)
	if fnErr != nil {
		if cerr := ctx.Err(); cerr != nil {
			return false, cerr
		}
		return isBusyOrLocked(fnErr), fnErr
	}

	if s.commitHook != nil {
		if hookErr := s.commitHook(conn); hookErr != nil {
			if cerr := ctx.Err(); cerr != nil {
				return false, cerr
			}
			// Nothing is durable yet: a busy conflict retries the whole
			// closure; anything else is a hard failure.
			return isBusyOrLocked(hookErr), hookErr
		}
	}

	// The body is done: if ctx expired meanwhile, roll back via the deferred
	// cleanup instead of committing; nothing durable.
	if cerr := ctx.Err(); cerr != nil {
		return false, cerr
	}

	if commitErr := s.execCommit(txctx, conn); commitErr != nil {
		// A busy COMMIT leaves the transaction uncommitted, so a retry is safe.
		if isBusyOrLocked(commitErr) {
			return true, commitErr
		}
		return false, &commitError{commitErr}
	}

	// The commit is durable from here. A post-commit test hook can report an
	// error anyway, modelling a client that cannot tell whether it committed.
	if s.afterCommitHook != nil {
		if hookErr := s.afterCommitHook(conn); hookErr != nil {
			return false, &commitError{hookErr}
		}
	}

	if postCommit != nil {
		postCommit()
	}
	done = true
	_ = conn.Close()
	return false, nil
}

// execCommit runs the real COMMIT, unless a test installed commitExec to stand
// in for it and exercise the commit-error branch directly.
func (s *Service) execCommit(ctx context.Context, conn *sql.Conn) error {
	if s.commitExec != nil {
		return s.commitExec(ctx, conn)
	}
	_, err := conn.ExecContext(ctx, `commit`)
	return err
}

// writeTx runs fn in a SQLite write transaction on ONE pinned connection. The
// transaction opens with BEGIN IMMEDIATE so the write lock is taken up front.
// fn returns a callback run ONLY after COMMIT succeeds, which is where the
// caller folds its overlay into in-memory state. Busy/locked conflicts retry
// the COMPLETE transaction on a fresh connection with a jittered backoff
// honouring ctx.
//
// MaxWait is only a SOFT retry budget checked between attempts. The loop cannot
// preempt a BEGIN IMMEDIATE (or COMMIT) that is blocked inside the driver's
// busy_timeout wait, and modernc does not interrupt that wait on ctx cancel. So
// lock acquisition can overshoot MaxWait by about one connection busy_timeout
// plus one backoff (retry loop only: mutex/gate waits and the uncancellable
// body are extra). The context is checked before each attempt, after BEGIN and
// before COMMIT; a COMMIT that succeeds after the deadline returns success.
//
// Shared SQLite writers can still starve each other; the HTTP wiring task adds
// a shared write gate (Options.WriteGate) rather than an arbiter here.
func (s *Service) writeTx(ctx context.Context, fn func(ctx context.Context, c *sql.Conn) (func(), error)) error {
	const (
		baseBackoff = time.Millisecond
		maxBackoff  = 50 * time.Millisecond
	)
	start := time.Now()
	var attempt int
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		attempt++

		retry, err := s.runAttempt(ctx, fn)
		if err == nil {
			return nil
		}
		if !retry {
			return err
		}
		if s.maxWait > 0 && time.Since(start) >= s.maxWait {
			return fmt.Errorf("stamper: write lock not acquired within %s: %w", s.maxWait, ErrBusyTimeout)
		}
		if werr := waitBackoff(ctx, attempt, baseBackoff, maxBackoff); werr != nil {
			return werr
		}
	}
}
