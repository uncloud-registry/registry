package stamper

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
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
	writeTxMaxAttempts     = 20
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

// waitBackoff sleeps base<<(attempt-1) (capped at max) or returns ctx.Err()
// when the context is cancelled first.
func waitBackoff(ctx context.Context, attempt int, base, max time.Duration) error {
	shift := attempt - 1
	if shift > 16 {
		shift = 16
	}
	d := base << shift
	if d > max {
		d = max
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

// writeTx runs fn in a SQLite write transaction on ONE pinned connection.
// The transaction opens with BEGIN IMMEDIATE so the write lock is taken up
// front. fn returns a callback run ONLY after COMMIT succeeds, which is where
// the caller folds its overlay into in-memory state. Busy/locked conflicts
// retry the COMPLETE transaction on a fresh connection with a bounded backoff
// honouring ctx; rollback is best-effort on every failure and the connection is
// closed after each attempt.
func (s *Service) writeTx(ctx context.Context, fn func(ctx context.Context, c *sql.Conn) (func(), error)) error {
	const (
		baseBackoff = time.Millisecond
		maxBackoff  = 50 * time.Millisecond
	)
	var attempt int
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		attempt++

		conn, err := s.db.Conn(ctx)
		if err != nil {
			return err
		}

		if _, err := conn.ExecContext(ctx, `begin immediate`); err != nil {
			_ = conn.Close()
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
			if !isBusyOrLocked(err) {
				return err
			}
			if attempt >= writeTxMaxAttempts {
				return fmt.Errorf("stamper: write transaction: %w", err)
			}
			if werr := waitBackoff(ctx, attempt, baseBackoff, maxBackoff); werr != nil {
				return werr
			}
			continue
		}

		postCommit, fnErr := fn(ctx, conn)
		if fnErr != nil {
			_, _ = conn.ExecContext(context.WithoutCancel(ctx), `rollback`)
			_ = conn.Close()
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
			if !isBusyOrLocked(fnErr) {
				return fnErr
			}
			if attempt >= writeTxMaxAttempts {
				return fmt.Errorf("stamper: write transaction: %w", fnErr)
			}
			if werr := waitBackoff(ctx, attempt, baseBackoff, maxBackoff); werr != nil {
				return werr
			}
			continue
		}

		if s.commitHook != nil {
			if hookErr := s.commitHook(conn); hookErr != nil {
				_, _ = conn.ExecContext(context.WithoutCancel(ctx), `rollback`)
				_ = conn.Close()
				return &commitError{hookErr}
			}
		}

		if _, commitErr := conn.ExecContext(ctx, `commit`); commitErr != nil {
			_, _ = conn.ExecContext(context.WithoutCancel(ctx), `rollback`)
			_ = conn.Close()
			if cerr := ctx.Err(); cerr != nil {
				return &commitError{cerr}
			}
			if !isBusyOrLocked(commitErr) {
				return &commitError{commitErr}
			}
			if attempt >= writeTxMaxAttempts {
				return &commitError{fmt.Errorf("stamper: write transaction: %w", commitErr)}
			}
			if werr := waitBackoff(ctx, attempt, baseBackoff, maxBackoff); werr != nil {
				return &commitError{werr}
			}
			continue
		}

		_ = conn.Close()
		if postCommit != nil {
			postCommit()
		}
		return nil
	}
}
