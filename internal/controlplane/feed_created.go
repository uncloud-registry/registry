package controlplane

import (
	"context"
	"database/sql"
	"time"
)

// Feed-create record states for the feed_created table (migration 21). A feed
// is created by THIS control plane only if its row reaches done; create
// eligibility never comes from the chunk network's not-found answer.
const (
	// FeedCreatePending marks a create attempt whose put is in flight or whose
	// outcome is ambiguous; the caller reconciles the feed against the record
	// before retrying.
	FeedCreatePending = "pending"
	// FeedCreateDone marks a feed this control plane has created (index 0 holds
	// the recorded reference). A create-only update is refused once the record
	// is done.
	FeedCreateDone = "done"
)

// BeginFeedCreate records the intent to create a feed: it inserts a pending row
// for (registryID, topic) carrying ref, or, when a row already exists, leaves
// it untouched. It returns the EFFECTIVE state of the row after the call
// (FeedCreatePending for a fresh insert, otherwise the pre-existing state), so
// a caller can consult the durable record with a single write. The insert uses
// ON CONFLICT DO NOTHING, so an existing pending or done row is never
// overwritten. All work runs in the store's write transaction so it honours the
// WriteGate.
func (s *Store) BeginFeedCreate(ctx context.Context, registryID int64, topic string, ref string) (string, error) {
	var state string
	err := s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		if _, err := c.ExecContext(ctx, `insert into feed_created
			(registry_id, topic, state, reference, created_at)
			values (?, ?, 'pending', ?, ?)
			on conflict(registry_id, topic) do nothing`,
			registryID, topic, ref, time.Now().UTC().Format(time.RFC3339)); err != nil {
			return err
		}
		return c.QueryRowContext(ctx, `select state from feed_created where registry_id = ? and topic = ?`, registryID, topic).Scan(&state)
	})
	return state, err
}

// CompleteFeedCreate promotes the (registryID, topic) record to done after the
// feed's index 0 has been proven to hold the recorded reference. A missing row
// is a programming error, not a silent no-op: it is reported via sql.ErrNoRows.
func (s *Store) CompleteFeedCreate(ctx context.Context, registryID int64, topic string) error {
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		res, err := c.ExecContext(ctx, `update feed_created set state = 'done' where registry_id = ? and topic = ? and state = 'pending'`, registryID, topic)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 1 {
			return nil
		}
		// Already done is idempotent; a truly missing row is an error.
		var exists int
		if err := c.QueryRowContext(ctx, `select count(*) from feed_created where registry_id = ? and topic = ?`, registryID, topic).Scan(&exists); err != nil {
			return err
		}
		if exists == 0 {
			return sql.ErrNoRows
		}
		return nil
	})
}

// FeedCreated reads the durable create record for (registryID, topic). found is
// false when no record exists (the feed was never created by this control
// plane). When found, state is FeedCreatePending or FeedCreateDone and ref is
// the reference recorded when the create began.
func (s *Store) FeedCreated(ctx context.Context, registryID int64, topic string) (state string, ref string, found bool, err error) {
	err = s.DB.QueryRowContext(ctx, `select state, reference from feed_created where registry_id = ? and topic = ?`, registryID, topic).Scan(&state, &ref)
	if err == sql.ErrNoRows {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return state, ref, true, nil
}
