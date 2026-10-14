package controlplane

import (
	"context"
	"database/sql"
	"time"
)

// RepoIndexHeads is the durable guard against a stale or hidden index head.
// The feed reader authenticates values, not freshness, so the writer keeps, per
// registry index feed, the last CONFIRMED head ref and the ref it is about to
// publish (the "intended" one, recorded before the feed update). A resolved
// head that is neither is refused rather than extended, so a gateway serving an
// old index cannot make the writer drop repositories added since.
type RepoIndexHeads interface {
	// RepoIndexHeads returns the confirmed and intended refs ("" when unset).
	RepoIndexHeads(ctx context.Context, registryID int64, feed string) (confirmed, intended string, err error)
	// SetRepoIndexIntended durably records ref BEFORE the feed update.
	SetRepoIndexIntended(ctx context.Context, registryID int64, feed, ref string) error
	// ConfirmRepoIndexHead records ref as the verified head.
	ConfirmRepoIndexHead(ctx context.Context, registryID int64, feed, ref string) error
}

const (
	repoIndexHeadSuffix     = "#head"
	repoIndexIntendedSuffix = "#next"
)

func (s *Store) RepoIndexHeads(ctx context.Context, registryID int64, feed string) (string, string, error) {
	get := func(topic string) (string, error) {
		var ref string
		err := s.DB.QueryRowContext(ctx, `select reference from feed_created where registry_id = ? and topic = ?`, registryID, topic).Scan(&ref)
		if err == sql.ErrNoRows {
			return "", nil
		}
		return ref, err
	}
	c, err := get(feed + repoIndexHeadSuffix)
	if err != nil {
		return "", "", err
	}
	i, err := get(feed + repoIndexIntendedSuffix)
	return c, i, err
}

func (s *Store) putRepoIndexRecord(ctx context.Context, registryID int64, topic, ref string) error {
	return s.withWriteTx(ctx, func(ctx context.Context, c *sql.Conn) error {
		_, err := c.ExecContext(ctx, `insert into feed_created (registry_id, topic, state, reference, created_at)
			values (?, ?, 'done', ?, ?)
			on conflict(registry_id, topic) do update set reference = excluded.reference`,
			registryID, topic, ref, time.Now().UTC().Format(time.RFC3339))
		return err
	})
}

func (s *Store) SetRepoIndexIntended(ctx context.Context, registryID int64, feed, ref string) error {
	return s.putRepoIndexRecord(ctx, registryID, feed+repoIndexIntendedSuffix, ref)
}

func (s *Store) ConfirmRepoIndexHead(ctx context.Context, registryID int64, feed, ref string) error {
	return s.putRepoIndexRecord(ctx, registryID, feed+repoIndexHeadSuffix, ref)
}
