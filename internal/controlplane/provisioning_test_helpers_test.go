package controlplane

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// newMemPublisher returns a Publisher fully backed by in-memory stores (an
// object store and a feed store that serves as both updater and resolver), so
// a test Service can create registries under the fail-closed provisioning
// contract without any network. Tests dedicated to provisioning may also
// inspect the returned stores; non-provisioning tests just need the Publisher
// present.
func newMemPublisher() *Publisher {
	up := &memoryUploader{refs: map[string][]byte{}}
	fs := &MemoryRegistryFeedStore{Feeds: map[string]string{}}
	return &Publisher{Documents: up, Feeds: fs, FeedsReader: fs}
}

// CreateMembership is a test-only direct fixture insert. Production membership
// changes must use transactional Store methods that enqueue both policy jobs.
func (s *Store) CreateMembership(ctx context.Context, membership Membership) (Membership, error) {
	role, canPull, canPush, ok := canonicalRoleForWrite(membership.Role, membership.CanPull, membership.CanPush)
	if !ok {
		return Membership{}, fmt.Errorf("create membership: membership must grant pull or push access")
	}
	now := time.Now().UTC()
	result, err := s.DB.ExecContext(ctx, `insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at) values (?, ?, ?, ?, ?, ?)`,
		membership.RegistryID, membership.UserID, role, boolToInt(canPull), boolToInt(canPush), now.Format(time.RFC3339))
	if err != nil {
		return Membership{}, err
	}
	membership.ID, _ = result.LastInsertId()
	membership.Role = role
	membership.CanPull = canPull
	membership.CanPush = canPush
	membership.CreatedAt = now
	return membership, nil
}

// createReadyTestRegistry preserves the old synchronous fixture while making
// its ready-state invariant explicit: a ready registry has a management batch.
// It seeds that batch directly only in tests; production creation still acquires
// and verifies its batch through the lifecycle.
func createReadyTestRegistry(t *testing.T, service *Service, ctx context.Context, ownerUserID int64, slug string, ensName string, anonymousPull bool, defaultStampBatchID string) (CreatedRegistry, error) {
	t.Helper()
	created, err := service.CreateRegistry(ctx, ownerUserID, slug, ensName, anonymousPull, defaultStampBatchID)
	if err != nil || created.Registry.DefaultStampBatchID != "" || defaultStampBatchID == "" {
		return created, err
	}
	if _, err := service.Store.DB.ExecContext(ctx, `update registries set default_stamp_batch_id = ? where id = ?`, defaultStampBatchID, created.Registry.ID); err != nil {
		return CreatedRegistry{}, err
	}
	created.Registry.DefaultStampBatchID = defaultStampBatchID
	return created, nil
}
