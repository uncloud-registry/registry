package controlplane

import (
	"context"
	"testing"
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
