package controlplane

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

func TestFeedCreatedStoreLifecycle(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	topic := randHexN(t, 32)
	ref := randHexN(t, 32)

	state, gotRef, found, err := w.store.FeedCreated(ctx, w.registry.ID, topic)
	if err != nil || found || state != "" || gotRef != "" {
		t.Fatalf("expected no record, got state=%q ref=%q found=%v err=%v", state, gotRef, found, err)
	}

	st, err := w.store.BeginFeedCreate(ctx, w.registry.ID, topic, ref)
	if err != nil || st != FeedCreatePending {
		t.Fatalf("BeginFeedCreate: state=%q err=%v, want pending", st, err)
	}
	state, gotRef, found, err = w.store.FeedCreated(ctx, w.registry.ID, topic)
	if err != nil || !found || state != FeedCreatePending || gotRef != ref {
		t.Fatalf("after begin: state=%q ref=%q found=%v err=%v", state, gotRef, found, err)
	}

	// A second BeginFeedCreate with a different ref must not overwrite the row.
	other := randHexN(t, 32)
	st, err = w.store.BeginFeedCreate(ctx, w.registry.ID, topic, other)
	if err != nil || st != FeedCreatePending {
		t.Fatalf("second BeginFeedCreate: state=%q err=%v, want pending", st, err)
	}
	if _, gotRef, _, _ = w.store.FeedCreated(ctx, w.registry.ID, topic); gotRef != ref {
		t.Fatalf("second begin overwrote ref: got %q want %q", gotRef, ref)
	}

	if err := w.store.CompleteFeedCreate(ctx, w.registry.ID, topic); err != nil {
		t.Fatalf("CompleteFeedCreate: %v", err)
	}
	state, _, _, err = w.store.FeedCreated(ctx, w.registry.ID, topic)
	if err != nil || state != FeedCreateDone {
		t.Fatalf("after complete: state=%q err=%v, want done", state, err)
	}
	// Complete is idempotent.
	if err := w.store.CompleteFeedCreate(ctx, w.registry.ID, topic); err != nil {
		t.Fatalf("idempotent CompleteFeedCreate: %v", err)
	}
	// Begin on a done row reports done and does not reset it.
	st, err = w.store.BeginFeedCreate(ctx, w.registry.ID, topic, randHexN(t, 32))
	if err != nil || st != FeedCreateDone {
		t.Fatalf("begin on done: state=%q err=%v, want done", st, err)
	}
	// Complete on a missing record is an error, never a silent no-op.
	if err := w.store.CompleteFeedCreate(ctx, w.registry.ID, randHexN(t, 32)); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("complete missing: err=%v, want sql.ErrNoRows", err)
	}
}
