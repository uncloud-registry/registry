package controlplane

import (
	"context"
	"testing"
)

// The Store-backed head record: durable, per registry and feed, overwriting,
// and independent of the feed-create state for the same topic.
func TestStoreRepoIndexHeads(t *testing.T) {
	ctx := context.Background()
	w := newStampWorld(t)
	feed := "feed://" + randHexN(t, 20) + "/" + randHexN(t, 32)
	a, b := randHexN(t, 32), randHexN(t, 32)

	c, i, err := w.store.RepoIndexHeads(ctx, w.registry.ID, feed)
	if err != nil || c != "" || i != "" {
		t.Fatalf("fresh heads = %q,%q,%v want empty", c, i, err)
	}
	if err := w.store.SetRepoIndexIntended(ctx, w.registry.ID, feed, a); err != nil {
		t.Fatal(err)
	}
	if err := w.store.ConfirmRepoIndexHead(ctx, w.registry.ID, feed, a); err != nil {
		t.Fatal(err)
	}
	if err := w.store.SetRepoIndexIntended(ctx, w.registry.ID, feed, b); err != nil {
		t.Fatal(err)
	}
	c, i, err = w.store.RepoIndexHeads(ctx, w.registry.ID, feed)
	if err != nil || c != a || i != b {
		t.Fatalf("heads = %q,%q,%v want confirmed %q intended %q", c, i, err, a, b)
	}
	// Another registry's feed does not see it.
	if c, i, _ := w.store.RepoIndexHeads(ctx, w.registry.ID+1, feed); c != "" || i != "" {
		t.Fatalf("other registry sees heads %q,%q", c, i)
	}
	// The feed-create record for the bare topic is untouched.
	if _, _, found, _ := w.store.FeedCreated(ctx, w.registry.ID, feed); found {
		t.Fatal("head records must not create a feed-create row for the bare topic")
	}
}
