package resolve

import (
	"context"
	"errors"
	"testing"

	"github.com/uncloud-registry/registry/internal/spec"
)

// repoIndexDoc builds, for a given registry host and feed owner, a valid
// encoded repo index document covering the named repositories.
func repoIndexDoc(t *testing.T, registryHost, owner string, repos ...string) []byte {
	t.Helper()
	doc := spec.RepoIndexDocument{
		Version:  1,
		Registry: registryHost,
		Repos:    make(map[string]spec.RepoIndexEntry, len(repos)),
	}
	for _, repo := range repos {
		doc.Repos[repo] = spec.RepoIndexEntry{
			StateFeed: spec.RepoStateFeedRef(owner, repo),
			CreatedAt: "2026-04-05T12:00:00Z",
			Stamp:     spec.RepoIndexStampManagement,
		}
	}
	data, err := doc.Encode()
	if err != nil {
		t.Fatalf("encode repo index: %v", err)
	}
	return data
}

// TestResolveRepoIndex pins the bounded, identity-checked read of the registry
// repo index: the feed is resolved, the document is read under the explicit
// byte cap, and both the registry host and every state feed are verified.
func TestResolveRepoIndex(t *testing.T) {
	t.Parallel()

	const owner = "0xaliceowner"
	const host = "alice.uncloud-registry.com"
	identity := RegistryIdentity{Host: host, Owner: owner}
	feed := spec.RepoIndexFeedRef(owner)

	resolverWith := func(ref string, data []byte) RegistryResolver {
		docs := NewMemoryDocumentStore()
		if ref != "" {
			docs.Documents[ref] = data
		}
		feeds := NewMemoryFeedStore()
		feeds.Feeds[feed] = ref
		return RegistryResolver{Docs: docs, Feeds: feeds}
	}

	t.Run("resolves matching index", func(t *testing.T) {
		t.Parallel()
		r := resolverWith("index-ref", repoIndexDoc(t, host, owner, "backend/api", "tools/cli"))
		doc, err := r.ResolveRepoIndex(context.Background(), identity)
		if err != nil {
			t.Fatalf("resolve repo index: %v", err)
		}
		if doc.Registry != host || len(doc.Repos) != 2 {
			t.Fatalf("unexpected document: %+v", doc)
		}
	})

	t.Run("missing feed preserves not-found", func(t *testing.T) {
		t.Parallel()
		r := RegistryResolver{Docs: NewMemoryDocumentStore(), Feeds: NewMemoryFeedStore()}
		_, err := r.ResolveRepoIndex(context.Background(), identity)
		if !errors.Is(err, ErrFeedNotFound) {
			t.Fatalf("got %v, want wrapped ErrFeedNotFound", err)
		}
	})

	t.Run("reader without bounded read fails closed", func(t *testing.T) {
		t.Parallel()
		feeds := NewMemoryFeedStore()
		feeds.Feeds[feed] = "index-ref"
		r := RegistryResolver{
			Docs:  MemoryReader{Documents: map[string][]byte{"index-ref": repoIndexDoc(t, host, owner, "backend/api")}},
			Feeds: feeds,
		}
		if _, err := r.ResolveRepoIndex(context.Background(), identity); err == nil {
			t.Fatal("a reader that cannot bound must fail closed")
		}
	})

	t.Run("missing document preserves not-found", func(t *testing.T) {
		t.Parallel()
		r := resolverWith("index-ref", nil)
		delete(r.Docs.(*MemoryDocumentStore).Documents, "index-ref")
		_, err := r.ResolveRepoIndex(context.Background(), identity)
		if !errors.Is(err, ErrDocumentNotFound) {
			t.Fatalf("got %v, want wrapped ErrDocumentNotFound", err)
		}
	})

	t.Run("oversized document fails closed before decode", func(t *testing.T) {
		t.Parallel()
		r := resolverWith("index-ref", make([]byte, spec.RepoIndexDocumentMaxBytes+1))
		if _, err := r.ResolveRepoIndex(context.Background(), identity); err == nil {
			t.Fatal("an oversized document must be rejected by the bounded read")
		}
	})

	t.Run("malformed document is an error", func(t *testing.T) {
		t.Parallel()
		r := resolverWith("index-ref", []byte(`{"version":1,"registry":"`+host+`"`))
		if _, err := r.ResolveRepoIndex(context.Background(), identity); err == nil {
			t.Fatal("malformed document must be an error")
		}
	})

	t.Run("registry mismatch is an error", func(t *testing.T) {
		t.Parallel()
		r := resolverWith("index-ref", repoIndexDoc(t, "bob.uncloud-registry.com", owner, "backend/api"))
		if _, err := r.ResolveRepoIndex(context.Background(), identity); err == nil {
			t.Fatal("a document for another registry must be rejected")
		}
	})

	t.Run("state feed mismatch is an error", func(t *testing.T) {
		t.Parallel()
		doc := spec.RepoIndexDocument{
			Version:  1,
			Registry: host,
			Repos: map[string]spec.RepoIndexEntry{
				"backend/api": {
					StateFeed: spec.RepoStateFeedRef("0xsomeoneelse", "backend/api"),
					CreatedAt: "2026-04-05T12:00:00Z",
					Stamp:     spec.RepoIndexStampManagement,
				},
			},
		}
		data, err := doc.Encode()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		r := resolverWith("index-ref", data)
		if _, err := r.ResolveRepoIndex(context.Background(), identity); err == nil {
			t.Fatal("an entry with a foreign state feed must be rejected")
		}
	})
}
