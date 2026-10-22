package policy

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/resolve"
	"github.com/uncloud-registry/registry/internal/spec"
)

// writeUserSubjectPolicyDocs seeds auth and stamp policy documents whose actor
// lists use the production user:<id> vocabulary. The default repo allows
// anonymous pull plus user:7/user:8 pull, and only user:7 push; the stamp policy
// allows only user:7.
func writeUserSubjectPolicyDocs(t *testing.T, owner string) (resolve.RegistryIdentity, *resolve.MemoryDocumentStore) {
	t.Helper()
	docs := resolve.NewMemoryDocumentStore()
	authData, err := json.Marshal(spec.AuthPolicyDocument{
		Version:       1,
		DefaultAccess: "deny",
		DefaultRepo: &spec.RepoAuthPolicyEntry{
			Pull: []string{"anonymous", "user:7", "user:8"},
			Push: []string{"user:7"},
		},
		Repos: map[string]spec.RepoAuthPolicyEntry{},
	})
	if err != nil {
		t.Fatalf("marshal auth policy: %v", err)
	}
	stampData, err := json.Marshal(spec.StampPolicyDocument{
		Version: 1,
		DefaultPolicy: spec.StampAccessPolicy{
			BatchID:      "batch-users",
			AllowPushFor: []string{"user:7"},
		},
		Repos: map[string]spec.StampAccessPolicy{},
	})
	if err != nil {
		t.Fatalf("marshal stamp policy: %v", err)
	}
	docs.Documents[spec.AuthPolicyFeedRef(owner)] = authData
	docs.Documents[spec.StampPolicyFeedRef(owner)] = stampData
	return resolve.RegistryIdentity{Host: "users.example.test", Owner: owner}, docs
}

// TestPushStampPolicyHonorsUserSubjects pins that the stamp policy resolver and
// push authorizer operate on the exact user:<id> subject vocabulary: a listed
// user pushes with the resolved batch, an unlisted user and the anonymous
// principal are denied.
func TestPushStampPolicyHonorsUserSubjects(t *testing.T) {
	t.Parallel()
	registry, docs := writeUserSubjectPolicyDocs(t, "0xusers")
	push := PushAuthorizer{
		AuthPolicies:  AuthPolicyResolver{Docs: docs, Feeds: nil},
		StampPolicies: StampPolicyResolver{Docs: docs, Feeds: nil},
	}

	batchID, ok, err := push.Authorize(context.Background(), registry, "backend/api", principal("user:7"))
	if err != nil || !ok {
		t.Fatalf("user:7 must push (batch=%q ok=%v err=%v)", batchID, ok, err)
	}
	if batchID != "batch-users" {
		t.Fatalf("batchID = %q, want batch-users", batchID)
	}

	if _, ok, err := push.Authorize(context.Background(), registry, "backend/api", principal("user:8")); err != nil || ok {
		t.Fatalf("user:8 is not in the push list and must be denied (ok=%v err=%v)", ok, err)
	}
	if _, ok, err := push.Authorize(context.Background(), registry, "backend/api", principal(auth.AnonymousSubject)); err != nil || ok {
		t.Fatalf("anonymous must never push (ok=%v err=%v)", ok, err)
	}
}

// TestStampPolicyResolverUserSubjects proves the resolver returns the exact
// user-subject allow list without rewriting it.
func TestStampPolicyResolverUserSubjects(t *testing.T) {
	t.Parallel()
	registry, docs := writeUserSubjectPolicyDocs(t, "0xresolve")
	doc, err := (StampPolicyResolver{Docs: docs, Feeds: nil}).Resolve(context.Background(), registry)
	if err != nil {
		t.Fatalf("resolve stamp policy: %v", err)
	}
	if len(doc.DefaultPolicy.AllowPushFor) != 1 || doc.DefaultPolicy.AllowPushFor[0] != "user:7" {
		t.Fatalf("allow list = %v, want [user:7]", doc.DefaultPolicy.AllowPushFor)
	}
}
