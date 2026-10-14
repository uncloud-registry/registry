package resolve

import (
	"context"
	"testing"
)

func TestRegistryIdentityContextRoundTrip(t *testing.T) {
	id := RegistryIdentity{Host: "a.test", Owner: "0xowner", RegistryID: 7}
	ctx := WithRegistryIdentity(context.Background(), id)
	got, ok := RegistryIdentityFromContext(ctx)
	if !ok {
		t.Fatal("identity missing from the derived context")
	}
	if got != id {
		t.Fatalf("identity = %+v, want %+v", got, id)
	}
}

func TestRegistryIdentityContextAbsent(t *testing.T) {
	if _, ok := RegistryIdentityFromContext(context.Background()); ok {
		t.Fatal("a bare context must not carry a registry identity")
	}
	// A value of a different type under a different key must not be read as an
	// identity (the helper is typed, not stringly-typed).
	type otherKey struct{}
	ctx := context.WithValue(context.Background(), otherKey{}, RegistryIdentity{Host: "x.test"})
	if _, ok := RegistryIdentityFromContext(ctx); ok {
		t.Fatal("an unrelated context value must not be read as an identity")
	}
}
