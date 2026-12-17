package registry

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/uncloud-registry/registry/internal/auth"
)

type countingAuthenticator struct{ calls int }

func (c *countingAuthenticator) Authenticate(context.Context, string, string, string, auth.Action) (auth.Principal, error) {
	c.calls++
	return auth.Principal{}, auth.ErrInvalidToken
}

func TestUnresolvedHostNeverReachesAuthenticator(t *testing.T) {
	h, _, _, _, serverURL := task14World(t)
	h.Resolver.Registries = failingRegistryResolver{err: errors.New("unknown registry host")}
	counter := &countingAuthenticator{}
	h.Authenticator = counter
	req, err := http.NewRequest(http.MethodGet, serverURL+"/v2/backend/api/tags/list", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer anything")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode < 400 {
		t.Fatalf("unresolved host status = %d, want an error", resp.StatusCode)
	}
	if counter.calls != 0 {
		t.Fatalf("authenticator called %d times for an unresolved host", counter.calls)
	}
}
