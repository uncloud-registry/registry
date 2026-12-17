package auth

import (
	"errors"
	"strings"
)

// ResolvedServiceVerifier validates tokens against the host the control plane
// resolved for the request. The handler rejects unknown hosts before calling
// the verifier. A token's service and single audience must match that host.
type ResolvedServiceVerifier struct {
	keys   PublicKeySet
	issuer string
}

func NewResolvedServiceVerifier(keys PublicKeySet, issuer string) (*ResolvedServiceVerifier, error) {
	if keys == nil {
		return nil, errors.New("registry token verifier requires a public key set")
	}
	if strings.TrimSpace(issuer) == "" {
		return nil, errors.New("registry token issuer is required")
	}
	return &ResolvedServiceVerifier{keys: keys, issuer: issuer}, nil
}

func validResolvedService(service string) bool {
	return service != "" && service == strings.TrimSpace(service)
}

func (v *ResolvedServiceVerifier) Verify(raw, service, repository string, action Action) (Principal, error) {
	if !validResolvedService(service) {
		return Principal{}, ErrServiceNotAllowed
	}
	return verifyRegistryToken(v.keys, v.issuer, service, raw, repository, action)
}

func (v *ResolvedServiceVerifier) VerifyIdentity(raw, service string) (Principal, error) {
	if !validResolvedService(service) {
		return Principal{}, ErrServiceNotAllowed
	}
	claims, err := verifyRegistryTokenClaims(v.keys, v.issuer, service, raw)
	if err != nil {
		return Principal{}, err
	}
	return identityPrincipal(claims)
}
