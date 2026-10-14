package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/observability"
	"github.com/uncloud-registry/registry/internal/resolve"
)

// IdentityAuthenticator is the additive, narrow capability the catalog path
// requires from the handler's Authenticator: validate a presented registry
// token's identity alone (subject, token id, service) without selecting a
// repository or action. A login token and a repository token both establish the
// caller through it; neither grants any pull by itself. An Authenticator that
// does not implement it — or is nil/typed-nil — fails the catalog closed.
type IdentityAuthenticator interface {
	AuthenticateIdentity(ctx context.Context, authorization, service string) (auth.Principal, error)
}

// errPaginationInvalid is the internal marker for a malformed pagination
// query (a repeated n/last, or a value the shared paginator rejects). It is
// never surfaced raw.
var errPaginationInvalid = errors.New("invalid pagination parameters")

// handleCatalog serves GET /v2/_catalog (and the trailing-slash form): the
// registry's repositories filtered to those the caller's principal may pull.
// Every other method is a fixed data-free 405 with the route's Allow contract.
func (h *Handler) handleCatalog(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeUnsupported(w, allowCatalog, messageUnsupportedMethod)
		return
	}

	registryIdentity, err := h.Resolver.ResolveRegistry(r.Context(), r.Host)
	if err != nil {
		if h.Metrics != nil {
			h.Metrics.ObserveDependencyFailure(h.requestRegistryLabel(r), observability.DependencyIdentity)
		}
		status, code, message := classifyRequestBoundaryError(err)
		writeError(w, status, code, message)
		return
	}

	principal, ok := h.catalogPrincipal(w, r, registryIdentity)
	if !ok {
		return
	}

	if isNilInterface(h.Resolver.Feeds) || isNilInterface(h.Resolver.Docs) || isNilInterface(h.PullAuthorizer) {
		h.catalogDependencyFailure(w, r)
		return
	}

	doc, err := h.Resolver.ResolveRepoIndex(r.Context(), registryIdentity)
	if err != nil {
		if errors.Is(err, resolve.ErrFeedNotFound) {
			h.writeCatalogPage(w, r, []string{})
			return
		}
		h.catalogDependencyFailure(w, r)
		return
	}

	allowed := make([]string, 0, len(doc.Repos))
	for repo := range doc.Repos {
		permitted, err := h.PullAuthorizer.Authorize(r.Context(), registryIdentity, repo, principal)
		if err != nil {
			// Any policy-consultation failure aborts the WHOLE response: a
			// partial list would leak which repositories were already checked.
			h.catalogDependencyFailure(w, r)
			return
		}
		if permitted {
			allowed = append(allowed, repo)
		}
	}
	h.writeCatalogPage(w, r, allowed)
}

// catalogPrincipal resolves the caller's principal for the catalog: no
// Authorization header at all is the anonymous principal; a PRESENTED
// credential must validate through the identity-only capability, and any
// failure is a fixed 401 with a realm+service challenge that grants no scope.
func (h *Handler) catalogPrincipal(w http.ResponseWriter, r *http.Request, registryIdentity resolve.RegistryIdentity) (auth.Principal, bool) {
	authorization := r.Header.Get("Authorization")
	if strings.TrimSpace(authorization) == "" {
		return auth.Principal{Subject: auth.AnonymousSubject}, true
	}
	if isNilInterface(h.Authenticator) {
		h.writeCatalogUnauthorized(w, r, registryIdentity)
		return auth.Principal{}, false
	}
	ia, ok := h.Authenticator.(IdentityAuthenticator)
	if !ok {
		h.writeCatalogUnauthorized(w, r, registryIdentity)
		return auth.Principal{}, false
	}
	principal, err := ia.AuthenticateIdentity(r.Context(), authorization, registryIdentity.Host)
	if err != nil {
		h.writeCatalogUnauthorized(w, r, registryIdentity)
		return auth.Principal{}, false
	}
	return principal, true
}

// writeCatalogUnauthorized emits the fixed data-free 401 for a presented but
// unacceptable catalog credential. The challenge carries realm and service but
// deliberately NO scope: the catalog is not a repository-scoped operation.
func (h *Handler) writeCatalogUnauthorized(w http.ResponseWriter, r *http.Request, registryIdentity resolve.RegistryIdentity) {
	w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm=%q,service=%q`, h.AuthRealm, registryIdentity.Host))
	writeError(w, http.StatusUnauthorized, "UNAUTHORIZED", messageCatalogAuthRequired)
}

// catalogDependencyFailure emits the fixed, data-free retryable dependency
// surface for any index or policy failure on the catalog path.
func (h *Handler) catalogDependencyFailure(w http.ResponseWriter, r *http.Request) {
	if h.Metrics != nil {
		h.Metrics.ObserveDependencyFailure(h.requestRegistryLabel(r), observability.DependencyPolicy)
	}
	writeError(w, http.StatusServiceUnavailable, ErrorCodeDependencyUnavailable, messageDependencyUnavailable)
}

// writeCatalogPage filters and paginates the allowed repository names and
// emits the JSON catalog envelope. Filtering happens BEFORE lexical pagination
// so a denied repository never consumes a page slot or appears in a Link.
func (h *Handler) writeCatalogPage(w http.ResponseWriter, r *http.Request, repos []string) {
	nRaw, nPresent, last, err := paginationQuery(r)
	if err != nil {
		writePaginationInvalid(w)
		return
	}
	page, link, err := paginate(repos, nRaw, nPresent, last, r.URL.Path)
	if err != nil {
		writePaginationInvalid(w)
		return
	}
	if page == nil {
		page = []string{}
	}
	if link != "" {
		w.Header().Set("Link", link)
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	body, err := json.Marshal(struct {
		Repositories []string `json:"repositories"`
	}{Repositories: page})
	if err != nil {
		writeError(w, http.StatusInternalServerError, ErrorCodeInternal, messageUnknown)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

// paginationQuery extracts the n/last pagination parameters with PRESENCE
// semantics: a repeated n or last is rejected deterministically rather than
// silently choosing one value.
func paginationQuery(r *http.Request) (nRaw string, nPresent bool, last string, err error) {
	values := r.URL.Query()
	if nValues, ok := values["n"]; ok {
		if len(nValues) != 1 {
			return "", false, "", errPaginationInvalid
		}
		nRaw, nPresent = nValues[0], true
	}
	if lastValues, ok := values["last"]; ok {
		if len(lastValues) != 1 {
			return "", false, "", errPaginationInvalid
		}
		last = lastValues[0]
	}
	return nRaw, nPresent, last, nil
}

// writePaginationInvalid emits the fixed data-free 400 for malformed
// pagination input.
func writePaginationInvalid(w http.ResponseWriter) {
	writeError(w, http.StatusBadRequest, ErrorCodePaginationInvalid, messagePaginationInvalid)
}
