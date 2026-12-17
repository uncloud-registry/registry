package controlplane

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

func TestV1ListPendingInvites(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "invites", "invites.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	id := reg.Registry.ID
	pending, _, err := h.service.CreateInvite(t.Context(), id, owner.ID, "pending@example.com", RoleReader)
	if err != nil {
		t.Fatal(err)
	}
	revoked, _, err := h.service.CreateInvite(t.Context(), id, owner.ID, "revoked@example.com", RoleReader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.RevokeInvite(t.Context(), id, revoked.ID); err != nil {
		t.Fatal(err)
	}
	expired, _, err := h.service.CreateInvite(t.Context(), id, owner.ID, "expired@example.com", RoleReader)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.DB.ExecContext(t.Context(), `update registry_invites set expires_at = ? where id = ?`, "2000-01-01T00:00:00Z", expired.ID); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/registries/" + strconv.FormatInt(id, 10) + "/invites"
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusOK {
		t.Fatalf("list = %d %v", status, body)
	}
	assertV1Schema(t, "PendingInviteList", body)
	invites := body["invites"].([]any)
	if len(invites) != 1 || invites[0].(map[string]any)["email"] != "pending@example.com" || int64(invites[0].(map[string]any)["id"].(float64)) != pending.ID {
		t.Fatalf("invites = %v, want only the pending one", invites)
	}
	raw, _ := json.Marshal(body)
	for _, forbidden := range []string{"token", "manual_url", "accept"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("invite list leaked %q: %s", forbidden, raw)
		}
	}
}

func TestV1ListPendingInvitesRequiresManageMembers(t *testing.T) {
	h := newV1Harness(t)
	owner, _ := h.register(t, "owner2@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "invites2", "invites2.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.DB.ExecContext(t.Context(), `update registries set default_stamp_batch_id = ?, provisioning_state = 'ready' where id = ?`, strings.Repeat("a", 64), reg.Registry.ID); err != nil {
		t.Fatal(err)
	}
	_, token, err := h.service.CreateInvite(t.Context(), reg.Registry.ID, owner.ID, "reader@example.com", RoleReader)
	if err != nil {
		t.Fatal(err)
	}
	reader, readerSession := h.register(t, "reader@example.com")
	if _, err := h.store.AcceptInvite(t.Context(), token, reader); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/invites"
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: readerSession})
	if status != http.StatusNotFound {
		t.Fatalf("reader list = %d %v, want 404", status, body)
	}
	assertV1Error(t, body, "not_found", false)
}

func TestV1ListPendingInvitesStorageFailureIsUnavailable(t *testing.T) {
	h := newV1Harness(t)
	owner, session := h.register(t, "owner3@example.com")
	reg, err := h.service.CreateRegistry(t.Context(), owner.ID, "invites3", "invites3.eth", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.DB.ExecContext(t.Context(), `drop table registry_invites`); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/registries/" + strconv.FormatInt(reg.Registry.ID, 10) + "/invites"
	status, body := h.do(t, v1Req{method: http.MethodGet, path: path, session: session})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("storage failure = %d %v, want 503", status, body)
	}
	assertV1Error(t, body, "chain_unavailable", true)
}
