package controlplane

import (
	"net/http"
	"testing"
)

func TestV1PreCreateQuote(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "quote@example.com")
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/quote?sizeBytes=268435456&durationDays=7&redundancy=none", session: session})
	if status != http.StatusOK {
		t.Fatalf("quote = %d %v, want 200", status, body)
	}
	assertV1Schema(t, "StorageQuote", body)
	if body["totalBzz"] != "100" || body["nativeGasCost"] != "7" {
		t.Fatalf("quote amounts = %v", body)
	}
	if q.owner != precreateQuoteOwner {
		t.Fatalf("pre-create quote owner = %s, want placeholder %s", q.owner, precreateQuoteOwner)
	}
	if q.inputs != (RegistryQuoteInputs{SizeBytes: 268435456, DurationDays: 7, Redundancy: "none"}) {
		t.Fatalf("quoted inputs = %+v", q.inputs)
	}
	var count int
	if err := h.store.DB.QueryRowContext(t.Context(), `select count(*) from registries`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("pre-create quote must not persist a registry: count=%d err=%v", count, err)
	}
}

func TestV1PreCreateQuoteRejectsBadQuery(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "badquote@example.com")
	for _, query := range []string{
		"",
		"?sizeBytes=1&durationDays=7",
		"?sizeBytes=0&durationDays=7&redundancy=none",
		"?sizeBytes=1&durationDays=7&redundancy=high",
		"?sizeBytes=01&durationDays=7&redundancy=none",
		"?sizeBytes=1&durationDays=7&redundancy=none&extra=1",
		"?sizeBytes=1&sizeBytes=2&durationDays=7&redundancy=none",
	} {
		status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/quote" + query, session: session})
		if status != http.StatusBadRequest {
			t.Fatalf("query %q: status = %d %v, want 400", query, status, body)
		}
		assertV1Error(t, body, "validation_failed", false)
	}
	if q.calls != 0 {
		t.Fatalf("bad queries must not quote, got %d", q.calls)
	}
}

func TestV1PreCreateQuoteRequiresSession(t *testing.T) {
	h, _ := newV1CreateHarness(t)
	status, body := h.do(t, v1Req{method: http.MethodGet, path: "/api/v1/quote?sizeBytes=1&durationDays=7&redundancy=none"})
	if status != http.StatusUnauthorized {
		t.Fatalf("anonymous quote = %d %v, want 401", status, body)
	}
}
