package controlplane

import (
	"math/big"
	"net/http"
	"strings"
	"testing"
	"time"

	chainpkg "github.com/uncloud-registry/registry/internal/controlplane/chain"
	"github.com/uncloud-registry/registry/internal/controlplane/quote"
)

func newV1CreateHarness(t *testing.T) (*v1Harness, *lifecycleQuotes) {
	t.Helper()
	h := newV1Harness(t)
	q := &lifecycleQuotes{quote: quote.Quote{Depth: 20, UsableBytes: 1 << 20, InitialBalancePerChunk: big.NewInt(10), TotalBZZ: big.NewInt(100), NativeGasCost: big.NewInt(7), ValidUntil: time.Now().Add(time.Hour)}}
	h.service.Quotes = q
	h.service.Postage = &storageChain{economics: chainpkg.Economics{LastPrice: 10, BlockNumber: 100}}
	h.service.BlockTime = 12 * time.Second
	return h, q
}

func (h *v1Harness) createRegistry(t *testing.T, session, body string) (int, map[string]any) {
	t.Helper()
	return h.do(t, v1Req{method: http.MethodPost, path: "/api/v1/registries", session: session, csrf: h.csrf(t, session), body: body})
}

func TestV1CreateDerivesHostAndENSName(t *testing.T) {
	for _, tc := range []struct {
		name    string
		suffix  string
		wantENS any
	}{
		{name: "ens disabled", suffix: "", wantENS: nil},
		{name: "ens suffix", suffix: "uncloud.eth", wantENS: "acme.uncloud.eth"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newV1CreateHarness(t)
			h.service.ENSSuffix = tc.suffix
			_, session := h.register(t, "naming@example.com")
			status, body := h.createRegistry(t, session, `{"slug":"acme"}`)
			if status != http.StatusCreated {
				t.Fatalf("create = %d %v, want 201", status, body)
			}
			assertV1Schema(t, "RegistryDetail", body)
			reg := body["registry"].(map[string]any)
			if reg["host"] != "acme.uncloud-registry.com" {
				t.Fatalf("host = %v, want acme.uncloud-registry.com", reg["host"])
			}
			if reg["ensName"] != tc.wantENS {
				t.Fatalf("ensName = %v, want %v", reg["ensName"], tc.wantENS)
			}
		})
	}
}

func TestV1CreateRejectsRemovedNamingFields(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "removed@example.com")
	for field, body := range map[string]string{
		"host":    `{"slug":"acme","host":"acme.example.com"}`,
		"ensName": `{"slug":"acme","ensName":"acme.eth"}`,
	} {
		status, resp := h.createRegistry(t, session, body)
		if status != http.StatusBadRequest {
			t.Fatalf("%s: status = %d %v, want 400", field, status, resp)
		}
		assertV1Error(t, resp, "validation_failed", false)
		msg := resp["error"].(map[string]any)["message"].(string)
		if !strings.Contains(msg, field) {
			t.Fatalf("%s: message %q must name the removed field", field, msg)
		}
	}
	if q.calls != 0 {
		t.Fatalf("rejected requests must not quote, got %d calls", q.calls)
	}
}

func TestV1CreateQuotesRequestedStorage(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "storage@example.com")
	status, body := h.createRegistry(t, session, `{"slug":"sized","storage":{"sizeBytes":268435456,"durationDays":7,"redundancy":"none"}}`)
	if status != http.StatusCreated {
		t.Fatalf("create = %d %v, want 201", status, body)
	}
	want := RegistryQuoteInputs{SizeBytes: 268435456, DurationDays: 7, Redundancy: "none"}
	if q.inputs != want {
		t.Fatalf("quoted inputs = %+v, want %+v", q.inputs, want)
	}
	id := int64(body["registry"].(map[string]any)["id"].(float64))
	stored, err := h.store.FindRegistryByID(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	_, persisted, err := lifecycleOwnerAndInputs(stored)
	if err != nil || persisted != want {
		t.Fatalf("persisted inputs = %+v (%v), want %+v", persisted, err, want)
	}
}

func TestV1CreateDefaultsStorage(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "defaults@example.com")
	if status, body := h.createRegistry(t, session, `{"slug":"defaults"}`); status != http.StatusCreated {
		t.Fatalf("create = %d %v, want 201", status, body)
	}
	if q.inputs != v1DefaultRegistryStorage {
		t.Fatalf("quoted inputs = %+v, want defaults %+v", q.inputs, v1DefaultRegistryStorage)
	}
}

func TestV1CreateRejectsInvalidStorage(t *testing.T) {
	h, q := newV1CreateHarness(t)
	_, session := h.register(t, "badstorage@example.com")
	for _, storage := range []string{
		`{"sizeBytes":0,"durationDays":7,"redundancy":"none"}`,
		`{"sizeBytes":1,"durationDays":0,"redundancy":"none"}`,
		`{"sizeBytes":1,"durationDays":7,"redundancy":"high"}`,
		`{"sizeBytes":1,"durationDays":7}`,
		`{"sizeBytes":1,"durationDays":7,"redundancy":"none","extra":1}`,
	} {
		status, body := h.createRegistry(t, session, `{"slug":"bad","storage":`+storage+`}`)
		if status != http.StatusBadRequest {
			t.Fatalf("storage %s: status = %d %v, want 400", storage, status, body)
		}
		assertV1Error(t, body, "validation_failed", false)
	}
	if q.calls != 0 {
		t.Fatalf("invalid storage must not quote, got %d calls", q.calls)
	}
}

func TestV1CreateDuplicateSlugConflicts(t *testing.T) {
	h, _ := newV1CreateHarness(t)
	_, session := h.register(t, "dupe@example.com")
	if status, body := h.createRegistry(t, session, `{"slug":"dupe"}`); status != http.StatusCreated {
		t.Fatalf("first create = %d %v", status, body)
	}
	status, body := h.createRegistry(t, session, `{"slug":"dupe"}`)
	if status != http.StatusConflict {
		t.Fatalf("duplicate create = %d %v, want 409", status, body)
	}
	assertV1Error(t, body, "conflict", false)
}
