package controlplane

import (
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// TestGeneratedFetchClientAgainstRealHTTPServer is intentionally a cross
// language acceptance. The Go side owns the actual HTTPServer and the Node
// side owns FetchApiClient; no response or route is recreated in JavaScript.
// Keep this test opt-in for normal package runs because it requires the
// dashboard's installed Node dependencies.
func TestGeneratedFetchClientAgainstRealHTTPServer(t *testing.T) {
	if os.Getenv("RUN_TS_HTTP_CONFORMANCE") != "1" {
		t.Skip("set RUN_TS_HTTP_CONFORMANCE=1 to run the generated-client boundary gate")
	}
	h := newV1Harness(t)
	owner, session := h.register(t, "generated-client-conformance@example.test")
	target, _ := h.register(t, "generated-client-target@example.test")
	h.service.Publisher = newMemPublisher()
	h.service.LifecycleProvisioningAvailable = true
	created, err := h.service.CreateRegistry(t.Context(), owner.ID, "generated-client-state", "generated-client-state.eth", false, "")
	if err != nil {
		t.Fatalf("seed registry: %v", err)
	}
	targetMembership, err := h.store.CreateMembership(t.Context(), Membership{RegistryID: created.Registry.ID, UserID: target.ID, Role: RoleWriter})
	if err != nil {
		t.Fatalf("seed target membership: %v", err)
	}
	if _, err := h.store.DB.ExecContext(t.Context(), `update registries set provisioning_state = 'ready', policy_pending = 0, default_stamp_batch_id = ? where id = ?`, strings.Repeat("a", 64), created.Registry.ID); err != nil {
		t.Fatalf("seed registry state: %v", err)
	}
	invite, inviteToken, err := h.service.CreateInvite(t.Context(), created.Registry.ID, owner.ID, "generated-client-invite@example.test", RoleReader)
	if err != nil {
		t.Fatalf("seed invite: %v", err)
	}
	server := httptest.NewServer(h.handler)
	t.Cleanup(server.Close)

	_, thisFile, _, _ := runtime.Caller(0)
	dashboardDir := filepath.Join(filepath.Dir(thisFile), "..", "..", "dashboard")
	cmd := exec.Command("npm", "run", "test", "--", "--run", "tests/generated-client-go-conformance.test.ts")
	cmd.Dir = dashboardDir
	cmd.Env = append(os.Environ(),
		"RUN_TS_HTTP_CONFORMANCE=",
		"TS_CONFORMANCE_BASE_URL="+server.URL,
		"TS_CONFORMANCE_SESSION="+session,
		"TS_CONFORMANCE_CSRF="+h.csrf(t, session),
		"TS_CONFORMANCE_COOKIE_NAME="+sessionCookieName,
		"TS_CONFORMANCE_REGISTRY_ID="+fmt.Sprint(created.Registry.ID),
		"TS_CONFORMANCE_MEMBER_ID="+fmt.Sprint(targetMembership.ID),
		"TS_CONFORMANCE_INVITE_ID="+fmt.Sprint(invite.ID),
		"TS_CONFORMANCE_INVITE_TOKEN="+inviteToken,
		"TS_CONFORMANCE_BATCH_ID="+strings.Repeat("a", 64),
	)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("generated TypeScript client conformance failed: %v\n%s", err, output)
	}
}
