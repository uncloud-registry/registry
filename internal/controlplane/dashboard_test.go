package controlplane

import (
	"bytes"
	"embed"
	"encoding/json"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/common/expfmt"
	"github.com/uncloud-registry/registry/internal/auth"
	"github.com/uncloud-registry/registry/internal/observability"
)

// This separate embed mirrors the production asset inventory only to derive a
// real asset path for the route test; it deliberately does not pin a build hash.
//
//go:embed dashboard_dist/_next/static
var dashboardTestFiles embed.FS

func TestDashboardRoutesAndSecurityBoundary(t *testing.T) {
	harness := newV1Harness(t)
	server := NewDashboardHTTPHandler(harness.handler)
	request := func(method, path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "http://controlplane.test"+path, nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, req)
		return recorder
	}

	canonical := []string{
		"/login", "/register", "/registries", "/registries/new",
		"/registries/42/repositories", "/registries/42/members",
		"/registries/42/storage", "/registries/42/settings", "/accept",
	}
	approvedRepository := []string{"/registries/42/repositories/org/app", "/registries/42/repositories/org/app/", "/registries/42/repositories/backend/api", "/registries/42/repositories/api/app"}
	var approved []string
	for _, base := range canonical {
		approved = append(approved, base, base+"/")
	}
	approved = append(approved, approvedRepository...)
	approved = append(approved, "/registries/9007199254740991/repositories", "/registries/9007199254740991/repositories/org/app")
	for _, route := range approved {
		resp := request(http.MethodGet, route)
		body, _ := io.ReadAll(resp.Result().Body)
		if resp.Code != http.StatusOK || !strings.Contains(string(body), "uncloud-registry dashboard") {
			t.Fatalf("GET %s = %d %q, want dashboard shell", route, resp.Code, body)
		}
		if got := resp.Header().Get("Cache-Control"); got != "no-cache" {
			t.Fatalf("GET %s Cache-Control = %q, want no-cache", route, got)
		}
		if strings.Contains(string(body), "<script>") || strings.Contains(string(body), "<style>") {
			t.Fatalf("GET %s returned inline executable content", route)
		}
		if got := resp.Header().Get("Content-Security-Policy"); !strings.Contains(got, "script-src 'self'") || strings.Contains(got, "unsafe-inline") {
			t.Fatalf("GET %s CSP = %q, want strict self-only scripts", route, got)
		}
		if resp.Header().Get("X-Content-Type-Options") != "nosniff" || resp.Header().Get("X-Frame-Options") != "DENY" || resp.Header().Get("Referrer-Policy") != "no-referrer" {
			t.Fatalf("GET %s missing dashboard security headers: %+v", route, resp.Header())
		}
	}

	for _, path := range []string{
		"/api/v1/session", "/token", "/internal/feed", "/livez", "/readyz", "/metrics",
		"/registries/42", "/unknown", "/registries//members", "/api//v1/session",
		"/registries/0/repositories", "/registries/42/repositories/..%2Fmembers",
		"/registries/9007199254740992/repositories", "/registries/1234567890123456789012345/repositories/org/app",
		"/registries/42/repositories//", "/registries/42/repositories/org//app",
		"/registries/42/repositories/org/../app", "/registries/42/repositories/org%2Fapp",
		"/registries/42/repositories/org%5Capp",
		"/ui", "/ui/login", "/ui/registries", "/ui/invites/accept",
	} {
		resp := request(http.MethodGet, path)
		body, _ := io.ReadAll(resp.Result().Body)
		if strings.Contains(string(body), "uncloud-registry dashboard") {
			t.Fatalf("GET %s received dashboard HTML with status %d", path, resp.Code)
		}
	}
	for _, path := range []string{
		"/registries/42/repositories//app", "/registries/42/repositories/org//app",
		"/registries/42/repositories/org%2Fapp", "/registries/42/repositories/org%5Capp",
		"/registries/42/repositories/org/../app",
	} {
		if resp := request(http.MethodGet, path); resp.Code != http.StatusNotFound {
			t.Fatalf("GET %s = %d, want 404", path, resp.Code)
		}
	}
	// Retired template POST routes must be ordinary unknown paths and must not
	// reach registration or any other state-changing handler.
	post := httptest.NewRequest(http.MethodPost, "http://controlplane.test/ui/register", strings.NewReader("email=retired@example.com&password=password123"))
	post.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	postRec := httptest.NewRecorder()
	server.ServeHTTP(postRec, post)
	if postRec.Code != http.StatusNotFound {
		t.Fatalf("POST /ui/register = %d, want 404", postRec.Code)
	}
	if _, err := harness.service.Store.FindUserByEmail(t.Context(), "retired@example.com"); err == nil {
		t.Fatal("retired /ui/register mutated user state")
	}

	assetPath := ""
	_ = fs.WalkDir(dashboardTestFiles, "dashboard_dist/_next/static", func(name string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && filepath.Ext(name) == ".css" && assetPath == "" {
			assetPath = "/" + strings.TrimPrefix(name, "dashboard_dist/")
		}
		return nil
	})
	if assetPath == "" {
		t.Fatal("embedded dashboard has no CSS asset")
	}
	asset := request(http.MethodGet, assetPath)
	if asset.Code != http.StatusOK || !strings.Contains(asset.Header().Get("Content-Type"), "text/css") {
		t.Fatalf("hashed asset = %d %q, want CSS", asset.Code, asset.Header().Get("Content-Type"))
	}
	if got := asset.Header().Get("Cache-Control"); got != "public, max-age=31536000, immutable" {
		t.Fatalf("hashed asset cache = %q", got)
	}
	missing := request(http.MethodGet, "/_next/static/css/missing.css")
	if missing.Code != http.StatusNotFound || strings.Contains(missing.Body.String(), "uncloud-registry dashboard") {
		t.Fatalf("missing static asset = %d %q, want non-dashboard 404", missing.Code, missing.Body.String())
	}

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodOptions} {
		resp := request(method, "/login")
		if strings.Contains(resp.Body.String(), "uncloud-registry dashboard") {
			t.Fatalf("%s /login received dashboard shell", method)
		}
	}
	for _, path := range approved {
		resp := request(http.MethodHead, path)
		if resp.Code != http.StatusOK || resp.Body.Len() != 0 || resp.Result().ContentLength <= 0 {
			t.Fatalf("HEAD %s = %d body=%d, want empty 200", path, resp.Code, resp.Body.Len())
		}
	}
}

func gatherMetrics(in *observability.Instrumentation) (string, error) {
	families, err := in.Registry.Gather()
	if err != nil {
		return "", err
	}
	var out bytes.Buffer
	encoder := expfmt.NewEncoder(&out, expfmt.FmtText)
	for _, family := range families {
		if err := encoder.Encode(family); err != nil {
			return "", err
		}
	}
	return out.String(), nil
}

func TestDashboardUsesHTTPServerSecurityAndTelemetry(t *testing.T) {
	harness := newV1Harness(t)
	metrics := observability.New()
	var logs bytes.Buffer
	server := NewHTTPServer(harness.service, auth.SubjectResolver{Tokens: harness.tokens})
	hs := server.(*HTTPServer)
	hs.Metrics = metrics
	hs.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	hs.EnableDashboard()
	rootReq := httptest.NewRequest(http.MethodGet, "http://controlplane.test/", nil)
	rootRec := httptest.NewRecorder()
	hs.ServeHTTP(rootRec, rootReq)
	if rootRec.Code != http.StatusFound || rootRec.Header().Get("Location") != "/registries" {
		t.Fatalf("dashboard root = %d Location=%q, want redirect to /registries", rootRec.Code, rootRec.Header().Get("Location"))
	}
	logs.Reset()

	req := httptest.NewRequest(http.MethodGet, "http://controlplane.test/login", nil)
	rec := httptest.NewRecorder()
	hs.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("X-Request-Id") == "" {
		t.Fatalf("dashboard response = %d request-id=%q", rec.Code, rec.Header().Get("X-Request-Id"))
	}
	if !strings.Contains(logs.String(), `"action":"ui"`) || !strings.Contains(logs.String(), `"status":200`) {
		t.Fatalf("dashboard request was not classified in telemetry: %s", logs.String())
	}
	metricText, err := gatherMetrics(metrics)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(metricText, `operation="ui"`) || !strings.Contains(metricText, `result="success"`) {
		t.Fatalf("dashboard request missing UI success metric: %s", metricText)
	}

	var logEntry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(logs.Bytes()), &logEntry); err != nil {
		t.Fatalf("request log is not JSON: %v", err)
	}
}
