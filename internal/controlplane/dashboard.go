package controlplane

import (
	"embed"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"regexp"
	"strconv"
	"strings"
)

// dashboardFiles is replaced by the checked-in output of the pinned dashboard
// build. Keeping the embed root private prevents callers from serving arbitrary
// files from the source tree.
//
//go:embed dashboard_dist/index.html dashboard_dist/_next/static
var dashboardFiles embed.FS

var dashboardRegistryRoute = regexp.MustCompile(`^/registries/[1-9][0-9]*/(repositories|members|storage|settings)/?$`)
var dashboardRepositoryRoute = regexp.MustCompile(`^/registries/[1-9][0-9]*/repositories/([a-z0-9][a-z0-9._-]*)(/[a-z0-9][a-z0-9._-]*)*/?$`)

func dashboardRegistryIDInRange(p string) bool {
	parts := strings.SplitN(strings.TrimPrefix(p, "/registries/"), "/", 2)
	id, err := strconv.ParseUint(parts[0], 10, 53)
	return err == nil && id > 0
}

// NewDashboardHTTPHandler adds the embedded dashboard to the public control
// plane without changing API, token, internal, or operational routing.
func NewDashboardHTTPHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !serveDashboardRequest(w, r) {
			next.ServeHTTP(w, r)
		}
	})
}

// serveDashboardRequest serves only the embedded dashboard surface and reports
// whether it claimed the request. Keeping this decision inside HTTPServer's
// secured route path ensures shell and asset requests receive request IDs,
// request logs, metrics, and the common security boundary.
func serveDashboardRequest(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	if r.URL.Path == "/" {
		http.Redirect(w, r, "/registries", http.StatusFound)
		return true
	}
	if !strings.Contains(strings.ToLower(r.URL.EscapedPath()), "%2f") && !strings.Contains(strings.ToLower(r.URL.EscapedPath()), "%5c") && isDashboardShellPath(r.URL.Path) {
		serveDashboardFile(w, r, "index.html", false)
		return true
	}
	if !strings.HasPrefix(r.URL.Path, "/_next/static/") {
		return false
	}
	name := strings.TrimPrefix(r.URL.Path, "/")
	if !strings.Contains(path.Base(name), ".") {
		return false
	}
	serveDashboardFile(w, r, name, true)
	return true
}

func isDashboardShellPath(p string) bool {
	switch p {
	case "/login", "/login/", "/register", "/register/", "/registries", "/registries/", "/registries/new", "/registries/new/", "/accept", "/accept/":
		return true
	default:
		if dashboardRegistryRoute.MatchString(p) && dashboardRegistryIDInRange(p) {
			return true
		}
		if !dashboardRepositoryRoute.MatchString(p) || !dashboardRegistryIDInRange(p) || strings.Contains(p, "..") {
			return false
		}
		name := strings.SplitN(p, "/repositories/", 2)[1]
		name = strings.TrimSuffix(name, "/")
		// Repository names may legitimately contain segments such as "api";
		// service prefixes only matter at the start of the path.
		return len(name) <= 200
	}
}

func serveDashboardFile(w http.ResponseWriter, r *http.Request, name string, immutable bool) {
	if name == "" || strings.Contains(name, "//") || !fs.ValidPath(name) {
		http.NotFound(w, r)
		return
	}
	file, err := dashboardFiles.Open("dashboard_dist/" + name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.IsDir() {
		http.NotFound(w, r)
		return
	}
	data, err := io.ReadAll(file)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	contentType := mime.TypeByExtension(path.Ext(name))
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'self'; form-action 'self'; object-src 'none'")
	if immutable {
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	} else {
		w.Header().Set("Cache-Control", "no-cache")
	}
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(data)
}
