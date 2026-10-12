package chunkstore

import (
	"strings"
	"testing"
)

func urlsOf(gws []*Gateway) []string {
	out := make([]string, len(gws))
	for i, g := range gws {
		out[i] = g.URL()
	}
	return out
}

func TestParseGatewaysRejects(t *testing.T) {
	tests := []struct {
		name       string
		in         string
		wantSecret string
	}{
		{name: "empty", in: ""},
		{name: "whitespace only", in: "   \t "},
		{name: "no scheme", in: "example.com:1633"},
		{name: "missing host", in: "http://"},
		{name: "ftp scheme", in: "ftp://gw.example.com"},
		{name: "userinfo", in: "http://user:s3cr3t@gw.example.com", wantSecret: "s3cr3t"},
		{name: "query string", in: "http://gw.example.com/chunks?token=s3cr3t", wantSecret: "s3cr3t"},
		{name: "fragment", in: "http://gw.example.com/chunks#frag"},
		{name: "empty element", in: "http://a.example.com,,http://b.example.com"},
		{name: "duplicate", in: "http://gw.example.com,http://gw.example.com"},
		{name: "duplicate host case and trailing slash", in: "https://GW.example.com/,https://gw.example.com"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gws, err := ParseGateways(tt.in)
			if err == nil {
				t.Fatalf("ParseGateways(%q) = %v, want error", tt.in, urlsOf(gws))
			}
			if gws != nil {
				t.Fatalf("ParseGateways(%q) returned gateways alongside an error: %v", tt.in, urlsOf(gws))
			}
			if tt.wantSecret != "" && strings.Contains(err.Error(), tt.wantSecret) {
				t.Fatalf("error leaks secret %q: %v", tt.wantSecret, err)
			}
			if tt.in != "" && strings.Contains(err.Error(), tt.in) {
				t.Fatalf("error echoes the whole input %q: %v", tt.in, err)
			}
		})
	}
}

func TestParseGatewaysEmptyElementNamesPosition(t *testing.T) {
	_, err := ParseGateways("http://a.example.com,,http://b.example.com")
	if err == nil {
		t.Fatal("want error for an empty element")
	}
	if !strings.Contains(err.Error(), "gateway 2") {
		t.Fatalf("error should name position 2, got %v", err)
	}
}

func TestParseGatewaysOK(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want []string
	}{
		{
			name: "one URL",
			in:   "http://gw.example.com",
			want: []string{"http://gw.example.com"},
		},
		{
			name: "two URLs with spaces and trailing slash",
			in:   "  http://a.example.com/ , https://b.example.com/  ",
			want: []string{"http://a.example.com", "https://b.example.com"},
		},
		{
			name: "mixed-case scheme",
			in:   "HTTP://gw.example.com",
			want: []string{"http://gw.example.com"},
		},
		{
			name: "mixed-case host",
			in:   "https://GW.Example.COM",
			want: []string{"https://gw.example.com"},
		},
		{
			name: "IPv6 literal",
			in:   "http://[::1]:1633",
			want: []string{"http://[::1]:1633"},
		},
		{
			name: "path prefix",
			in:   "https://gw.example.com/bee",
			want: []string{"https://gw.example.com/bee"},
		},
		{
			name: "same host different paths is not a duplicate",
			in:   "https://gw.example.com/a,https://gw.example.com/b",
			want: []string{"https://gw.example.com/a", "https://gw.example.com/b"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gws, err := ParseGateways(tt.in)
			if err != nil {
				t.Fatalf("ParseGateways(%q): %v", tt.in, err)
			}
			if len(gws) != len(tt.want) {
				t.Fatalf("got %d gateways %v, want %d %v", len(gws), urlsOf(gws), len(tt.want), tt.want)
			}
			for i, g := range gws {
				if got := g.URL(); got != tt.want[i] {
					t.Errorf("gateway %d URL = %q, want %q", i+1, got, tt.want[i])
				}
			}
		})
	}
}

func TestGatewaysFromEnv(t *testing.T) {
	t.Setenv(EnvGateways, "http://a.example.com, https://b.example.com/")
	gws, err := GatewaysFromEnv()
	if err != nil {
		t.Fatalf("GatewaysFromEnv: %v", err)
	}
	want := []string{"http://a.example.com", "https://b.example.com"}
	for i, g := range gws {
		if got := g.URL(); got != want[i] {
			t.Errorf("gateway %d URL = %q, want %q", i+1, got, want[i])
		}
	}
}

func TestGatewaysFromEnvUnset(t *testing.T) {
	t.Setenv(EnvGateways, "")
	if _, err := GatewaysFromEnv(); err == nil {
		t.Fatal("want an error when CHUNKSTORE_GATEWAYS is empty")
	}
}
