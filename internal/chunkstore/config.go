package chunkstore

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
)

// EnvGateways holds the comma-separated Bee gateway base URLs.
const EnvGateways = "CHUNKSTORE_GATEWAYS"

// ParseGateways parses a comma-separated list of gateway base URLs. Entries are
// returned in input order; an empty entry, an unsupported scheme, a missing
// host, embedded credentials or a query/fragment are errors. Errors name only
// the 1-based position, never the URL, so nothing that might hold a secret can
// reach a log line.
func ParseGateways(csv string) ([]*Gateway, error) {
	if strings.TrimSpace(csv) == "" {
		return nil, errors.New("no gateways configured")
	}
	parts := strings.Split(csv, ",")
	gws := make([]*Gateway, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for i, raw := range parts {
		pos := i + 1
		entry := strings.TrimSpace(raw)
		if entry == "" {
			return nil, fmt.Errorf("gateway %d: empty entry", pos)
		}
		u, err := parseGatewayURL(entry)
		if err != nil {
			return nil, fmt.Errorf("gateway %d: %w", pos, err)
		}
		key := u.String()
		if _, dup := seen[key]; dup {
			return nil, fmt.Errorf("gateway %d: duplicate of an earlier gateway", pos)
		}
		seen[key] = struct{}{}
		gws = append(gws, NewGateway(key, nil))
	}
	return gws, nil
}

// GatewaysFromEnv parses EnvGateways; an UNSET variable is an error.
func GatewaysFromEnv() ([]*Gateway, error) {
	return ParseGateways(os.Getenv(EnvGateways))
}

// parseGatewayURL validates one entry and returns its normalised form: scheme
// and host lower-cased, one trailing slash stripped. The error never embeds the
// entry (net/url parse errors do), only the cause.
func parseGatewayURL(entry string) (*url.URL, error) {
	u, err := url.Parse(entry)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			return nil, fmt.Errorf("invalid URL: %v", ue.Err)
		}
		return nil, errors.New("invalid URL")
	}
	u.Scheme = strings.ToLower(u.Scheme)
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, errors.New("scheme must be http or https")
	}
	if u.Host == "" {
		return nil, errors.New("missing host")
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("credentials in gateway URL not allowed")
	}
	u.Host = strings.ToLower(u.Host)
	u.Path = strings.TrimSuffix(u.Path, "/")
	return u, nil
}
