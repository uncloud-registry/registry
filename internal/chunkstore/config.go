package chunkstore

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"unicode"
)

// EnvGateways holds the comma-separated Bee gateway base URLs.
const EnvGateways = "CHUNKSTORE_GATEWAYS"

const (
	// maxGatewaysInput bounds the raw environment value.
	maxGatewaysInput = 8192
	// maxGateways entries bounds how many gateways one config may hold.
	maxGateways = 64
)

// ParseGateways parses a comma-separated list of gateway base URLs. Entries are
// returned in input order; an empty entry, an unsupported scheme, a missing
// host, a bad port, embedded credentials, a query or a fragment, or any
// whitespace/control character is an error. Errors name only the 1-based
// position, never the URL, so nothing that might hold a secret can reach a log
// line.
func ParseGateways(csv string) ([]*Gateway, error) {
	if strings.TrimSpace(csv) == "" {
		return nil, errors.New("no gateways configured")
	}
	if len(csv) > maxGatewaysInput {
		return nil, fmt.Errorf("gateway config exceeds %d bytes", maxGatewaysInput)
	}
	parts := strings.Split(csv, ",")
	if len(parts) > maxGateways {
		return nil, fmt.Errorf("too many gateways: %d entries (max %d)", len(parts), maxGateways)
	}
	gws := make([]*Gateway, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for i, raw := range parts {
		pos := i + 1
		entry := strings.TrimSpace(raw)
		if entry == "" {
			return nil, fmt.Errorf("gateway %d: empty entry", pos)
		}
		key, err := parseGatewayURL(entry)
		if err != nil {
			return nil, fmt.Errorf("gateway %d: %w", pos, err)
		}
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

// parseGatewayURL validates one entry and returns the canonical form the
// Gateway will use: scheme and host lower-cased (except a case-sensitive IPv6
// zone), every trailing slash stripped to match NewGateway, and the parsed
// representation re-serialised. The error never embeds the entry.
func parseGatewayURL(entry string) (string, error) {
	// A literal '?' or '#' anywhere is rejected: net/url otherwise discards an
	// empty query/fragment, hiding ForceQuery and empty fragments.
	if strings.ContainsAny(entry, "?#") {
		return "", errors.New("query, fragment or credentials not allowed in gateway URL")
	}
	for _, r := range entry {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return "", errors.New("whitespace or control characters not allowed in gateway URL")
		}
	}
	u, err := url.Parse(entry)
	if err != nil {
		// net/url embeds the raw input in the error; never format it.
		return "", errors.New("invalid URL")
	}
	u.Scheme = strings.ToLower(u.Scheme)
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", errors.New("scheme must be http or https")
	}
	if u.Hostname() == "" {
		return "", errors.New("missing host")
	}
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n < 1 || n > 65535 {
			return "", errors.New("port must be a number in 1..65535")
		}
	}
	if u.User != nil {
		return "", errors.New("query, fragment or credentials not allowed in gateway URL")
	}
	// Lower-case the host, but preserve the case of a scoped IPv6 zone, which
	// is case-sensitive and lives in the host name.
	if !strings.Contains(u.Host, "%") {
		u.Host = strings.ToLower(u.Host)
	}
	return strings.TrimRight(u.String(), "/"), nil
}
