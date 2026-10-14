package config

import (
	"strings"
	"testing"

	"github.com/uncloud-registry/registry/internal/chunkstore"
)

// TestChunkGatewaysSelection pins the CHUNKSTORE_GATEWAYS selection rules:
// chunk and Bee backends are mutually exclusive, the internal listener pair is
// required exactly when either backend is configured, the raw trimmed value is
// kept on the config, and a malformed gateway list is rejected data-free.
func TestChunkGatewaysSelection(t *testing.T) {
	const gw = "https://gateway.example.test"

	internalPair := func(base map[string]string) map[string]string {
		base[envInternalAddr] = "127.0.0.1:8089"
		base[envInternalSecretFile] = "/var/secrets/internal"
		return base
	}

	t.Run("chunk with internal pair ok", func(t *testing.T) {
		m := internalPair(prodEnv(nil))
		m[chunkstore.EnvGateways] = "  " + gw + "  "
		cfg, err := loadValidated(t, m)
		if err != nil {
			t.Fatalf("chunk backend with internal pair rejected: %v", err)
		}
		if cfg.ChunkGateways != gw {
			t.Fatalf("ChunkGateways = %q, want the RAW trimmed value %q", cfg.ChunkGateways, gw)
		}
	})

	t.Run("chunk without internal pair rejected", func(t *testing.T) {
		m := prodEnv(nil)
		m[chunkstore.EnvGateways] = gw
		if _, err := loadValidated(t, m); err == nil {
			t.Fatal("chunk backend without the internal pair must be rejected")
		} else if !strings.Contains(err.Error(), "CHUNKSTORE_GATEWAYS") {
			t.Fatalf("error must name CHUNKSTORE_GATEWAYS: %v", err)
		}
	})

	t.Run("both backends mutually exclusive", func(t *testing.T) {
		m := internalPair(prodEnv(map[string]string{envBeeAPIURL: "https://bee.example.test"}))
		m[chunkstore.EnvGateways] = gw
		_, err := loadValidated(t, m)
		if err == nil {
			t.Fatal("setting both backends must be rejected")
		}
		msg := err.Error()
		if !strings.Contains(msg, chunkstore.EnvGateways) || !strings.Contains(msg, envBeeAPIURL) {
			t.Fatalf("error must name both variable NAMES only: %v", err)
		}
		if strings.Contains(msg, "gateway.example.test") || strings.Contains(msg, "bee.example.test") {
			t.Fatalf("error must not echo a URL: %v", err)
		}
	})

	t.Run("malformed gateway list is data-free", func(t *testing.T) {
		m := internalPair(prodEnv(nil))
		m[chunkstore.EnvGateways] = "ftp://secret-gateway.example.test?token=abc"
		_, err := loadValidated(t, m)
		if err == nil {
			t.Fatal("malformed gateway list must be rejected")
		}
		if strings.Contains(err.Error(), "secret-gateway.example.test") || strings.Contains(err.Error(), "token") {
			t.Fatalf("gateway error must not echo the URL: %v", err)
		}
	})

	t.Run("neither set unchanged", func(t *testing.T) {
		m := prodEnv(nil)
		m[chunkstore.EnvGateways] = ""
		if _, err := loadValidated(t, m); err != nil {
			t.Fatalf("neither backend configured must stay valid: %v", err)
		}
	})
}
