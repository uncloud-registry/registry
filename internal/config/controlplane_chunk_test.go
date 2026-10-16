package config

import (
	"strings"
	"testing"

	"github.com/uncloud-registry/registry/internal/chunkstore"
)

// TestChunkGatewaysSelection pins the CHUNKSTORE_GATEWAYS selection rules:
// production requires at least one gateway (the chunk network is the sole
// production backend), the internal listener pair is required exactly when the
// backend is configured, development may omit the backend, the raw trimmed
// value is kept on the config, and a malformed gateway list is rejected
// data-free.
func TestChunkGatewaysSelection(t *testing.T) {
	const gw = "https://gateway.example.test"

	t.Run("chunk with internal pair ok", func(t *testing.T) {
		m := prodEnv(nil)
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
		m[envInternalAddr] = ""
		m[envInternalSecretFile] = ""
		if _, err := loadValidated(t, m); err == nil {
			t.Fatal("chunk backend without the internal pair must be rejected")
		} else if !strings.Contains(err.Error(), "CHUNKSTORE_GATEWAYS") {
			t.Fatalf("error must name CHUNKSTORE_GATEWAYS: %v", err)
		}
	})

	t.Run("internal pair without backend rejected", func(t *testing.T) {
		m := devBase(nil)
		m[envInternalAddr] = "127.0.0.1:8089"
		m[envInternalSecretFile] = "/var/secrets/internal"
		if _, err := loadValidated(t, m); err == nil {
			t.Fatal("the internal listener pair without a chunk backend must be rejected")
		} else if !strings.Contains(err.Error(), chunkstore.EnvGateways) {
			t.Fatalf("error must name CHUNKSTORE_GATEWAYS: %v", err)
		}
	})

	t.Run("production requires gateways", func(t *testing.T) {
		m := prodEnv(nil)
		m[chunkstore.EnvGateways] = ""
		if _, err := loadValidated(t, m); err == nil {
			t.Fatal("production without CHUNKSTORE_GATEWAYS must be rejected")
		} else if !strings.Contains(err.Error(), chunkstore.EnvGateways) {
			t.Fatalf("error must name CHUNKSTORE_GATEWAYS: %v", err)
		}
	})

	t.Run("development may omit gateways", func(t *testing.T) {
		if _, err := loadValidated(t, devBase(nil)); err != nil {
			t.Fatalf("development without gateways must stay valid: %v", err)
		}
	})

	t.Run("malformed gateway list is data-free", func(t *testing.T) {
		m := prodEnv(nil)
		m[chunkstore.EnvGateways] = "ftp://secret-gateway.example.test?token=abc"
		_, err := loadValidated(t, m)
		if err == nil {
			t.Fatal("malformed gateway list must be rejected")
		}
		if strings.Contains(err.Error(), "secret-gateway.example.test") || strings.Contains(err.Error(), "token") {
			t.Fatalf("gateway error must not echo the URL: %v", err)
		}
	})
}
