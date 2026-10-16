package main

import (
	"strings"
	"testing"
)

// TestBackendSelectorRejectsLegacyBeeValue pins that the legacy `bee` selector
// value is gone: only `memory` and `chunk` are accepted, so `bee` is an
// unsupported backend (no compatibility shim).
func TestBackendSelectorRejectsLegacyBeeValue(t *testing.T) {
	t.Setenv("REGISTRY_BACKEND", "bee")
	_, err := buildHandler()
	if err == nil || !strings.Contains(err.Error(), "unsupported REGISTRY_BACKEND") {
		t.Fatalf("legacy `bee` value must be unsupported, got %v", err)
	}
}

// TestBackendSelectorChunkRequiresGateways pins that the honest `chunk`
// production value selects the chunk-gateway backend and fails closed, naming
// CHUNKSTORE_GATEWAYS, when no gateway is configured.
func TestBackendSelectorChunkRequiresGateways(t *testing.T) {
	t.Setenv("REGISTRY_BACKEND", "chunk")
	t.Setenv("CHUNKSTORE_GATEWAYS", "")
	_, err := buildHandler()
	if err == nil || !strings.Contains(err.Error(), "CHUNKSTORE_GATEWAYS is required") {
		t.Fatalf("chunk backend without gateways must fail closed, got %v", err)
	}
}

// TestBackendSelectorDefaultsToMemory pins that an absent selector still routes
// to the in-memory backend (the local/test default), not to the chunk backend.
func TestBackendSelectorDefaultsToMemory(t *testing.T) {
	clearRegistryAuthEnv()
	t.Setenv("REGISTRY_BACKEND", "")
	// Memory mode requires verification config, so an unconfigured default must
	// fail with an auth/config error rather than the chunk-gateway error.
	_, err := buildHandler()
	if err == nil {
		t.Fatal("unconfigured default must fail (memory requires verification config)")
	}
	if strings.Contains(err.Error(), "CHUNKSTORE_GATEWAYS") {
		t.Fatalf("absent selector must not route to the chunk backend, got %v", err)
	}
}
