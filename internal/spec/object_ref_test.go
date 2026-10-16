package spec

import (
	"strings"
	"testing"
)

func refHex(ch byte) string {
	return strings.Repeat(string(ch), 64)
}

// TestCanonicalObjectRef pins the canonical reference normalization used by
// the control-plane reconciler and feed signer: genuine 64-hex refs compare
// case-insensitively, symbolic and malformed refs pass through trimmed but
// otherwise unchanged.
func TestCanonicalObjectRef(t *testing.T) {
	t.Parallel()
	if got := CanonicalObjectRef(refHex('A')); got != refHex('a') {
		t.Fatalf("upper hex must lowercase, got %q", got)
	}
	if got := CanonicalObjectRef("  obj-ref-1  "); got != "obj-ref-1" {
		t.Fatalf("symbolic ref must pass through trimmed, got %q", got)
	}
	if got := CanonicalObjectRef("not-hex"); got != "not-hex" {
		t.Fatalf("malformed ref must pass through, got %q", got)
	}
	if got := CanonicalObjectRef(""); got != "" {
		t.Fatalf("empty ref must stay empty, got %q", got)
	}
}
