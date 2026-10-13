package controlplane

import (
	"os"
	"sync"
	"testing"
)

// TestMain provides a package-level TEST MODE: with
// CONTROLPLANE_TEST_WRITE_GATE=1 the whole controlplane test binary runs with a
// real non-reentrant write gate installed on every Store (via
// writeGateTestOverride, consulted by withWriteTx when Store.WriteGate is nil),
// so the existing suite exercises the shared-gate path once. A nested
// withWriteTx would deadlock and be caught by -timeout. Production never sets
// the override.
func TestMain(m *testing.M) {
	if os.Getenv("CONTROLPLANE_TEST_WRITE_GATE") == "1" {
		writeGateTestOverride = &sync.Mutex{}
	}
	os.Exit(m.Run())
}
