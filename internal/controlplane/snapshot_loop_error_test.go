package controlplane

import (
	"bytes"
	"encoding/hex"
	"errors"
	"log/slog"
	"strings"
	"testing"

	dto "github.com/prometheus/client_model/go"

	"github.com/uncloud-registry/registry/internal/observability"
)

func snapshotLoopGather(t *testing.T, in *observability.Instrumentation) *dto.MetricFamily {
	t.Helper()
	mfs, err := in.Registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() == observability.MetricSnapshotLoopErrors {
			return mf
		}
	}
	t.Fatal("snapshot loop error family not found")
	return nil
}

func snapshotLoopCounter(t *testing.T, mf *dto.MetricFamily) float64 {
	t.Helper()
	var total float64
	for _, m := range mf.GetMetric() {
		total += m.GetCounter().GetValue()
	}
	return total
}

// TestSnapshotLoopOnErrorIsDataFree proves the production OnError callback logs
// a fixed, data-free record and increments the no-label counter, never echoing
// the raw error, batch id, reference, URL, key, or repo.
func TestSnapshotLoopOnErrorIsDataFree(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	metrics := observability.New()

	var id [32]byte
	for i := range id {
		id[i] = byte(i + 1)
	}
	raw := errors.New("SECRET-REF-9f3a batch 01020304 https://bee.example/key")

	handler := SnapshotLoopOnError(logger, metrics)
	handler(id, raw)

	logged := buf.String()
	for _, leak := range []string{"SECRET-REF-9f3a", hex.EncodeToString(id[:])[:8], "bee.example", "01020304"} {
		if strings.Contains(logged, leak) {
			t.Fatalf("log leaks %q: %s", leak, logged)
		}
	}
	if !strings.Contains(logged, "snapshot-loop") {
		t.Fatalf("log must carry the fixed scope: %s", logged)
	}
	if !strings.Contains(logged, `"class":"batch"`) {
		t.Fatalf("log must carry the fixed batch class: %s", logged)
	}

	mf := snapshotLoopGather(t, metrics)
	if got := snapshotLoopCounter(t, mf); got != 1 {
		t.Fatalf("snapshot_loop_errors = %v, want 1", got)
	}
}

// TestSnapshotLoopOnErrorListClassAndNilSafe proves a zero batch id is the
// fixed "list" class and a nil logger/metrics is safe.
func TestSnapshotLoopOnErrorListClassAndNilSafe(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	metrics := observability.New()
	SnapshotLoopOnError(logger, metrics)([32]byte{}, errors.New("list boom"))
	if !strings.Contains(buf.String(), `"class":"list"`) {
		t.Fatalf("zero batch id must log the list class: %s", buf.String())
	}

	// Nil logger and nil metrics must not panic.
	SnapshotLoopOnError(nil, nil)([32]byte{}, errors.New("x"))
}
