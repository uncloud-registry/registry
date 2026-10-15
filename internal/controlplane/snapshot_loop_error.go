package controlplane

import "log/slog"

// SnapshotLoopMetrics is the narrow metric sink for snapshot-loop failures. The
// production implementation is *observability.Instrumentation.
type SnapshotLoopMetrics interface {
	ObserveSnapshotLoopError()
}

// SnapshotLoopOnError builds the production SnapshotOptions.OnError callback.
// Every batch or listing failure reaches it as a FIXED, data-free record: the
// raw error and the batch id are dropped, and only the fixed scope and a fixed
// class ("batch" or "list") are logged. The paired metric is no-label, so no
// batch id, reference, URL, key, repo, or SQL can reach a log or a metric label.
func SnapshotLoopOnError(logger *slog.Logger, metrics SnapshotLoopMetrics) func([32]byte, error) {
	return func(batchID [32]byte, _ error) {
		class := "batch"
		if batchID == ([32]byte{}) {
			class = "list"
		}
		if logger != nil {
			logger.Error("stamper snapshot loop failure", "scope", "snapshot-loop", "class", class)
		}
		if metrics != nil {
			metrics.ObserveSnapshotLoopError()
		}
	}
}
