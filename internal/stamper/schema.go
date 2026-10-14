// Package stamper holds the postage-stamp issuer: reservation, signing,
// snapshot and restore. It depends only on database/sql and Bee's packages; the
// control plane imports it, never the other way around.
package stamper

import "time"

// Batch is the batch parameters a stamper needs. It is not the counter state:
// counters are rebuilt in memory from stamp_items (see the reservation core).
type Batch struct {
	ID          [32]byte
	RegistryID  int64
	Depth       uint8 // batch depth
	BucketDepth uint8 // 16 for Bee
	Immutable   bool  // must be true
	ExpiresAt   *time.Time
}

// The statements below are the SINGLE SOURCE OF TRUTH for the stamper schema.
// SchemaSQL is the migration-18 schema as one script; SchemaStatements is the same
// statements as a slice, which is the form the control-plane migration runner
// consumes. Both are built from the same constants so they cannot drift.
const (
	createStampBatchesSQL = `CREATE TABLE stamp_batches (
	batch_id     BLOB NOT NULL PRIMARY KEY CHECK (length(batch_id) = 32 AND typeof(batch_id) = 'blob'),
	registry_id  INTEGER NOT NULL REFERENCES registries(id),
	depth        INTEGER NOT NULL CHECK (depth BETWEEN 17 AND 40),
	bucket_depth INTEGER NOT NULL CHECK (bucket_depth = 16),
	immutable    INTEGER NOT NULL CHECK (immutable = 1),
	expires_at   TEXT,
	snapshot_seq INTEGER NOT NULL DEFAULT 0 CHECK (snapshot_seq >= 0),
	snapshot_ref BLOB,
	created_at   TEXT NOT NULL
)`

	createStampItemsSQL = `CREATE TABLE stamp_items (
	batch_id BLOB NOT NULL REFERENCES stamp_batches(batch_id) CHECK (typeof(batch_id) = 'blob'),
	seq      INTEGER NOT NULL CHECK (typeof(seq) = 'integer'),
	id_addr  BLOB NOT NULL CHECK (length(id_addr) = 32 AND typeof(id_addr) = 'blob'),
	addr     BLOB NOT NULL CHECK (length(addr) = 32 AND typeof(addr) = 'blob'),
	bucket   INTEGER NOT NULL CHECK (typeof(bucket) = 'integer'),
	idx      INTEGER NOT NULL CHECK (typeof(idx) = 'integer'),
	PRIMARY KEY (batch_id, seq),
	UNIQUE (batch_id, id_addr),
	UNIQUE (batch_id, bucket, idx)
)`

	// stampItemsNoUpdateTriggerSQL makes the burn rule a schema invariant: a
	// reservation row is never rewritten.
	stampItemsNoUpdateTriggerSQL = `CREATE TRIGGER stamp_items_no_update BEFORE UPDATE ON stamp_items
	FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'stamp_items rows are immutable: reservations are never updated'); END`

	// stampItemsNoDeleteTriggerSQL forbids returning a slot to the pool.
	stampItemsNoDeleteTriggerSQL = `CREATE TRIGGER stamp_items_no_delete BEFORE DELETE ON stamp_items
	FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'stamp_items rows are immutable: slots are never returned'); END`

	// The three no_replace triggers close the REPLACE hole. INSERT OR REPLACE
	// and REPLACE INTO resolve a conflict by DELETING the conflicting row, and
	// SQLite fires the BEFORE DELETE trigger for that deletion only when
	// PRAGMA recursive_triggers is on (it is off in production). So a REPLACE
	// could rewrite a burned slot, or hand out the same index twice, before any
	// UPDATE/DELETE trigger saw it. A BEFORE INSERT trigger fires before
	// conflict resolution, so raising there aborts the statement with the
	// conflicting row untouched. The WHEN subquery hits the table's own UNIQUE
	// indexes; each guard is one indexed lookup. There is one trigger per
	// uniqueness key so the error names which key collided.
	//
	// These also abort `INSERT ... ON CONFLICT DO NOTHING` when a conflicting
	// row exists. That is acceptable: the stamper never uses DO NOTHING, only a
	// plain INSERT (after a reuse read) or a reuse read.
	stampItemsNoReplaceSeqTriggerSQL = `CREATE TRIGGER stamp_items_no_replace_seq BEFORE INSERT ON stamp_items
	FOR EACH ROW WHEN EXISTS (SELECT 1 FROM stamp_items WHERE batch_id = NEW.batch_id AND seq = NEW.seq)
	BEGIN SELECT RAISE(ABORT, 'stamp_items: a reservation already exists for this (batch_id, seq)'); END`

	stampItemsNoReplaceIDTriggerSQL = `CREATE TRIGGER stamp_items_no_replace_id BEFORE INSERT ON stamp_items
	FOR EACH ROW WHEN EXISTS (SELECT 1 FROM stamp_items WHERE batch_id = NEW.batch_id AND id_addr = NEW.id_addr)
	BEGIN SELECT RAISE(ABORT, 'stamp_items: a reservation already exists for this (batch_id, id_addr)'); END`

	stampItemsNoReplaceSlotTriggerSQL = `CREATE TRIGGER stamp_items_no_replace_slot BEFORE INSERT ON stamp_items
	FOR EACH ROW WHEN EXISTS (SELECT 1 FROM stamp_items WHERE batch_id = NEW.batch_id AND bucket = NEW.bucket AND idx = NEW.idx)
	BEGIN SELECT RAISE(ABORT, 'stamp_items: this (batch_id, bucket, idx) slot is already burned'); END`

	// stampBatchesGuardTriggerSQL freezes the batch parameters. Only
	// snapshot_seq and snapshot_ref may change, and only forward. expires_at is
	// the Phase 4 top-up exception: a top-up may extend a batch, so expires_at
	// may move later or from NULL to a value, but never earlier and never to
	// NULL. `IS NOT` treats NULL correctly on both sides.
	stampBatchesGuardTriggerSQL = `CREATE TRIGGER stamp_batches_guard_params BEFORE UPDATE ON stamp_batches
	FOR EACH ROW WHEN (
		NEW.batch_id     IS NOT OLD.batch_id  OR
		NEW.registry_id  IS NOT OLD.registry_id OR
		NEW.depth        IS NOT OLD.depth OR
		NEW.bucket_depth IS NOT OLD.bucket_depth OR
		NEW.immutable    IS NOT OLD.immutable OR
		NEW.created_at   IS NOT OLD.created_at
	)
	BEGIN SELECT RAISE(ABORT, 'stamp_batches: batch parameters are immutable'); END`

	stampBatchesExpiresAtTriggerSQL = `CREATE TRIGGER stamp_batches_expires_at_forward BEFORE UPDATE ON stamp_batches
	FOR EACH ROW WHEN (
		NEW.expires_at IS NOT OLD.expires_at AND
		(NEW.expires_at IS NULL OR (OLD.expires_at IS NOT NULL AND NEW.expires_at < OLD.expires_at))
	)
	BEGIN SELECT RAISE(ABORT, 'stamp_batches: expires_at may only move later or from NULL to a value'); END`

	// stampBatchesNoReplaceTriggerSQL stops INSERT OR REPLACE / REPLACE INTO from
	// swapping in a new row for an existing batch, which would rewrite the frozen
	// parameters (REPLACE fires no update or delete trigger).
	stampBatchesNoReplaceTriggerSQL = `CREATE TRIGGER stamp_batches_no_replace BEFORE INSERT ON stamp_batches
	FOR EACH ROW WHEN EXISTS (SELECT 1 FROM stamp_batches WHERE batch_id = NEW.batch_id)
	BEGIN SELECT RAISE(ABORT, 'stamp_batches: batch already exists'); END`

	stampBatchesSnapshotSeqTriggerSQL = `CREATE TRIGGER stamp_batches_snapshot_seq_forward BEFORE UPDATE ON stamp_batches
	FOR EACH ROW WHEN NEW.snapshot_seq < OLD.snapshot_seq
	BEGIN SELECT RAISE(ABORT, 'stamp_batches: snapshot_seq must not decrease'); END`

	// ---- Persisted bucket floors (migration 19). ----
	//
	// A floor records, per bucket, a lower bound on the next index the issuer
	// may hand out. It exists so the restore margin survives a restart: the
	// margin cannot be a stamp_items row (that needs a real addr, which would
	// decide a bucket), so it is stored here and folded into the derived
	// counters by deriveState. floors is 1<<bucket_depth little-endian uint32
	// values (256 KiB at bucket_depth 16, the only allowed value).
	createStampFloorsSQL = `CREATE TABLE stamp_floors (
	batch_id BLOB NOT NULL REFERENCES stamp_batches(batch_id) CHECK (typeof(batch_id) = 'blob'),
	epoch    INTEGER NOT NULL CHECK (typeof(epoch) = 'integer'),
	floors   BLOB NOT NULL CHECK (length(floors) = 4 * 65536 AND typeof(floors) = 'blob'),
	PRIMARY KEY (batch_id, epoch)
)`

	// The floor log is append-only exactly like stamp_items: a floor is never
	// rewritten or removed, so a slot inside a committed floor can never be
	// re-issued.
	stampFloorsNoUpdateTriggerSQL = `CREATE TRIGGER stamp_floors_no_update BEFORE UPDATE ON stamp_floors
	FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'stamp_floors rows are immutable: floors are append-only'); END`

	stampFloorsNoDeleteTriggerSQL = `CREATE TRIGGER stamp_floors_no_delete BEFORE DELETE ON stamp_floors
	FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'stamp_floors rows are immutable: floors are append-only'); END`

	// The BEFORE INSERT no-replace guard closes the INSERT OR REPLACE hole for
	// a conflicting (batch_id, epoch), mirroring the stamp_items guards.
	stampFloorsNoReplaceTriggerSQL = `CREATE TRIGGER stamp_floors_no_replace BEFORE INSERT ON stamp_floors
	FOR EACH ROW WHEN EXISTS (SELECT 1 FROM stamp_floors WHERE batch_id = NEW.batch_id AND epoch = NEW.epoch)
	BEGIN SELECT RAISE(ABORT, 'stamp_floors: a floor already exists for this (batch_id, epoch)'); END`

	// Epochs are strictly increasing per batch: the next epoch is always one
	// past the highest existing one, so appends are totally ordered and a
	// floor written behind the service's back is always detectable by the
	// max(epoch) probe.
	stampFloorsEpochTriggerSQL = `CREATE TRIGGER stamp_floors_epoch_strict BEFORE INSERT ON stamp_floors
	FOR EACH ROW WHEN NEW.epoch != 1 + coalesce((SELECT max(epoch) FROM stamp_floors WHERE batch_id = NEW.batch_id), 0)
	BEGIN SELECT RAISE(ABORT, 'stamp_floors: epoch must be one past the highest existing epoch for the batch'); END`

	// ---- Persisted timestamp high-water mark (migration 20). ----
	//
	// stamp_clock is a single-row table holding the highest nanosecond
	// timestamp the stamper has ever issued. It exists so a clock that steps
	// backwards across a restart cannot issue a stamp older than one already
	// issued: Bee keeps the higher stamp per slot and rejects an equal or
	// lower replacement. The service seeds its in-memory lastTS from
	// high_water before the first nextTS and raises high_water to every
	// timestamp it hands out. The row is never deleted and high_water only
	// ever increases.
	createStampClockSQL = `CREATE TABLE stamp_clock (
	id         INTEGER NOT NULL PRIMARY KEY CHECK (id = 1),
	high_water INTEGER NOT NULL CHECK (typeof(high_water) = 'integer' AND high_water > 0)
)`

	// stampClockNoUpdateTriggerSQL makes monotonicity a schema invariant: an
	// equal or lower replacement is aborted, so a refused write leaves the
	// stored mark untouched.
	stampClockNoUpdateTriggerSQL = `CREATE TRIGGER stamp_clock_no_update BEFORE UPDATE ON stamp_clock
	FOR EACH ROW WHEN NEW.high_water <= OLD.high_water
	BEGIN SELECT RAISE(ABORT, 'stamp_clock: high_water must strictly increase'); END`

	// stampClockNoDeleteTriggerSQL forbids clearing the mark.
	stampClockNoDeleteTriggerSQL = `CREATE TRIGGER stamp_clock_no_delete BEFORE DELETE ON stamp_clock
	FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'stamp_clock: the high-water mark is never deleted'); END`

	// stampClockNoReplaceTriggerSQL closes the INSERT OR REPLACE hole: a
	// REPLACE resolves a conflict by deleting the old row without firing the
	// UPDATE/DELETE triggers, so a BEFORE INSERT guard aborts any insert
	// while the single row already exists. The stamper raises the mark with a
	// conditional UPDATE once the row is present (never a REPLACE).
	stampClockNoReplaceTriggerSQL = `CREATE TRIGGER stamp_clock_no_replace BEFORE INSERT ON stamp_clock
	FOR EACH ROW WHEN EXISTS (SELECT 1 FROM stamp_clock WHERE id = NEW.id)
	BEGIN SELECT RAISE(ABORT, 'stamp_clock: a high-water mark already exists'); END`
)

// SchemaSQL is the migration-18 stamper schema as one runnable script. The
// floors table (migration 19) is FloorSchemaStatements and the timestamp
// high-water mark (migration 20) is ClockSchemaStatements, both kept separate.
const SchemaSQL = createStampBatchesSQL + ";\n" + createStampItemsSQL + ";\n" +
	stampItemsNoUpdateTriggerSQL + ";\n" + stampItemsNoDeleteTriggerSQL + ";\n" +
	stampItemsNoReplaceSeqTriggerSQL + ";\n" + stampItemsNoReplaceIDTriggerSQL + ";\n" +
	stampItemsNoReplaceSlotTriggerSQL + ";\n" +
	stampBatchesGuardTriggerSQL + ";\n" + stampBatchesExpiresAtTriggerSQL + ";\n" +
	stampBatchesSnapshotSeqTriggerSQL + ";\n" +
	stampBatchesNoReplaceTriggerSQL

// SchemaStatements is SchemaSQL split into individual statements, the form the
// control-plane migration runner accepts.
var SchemaStatements = []string{
	createStampBatchesSQL,
	createStampItemsSQL,
	stampItemsNoUpdateTriggerSQL,
	stampItemsNoDeleteTriggerSQL,
	stampItemsNoReplaceSeqTriggerSQL,
	stampItemsNoReplaceIDTriggerSQL,
	stampItemsNoReplaceSlotTriggerSQL,
	stampBatchesGuardTriggerSQL,
	stampBatchesExpiresAtTriggerSQL,
	stampBatchesSnapshotSeqTriggerSQL,
	stampBatchesNoReplaceTriggerSQL,
}

// FloorSchemaStatements is the migration-19 extension, kept SEPARATE from
// SchemaStatements so migration 18 stays byte-identical. The control-plane
// migration runner applies these statements verbatim.
var FloorSchemaStatements = []string{
	createStampFloorsSQL,
	stampFloorsNoUpdateTriggerSQL,
	stampFloorsNoDeleteTriggerSQL,
	stampFloorsNoReplaceTriggerSQL,
	stampFloorsEpochTriggerSQL,
}

// ClockSchemaStatements is the migration-20 extension, kept SEPARATE from both
// SchemaStatements (migration 18) and FloorSchemaStatements (migration 19) so
// those stay byte-identical. The control-plane migration runner applies these
// statements verbatim.
var ClockSchemaStatements = []string{
	createStampClockSQL,
	stampClockNoUpdateTriggerSQL,
	stampClockNoDeleteTriggerSQL,
	stampClockNoReplaceTriggerSQL,
}
