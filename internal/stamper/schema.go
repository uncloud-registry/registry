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
// SchemaSQL is the whole schema as one script; SchemaStatements is the same
// statements as a slice, which is the form the control-plane migration runner
// consumes. Both are built from the same constants so they cannot drift.
const (
	createStampBatchesSQL = `CREATE TABLE stamp_batches (
	batch_id     BLOB PRIMARY KEY CHECK (length(batch_id) = 32),
	registry_id  INTEGER NOT NULL REFERENCES registries(id),
	depth        INTEGER NOT NULL CHECK (depth BETWEEN 17 AND 40),
	bucket_depth INTEGER NOT NULL CHECK (bucket_depth = 16),
	immutable    INTEGER NOT NULL CHECK (immutable = 1),
	expires_at   TEXT,
	snapshot_seq INTEGER NOT NULL DEFAULT 0,
	snapshot_ref BLOB,
	created_at   TEXT NOT NULL
)`

	createStampItemsSQL = `CREATE TABLE stamp_items (
	batch_id BLOB NOT NULL REFERENCES stamp_batches(batch_id),
	seq      INTEGER NOT NULL,
	id_addr  BLOB NOT NULL CHECK (length(id_addr) = 32),
	addr     BLOB NOT NULL CHECK (length(addr) = 32),
	bucket   INTEGER NOT NULL,
	idx      INTEGER NOT NULL,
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
)

// SchemaSQL is the complete stamper schema as one runnable script.
const SchemaSQL = createStampBatchesSQL + ";\n" + createStampItemsSQL + ";\n" +
	stampItemsNoUpdateTriggerSQL + ";\n" + stampItemsNoDeleteTriggerSQL

// SchemaStatements is SchemaSQL split into individual statements, the form the
// control-plane migration runner accepts.
var SchemaStatements = []string{
	createStampBatchesSQL,
	createStampItemsSQL,
	stampItemsNoUpdateTriggerSQL,
	stampItemsNoDeleteTriggerSQL,
}
