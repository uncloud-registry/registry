package stamper

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

// openSchemaTestDB returns a bare in-memory database carrying only a minimal
// registries(id) stub, then installs the stamper schema exactly as migration 18
// will. Foreign keys are enabled on every pooled connection.
func openSchemaTestDB(t *testing.T) *sql.DB {
	t.Helper()
	name := fmt.Sprintf("stamper_schema_%s", strings.ReplaceAll(t.Name(), "/", "_"))
	db, err := sql.Open("sqlite", "file:"+name+"?mode=memory&cache=shared&_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`create table registries (id integer primary key autoincrement)`); err != nil {
		t.Fatalf("create registries stub: %v", err)
	}
	if _, err := db.Exec(SchemaSQL); err != nil {
		t.Fatalf("install stamper schema: %v", err)
	}
	if _, err := db.Exec(`insert into registries (id) values (1)`); err != nil {
		t.Fatalf("seed registry: %v", err)
	}
	return db
}

func blob32(b byte) []byte {
	out := make([]byte, 32)
	for i := range out {
		out[i] = b
	}
	return out
}

// seedBatch inserts a valid depth-17 batch (2 slots per bucket) for registry 1.
func seedBatch(t *testing.T, db *sql.DB, id byte) {
	t.Helper()
	if _, err := db.Exec(`insert into stamp_batches
		(batch_id, registry_id, depth, bucket_depth, immutable, created_at)
		values (?, 1, 17, 16, 1, '2026-01-01T00:00:00Z')`, blob32(id)); err != nil {
		t.Fatalf("seed batch: %v", err)
	}
}

func seedItem(t *testing.T, db *sql.DB, batchID, idAddr, addr byte, seq, bucket, idx int) {
	t.Helper()
	if _, err := db.Exec(`insert into stamp_items
		(batch_id, seq, id_addr, addr, bucket, idx) values (?, ?, ?, ?, ?, ?)`,
		blob32(batchID), seq, blob32(idAddr), blob32(addr), bucket, idx); err != nil {
		t.Fatalf("seed item: %v", err)
	}
}

// TestSchemaCreatesPlanTables pins the exact column layout and declared types of
// both tables against the plan.
func TestSchemaCreatesPlanTables(t *testing.T) {
	db := openSchemaTestDB(t)

	wantBatches := map[string]string{
		"batch_id": "BLOB", "registry_id": "INTEGER", "depth": "INTEGER",
		"bucket_depth": "INTEGER", "immutable": "INTEGER", "expires_at": "TEXT",
		"snapshot_seq": "INTEGER", "snapshot_ref": "BLOB", "created_at": "TEXT",
	}
	wantItems := map[string]string{
		"batch_id": "BLOB", "seq": "INTEGER", "id_addr": "BLOB",
		"addr": "BLOB", "bucket": "INTEGER", "idx": "INTEGER",
	}
	for table, want := range map[string]map[string]string{
		"stamp_batches": wantBatches,
		"stamp_items":   wantItems,
	} {
		got := columnTypes(t, db, table)
		for name, typ := range want {
			if got[name] != typ {
				t.Fatalf("%s column %q: type %q, want %q (all columns: %v)", table, name, got[name], typ, got)
			}
		}
		if len(got) != len(want) {
			t.Fatalf("%s has %d columns, want %d: %v", table, len(got), len(want), got)
		}
	}
	for _, name := range []string{"stamp_items_no_update", "stamp_items_no_delete"} {
		var n int
		if err := db.QueryRow(`select count(*) from sqlite_master where type = 'trigger' and name = ?`, name).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("expected trigger %s to be installed, found %d", name, n)
		}
	}
}

func columnTypes(t *testing.T, db *sql.DB, table string) map[string]string {
	t.Helper()
	rows, err := db.Query(`pragma table_info(` + table + `)`)
	if err != nil {
		t.Fatalf("pragma table_info %s: %v", table, err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var cid int
		var name, typ string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notnull, &dflt, &pk); err != nil {
			t.Fatalf("scan pragma row: %v", err)
		}
		out[name] = strings.ToUpper(typ)
	}
	return out
}

// TestSchemaUniqueness is the index-never-twice invariant: the three uniqueness
// constraints on stamp_items each reject a duplicate.
func TestSchemaUniqueness(t *testing.T) {
	db := openSchemaTestDB(t)
	seedBatch(t, db, 1)
	seedItem(t, db, 1, 1, 1, 1, 0, 0)

	if _, err := db.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
		values (?, 2, ?, ?, 0, 1)`, blob32(1), blob32(2), blob32(2)); err != nil {
		t.Fatalf("distinct (seq,id_addr,bucket,idx) must be accepted: %v", err)
	}
	if _, err := db.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
		values (?, 3, ?, ?, 0, 0)`, blob32(1), blob32(3), blob32(3)); err == nil {
		t.Fatal("expected UNIQUE(batch_id,bucket,idx) violation")
	}
	if _, err := db.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
		values (?, 3, ?, ?, 0, 5)`, blob32(1), blob32(1), blob32(3)); err == nil {
		t.Fatal("expected UNIQUE(batch_id,id_addr) violation")
	}
	if _, err := db.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
		values (?, 1, ?, ?, 0, 6)`, blob32(1), blob32(4), blob32(4)); err == nil {
		t.Fatal("expected PRIMARY KEY(batch_id,seq) violation")
	}
}

// TestSchemaItemsImmutable proves UPDATE and DELETE are aborted by triggers and,
// crucially, that the stored row is unchanged afterwards.
func TestSchemaItemsImmutable(t *testing.T) {
	db := openSchemaTestDB(t)
	seedBatch(t, db, 1)
	seedItem(t, db, 1, 1, 1, 1, 0, 0)

	if _, err := db.Exec(`update stamp_items set idx = 99 where batch_id = ?`, blob32(1)); err == nil {
		t.Fatal("expected UPDATE on stamp_items to be aborted")
	} else if !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("UPDATE error should name immutability, got %q", err)
	}
	if _, err := db.Exec(`delete from stamp_items where batch_id = ?`, blob32(1)); err == nil {
		t.Fatal("expected DELETE on stamp_items to be aborted")
	} else if !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("DELETE error should name immutability, got %q", err)
	}

	var seq, bucket, idx int
	if err := db.QueryRow(`select seq, bucket, idx from stamp_items where batch_id = ?`, blob32(1)).
		Scan(&seq, &bucket, &idx); err != nil {
		t.Fatalf("row must still exist and be readable: %v", err)
	}
	if seq != 1 || bucket != 0 || idx != 0 {
		t.Fatalf("row mutated after rejected write: seq=%d bucket=%d idx=%d", seq, bucket, idx)
	}
	var count int
	if err := db.QueryRow(`select count(*) from stamp_items`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected exactly 1 row after rejected writes, got %d", count)
	}
}

// TestSchemaCheckConstraints covers every declared CHECK: bucket depth, depth
// bounds, immutability, and the 32-byte length requirements.
func TestSchemaCheckConstraints(t *testing.T) {
	db := openSchemaTestDB(t)
	insertBatch := func(batchID []byte, depth, bucketDepth, immutable int) error {
		_, err := db.Exec(`insert into stamp_batches
			(batch_id, registry_id, depth, bucket_depth, immutable, created_at)
			values (?, 1, ?, ?, ?, '2026-01-01T00:00:00Z')`, batchID, depth, bucketDepth, immutable)
		return err
	}
	cases := []struct {
		name                          string
		batchID                       []byte
		depth, bucketDepth, immutable int
	}{
		{"bucket_depth below 16", blob32(1), 17, 15, 1},
		{"bucket_depth above 16", blob32(1), 17, 17, 1},
		{"immutable zero", blob32(1), 17, 16, 0},
		{"depth below 17", blob32(1), 16, 16, 1},
		{"depth above 40", blob32(1), 41, 16, 1},
		{"batch_id not 32 bytes", make([]byte, 31), 17, 16, 1},
	}
	for _, tc := range cases {
		if err := insertBatch(tc.batchID, tc.depth, tc.bucketDepth, tc.immutable); err == nil {
			t.Fatalf("%s: expected CHECK violation", tc.name)
		}
	}
	if err := insertBatch(blob32(2), 40, 16, 1); err != nil {
		t.Fatalf("valid boundary depth 40 rejected: %v", err)
	}

	seedBatch(t, db, 9)
	insertItem := func(idAddr, addr []byte) error {
		_, err := db.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
			values (?, 1, ?, ?, 0, 0)`, blob32(9), idAddr, addr)
		return err
	}
	if err := insertItem(make([]byte, 31), blob32(1)); err == nil {
		t.Fatal("31-byte id_addr must be rejected")
	}
	if err := insertItem(blob32(1), make([]byte, 31)); err == nil {
		t.Fatal("31-byte addr must be rejected")
	}
}

// TestSchemaForeignKeys covers both foreign keys and a clean foreign_key_check.
func TestSchemaForeignKeys(t *testing.T) {
	db := openSchemaTestDB(t)
	seedBatch(t, db, 1)
	seedItem(t, db, 1, 1, 1, 1, 0, 0)

	if _, err := db.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
		values (?, 1, ?, ?, 0, 0)`, blob32(7), blob32(1), blob32(1)); err == nil {
		t.Fatal("expected FK violation for an item with no batch")
	}
	if _, err := db.Exec(`insert into stamp_batches
		(batch_id, registry_id, depth, bucket_depth, immutable, created_at)
		values (?, 999, 17, 16, 1, '2026-01-01T00:00:00Z')`, blob32(8)); err == nil {
		t.Fatal("expected FK violation for a batch with no registry")
	}

	rows, err := db.Query(`PRAGMA foreign_key_check`)
	if err != nil {
		t.Fatalf("foreign_key_check: %v", err)
	}
	defer rows.Close()
	if rows.Next() {
		t.Fatal("foreign_key_check reported a violation")
	}
}

// TestSchemaRegistryDeletionRefused documents the choice made for parent-row
// deletion: stamp_batches.registry_id is a plain (NO ACTION) foreign key, which
// SQLite enforces like RESTRICT for DELETE, so a registry that owns a batch
// cannot be deleted while the batch row exists. Burned slots and batch records
// outlive a registry; there is no production DELETE FROM registries, so nothing
// regresses. Even a hypothetical ON DELETE CASCADE could not succeed, because the
// stamp_items BEFORE DELETE trigger would abort the cascading delete.
func TestSchemaRegistryDeletionRefused(t *testing.T) {
	db := openSchemaTestDB(t)
	seedBatch(t, db, 1)
	seedItem(t, db, 1, 1, 1, 1, 0, 0)

	if _, err := db.Exec(`delete from registries where id = 1`); err == nil {
		t.Fatal("deleting a registry that owns a batch must be refused")
	}

	var regs, batches, items int
	for q, dst := range map[string]*int{
		`select count(*) from registries`:    &regs,
		`select count(*) from stamp_batches`: &batches,
		`select count(*) from stamp_items`:   &items,
	} {
		if err := db.QueryRow(q).Scan(dst); err != nil {
			t.Fatal(err)
		}
	}
	if regs != 1 || batches != 1 || items != 1 {
		t.Fatalf("refused delete must leave all rows: regs=%d batches=%d items=%d", regs, batches, items)
	}
}

// TestSchemaBatchSnapshotColumnsUpdatable proves the immutability triggers are
// scoped to stamp_items: snapshot progress on stamp_batches stays writable.
func TestSchemaBatchSnapshotColumnsUpdatable(t *testing.T) {
	db := openSchemaTestDB(t)
	seedBatch(t, db, 1)
	if _, err := db.Exec(`update stamp_batches set snapshot_seq = 8192, snapshot_ref = ? where batch_id = ?`,
		blob32(0xAB), blob32(1)); err != nil {
		t.Fatalf("snapshot columns must be updatable: %v", err)
	}
	var seq int
	var ref []byte
	if err := db.QueryRow(`select snapshot_seq, snapshot_ref from stamp_batches where batch_id = ?`, blob32(1)).
		Scan(&seq, &ref); err != nil {
		t.Fatal(err)
	}
	if seq != 8192 || len(ref) != 32 || ref[0] != 0xAB {
		t.Fatalf("snapshot columns not persisted: seq=%d ref=%x", seq, ref)
	}
}
