package stamper

import (
	"database/sql"
	"encoding/binary"
	"encoding/hex"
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

// openSchemaTestDBRecursive is openSchemaTestDB on a single pooled connection
// with PRAGMA recursive_triggers pinned to the wanted value: the pragma is
// per-connection, and a REPLACE only reaches the BEFORE DELETE trigger when it
// is on, so the tests must control it explicitly.
func openSchemaTestDBRecursive(t *testing.T, recursive int) *sql.DB {
	t.Helper()
	name := fmt.Sprintf("stamper_rec_%s_%d", strings.ReplaceAll(t.Name(), "/", "_"), recursive)
	db, err := sql.Open("sqlite", "file:"+name+"?mode=memory&cache=shared&_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`create table registries (id integer primary key autoincrement)`); err != nil {
		t.Fatalf("create registries stub: %v", err)
	}
	if _, err := db.Exec(SchemaSQL); err != nil {
		t.Fatalf("install stamper schema: %v", err)
	}
	if _, err := db.Exec(`insert into registries (id) values (1)`); err != nil {
		t.Fatalf("seed registry: %v", err)
	}
	if _, err := db.Exec(fmt.Sprintf("PRAGMA recursive_triggers = %d", recursive)); err != nil {
		t.Fatalf("set recursive_triggers: %v", err)
	}
	var got int
	if err := db.QueryRow(`PRAGMA recursive_triggers`).Scan(&got); err != nil {
		t.Fatalf("read recursive_triggers: %v", err)
	}
	if got != recursive {
		t.Fatalf("recursive_triggers = %d, want %d", got, recursive)
	}
	return db
}

// dumpItems renders every stamp_items row as stable text so a test can prove a
// rejected write left the table byte-identical.
func dumpItems(t *testing.T, db *sql.DB) string {
	t.Helper()
	rows, err := db.Query(`select batch_id, seq, id_addr, addr, bucket, idx from stamp_items
		order by batch_id, seq, id_addr, addr, bucket, idx`)
	if err != nil {
		t.Fatalf("dump stamp_items: %v", err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var batchID, idAddr, addr []byte
		var seq, bucket, idx int
		if err := rows.Scan(&batchID, &seq, &idAddr, &addr, &bucket, &idx); err != nil {
			t.Fatalf("scan stamp_items: %v", err)
		}
		fmt.Fprintf(&b, "%s/%d/%s/%s/%d/%d\n",
			hex.EncodeToString(batchID), seq, hex.EncodeToString(idAddr), hex.EncodeToString(addr), bucket, idx)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// TestSchemaReplaceCannotRewriteReservations is the REPLACE-safety invariant.
// SQLite resolves a REPLACE conflict by deleting the conflicting row, and it
// only fires the DELETE triggers for that deletion when recursive_triggers is
// on (it is off in production). The BEFORE INSERT guard triggers must therefore
// abort the statement before conflict resolution, with recursive_triggers both
// off and on. Each statement is run against a conflict on each of the three
// uniqueness keys and the original row must survive byte-identical.
//
// Note: the guard triggers also make `INSERT ... ON CONFLICT DO NOTHING` abort
// when a conflicting row exists. That is acceptable: the stamper never issues a
// DO NOTHING insert, only a plain INSERT or a reuse read.
func TestSchemaReplaceCannotRewriteReservations(t *testing.T) {
	styles := []struct{ name, sql string }{
		{"insert-or-replace", `insert or replace into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?, ?, ?, ?, ?, ?)`},
		{"replace-into", `replace into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?, ?, ?, ?, ?, ?)`},
		{"upsert-do-update", `insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?, ?, ?, ?, ?, ?) on conflict do update set addr = excluded.addr`},
	}
	// The seed row is (batch, seq, id, addr, bucket, idx) = (1, 1, 1, 1, 0, 0).
	// Each candidate collides with the seed on exactly one uniqueness key.
	keys := []struct {
		name        string
		seq         int
		id, addr    byte
		bucket, idx int
	}{
		{"batch-seq", 1, 2, 2, 0, 1},
		{"batch-id_addr", 2, 1, 2, 0, 1},
		{"batch-bucket-idx", 2, 2, 2, 0, 0},
	}
	for _, rec := range []int{0, 1} {
		for _, style := range styles {
			for _, key := range keys {
				t.Run(fmt.Sprintf("rt%d/%s/%s", rec, style.name, key.name), func(t *testing.T) {
					db := openSchemaTestDBRecursive(t, rec)
					seedBatch(t, db, 1)
					seedItem(t, db, 1, 1, 1, 1, 0, 0)
					before := dumpItems(t, db)
					_, err := db.Exec(style.sql, blob32(1), key.seq, blob32(key.id), blob32(key.addr), key.bucket, key.idx)
					if err == nil {
						t.Fatalf("%s conflicting on %s must be refused", style.name, key.name)
					}
					if after := dumpItems(t, db); after != before {
						t.Fatalf("rows changed after refused %s on %s:\n--- before ---\n%s--- after ---\n%s",
							style.name, key.name, before, after)
					}
				})
			}
		}
	}
}

// intBlob32 returns a 32-byte BLOB whose last 8 bytes are v big-endian, giving
// the bulk test distinct id_addr and addr values per row.
func intBlob32(v int) []byte {
	out := make([]byte, 32)
	binary.BigEndian.PutUint64(out[24:], uint64(v))
	return out
}

// TestSchemaBulkInsertTwentyThousand is the performance sanity check: the
// BEFORE INSERT guard triggers add an indexed lookup per key, and a real
// reservation batch (20,000 slots in one transaction) must still commit.
func TestSchemaBulkInsertTwentyThousand(t *testing.T) {
	db := openSchemaTestDB(t)
	seedBatch(t, db, 1)
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	stmt, err := tx.Prepare(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx) values (?, ?, ?, ?, 0, ?)`)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	for i := 1; i <= 20000; i++ {
		if _, err := stmt.Exec(blob32(1), i, intBlob32(i), intBlob32(i+100000), i-1); err != nil {
			t.Fatalf("insert row %d: %v", i, err)
		}
	}
	if err := stmt.Close(); err != nil {
		t.Fatalf("close stmt: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit 20000 inserts: %v", err)
	}
	var n int
	if err := db.QueryRow(`select count(*) from stamp_items where batch_id = ?`, blob32(1)).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 20000 {
		t.Fatalf("expected 20000 rows, got %d", n)
	}
}

// TestSchemaReservationLookupsUseIndexes proves the guard triggers' three
// lookups each use an existing UNIQUE index rather than scanning the table.
func TestSchemaReservationLookupsUseIndexes(t *testing.T) {
	db := openSchemaTestDB(t)
	seedBatch(t, db, 1)
	seedItem(t, db, 1, 1, 1, 1, 0, 0)
	lit := "x'" + strings.Repeat("00", 32) + "'"
	queries := []struct{ name, sql string }{
		{"seq", `select 1 from stamp_items where batch_id = ` + lit + ` and seq = 1`},
		{"id_addr", `select 1 from stamp_items where batch_id = ` + lit + ` and id_addr = ` + lit},
		{"bucket_idx", `select 1 from stamp_items where batch_id = ` + lit + ` and bucket = 0 and idx = 0`},
	}
	for _, q := range queries {
		rows, err := db.Query(`explain query plan ` + q.sql)
		if err != nil {
			t.Fatalf("%s: explain: %v", q.name, err)
		}
		var plan string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatalf("%s: scan plan: %v", q.name, err)
			}
			plan += detail + "\n"
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		t.Logf("plan %s:\n%s", q.name, plan)
		upper := strings.ToUpper(plan)
		if !strings.Contains(upper, "USING") || !strings.Contains(upper, "INDEX") || strings.Contains(upper, "SCAN") {
			t.Fatalf("%s lookup does not use an index:\n%s", q.name, plan)
		}
	}
}

// TestSchemaBatchParametersImmutable guards the batch parameter columns: every
// one must be rejected on UPDATE, expires_at may only move later, snapshot_seq
// may only grow, and the two snapshot fields stay writable.
func TestSchemaBatchParametersImmutable(t *testing.T) {
	newDB := func(t *testing.T) *sql.DB {
		db := openSchemaTestDB(t)
		if _, err := db.Exec(`insert into registries (id) values (2)`); err != nil {
			t.Fatalf("seed second registry: %v", err)
		}
		seedBatch(t, db, 1)
		return db
	}

	guarded := []struct {
		column string
		sql    string
		args   []any
	}{
		{"batch_id", `update stamp_batches set batch_id = ? where batch_id = ?`, []any{blob32(2), blob32(1)}},
		{"registry_id", `update stamp_batches set registry_id = 2 where batch_id = ?`, []any{blob32(1)}},
		{"depth", `update stamp_batches set depth = 18 where batch_id = ?`, []any{blob32(1)}},
		{"bucket_depth", `update stamp_batches set bucket_depth = 15 where batch_id = ?`, []any{blob32(1)}},
		{"immutable", `update stamp_batches set immutable = 0 where batch_id = ?`, []any{blob32(1)}},
		{"created_at", `update stamp_batches set created_at = '2027-01-01T00:00:00Z' where batch_id = ?`, []any{blob32(1)}},
	}
	for _, tc := range guarded {
		t.Run(tc.column, func(t *testing.T) {
			db := newDB(t)
			if _, err := db.Exec(tc.sql, tc.args...); err == nil {
				t.Fatalf("updating guarded column %s must be refused", tc.column)
			}
		})
	}

	t.Run("expires_at", func(t *testing.T) {
		db := newDB(t)
		if _, err := db.Exec(`update stamp_batches set expires_at = '2026-05-01T00:00:00Z' where batch_id = ?`, blob32(1)); err != nil {
			t.Fatalf("NULL -> value must be allowed: %v", err)
		}
		if _, err := db.Exec(`update stamp_batches set expires_at = '2026-06-01T00:00:00Z' where batch_id = ?`, blob32(1)); err != nil {
			t.Fatalf("value -> later value must be allowed: %v", err)
		}
		if _, err := db.Exec(`update stamp_batches set expires_at = '2026-05-15T00:00:00Z' where batch_id = ?`, blob32(1)); err == nil {
			t.Fatal("value -> earlier value must be refused")
		}
		if _, err := db.Exec(`update stamp_batches set expires_at = NULL where batch_id = ?`, blob32(1)); err == nil {
			t.Fatal("value -> NULL must be refused")
		}
		var got string
		if err := db.QueryRow(`select expires_at from stamp_batches where batch_id = ?`, blob32(1)).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != "2026-06-01T00:00:00Z" {
			t.Fatalf("expires_at moved after refused writes: %q", got)
		}
	})

	t.Run("snapshot_seq", func(t *testing.T) {
		db := newDB(t)
		if _, err := db.Exec(`update stamp_batches set snapshot_seq = 5 where batch_id = ?`, blob32(1)); err != nil {
			t.Fatalf("snapshot_seq increase must be allowed: %v", err)
		}
		if _, err := db.Exec(`update stamp_batches set snapshot_seq = 3 where batch_id = ?`, blob32(1)); err == nil {
			t.Fatal("snapshot_seq decrease must be refused")
		}
		if _, err := db.Exec(`update stamp_batches set snapshot_seq = -1 where batch_id = ?`, blob32(1)); err == nil {
			t.Fatal("negative snapshot_seq must be refused")
		}
		var seq int
		if err := db.QueryRow(`select snapshot_seq from stamp_batches where batch_id = ?`, blob32(1)).Scan(&seq); err != nil {
			t.Fatal(err)
		}
		if seq != 5 {
			t.Fatalf("snapshot_seq moved after refused writes: %d", seq)
		}
	})

	t.Run("snapshot_fields_writable", func(t *testing.T) {
		db := newDB(t)
		if _, err := db.Exec(`update stamp_batches set snapshot_seq = 9, snapshot_ref = ? where batch_id = ?`,
			blob32(0xCD), blob32(1)); err != nil {
			t.Fatalf("snapshot fields must remain writable: %v", err)
		}
	})
}

// TestSchemaColumnTyping pins NOT NULL and typeof() on the identity columns:
// NULL and TEXT batch_id/addr/id_addr, and non-integer TEXT seq/bucket/idx, are
// all refused. Each case gets a fresh database so a case that wrongly succeeds
// cannot contaminate the next one.
func TestSchemaColumnTyping(t *testing.T) {
	text32 := strings.Repeat("a", 32)

	badBatches := []struct {
		name string
		id   any
	}{
		{"null batch_id", nil},
		{"text batch_id", text32},
	}
	for _, tc := range badBatches {
		t.Run("stamp_batches/"+tc.name, func(t *testing.T) {
			db := openSchemaTestDB(t)
			if _, err := db.Exec(`insert into stamp_batches
				(batch_id, registry_id, depth, bucket_depth, immutable, created_at)
				values (?, 1, 17, 16, 1, '2026-01-01T00:00:00Z')`, tc.id); err == nil {
				t.Fatalf("%s must be refused", tc.name)
			}
		})
	}

	badItems := []struct {
		name                  string
		batchID, idAddr, addr any
		seq, bucket, idx      any
	}{
		{"null batch_id", nil, blob32(1), blob32(1), 1, 0, 0},
		{"text batch_id", text32, blob32(1), blob32(1), 1, 0, 0},
		{"text addr", blob32(1), blob32(1), text32, 1, 0, 0},
		{"text id_addr", blob32(1), text32, blob32(1), 1, 0, 0},
		{"text seq", blob32(1), blob32(1), blob32(1), "not-an-int", 0, 0},
		{"text bucket", blob32(1), blob32(1), blob32(1), 1, "not-an-int", 0},
		{"text idx", blob32(1), blob32(1), blob32(1), 1, 0, "not-an-int"},
	}
	for _, tc := range badItems {
		t.Run("stamp_items/"+tc.name, func(t *testing.T) {
			db := openSchemaTestDB(t)
			seedBatch(t, db, 1)
			if _, err := db.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
				values (?, ?, ?, ?, ?, ?)`, tc.batchID, tc.seq, tc.idAddr, tc.addr, tc.bucket, tc.idx); err == nil {
				t.Fatalf("%s must be refused", tc.name)
			}
		})
	}

	t.Run("stamp_items/valid", func(t *testing.T) {
		db := openSchemaTestDB(t)
		seedBatch(t, db, 1)
		if _, err := db.Exec(`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
			values (?, 99, ?, ?, 0, 99)`, blob32(1), blob32(9), blob32(9)); err != nil {
			t.Fatalf("valid integer/blob row must be accepted: %v", err)
		}
	})
}

// A REPLACE on stamp_batches deletes the old row without firing delete or update
// triggers (recursive_triggers is off), so it could rewrite frozen parameters.
func TestSchemaBatchReplaceCannotRewriteParameters(t *testing.T) {
	for _, fk := range []int{1, 0} {
		for _, withChild := range []bool{true, false} {
			for _, stmt := range []string{"insert or replace into", "replace into"} {
				name := fmt.Sprintf("fk%d/child=%v/%s", fk, withChild, strings.ReplaceAll(stmt, " ", "-"))
				t.Run(name, func(t *testing.T) {
					db := openSchemaTestDB(t)
					if _, err := db.Exec(fmt.Sprintf(`pragma foreign_keys = %d`, fk)); err != nil {
						t.Fatal(err)
					}
					if _, err := db.Exec(`insert into registries (id) values (2)`); err != nil {
						t.Fatal(err)
					}
					seedBatch(t, db, 1)
					if withChild {
						seedItem(t, db, 1, 1, 1, 1, 0, 0)
					}
					before := dumpRow(t, db, `select * from stamp_batches`)
					_, err := db.Exec(stmt+` stamp_batches
						(batch_id, registry_id, depth, bucket_depth, immutable, created_at, snapshot_seq)
						values (?, 2, 30, 16, 1, '2030-01-01T00:00:00Z', 9)`, blob32(1))
					if err == nil {
						t.Fatal("REPLACE on an existing batch must be refused")
					}
					if after := dumpRow(t, db, `select * from stamp_batches`); after != before {
						t.Fatalf("batch row changed:\n before %s\n after  %s", before, after)
					}
				})
			}
		}
	}
}

func dumpRow(t *testing.T, db *sql.DB, q string) string {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var out strings.Builder
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&out, "%#v;", vals)
	}
	return out.String()
}
