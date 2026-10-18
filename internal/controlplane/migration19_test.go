package controlplane

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/uncloud-registry/registry/internal/stamper"
)

// TestMigration19FreshSchema proves a fresh database reaches the latest version
// (21) with the stamp_floors table and its append-only/monotonic-epoch
// triggers installed.
func TestMigration19FreshSchema(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	v, err := CurrentSchemaVersion(ctx, db)
	if err != nil || v != 22 {
		t.Fatalf("expected schema version 22, got %d (err %v)", v, err)
	}
	if sqliteObjectCount(t, db, "table", "stamp_floors") != 1 {
		t.Fatal("stamp_floors must exist after migration 19")
	}
	for _, c := range []string{"batch_id", "epoch", "floors"} {
		if !tableColumnsOf(t, db, "stamp_floors")[c] {
			t.Fatalf("stamp_floors missing column %q", c)
		}
	}
	for _, trig := range []string{
		"stamp_floors_no_update",
		"stamp_floors_no_delete",
		"stamp_floors_no_replace",
		"stamp_floors_epoch_strict",
	} {
		if sqliteObjectCount(t, db, "trigger", trig) != 1 {
			t.Fatalf("expected trigger %s to be installed by migration 19", trig)
		}
	}
	assertNoForeignKeyViolationsDB(t, db)
}

// TestMigration19AppliesOnTopOf18 seeds a genuine v18 database, proves
// stamp_floors does not exist at 18, then upgrades to 19: the floor table and
// triggers appear and every pre-existing row is byte-identical.
func TestMigration19AppliesOnTopOf18(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 18); err != nil {
		t.Fatalf("apply through 18: %v", err)
	}
	if v, err := CurrentSchemaVersion(ctx, db); err != nil || v != 18 {
		t.Fatalf("expected version 18 before upgrade, got %d (err %v)", v, err)
	}
	if sqliteObjectCount(t, db, "table", "stamp_floors") != 0 {
		t.Fatal("stamp_floors must not exist at version 18")
	}

	seedMigration18Fixture(t, db)
	seedMigration19StamperRows(t, db)
	before := dumpAllTables(t, db)

	// Through 21 only: migration 22 rewrites lifecycle/role columns, and this
	// fixture pins byte-for-byte preservation across migration 19.
	if err := applyMigrationsThrough(ctx, db, 21); err != nil {
		t.Fatalf("upgrade 18 -> 19: %v", err)
	}
	if v, err := CurrentSchemaVersion(ctx, db); err != nil || v != 21 {
		t.Fatalf("expected version 21 after upgrade, got %d (err %v)", v, err)
	}
	for table, want := range before {
		if got := dumpTable(t, db, table); got != want {
			t.Fatalf("table %s changed across migration 19:\n--- before ---\n%s--- after ---\n%s", table, want, got)
		}
	}
	if sqliteObjectCount(t, db, "table", "stamp_floors") != 1 {
		t.Fatal("stamp_floors must exist after the upgrade")
	}
	assertNoForeignKeyViolationsDB(t, db)
}

// TestMigration19IdempotentAt19 re-runs ApplyMigrations over a v19 database and
// proves it advances only to the (now) latest v21 without disturbing the v19
// objects.
func TestMigration19IdempotentAt19(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 19); err != nil {
		t.Fatalf("apply through 19: %v", err)
	}
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("re-apply over v19: %v", err)
	}
	if v, err := CurrentSchemaVersion(ctx, db); err != nil || v != 22 {
		t.Fatalf("expected version 22, got %d (err %v)", v, err)
	}
	var rows int
	if err := db.QueryRowContext(ctx, `select count(*) from schema_migrations`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 22 {
		t.Fatalf("expected 22 recorded migrations, got %d", rows)
	}
	if sqliteObjectCount(t, db, "table", "stamp_floors") != 1 {
		t.Fatal("stamp_floors must survive a re-apply")
	}
}

// TestMigration19SchemaStatementsUnchanged pins that migration 19 is a separate
// slice: SchemaStatements (migration 18) is untouched and carries no
// stamp_floors object, while FloorSchemaStatements owns the new schema.
func TestMigration19SchemaStatementsUnchanged(t *testing.T) {
	if len(stamper.SchemaStatements) != 11 {
		t.Fatalf("SchemaStatements length changed: got %d, want 11", len(stamper.SchemaStatements))
	}
	for _, stmt := range stamper.SchemaStatements {
		if strings.Contains(stmt, "stamp_floors") {
			t.Fatalf("migration 18 SchemaStatements must not mention stamp_floors: %q", stmt)
		}
	}
	found := false
	for _, stmt := range stamper.FloorSchemaStatements {
		if strings.Contains(stmt, "stamp_floors") {
			found = true
		}
	}
	if !found {
		t.Fatal("FloorSchemaStatements must define the stamp_floors schema")
	}
}

// seedMigration19StamperRows adds one stamp_batches row and one stamp_items row
// so the upgrade test has stamper bytes to compare. seedMigration18Fixture must
// have run first (it supplies registry id 1).
func seedMigration19StamperRows(t *testing.T, db *sql.DB) {
	t.Helper()
	stmts := []string{
		`insert into stamp_batches (batch_id, registry_id, depth, bucket_depth, immutable, created_at)
			values (zeroblob(32), 1, 20, 16, 1, '2026-01-01T00:00:00Z')`,
		`insert into stamp_items (batch_id, seq, id_addr, addr, bucket, idx)
			values (zeroblob(32), 1, zeroblob(32), zeroblob(32), 7, 0)`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("seed migration 19 stamper rows (%s): %v", s, err)
		}
	}
}
