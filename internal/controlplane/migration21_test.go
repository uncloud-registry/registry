package controlplane

import (
	"context"
	"testing"
)

// TestMigration21FreshSchema proves a fresh database reaches version 21 with
// the feed_created table and its columns installed.
func TestMigration21FreshSchema(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	v, err := CurrentSchemaVersion(ctx, db)
	if err != nil || v != 22 {
		t.Fatalf("expected schema version 22, got %d (err %v)", v, err)
	}
	if sqliteObjectCount(t, db, "table", "feed_created") != 1 {
		t.Fatal("feed_created must exist after migration 21")
	}
	cols := tableColumnsOf(t, db, "feed_created")
	for _, c := range []string{"registry_id", "topic", "state", "reference", "created_at"} {
		if !cols[c] {
			t.Fatalf("feed_created missing column %q", c)
		}
	}
	assertNoForeignKeyViolationsDB(t, db)
}

// TestMigration21AppliesOnTopOf20 seeds a v20 database, proves feed_created
// does not exist at 20, then upgrades: the table appears and every pre-existing
// row is byte-identical.
func TestMigration21AppliesOnTopOf20(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 20); err != nil {
		t.Fatalf("apply through 20: %v", err)
	}
	if v, err := CurrentSchemaVersion(ctx, db); err != nil || v != 20 {
		t.Fatalf("expected version 20 before upgrade, got %d (err %v)", v, err)
	}
	if sqliteObjectCount(t, db, "table", "feed_created") != 0 {
		t.Fatal("feed_created must not exist at version 20")
	}
	seedMigration18Fixture(t, db)
	before := dumpAllTables(t, db)

	// Through 21 only: migration 22 rewrites lifecycle/role columns, and this
	// fixture pins byte-for-byte preservation across migration 21.
	if err := applyMigrationsThrough(ctx, db, 21); err != nil {
		t.Fatalf("upgrade 20 -> 21: %v", err)
	}
	if v, err := CurrentSchemaVersion(ctx, db); err != nil || v != 21 {
		t.Fatalf("expected version 21 after upgrade, got %d (err %v)", v, err)
	}
	for table, want := range before {
		if got := dumpTable(t, db, table); got != want {
			t.Fatalf("table %s changed across migration 21:\n--- before ---\n%s--- after ---\n%s", table, want, got)
		}
	}
	if sqliteObjectCount(t, db, "table", "feed_created") != 1 {
		t.Fatal("feed_created must exist after the upgrade")
	}
	assertNoForeignKeyViolationsDB(t, db)
}

// TestMigration21IdempotentAt21 re-runs ApplyMigrations over an already-v21
// database and proves it is a no-op.
func TestMigration21IdempotentAt21(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 21); err != nil {
		t.Fatalf("apply through 21: %v", err)
	}
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("re-apply over v21: %v", err)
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
}
