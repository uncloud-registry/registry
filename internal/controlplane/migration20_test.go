package controlplane

import (
	"context"
	"testing"
)

// TestMigration20FreshSchema proves a fresh database reaches the latest schema
// version with the stamp_clock table and its monotonic/no-delete/no-replace
// triggers installed (migration 20's objects).
func TestMigration20FreshSchema(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	v, err := CurrentSchemaVersion(ctx, db)
	if err != nil || v != 22 {
		t.Fatalf("expected schema version 22, got %d (err %v)", v, err)
	}
	if sqliteObjectCount(t, db, "table", "stamp_clock") != 1 {
		t.Fatal("stamp_clock must exist after migration 20")
	}
	for _, c := range []string{"id", "high_water"} {
		if !tableColumnsOf(t, db, "stamp_clock")[c] {
			t.Fatalf("stamp_clock missing column %q", c)
		}
	}
	for _, trig := range []string{
		"stamp_clock_no_update",
		"stamp_clock_no_delete",
		"stamp_clock_no_replace",
	} {
		if sqliteObjectCount(t, db, "trigger", trig) != 1 {
			t.Fatalf("expected trigger %s to be installed by migration 20", trig)
		}
	}
	assertNoForeignKeyViolationsDB(t, db)
}

// TestMigration20AppliesOnTopOf19 seeds a genuine v19 database, proves
// stamp_clock does not exist at 19, then upgrades to the latest version: the
// clock table and triggers appear and every pre-existing row is byte-identical.
func TestMigration20AppliesOnTopOf19(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 19); err != nil {
		t.Fatalf("apply through 19: %v", err)
	}
	if v, err := CurrentSchemaVersion(ctx, db); err != nil || v != 19 {
		t.Fatalf("expected version 19 before upgrade, got %d (err %v)", v, err)
	}
	if sqliteObjectCount(t, db, "table", "stamp_clock") != 0 {
		t.Fatal("stamp_clock must not exist at version 19")
	}

	seedMigration18Fixture(t, db)
	before := dumpAllTables(t, db)

	// Through 21 only: migration 22 rewrites lifecycle/role columns, and this
	// fixture pins byte-for-byte preservation across migration 20.
	if err := applyMigrationsThrough(ctx, db, 21); err != nil {
		t.Fatalf("upgrade from 19: %v", err)
	}
	if v, err := CurrentSchemaVersion(ctx, db); err != nil || v != 21 {
		t.Fatalf("expected version 21 after upgrade, got %d (err %v)", v, err)
	}
	for table, want := range before {
		if got := dumpTable(t, db, table); got != want {
			t.Fatalf("table %s changed across migration 20:\n--- before ---\n%s--- after ---\n%s", table, want, got)
		}
	}
	if sqliteObjectCount(t, db, "table", "stamp_clock") != 1 {
		t.Fatal("stamp_clock must exist after the upgrade")
	}
	assertNoForeignKeyViolationsDB(t, db)
}

// TestMigration20IdempotentAt20 re-runs ApplyMigrations over an already-v20
// database and proves the remaining forward migrations apply cleanly with no
// duplicate rows.
func TestMigration20IdempotentAt20(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 20); err != nil {
		t.Fatalf("apply through 20: %v", err)
	}
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("re-apply over v20: %v", err)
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
	if sqliteObjectCount(t, db, "table", "stamp_clock") != 1 {
		t.Fatal("stamp_clock must survive a re-apply")
	}
}
