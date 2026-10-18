package controlplane

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
)

// TestMigration18FreshSchema proves a fresh database reaches version 18 and both
// stamper tables exist with the plan's columns.
func TestMigration18FreshSchema(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	v, err := CurrentSchemaVersion(ctx, db)
	if err != nil || v != 22 {
		t.Fatalf("expected schema version 22 (latest), got %d (err %v)", v, err)
	}
	if sqliteObjectCount(t, db, "table", "stamp_batches") != 1 || sqliteObjectCount(t, db, "table", "stamp_items") != 1 {
		t.Fatal("stamp_batches and stamp_items must both exist after migration 18")
	}
	for _, c := range []string{"batch_id", "registry_id", "depth", "bucket_depth", "immutable", "expires_at", "snapshot_seq", "snapshot_ref", "created_at"} {
		if !tableColumnsOf(t, db, "stamp_batches")[c] {
			t.Fatalf("stamp_batches missing column %q", c)
		}
	}
	for _, c := range []string{"batch_id", "seq", "id_addr", "addr", "bucket", "idx"} {
		if !tableColumnsOf(t, db, "stamp_items")[c] {
			t.Fatalf("stamp_items missing column %q", c)
		}
	}
	if sqliteObjectCount(t, db, "trigger", "stamp_items_no_update") != 1 || sqliteObjectCount(t, db, "trigger", "stamp_items_no_delete") != 1 {
		t.Fatal("stamp_items immutability triggers must be installed by migration 18")
	}
	assertNoForeignKeyViolationsDB(t, db)
}

// TestMigration18UpgradeFrom17PreservesData seeds a real v17 database, then
// upgrades it to v18 and proves every pre-existing row is byte-identical.
func TestMigration18UpgradeFrom17PreservesData(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 17); err != nil {
		t.Fatalf("apply through 17: %v", err)
	}
	if v, err := CurrentSchemaVersion(ctx, db); err != nil || v != 17 {
		t.Fatalf("expected version 17 before upgrade, got %d (err %v)", v, err)
	}
	seedMigration18Fixture(t, db)

	before := dumpAllTables(t, db)

	// Apply only through 21: this fixture pins byte-for-byte preservation
	// across migration 18, and migration 22 deliberately rewrites the
	// lifecycle/role columns, so including it here would compare against a
	// schema this test does not own.
	if err := applyMigrationsThrough(ctx, db, 21); err != nil {
		t.Fatalf("upgrade 17 -> 18: %v", err)
	}
	if v, err := CurrentSchemaVersion(ctx, db); err != nil || v != 21 {
		t.Fatalf("expected version 21 after upgrade, got %d (err %v)", v, err)
	}

	for table, want := range before {
		if got := dumpTable(t, db, table); got != want {
			t.Fatalf("table %s changed across migration 18:\n--- before ---\n%s--- after ---\n%s", table, want, got)
		}
	}
	if sqliteObjectCount(t, db, "table", "stamp_batches") != 1 || sqliteObjectCount(t, db, "table", "stamp_items") != 1 {
		t.Fatal("stamper tables must exist after the upgrade")
	}
	assertNoForeignKeyViolationsDB(t, db)
}

// TestMigration18IdempotentAt18 re-runs ApplyMigrations over an already-v18
// database and proves it is a no-op.
func TestMigration18IdempotentAt18(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 18); err != nil {
		t.Fatalf("apply through 18: %v", err)
	}
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("re-apply over v18: %v", err)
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
	if sqliteObjectCount(t, db, "table", "stamp_items") != 1 {
		t.Fatal("stamp_items must survive a re-apply")
	}
}

// seedMigration18Fixture inserts one row into each pre-existing table so the
// upgrade test has real bytes to compare.
func seedMigration18Fixture(t *testing.T, db *sql.DB) {
	t.Helper()
	stmts := []string{
		`insert into users (email, password_hash, created_at) values ('alice@example.com','hash','2026-01-01T00:00:00Z')`,
		`insert into registries (slug, host, ens_name, owner_user_id, feed_owner_address, encrypted_feed_private_key, default_stamp_batch_id, anonymous_pull, created_at)
			values ('alice','alice.test','alice.eth',1,'0xfeed','cipher','batch-1',1,'2026-01-01T00:00:00Z')`,
		`insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at)
			values (1,1,'owner',1,1,'2026-01-01T00:00:00Z')`,
		`insert into registry_invites (registry_id, email, role, can_pull, can_push, token_digest, status, expires_at, created_at)
			values (1,'bob@example.com','member',1,0,zeroblob(32),'pending','2026-02-01T00:00:00Z','2026-01-01T00:00:00Z')`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("seed fixture (%s): %v", s, err)
		}
	}
}

// dumpAllTables renders every user table (except the migration bookkeeping
// table) as a stable string keyed by table name.
func dumpAllTables(t *testing.T, db *sql.DB) map[string]string {
	t.Helper()
	rows, err := db.Query(`select name from sqlite_master where type = 'table'
		and name not like 'sqlite_%' and name <> 'schema_migrations' order by name`)
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	var names []string
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		names = append(names, n)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	out := make(map[string]string, len(names))
	for _, n := range names {
		out[n] = dumpTable(t, db, n)
	}
	return out
}

// dumpTable renders each row of a table with %#v so a NULL (nil byte slice)
// stays distinct from an empty value.
func dumpTable(t *testing.T, db *sql.DB, table string) string {
	t.Helper()
	rows, err := db.Query(`select * from ` + table + ` order by rowid`)
	if err != nil {
		t.Fatalf("dump %s: %v", table, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for rows.Next() {
		raw := make([]sql.RawBytes, len(cols))
		args := make([]any, len(cols))
		for i := range raw {
			args[i] = &raw[i]
		}
		if err := rows.Scan(args...); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "%s(", table)
		for i, c := range cols {
			fmt.Fprintf(&b, "%s=%#v,", c, raw[i])
		}
		b.WriteString(")\n")
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// assertNoForeignKeyViolationsDB runs PRAGMA foreign_key_check on a *sql.DB.
func assertNoForeignKeyViolationsDB(t *testing.T, db *sql.DB) {
	t.Helper()
	rows, err := db.Query(`PRAGMA foreign_key_check`)
	if err != nil {
		t.Fatalf("foreign_key_check: %v", err)
	}
	defer rows.Close()
	if rows.Next() {
		t.Fatal("foreign_key_check reported a violation")
	}
}
