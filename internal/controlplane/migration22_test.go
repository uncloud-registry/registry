package controlplane

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"
)

// migration22LifecycleStates is the canonical registry lifecycle vocabulary
// (task-4.3 rulings). Kept as literals here so the migration tests pin the
// vocabulary independently of any production constant.
var migration22LifecycleStates = []string{
	"created", "awaiting_funds", "funded", "buying", "publishing", "ready", "failed",
}

// seedV22User inserts a user with a fixed id-friendly email and returns its id.
func seedV22User(t *testing.T, db *sql.DB, email string) int64 {
	t.Helper()
	res, err := db.Exec(`insert into users (email, password_hash, created_at) values (?, 'hash', '2026-01-01T00:00:00Z')`, email)
	if err != nil {
		t.Fatalf("seed user %s: %v", email, err)
	}
	id, _ := res.LastInsertId()
	return id
}

// seedV21Registry inserts a registry row valid under the v21 schema with the
// given lifecycle provisioning_state and returns its id.
func seedV21Registry(t *testing.T, db *sql.DB, slug, provisionState string, ownerUserID int64) int64 {
	t.Helper()
	res, err := db.Exec(`insert into registries
		(slug, host, ens_name, owner_user_id, feed_owner_address, encrypted_feed_private_key,
		 default_stamp_batch_id, anonymous_pull, provisioning_state, created_at)
		values (?, ?, ?, ?, '0xfeed', '', 'batch-1', 1, ?, '2026-01-01T00:00:00Z')`,
		slug, slug+".example.test", slug+".eth", ownerUserID, provisionState)
	if err != nil {
		t.Fatalf("seed registry %s (%s): %v", slug, provisionState, err)
	}
	id, _ := res.LastInsertId()
	return id
}

func migration22RegistryColumns(t *testing.T, db *sql.DB) map[string]bool {
	t.Helper()
	rows, err := db.Query(`select name from pragma_table_info('registries')`)
	if err != nil {
		t.Fatalf("pragma registries: %v", err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		out[n] = true
	}
	return out
}

// TestMigration22FreshSchema proves a fresh database reaches schema version 22
// (the latest) with the lifecycle/quote/policy columns, the chain_operations
// table, and the recreated lifecycle/role/delivery guard triggers installed.
func TestMigration22FreshSchema(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	v, err := CurrentSchemaVersion(ctx, db)
	if err != nil || v != 22 {
		t.Fatalf("expected schema version 22, got %d (err %v)", v, err)
	}

	cols := migration22RegistryColumns(t, db)
	for _, c := range []string{
		"failure_reason", "retry_from_state", "retryable", "quote_size_bytes",
		"quote_duration_days", "quote_redundancy", "policy_pending", "lifecycle_updated_at",
	} {
		if !cols[c] {
			t.Fatalf("registries missing migration-22 column %q", c)
		}
	}

	if sqliteObjectCount(t, db, "table", "chain_operations") != 1 {
		t.Fatal("chain_operations table must exist after migration 22")
	}
	for _, trig := range []string{
		"registries_provisioning_state_guard",
		"registries_provisioning_state_guard_insert",
		"registry_memberships_role_projection_guard",
		"registry_invites_role_projection_guard",
		"registry_invites_delivery_guard",
		"registry_publication_jobs_repo_index_insert",
		"registry_publication_jobs_repo_index_update",
		"registries_repo_index_host_update",
	} {
		if sqliteObjectCount(t, db, "trigger", trig) != 1 {
			t.Fatalf("expected trigger %s to be installed by migration 22", trig)
		}
	}
	assertNoForeignKeyViolationsDB(t, db)
}

// TestMigration22UpgradesFromEverySupportedVersion drives migration 22 from
// every supported recorded schema version 0..21 through the normal runner and
// proves each reaches version 22 with a consistent schema.
func TestMigration22UpgradesFromEverySupportedVersion(t *testing.T) {
	for v := 0; v <= 21; v++ {
		v := v
		t.Run(fmt.Sprintf("from_v%d", v), func(t *testing.T) {
			db := openRawTestDB(t)
			ctx := context.Background()
			if v > 0 {
				if err := applyMigrationsThrough(ctx, db, v); err != nil {
					t.Fatalf("apply through %d: %v", v, err)
				}
			}
			if err := ApplyMigrations(ctx, db); err != nil {
				t.Fatalf("upgrade from %d: %v", v, err)
			}
			got, err := CurrentSchemaVersion(ctx, db)
			if err != nil || got != 22 {
				t.Fatalf("expected version 22 from %d, got %d (err %v)", v, got, err)
			}
			if sqliteObjectCount(t, db, "table", "chain_operations") != 1 {
				t.Fatalf("chain_operations missing after upgrade from %d", v)
			}
			for _, trig := range []string{
				"registry_publication_jobs_repo_index_insert",
				"registry_publication_jobs_repo_index_update",
				"registries_repo_index_host_update",
			} {
				if sqliteObjectCount(t, db, "trigger", trig) != 1 {
					t.Fatalf("trigger %s missing after upgrade from %d", trig, v)
				}
			}
			assertNoForeignKeyViolationsDB(t, db)
		})
	}
}

// TestMigration22RejectsMalformedV21Lookalikes proves the migration validates
// the COMPLETE project-produced v21 prerequisite schema before mutating: a
// weakened column type/default/constraint, a removed membership/invite
// UNIQUE/FK, a missing invite index/trigger, or an altered guard trigger fails
// the migration, leaves version 21 recorded, and changes neither schema nor
// data of the (corrupted) v21 database.
func TestMigration22RejectsMalformedV21Lookalikes(t *testing.T) {
	cases := []struct {
		name    string
		corrupt func(t *testing.T, db *sql.DB)
	}{
		{
			name: "missing update guard trigger",
			corrupt: func(t *testing.T, db *sql.DB) {
				if _, err := db.Exec(`drop trigger registries_provisioning_state_guard`); err != nil {
					t.Fatalf("drop trigger: %v", err)
				}
			},
		},
		{
			name: "altered update guard trigger",
			corrupt: func(t *testing.T, db *sql.DB) {
				if _, err := db.Exec(`drop trigger registries_provisioning_state_guard`); err != nil {
					t.Fatalf("drop trigger: %v", err)
				}
				if _, err := db.Exec(`create trigger registries_provisioning_state_guard before update of provisioning_state on registries
					for each row when new.provisioning_state not in ('ready')
					begin select raise(abort, 'weakened'); end`); err != nil {
					t.Fatalf("install lookalike trigger: %v", err)
				}
			},
		},
		{
			name: "changed registry column type",
			corrupt: func(t *testing.T, db *sql.DB) {
				rewriteSchemaSQLForTest(t, db, "table", "registries",
					`provisioning_state text not null default 'ready'`,
					`provisioning_state blob not null default 'ready'`)
			},
		},
		{
			name: "changed registry column default",
			corrupt: func(t *testing.T, db *sql.DB) {
				rewriteSchemaSQLForTest(t, db, "table", "registries",
					`default 'ready'`, `default 'provisioning'`)
			},
		},
		{
			name: "removed registry not-null constraint",
			corrupt: func(t *testing.T, db *sql.DB) {
				rewriteSchemaSQLForTest(t, db, "table", "registries",
					`slug text not null unique`, `slug text unique`)
			},
		},
		{
			name: "removed registries owner foreign key",
			corrupt: func(t *testing.T, db *sql.DB) {
				rewriteSchemaSQLForTest(t, db, "table", "registries",
					` references "users"(id)`, ``)
			},
		},
		{
			// Dropping AUTOINCREMENT leaves the pragma column shape (integer,
			// pk=1, not-null) identical, so only the complete table SQL
			// fingerprint can reject it.
			name: "removed registries autoincrement",
			corrupt: func(t *testing.T, db *sql.DB) {
				rewriteSchemaSQLForTest(t, db, "table", "registries",
					`id integer primary key autoincrement`,
					`id integer primary key`)
			},
		},
		{
			// A DEFERRABLE INITIALLY DEFERRED foreign key keeps the same
			// pragma_foreign_key_list row (deferral is not exposed there), so
			// only the complete table SQL fingerprint can reject it.
			name: "deferred membership registry foreign key",
			corrupt: func(t *testing.T, db *sql.DB) {
				rewriteSchemaSQLForTest(t, db, "table", "registry_memberships",
					`references "registries"(id) on delete cascade`,
					`references "registries"(id) on delete cascade deferrable initially deferred`)
			},
		},
		{
			name: "missing membership unique constraint",
			corrupt: func(t *testing.T, db *sql.DB) {
				rebuildTableForTest(t, db, "registry_memberships", `CREATE TABLE "registry_memberships" (
					id integer primary key autoincrement,
					registry_id integer not null references "registries"(id) on delete cascade,
					user_id integer not null references "users"(id) on delete cascade,
					role text not null,
					can_pull integer not null,
					can_push integer not null,
					created_at text not null
				)`)
			},
		},
		{
			name: "missing membership registry foreign key",
			corrupt: func(t *testing.T, db *sql.DB) {
				rebuildTableForTest(t, db, "registry_memberships", `CREATE TABLE "registry_memberships" (
					id integer primary key autoincrement,
					registry_id integer not null,
					user_id integer not null references "users"(id) on delete cascade,
					role text not null,
					can_pull integer not null,
					can_push integer not null,
					created_at text not null,
					unique(registry_id, user_id)
				)`)
			},
		},
		{
			name: "missing invite registry foreign key",
			corrupt: func(t *testing.T, db *sql.DB) {
				rebuildTableForTest(t, db, "registry_invites", v21InvitesTableSQLWithoutRegistryFK)
				recreateV21InviteTriggersAndIndex(t, db)
			},
		},
		{
			name: "missing invite token_digest unique",
			corrupt: func(t *testing.T, db *sql.DB) {
				rebuildTableForTest(t, db, "registry_invites", v21InvitesTableSQLWithoutTokenUnique)
				recreateV21InviteTriggersAndIndex(t, db)
			},
		},
		{
			name: "missing invite status index",
			corrupt: func(t *testing.T, db *sql.DB) {
				if _, err := db.Exec(`drop index idx_registry_invites_registry_status`); err != nil {
					t.Fatalf("drop index: %v", err)
				}
			},
		},
		{
			name: "missing invite lifecycle trigger",
			corrupt: func(t *testing.T, db *sql.DB) {
				if _, err := db.Exec(`drop trigger registry_invites_born_pending`); err != nil {
					t.Fatalf("drop lifecycle trigger: %v", err)
				}
			},
		},
		{
			name: "missing invite frozen-row trigger",
			corrupt: func(t *testing.T, db *sql.DB) {
				if _, err := db.Exec(`drop trigger registry_invites_legacy_attribution_immutable`); err != nil {
					t.Fatalf("drop frozen trigger: %v", err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := openRawTestDB(t)
			ctx := context.Background()
			if err := applyMigrationsThrough(ctx, db, 21); err != nil {
				t.Fatalf("apply through 21: %v", err)
			}
			owner := seedV22User(t, db, "owner@example.com")
			regID := seedV21Registry(t, db, "lookalike", "ready", owner)
			if _, err := db.Exec(`insert into registry_memberships
				(registry_id, user_id, role, can_pull, can_push, created_at)
				values (?, ?, 'owner', 1, 1, '2026-01-01T00:00:00Z')`, regID, owner); err != nil {
				t.Fatalf("seed membership: %v", err)
			}
			if _, err := db.Exec(`insert into registry_invites
				(registry_id, email, role, can_pull, can_push, token_digest, status, expires_at, created_at)
				values (?, 'i@example.com', 'member', 1, 0, randomblob(32), 'pending', '2026-02-01T00:00:00Z', '2026-01-01T00:00:00Z')`, regID); err != nil {
				t.Fatalf("seed invite: %v", err)
			}
			tc.corrupt(t, db)
			schemaBefore := snapshotSchemaObjects(t, db)
			dataBefore := dumpAllTables(t, db)

			if err := ApplyMigrations(ctx, db); err == nil {
				t.Fatal("expected migration 22 to reject a malformed v21 lookalike, got nil")
			}
			v, err := CurrentSchemaVersion(ctx, db)
			if err != nil || v != 21 {
				t.Fatalf("rollback must keep version 21, got %d (err %v)", v, err)
			}
			if sqliteObjectCount(t, db, "table", "chain_operations") != 0 {
				t.Fatal("no chain_operations table may be installed on a rejected migration")
			}
			if migration22RegistryColumns(t, db)["failure_reason"] {
				t.Fatal("no lifecycle column may be added on a rejected migration")
			}
			if got := snapshotSchemaObjects(t, db); got != schemaBefore {
				t.Fatalf("schema changed across a rejected migration 22:\n--- before ---\n%s--- after ---\n%s", schemaBefore, got)
			}
			for table, want := range dataBefore {
				if got := dumpTable(t, db, table); got != want {
					t.Fatalf("table %s changed across a rejected migration 22:\n--- before ---\n%s--- after ---\n%s", table, want, got)
				}
			}
		})
	}
}

// rewriteSchemaSQLForTest edits one schema object's stored SQL through
// writable_schema so a v21 lookalike can be built with identical column
// names/order but a weakened type/default/constraint/FK. The schema_version
// bump forces every pooled connection to reload the altered schema.
func rewriteSchemaSQLForTest(t *testing.T, db *sql.DB, typ, name, old, new string) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("reserve conn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `pragma writable_schema = on`); err != nil {
		t.Fatalf("writable_schema on: %v", err)
	}
	res, err := conn.ExecContext(ctx,
		`update sqlite_master set sql = replace(sql, ?, ?) where type = ? and name = ?`,
		old, new, typ, name)
	if err != nil {
		t.Fatalf("rewrite %s %s: %v", typ, name, err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatalf("rewrite %s %s: old substring not found (rows=%d)", typ, name, n)
	}
	if _, err := conn.ExecContext(ctx, `pragma writable_schema = off`); err != nil {
		t.Fatalf("writable_schema off: %v", err)
	}
	var v int
	if err := conn.QueryRowContext(ctx, `pragma schema_version`).Scan(&v); err != nil {
		t.Fatalf("read schema_version: %v", err)
	}
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("pragma schema_version = %d", v+1)); err != nil {
		t.Fatalf("bump schema_version: %v", err)
	}
}

// snapshotSchemaObjects renders every sqlite_master object (including an
// intentionally altered lookalike's SQL) so a rejected migration can be proven
// to leave the schema byte-identically unchanged.
func snapshotSchemaObjects(t *testing.T, db *sql.DB) string {
	t.Helper()
	rows, err := db.Query(`select type, name, ifnull(sql, '') from sqlite_master order by type, name`)
	if err != nil {
		t.Fatalf("snapshot sqlite_master: %v", err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var typ, name, ddl string
		if err := rows.Scan(&typ, &name, &ddl); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "%s|%s|%s\n", typ, name, ddl)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// rebuildTableForTest replaces a table with a weakened definition while
// preserving its rows. writable_schema alone cannot drop a UNIQUE constraint
// (it would leave an orphan sqlite_autoindex and a malformed schema), so the
// table is rebuilt out-of-line. Callers must recreate any triggers/indexes the
// table owned.
func rebuildTableForTest(t *testing.T, db *sql.DB, table, createSQL string) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("reserve conn: %v", err)
	}
	defer conn.Close()
	for _, stmt := range []string{
		`pragma foreign_keys = off`,
		`create table ` + table + `__rebuild as select * from ` + table,
		`drop table ` + table,
		createSQL,
		`insert into ` + table + ` select * from ` + table + `__rebuild`,
		`drop table ` + table + `__rebuild`,
		`pragma foreign_keys = on`,
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("rebuild %s (%q): %v", table, stmt, err)
		}
	}
}

// v21InvitesTableSQLWithoutRegistryFK is the genuine v21 invite table with its
// registry_id foreign key removed (same column names/order).
const v21InvitesTableSQLWithoutRegistryFK = `CREATE TABLE "registry_invites" (
	id integer primary key autoincrement,
	registry_id integer not null,
	email text not null,
	role text not null,
	can_pull integer not null,
	can_push integer not null,
	token_digest blob not null unique check (typeof(token_digest) = 'blob' and length(token_digest) = 32),
	status text not null check (status in ('pending','accepted','revoked')),
	accepted_by_user_id integer references users(id),
	legacy_unattributed integer not null default 0 check (legacy_unattributed in (0,1)),
	expires_at text not null,
	accepted_at text,
	revoked_at text,
	created_at text not null,
	check (can_pull = 1 or can_push = 1),
	check ((status = 'revoked') = (revoked_at is not null)),
	check (status <> 'accepted' or accepted_by_user_id is not null or legacy_unattributed = 1),
	check (accepted_at is null or status = 'accepted')
)`

// v21InvitesTableSQLWithoutTokenUnique is the genuine v21 invite table with the
// token_digest UNIQUE constraint removed (same column names/order).
const v21InvitesTableSQLWithoutTokenUnique = `CREATE TABLE "registry_invites" (
	id integer primary key autoincrement,
	registry_id integer not null references registries(id) on delete cascade,
	email text not null,
	role text not null,
	can_pull integer not null,
	can_push integer not null,
	token_digest blob not null check (typeof(token_digest) = 'blob' and length(token_digest) = 32),
	status text not null check (status in ('pending','accepted','revoked')),
	accepted_by_user_id integer references users(id),
	legacy_unattributed integer not null default 0 check (legacy_unattributed in (0,1)),
	expires_at text not null,
	accepted_at text,
	revoked_at text,
	created_at text not null,
	check (can_pull = 1 or can_push = 1),
	check ((status = 'revoked') = (revoked_at is not null)),
	check (status <> 'accepted' or accepted_by_user_id is not null or legacy_unattributed = 1),
	check (accepted_at is null or status = 'accepted')
)`

// recreateV21InviteTriggersAndIndex restores the invite triggers and status
// index that a rebuildTableForTest drop removed.
func recreateV21InviteTriggersAndIndex(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, stmt := range []string{
		`CREATE INDEX idx_registry_invites_registry_status on registry_invites(registry_id, status)`,
		inviteBornPendingTriggerSQL,
		inviteTerminalStatusTriggerSQL,
		inviteNoUnattributedAcceptanceTriggerSQL,
		inviteLegacyFlagLockedTriggerSQL,
		legacyAttributionImmutableTriggerSQL,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("recreate invite schema object: %v", err)
		}
	}
}

// TestMigration22RollbackLeavesV21Unchanged seeds a genuine v21 database,
// corrupts one membership so the backfill must reject it, then proves the
// failed migration rolls back byte-for-byte with version 21 still recorded.
func TestMigration22RollbackLeavesV21Unchanged(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 21); err != nil {
		t.Fatalf("apply through 21: %v", err)
	}
	owner := seedV22User(t, db, "owner@example.com")
	other := seedV22User(t, db, "other@example.com")
	seedV21Registry(t, db, "rollback", "ready", owner)
	// Valid owner membership.
	if _, err := db.Exec(`insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at)
		values (1, ?, 'owner', 1, 1, '2026-01-01T00:00:00Z')`, owner); err != nil {
		t.Fatalf("seed owner membership: %v", err)
	}
	// Malformed membership: neither capability, non-canonical role — the
	// deterministic backfill must reject it rather than grant capability.
	if _, err := db.Exec(`insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at)
		values (1, ?, 'garbage', 0, 0, '2026-01-01T00:00:00Z')`, other); err != nil {
		t.Fatalf("seed malformed membership: %v", err)
	}
	before := dumpAllTables(t, db)

	if err := ApplyMigrations(ctx, db); err == nil {
		t.Fatal("expected migration 22 to reject a membership with no capability, got nil")
	}
	v, err := CurrentSchemaVersion(ctx, db)
	if err != nil || v != 21 {
		t.Fatalf("rollback must keep version 21, got %d (err %v)", v, err)
	}
	for table, want := range before {
		if got := dumpTable(t, db, table); got != want {
			t.Fatalf("table %s changed across a rejected migration 22:\n--- before ---\n%s--- after ---\n%s", table, want, got)
		}
	}
	if sqliteObjectCount(t, db, "table", "chain_operations") != 0 {
		t.Fatal("no chain_operations table may remain after rollback")
	}
}

// TestMigration22Idempotent proves re-running ApplyMigrations over a v22
// database is a no-op that neither duplicates rows nor drops objects.
func TestMigration22Idempotent(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 21); err != nil {
		t.Fatalf("apply through 21: %v", err)
	}
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("first apply: %v", err)
	}
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("second apply: %v", err)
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
	if sqliteObjectCount(t, db, "table", "chain_operations") != 1 {
		t.Fatal("chain_operations must survive a re-apply")
	}
}

// TestMigration22BackfillsLegacyLifecycleAndRoles seeds legacy lifecycle and
// role values at v21, upgrades, and pins the deterministic mapping.
func TestMigration22BackfillsLegacyLifecycleAndRoles(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 21); err != nil {
		t.Fatalf("apply through 21: %v", err)
	}
	owner := seedV22User(t, db, "owner@example.com")
	pushUser := seedV22User(t, db, "push@example.com")
	pullUser := seedV22User(t, db, "pull@example.com")

	provID := seedV21Registry(t, db, "prov", "provisioning", owner)
	readyID := seedV21Registry(t, db, "ready", "ready", owner)
	failedID := seedV21Registry(t, db, "failed", "failed", owner)

	// Memberships: owner, push-only member, pull-only member.
	for _, m := range []struct {
		uid        int64
		role       string
		pull, push int
	}{
		{owner, "owner", 1, 1},
		{pushUser, "member", 1, 1},
		{pullUser, "member", 1, 0},
	} {
		if _, err := db.Exec(`insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at)
			values (?, ?, ?, ?, ?, '2026-01-01T00:00:00Z')`, provID, m.uid, m.role, m.pull, m.push); err != nil {
			t.Fatalf("seed membership: %v", err)
		}
	}
	// Invites: push and pull.
	for _, iv := range []struct {
		email      string
		pull, push int
	}{
		{"push-invite@example.com", 1, 1},
		{"pull-invite@example.com", 1, 0},
	} {
		if _, err := db.Exec(`insert into registry_invites (registry_id, email, role, can_pull, can_push, token_digest, status, expires_at, created_at)
			values (?, ?, 'member', ?, ?, randomblob(32), 'pending', '2026-02-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
			provID, iv.email, iv.pull, iv.push); err != nil {
			t.Fatalf("seed invite: %v", err)
		}
	}

	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("upgrade: %v", err)
	}

	// Lifecycle mapping: provisioning -> publishing, ready -> ready, failed ->
	// failed with a coherent bounded failure/retry projection.
	var state string
	var reason, retryFrom sql.NullString
	var retryable int
	if err := db.QueryRow(`select provisioning_state, failure_reason, retry_from_state, retryable from registries where id = ?`, provID).
		Scan(&state, &reason, &retryFrom, &retryable); err != nil {
		t.Fatalf("read provisioning registry: %v", err)
	}
	if state != "publishing" || reason.Valid || retryFrom.Valid || retryable != 0 {
		t.Fatalf("provisioning backfill wrong: state=%q reason=%v retryFrom=%v retryable=%d", state, reason, retryFrom, retryable)
	}
	if err := db.QueryRow(`select provisioning_state from registries where id = ?`, readyID).Scan(&state); err != nil || state != "ready" {
		t.Fatalf("ready backfill wrong: %q err %v", state, err)
	}
	if err := db.QueryRow(`select provisioning_state, failure_reason, retry_from_state, retryable from registries where id = ?`, failedID).
		Scan(&state, &reason, &retryFrom, &retryable); err != nil {
		t.Fatalf("read failed registry: %v", err)
	}
	if state != "failed" || reason.String != "legacy provisioning failure" || retryFrom.String != "publishing" || retryable != 1 {
		t.Fatalf("failed backfill wrong: state=%q reason=%q retryFrom=%q retryable=%d", state, reason.String, retryFrom.String, retryable)
	}

	// Membership role backfill.
	for _, want := range []struct {
		uid        int64
		role       string
		pull, push int
	}{
		{owner, "admin", 1, 1},
		{pushUser, "writer", 1, 1},
		{pullUser, "reader", 1, 0},
	} {
		var role string
		var pull, push int
		if err := db.QueryRow(`select role, can_pull, can_push from registry_memberships where registry_id = ? and user_id = ?`, provID, want.uid).
			Scan(&role, &pull, &push); err != nil {
			t.Fatalf("read membership: %v", err)
		}
		if role != want.role || pull != want.pull || push != want.push {
			t.Fatalf("membership backfill wrong for %d: role=%q pull=%d push=%d want %q %d %d", want.uid, role, pull, push, want.role, want.pull, want.push)
		}
	}
	// Invite role backfill and default delivery=manual.
	for _, want := range []struct {
		email string
		role  string
	}{
		{"push-invite@example.com", "writer"},
		{"pull-invite@example.com", "reader"},
	} {
		var role, delivery string
		var errClass, lastDelivery sql.NullString
		if err := db.QueryRow(`select role, delivery_status, delivery_error_class, last_delivery_at from registry_invites where email = ?`, want.email).
			Scan(&role, &delivery, &errClass, &lastDelivery); err != nil {
			t.Fatalf("read invite: %v", err)
		}
		if role != want.role || delivery != "manual" || errClass.Valid || lastDelivery.Valid {
			t.Fatalf("invite backfill wrong for %s: role=%q delivery=%q errClass=%v lastDelivery=%v", want.email, role, delivery, errClass, lastDelivery)
		}
	}
	assertNoForeignKeyViolationsDB(t, db)
}

// TestMigration22DirectSQLGuards pins the direct-SQL enforcement of every new
// vocabulary/invariant on the migrated schema.
func TestMigration22DirectSQLGuards(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	owner := seedV22User(t, db, "owner@example.com")
	regID := seedV21Registry(t, db, "guards", "ready", owner)
	if _, err := db.Exec(`insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at)
		values (?, ?, 'admin', 1, 1, '2026-01-01T00:00:00Z')`, regID, owner); err != nil {
		t.Fatalf("seed owner membership: %v", err)
	}

	mustFail := func(name, query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err == nil {
			t.Fatalf("expected %s to be rejected", name)
		}
	}
	mustPass := func(name, query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatalf("expected %s to pass: %v", name, err)
		}
	}

	// Registry lifecycle vocabulary and failure/quote/policy coherence.
	mustFail("bogus lifecycle insert", `insert into registries
		(slug, host, ens_name, owner_user_id, feed_owner_address, encrypted_feed_private_key, default_stamp_batch_id, anonymous_pull, provisioning_state, created_at)
		values ('bogus','bogus.example.test','bogus.eth',?,'0xfeed','','b',1,'banana','2026-01-01T00:00:00Z')`, owner)
	mustFail("failed without reason", `update registries set provisioning_state='failed' where id=?`, regID)
	mustFail("non-failed with reason", `update registries set failure_reason='x' where id=?`, regID)
	mustFail("retryable out of range", `update registries set retryable=2 where id=?`, regID)
	mustFail("partial quote inputs", `update registries set quote_size_bytes=100 where id=?`, regID)
	mustFail("nonpositive quote size", `update registries set quote_size_bytes=0, quote_duration_days=30, quote_redundancy='none' where id=?`, regID)
	mustFail("bad quote redundancy", `update registries set quote_size_bytes=100, quote_duration_days=30, quote_redundancy='high' where id=?`, regID)
	mustFail("retry_from_state terminal", `update registries set provisioning_state='failed', failure_reason='x', retry_from_state='ready' where id=?`, regID)
	mustPass("coherent failed", `update registries set provisioning_state='failed', failure_reason='x', retry_from_state='publishing', retryable=1 where id=?`, regID)
	mustPass("coherent ready", `update registries set provisioning_state='ready', failure_reason=null, retry_from_state=null, retryable=0 where id=?`, regID)
	mustPass("coherent quote", `update registries set quote_size_bytes=100, quote_duration_days=30, quote_redundancy='none' where id=?`, regID)
	mustPass("clear quote", `update registries set quote_size_bytes=null, quote_duration_days=null, quote_redundancy=null where id=?`, regID)

	// Membership role/flag projection + owner lock.
	mustFail("writer without push", `update registry_memberships set role='writer', can_push=0 where registry_id=? and user_id=?`, regID, owner)
	mustFail("owner demotion", `update registry_memberships set role='reader', can_pull=1, can_push=0 where registry_id=? and user_id=?`, regID, owner)
	other := seedV22User(t, db, "other@example.com")
	mustFail("member role insert", `insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at)
		values (?, ?, 'member', 1, 1, '2026-01-01T00:00:00Z')`, regID, other)
	mustPass("writer insert", `insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at)
		values (?, ?, 'writer', 1, 1, '2026-01-01T00:00:00Z')`, regID, other)

	// Invite role projection + delivery coherence.
	mustFail("invite member role", `insert into registry_invites (registry_id, email, role, can_pull, can_push, token_digest, status, expires_at, created_at)
		values (?, 'm@example.com', 'member', 1, 1, randomblob(32), 'pending', '2026-02-01T00:00:00Z', '2026-01-01T00:00:00Z')`, regID)
	if _, err := db.Exec(`insert into registry_invites (registry_id, email, role, can_pull, can_push, token_digest, status, expires_at, created_at)
		values (?, 'o@example.com', 'reader', 1, 0, randomblob(32), 'pending', '2026-02-01T00:00:00Z', '2026-01-01T00:00:00Z')`, regID); err != nil {
		t.Fatalf("seed invite: %v", err)
	}
	mustFail("invite failed no class", `update registry_invites set delivery_status='failed' where email='o@example.com'`)
	mustFail("manual with last delivery", `update registry_invites set last_delivery_at='2026-01-01T00:00:00Z' where email='o@example.com'`)
	mustPass("sent with delivery", `update registry_invites set delivery_status='sent', last_delivery_at='2026-01-01T00:00:00Z' where email='o@example.com'`)

	// Chain operations: kind/step agreement, signed-material coherence, one
	// active op per registry, unique non-null tx hash.
	insertOp := func(kind, step, status string, nonce any, raw any, hash any) error {
		_, err := db.Exec(`insert into chain_operations
			(registry_id, kind, step, status, nonce, raw_transaction, transaction_hash, attempts, created_at, updated_at)
			values (?, ?, ?, ?, ?, ?, ?, 0, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
			regID, kind, step, status, nonce, raw, hash)
		return err
	}
	if err := insertOp("buy", "topup", "reserved", nil, nil, nil); err == nil {
		t.Fatal("expected kind/step disagreement to be rejected")
	}
	if err := insertOp("buy", "approve", "signed", nil, nil, nil); err == nil {
		t.Fatal("expected signed without material to be rejected")
	}
	if err := insertOp("buy", "approve", "reserved", int64(7), []byte("raw"), "0xhash"); err == nil {
		t.Fatal("expected reserved with material to be rejected")
	}
	if err := insertOp("buy", "approve", "reserved", nil, nil, nil); err != nil {
		t.Fatalf("reserved op must insert: %v", err)
	}
	if err := insertOp("buy", "create", "reserved", nil, nil, nil); err == nil {
		t.Fatal("expected a second active op for the same registry to be rejected")
	}
	if _, err := db.Exec(`insert into chain_operations
		(registry_id, kind, step, status, nonce, raw_transaction, transaction_hash, attempts,
		 receipt_status, receipt_block_number, receipt_data, created_at, updated_at)
		values (?, 'topup', 'topup', 'confirmed', 9, ?, '0xunique', 0, 1, 5, ?, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		regID, []byte("raw"), []byte("receipt")); err != nil {
		t.Fatalf("confirmed op must insert: %v", err)
	}
	if _, err := db.Exec(`insert into chain_operations
		(registry_id, kind, step, status, nonce, raw_transaction, transaction_hash, attempts,
		 receipt_status, receipt_block_number, receipt_data, created_at, updated_at)
		values (?, 'buy', 'create', 'confirmed', 10, ?, '0xunique', 0, 1, 6, ?, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
		regID, []byte("raw"), []byte("receipt")); err == nil {
		t.Fatal("expected duplicate transaction_hash to be rejected")
	}
}

// TestMigration22RegistriesLifecycleRoundTrip proves every canonical lifecycle
// value is accepted and every new durable column round-trips through the store
// scanner.
func TestMigration22RegistriesLifecycleRoundTrip(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	owner := seedV22User(t, db, "owner@example.com")
	store := &Store{DB: db}
	const upAt = "2026-03-04T05:06:07Z"
	for _, state := range migration22LifecycleStates {
		slug := "life-" + state
		reg := Registry{Slug: slug, Host: slug + ".example.test", ENSName: slug + ".eth", OwnerUserID: owner, DefaultStampBatchID: "batch-1"}
		created, err := store.CreateRegistry(ctx, reg, nil, nil)
		if err != nil {
			t.Fatalf("create registry %s: %v", state, err)
		}
		// Drive the row into the target lifecycle projection through direct SQL,
		// then read it back through the production store scanner.
		update := `update registries set provisioning_state = ?, lifecycle_updated_at = ?`
		args := []any{state, upAt}
		switch state {
		case "failed":
			update += `, failure_reason = 'boom', retry_from_state = 'publishing', retryable = 1`
		case "buying":
			update += `, quote_size_bytes = 1024, quote_duration_days = 30, quote_redundancy = 'medium'`
		case "ready":
			update += `, policy_pending = 1`
		}
		update += ` where id = ?`
		args = append(args, created.ID)
		if _, err := db.Exec(update, args...); err != nil {
			t.Fatalf("set lifecycle %s: %v", state, err)
		}
		got, err := store.FindRegistryByID(ctx, created.ID)
		if err != nil {
			t.Fatalf("find registry %s: %v", state, err)
		}
		if got.ProvisioningState != state {
			t.Fatalf("lifecycle %s round-trip: got %q", state, got.ProvisioningState)
		}
		if got.LifecycleUpdatedAt == nil || got.LifecycleUpdatedAt.UTC().Format(time.RFC3339) != upAt {
			t.Fatalf("lifecycle_updated_at round-trip wrong for %s: %v", state, got.LifecycleUpdatedAt)
		}
		if (state == "failed") != (got.FailureReason != nil && *got.FailureReason != "") {
			t.Fatalf("failure reason round-trip wrong for %s: %v", state, got.FailureReason)
		}
		if (state == "failed") != (got.RetryFromState != nil) {
			t.Fatalf("retry_from_state round-trip wrong for %s: %v", state, got.RetryFromState)
		}
		if (state == "failed") != got.Retryable {
			t.Fatalf("retryable round-trip wrong for %s: %v", state, got.Retryable)
		}
		if (state == "buying") != (got.QuoteSizeBytes != nil && got.QuoteDurationDays != nil && got.QuoteRedundancy != nil) {
			t.Fatalf("quote inputs round-trip wrong for %s", state)
		}
		if (state == "ready") != got.PolicyPending {
			t.Fatalf("policy_pending round-trip wrong for %s: %v", state, got.PolicyPending)
		}
	}
}

// TestMigration22ChainOperationScanRoundTrip proves the durable chain-operation
// record/scanner reads back every persisted field (never the raw material as
// text).
func TestMigration22ChainOperationScanRoundTrip(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	owner := seedV22User(t, db, "owner@example.com")
	regID := seedV21Registry(t, db, "chain", "ready", owner)
	if _, err := db.Exec(`insert into chain_operations
		(registry_id, kind, step, status, nonce, raw_transaction, transaction_hash, attempts,
		 receipt_status, receipt_block_number, receipt_data, failure_reason, retryable, created_at, updated_at)
		values (?, 'buy', 'create', 'confirmed', 42, ?, '0xabc', 2, 1, 100, ?, null, 0, '2026-01-01T00:00:00Z', '2026-01-02T00:00:00Z')`,
		regID, []byte{0xde, 0xad, 0xbe, 0xef}, []byte{0xca, 0xfe}); err != nil {
		t.Fatalf("seed chain operation: %v", err)
	}
	op, err := scanChainOperation1(ctx, db)
	if err != nil {
		t.Fatalf("scan chain operation: %v", err)
	}
	if op.Kind != "buy" || op.Step != "create" || op.Status != "confirmed" {
		t.Fatalf("chain vocab mismatch: %+v", op)
	}
	if op.Nonce == nil || *op.Nonce != 42 {
		t.Fatalf("nonce mismatch: %+v", op.Nonce)
	}
	if string(op.RawTransaction) != string([]byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("raw transaction mismatch: %x", op.RawTransaction)
	}
	if op.TransactionHash == nil || *op.TransactionHash != "0xabc" {
		t.Fatalf("hash mismatch: %+v", op.TransactionHash)
	}
	if op.Attempts != 2 || op.Retryable {
		t.Fatalf("attempts/retryable mismatch: %+v", op)
	}
	if op.ReceiptStatus == nil || *op.ReceiptStatus != 1 || op.ReceiptBlockNumber == nil || *op.ReceiptBlockNumber != 100 {
		t.Fatalf("receipt mismatch: %+v", op)
	}
	if string(op.ReceiptData) != string([]byte{0xca, 0xfe}) {
		t.Fatalf("receipt data mismatch: %x", op.ReceiptData)
	}
	if op.FailureReason != nil {
		t.Fatalf("unexpected failure reason: %v", *op.FailureReason)
	}
}

// scanChainOperation1 is a thin test helper around the production
// scanChainOperation so the round-trip test stays explicit about the columns.
func scanChainOperation1(ctx context.Context, db *sql.DB) (ChainOperation, error) {
	var op ChainOperation
	err := scanChainOperation(db.QueryRowContext(ctx, `select `+chainOperationColumns+` from chain_operations order by id asc limit 1`), &op)
	return op, err
}

// TestMigration22InviteDeliveryGuard exercises the delivery vocabulary beyond
// the inline cases in TestMigration22DirectSQLGuards.
func TestMigration22InviteDeliveryGuard(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	owner := seedV22User(t, db, "owner@example.com")
	regID := seedV21Registry(t, db, "delivery", "ready", owner)
	if _, err := db.Exec(`insert into registry_invites (registry_id, email, role, can_pull, can_push, token_digest, status, expires_at, created_at)
		values (?, 'd@example.com', 'reader', 1, 0, zeroblob(32), 'pending', '2026-02-01T00:00:00Z', '2026-01-01T00:00:00Z')`, regID); err != nil {
		t.Fatalf("seed invite: %v", err)
	}
	bad := []string{
		`update registry_invites set delivery_status='sent' where email='d@example.com'`,
		`update registry_invites set delivery_status='failed', delivery_error_class='x' where email='d@example.com'`,
		`update registry_invites set delivery_error_class='x' where email='d@example.com'`,
		`update registry_invites set delivery_status='manual', last_delivery_at='2026-01-01T00:00:00Z' where email='d@example.com'`,
		`update registry_invites set delivery_status='bogus' where email='d@example.com'`,
	}
	for _, q := range bad {
		if _, err := db.Exec(q); err == nil {
			t.Fatalf("expected %q to be rejected", q)
		}
	}
	if _, err := db.Exec(`update registry_invites set delivery_status='failed', delivery_error_class='smtp', last_delivery_at='2026-01-01T00:00:00Z' where email='d@example.com'`); err != nil {
		t.Fatalf("coherent failed delivery must pass: %v", err)
	}
}

// TestMigration22SchemaHistoryFingerprintIntact proves migration 22 does not
// alter the historical invite-digest table fingerprint validation path.
func TestMigration22SchemaHistoryFingerprintIntact(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 4); err != nil {
		t.Fatalf("apply through 4: %v", err)
	}
	var ddl string
	if err := db.QueryRowContext(ctx, `select sql from sqlite_master where type='table' and name='registry_invites'`).Scan(&ddl); err != nil {
		t.Fatalf("read invite ddl at v4: %v", err)
	}
	if !strings.Contains(ddl, "token_digest") {
		t.Fatalf("v4 invite schema unexpected: %s", ddl)
	}
	if err := applyMigrationsThrough(ctx, db, 5); err != nil {
		t.Fatalf("migration 5 must accept its own v4 fingerprint: %v", err)
	}
}

// TestMigration22OwnerMembershipImmutability proves the owner membership and a
// registry's ownership cannot be moved, deleted, or demoted via direct SQL,
// while ordinary non-owner memberships stay mutable.
func TestMigration22OwnerMembershipImmutability(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	owner := seedV22User(t, db, "owner@example.com")
	other := seedV22User(t, db, "other@example.com")
	third := seedV22User(t, db, "third@example.com")
	regID := seedV21Registry(t, db, "ownerlock", "ready", owner)
	reg2 := seedV21Registry(t, db, "ownerlock2", "ready", owner)
	reg3 := seedV21Registry(t, db, "ownerlock3", "ready", owner)
	if _, err := db.Exec(`insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at)
		values (?, ?, 'admin', 1, 1, '2026-01-01T00:00:00Z')`, regID, owner); err != nil {
		t.Fatalf("seed owner membership: %v", err)
	}
	if _, err := db.Exec(`insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at)
		values (?, ?, 'writer', 1, 1, '2026-01-01T00:00:00Z')`, regID, other); err != nil {
		t.Fatalf("seed non-owner membership: %v", err)
	}

	mustFail := func(name, query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err == nil {
			t.Fatalf("expected %s to be rejected", name)
		}
	}
	mustPass := func(name, query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatalf("expected %s to pass: %v", name, err)
		}
	}

	mustFail("owner membership delete",
		`delete from registry_memberships where registry_id = ? and user_id = ?`, regID, owner)
	mustFail("owner membership user_id change",
		`update registry_memberships set user_id = ? where registry_id = ? and user_id = ?`, third, regID, owner)
	mustFail("owner membership registry_id change",
		`update registry_memberships set registry_id = ? where registry_id = ? and user_id = ?`, reg2, regID, owner)
	mustFail("ownership transfer",
		`update registries set owner_user_id = ? where id = ?`, other, regID)
	mustFail("owner demotion",
		`update registry_memberships set role = 'reader', can_pull = 1, can_push = 0 where registry_id = ? and user_id = ?`, regID, owner)
	mustFail("non-admin owner insert",
		`insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at)
			values (?, ?, 'reader', 1, 0, '2026-01-01T00:00:00Z')`, reg3, owner)
	mustPass("admin owner insert",
		`insert into registry_memberships (registry_id, user_id, role, can_pull, can_push, created_at)
			values (?, ?, 'admin', 1, 1, '2026-01-01T00:00:00Z')`, reg3, owner)
	mustPass("non-owner update",
		`update registry_memberships set role = 'reader', can_pull = 1, can_push = 0 where registry_id = ? and user_id = ?`, regID, other)
	mustPass("non-owner delete",
		`delete from registry_memberships where registry_id = ? and user_id = ?`, regID, other)

	// The owner's own membership survived every rejected write.
	var role string
	var pull, push int
	if err := db.QueryRow(`select role, can_pull, can_push from registry_memberships where registry_id = ? and user_id = ?`, regID, owner).
		Scan(&role, &pull, &push); err != nil {
		t.Fatalf("read owner membership: %v", err)
	}
	if role != "admin" || pull != 1 || push != 1 {
		t.Fatalf("owner membership changed: role=%q pull=%d push=%d", role, pull, push)
	}
	var ownerUserID int64
	if err := db.QueryRow(`select owner_user_id from registries where id = ?`, regID).Scan(&ownerUserID); err != nil {
		t.Fatalf("read owner_user_id: %v", err)
	}
	if ownerUserID != owner {
		t.Fatalf("ownership changed to %d, want %d", ownerUserID, owner)
	}
}

// TestMigration22RegistryStorageClasses proves SQLite cannot coerce a
// scanner-breaking storage class (REAL/TEXT) into the integer/boolean/text
// registry columns added by migration 22.
func TestMigration22RegistryStorageClasses(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	owner := seedV22User(t, db, "owner@example.com")
	regID := seedV21Registry(t, db, "storage", "ready", owner)

	mustFail := func(name, query string) {
		t.Helper()
		if _, err := db.Exec(query, regID); err == nil {
			t.Fatalf("expected %s to be rejected", name)
		}
	}
	mustPass := func(name, query string) {
		t.Helper()
		if _, err := db.Exec(query, regID); err != nil {
			t.Fatalf("expected %s to pass: %v", name, err)
		}
	}

	mustFail("REAL quote_size_bytes", `update registries set quote_size_bytes = 1.5, quote_duration_days = 30, quote_redundancy = 'none' where id = ?`)
	mustFail("REAL quote_duration_days", `update registries set quote_size_bytes = 100, quote_duration_days = 1.5, quote_redundancy = 'none' where id = ?`)
	mustFail("TEXT quote_size_bytes", `update registries set quote_size_bytes = 'abc', quote_duration_days = 30, quote_redundancy = 'none' where id = ?`)
	mustFail("TEXT retryable", `update registries set retryable = 'abc' where id = ?`)
	mustFail("REAL policy_pending", `update registries set policy_pending = 1.5 where id = ?`)
	mustFail("BLOB lifecycle_updated_at", `update registries set lifecycle_updated_at = x'00' where id = ?`)
	mustFail("BLOB failure_reason on failed", `update registries set provisioning_state = 'failed', failure_reason = x'00', retry_from_state = 'publishing' where id = ?`)
	mustPass("integer quote inputs", `update registries set quote_size_bytes = 100, quote_duration_days = 30, quote_redundancy = 'none' where id = ?`)
	mustPass("text lifecycle_updated_at", `update registries set lifecycle_updated_at = '2026-01-01T00:00:00Z' where id = ?`)
}

// TestMigration22ChainStorageClasses proves the chain_operations columns reject
// incompatible SQLite storage classes before a scanner can ever see them.
func TestMigration22ChainStorageClasses(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	owner := seedV22User(t, db, "owner@example.com")
	regID := seedV21Registry(t, db, "chainstorage", "ready", owner)

	insert := func(status string, nonce, raw, hash, receiptStatus, receiptBlock, receiptData, createdAt any) error {
		_, err := db.Exec(`insert into chain_operations
			(registry_id, kind, step, status, nonce, raw_transaction, transaction_hash, attempts,
			 receipt_status, receipt_block_number, receipt_data, failure_reason, retryable, created_at, updated_at)
			values (?, 'buy', 'approve', ?, ?, ?, ?, 0, ?, ?, ?, null, 0, ?, '2026-01-01T00:00:00Z')`,
			regID, status, nonce, raw, hash, receiptStatus, receiptBlock, receiptData, createdAt)
		return err
	}
	mustFail := func(name string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("expected %s to be rejected", name)
		}
	}

	mustFail("REAL nonce", insert("signed", 1.5, []byte("raw"), "0xh", nil, nil, nil, "2026-01-01T00:00:00Z"))
	mustFail("TEXT nonce", insert("signed", "abc", []byte("raw"), "0xh", nil, nil, nil, "2026-01-01T00:00:00Z"))
	mustFail("TEXT raw_transaction", insert("signed", 1, "raw-text", "0xh", nil, nil, nil, "2026-01-01T00:00:00Z"))
	mustFail("TEXT receipt_data", insert("confirmed", 1, []byte("raw"), "0xh", 1, 5, "receipt-text", "2026-01-01T00:00:00Z"))
	mustFail("BLOB created_at", insert("signed", 1, []byte("raw"), "0xh", nil, nil, nil, []byte{0x00}))
	mustFail("REAL attempts not insertable", func() error {
		_, err := db.Exec(`insert into chain_operations
			(registry_id, kind, step, status, attempts, created_at, updated_at)
			values (?, 'buy', 'approve', 'reserved', 1.5, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`, regID)
		return err
	}())

	if err := insert("signed", 1, []byte("raw"), "0xh", nil, nil, nil, "2026-01-01T00:00:00Z"); err != nil {
		t.Fatalf("valid signed operation must insert: %v", err)
	}
}

// TestMigration22ChainReceiptCoherence proves the corrected receipt contract:
// confirmed requires a successful receipt, failed may carry a reverted receipt
// (or none) and must carry a bounded reason, and reserved/signed/broadcast may
// carry no receipt fields at all.
func TestMigration22ChainReceiptCoherence(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	owner := seedV22User(t, db, "owner@example.com")
	regID := seedV21Registry(t, db, "receipts", "ready", owner)

	insert := func(status string, nonce, raw, hash, receiptStatus, receiptBlock, receiptData, failureReason any, retryable int) error {
		_, err := db.Exec(`insert into chain_operations
			(registry_id, kind, step, status, nonce, raw_transaction, transaction_hash, attempts,
			 receipt_status, receipt_block_number, receipt_data, failure_reason, retryable, created_at, updated_at)
			values (?, 'buy', 'approve', ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')`,
			regID, status, nonce, raw, hash, receiptStatus, receiptBlock, receiptData, failureReason, retryable)
		return err
	}
	accepted := []struct {
		name string
		err  error
	}{
		{"confirmed with successful receipt", insert("confirmed", 7, []byte("raw"), "0xc1", 1, 5, []byte("rcpt"), nil, 0)},
		{"failed with no receipt", insert("failed", 8, []byte("raw"), "0xf1", nil, nil, nil, "reverted", 1)},
		{"failed without signed material", insert("failed", nil, nil, nil, nil, nil, nil, "pre-receipt failure", 0)},
		{"failed with reverted receipt", insert("failed", 9, []byte("raw"), "0xf2", 0, 6, []byte("revert"), "reverted", 1)},
	}
	for _, c := range accepted {
		if c.err != nil {
			t.Fatalf("expected %q to be accepted: %v", c.name, c.err)
		}
	}
	rejected := []struct {
		name string
		err  error
	}{
		{"confirmed with reverted receipt", insert("confirmed", 7, []byte("raw"), "0xc2", 0, 5, []byte("rcpt"), nil, 0)},
		{"confirmed without receipt", insert("confirmed", 7, []byte("raw"), "0xc3", nil, nil, nil, nil, 0)},
		{"failed with successful receipt", insert("failed", 8, []byte("raw"), "0xf3", 1, 5, []byte("rcpt"), "reverted", 1)},
		{"failed without reason", insert("failed", 8, []byte("raw"), "0xf4", nil, nil, nil, nil, 0)},
		{"signed with receipt", insert("signed", 8, []byte("raw"), "0xf5", 0, 5, []byte("rcpt"), nil, 0)},
		{"reserved with receipt", insert("reserved", nil, nil, nil, 0, 5, []byte("rcpt"), nil, 0)},
		{"broadcast with receipt", insert("broadcast", 8, []byte("raw"), "0xf6", 0, 5, []byte("rcpt"), nil, 0)},
		{"failed with partial receipt", insert("failed", 8, []byte("raw"), "0xf7", 0, nil, nil, "reverted", 1)},
		{"non-failed with failure reason", insert("signed", 8, []byte("raw"), "0xf8", nil, nil, nil, "boom", 0)},
	}
	for _, c := range rejected {
		if c.err == nil {
			t.Fatalf("expected %q to be rejected", c.name)
		}
	}

	// The reverted failed row scans back with its BLOBs intact and cloned.
	var op ChainOperation
	row := db.QueryRowContext(ctx, `select `+chainOperationColumns+` from chain_operations where status = 'failed' and receipt_status = 0`)
	if err := scanChainOperation(row, &op); err != nil {
		t.Fatalf("scan reverted failed operation: %v", err)
	}
	if op.Status != "failed" || op.ReceiptStatus == nil || *op.ReceiptStatus != 0 {
		t.Fatalf("reverted operation receipt mismatch: %+v", op)
	}
	if op.ReceiptBlockNumber == nil || *op.ReceiptBlockNumber != 6 {
		t.Fatalf("reverted block mismatch: %+v", op.ReceiptBlockNumber)
	}
	if string(op.ReceiptData) != "revert" || string(op.RawTransaction) != "raw" {
		t.Fatalf("reverted BLOBs mismatch: receipt=%q raw=%q", op.ReceiptData, op.RawTransaction)
	}
	if op.FailureReason == nil || *op.FailureReason != "reverted" {
		t.Fatalf("reverted failure reason mismatch: %+v", op.FailureReason)
	}
	firstReceipt := op.ReceiptData
	if len(firstReceipt) > 0 {
		firstReceipt[0] ^= 0xff
	}
	if err := scanChainOperation(db.QueryRowContext(ctx, `select `+chainOperationColumns+` from chain_operations where status = 'failed' and receipt_status = 0`), &op); err != nil {
		t.Fatalf("re-scan reverted failed operation: %v", err)
	}
	if string(op.ReceiptData) != "revert" {
		t.Fatalf("scanner returned aliased (not cloned) receipt BLOB: %q", op.ReceiptData)
	}
}

// TestMigration22StorageIntentGuards pins the durable storage-intent schema:
// stage/field coherence, exact chain-operation binding, immutable intent links,
// and rejection of forged cross-registry/wrong-kind/wrong-step/stale-stage rows.
func TestMigration22StorageIntentGuards(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	owner := seedV22User(t, db, "intent-owner@example.com")
	regID := seedV21Registry(t, db, "intent", "ready", owner)
	otherRegID := seedV21Registry(t, db, "intent-other", "ready", owner)
	now := "2026-01-01T00:00:00Z"
	mustFail := func(name string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("expected %s to be rejected", name)
		}
	}
	mustPass := func(name string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("expected %s to pass: %v", name, err)
		}
	}

	res, err := db.Exec(`insert into storage_topups
		(registry_id, batch_id, days, stage, amount_per_chunk, total_bzz, native_gas_cost,
		 last_price, approve_gas, topup_gas, gas_fee_cap, gas_tip_cap, quote_expires_at, created_at, updated_at)
		values (?, randomblob(32), 30, 'quoted', '1', '2', '0', '1', 21000, 22000, '1', '1', ?, ?, ?)`,
		regID, now, now, now)
	if err != nil {
		t.Fatalf("insert quoted topup: %v", err)
	}
	topupID, _ := res.LastInsertId()

	mustFail("partial approve binding without operation", func() error {
		_, err := db.Exec(`update storage_topups set stage='approve_reserved' where id=?`, topupID)
		return err
	}())
	mustFail("cross-registry chain binding", func() error {
		_, err := db.Exec(`insert into chain_operations
			(registry_id, kind, step, status, attempts, retryable, intent_kind, intent_id, created_at, updated_at)
			values (?, 'topup', 'approve', 'reserved', 0, 0, 'topup', ?, ?, ?)`,
			otherRegID, topupID, now, now)
		return err
	}())
	mustFail("wrong-kind chain binding", func() error {
		_, err := db.Exec(`insert into chain_operations
			(registry_id, kind, step, status, attempts, retryable, intent_kind, intent_id, created_at, updated_at)
			values (?, 'buy', 'approve', 'reserved', 0, 0, 'topup', ?, ?, ?)`,
			regID, topupID, now, now)
		return err
	}())
	mustFail("wrong-step chain binding", func() error {
		_, err := db.Exec(`insert into chain_operations
			(registry_id, kind, step, status, attempts, retryable, intent_kind, intent_id, created_at, updated_at)
			values (?, 'topup', 'topup', 'reserved', 0, 0, 'topup', ?, ?, ?)`,
			regID, topupID, now, now)
		return err
	}())

	res, err = db.Exec(`insert into chain_operations
		(registry_id, kind, step, status, attempts, retryable, intent_kind, intent_id, created_at, updated_at)
		values (?, 'topup', 'approve', 'reserved', 0, 0, 'topup', ?, ?, ?)`, regID, topupID, now, now)
	if err != nil {
		t.Fatalf("insert bound approve: %v", err)
	}
	approveID, _ := res.LastInsertId()
	mustPass("bind approve stage", func() error {
		_, err := db.Exec(`update storage_topups set stage='approve_reserved', approve_operation_id=? where id=?`, approveID, topupID)
		return err
	}())
	mustFail("missing operation id", func() error {
		_, err := db.Exec(`update storage_topups set approve_operation_id=999999 where id=?`, topupID)
		return err
	}())
	confirmChain := func(id int64, nonce int64) {
		t.Helper()
		hash := fmt.Sprintf("0x%064x", id)
		if _, err := db.Exec(`update chain_operations
			set status='confirmed', nonce=?, raw_transaction=?, transaction_hash=?, receipt_status=1,
				receipt_block_number=1, receipt_data=?, updated_at=?
			where id=?`, nonce, []byte("raw"), hash, []byte("receipt"), now, id); err != nil {
			t.Fatalf("confirm chain operation %d: %v", id, err)
		}
	}
	confirmChain(approveID, 1)
	mustPass("approve stage", func() error {
		_, err := db.Exec(`update storage_topups set stage='approved' where id=?`, topupID)
		return err
	}())
	mustFail("topup step before approved stage", func() error {
		_, err := db.Exec(`update storage_topups set stage='approve_reserved' where id=?`, topupID)
		return err
	}())

	res, err = db.Exec(`insert into chain_operations
		(registry_id, kind, step, status, attempts, retryable, intent_kind, intent_id, created_at, updated_at)
		values (?, 'topup', 'topup', 'reserved', 0, 0, 'topup', ?, ?, ?)`, regID, topupID, now, now)
	if err != nil {
		t.Fatalf("insert bound topup: %v", err)
	}
	topupOpID, _ := res.LastInsertId()
	mustPass("topup reservation stage", func() error {
		_, err := db.Exec(`update storage_topups set stage='topup_reserved', topup_operation_id=? where id=?`, topupOpID, topupID)
		return err
	}())
	mustFail("confirmed before topup receipt", func() error {
		_, err := db.Exec(`update storage_topups set stage='confirmed', resulting_expiry_at=? where id=?`, now, topupID)
		return err
	}())
	mustFail("completed without expiry result", func() error {
		_, err := db.Exec(`update storage_topups set stage='completed' where id=?`, topupID)
		return err
	}())
	confirmChain(topupOpID, 2)
	mustPass("confirmed stage", func() error {
		_, err := db.Exec(`update storage_topups set stage='confirmed', resulting_expiry_at=? where id=?`, now, topupID)
		return err
	}())
	mustFail("immutable intent link", func() error {
		_, err := db.Exec(`update chain_operations set intent_id=? where id=?`, topupOpID+1, topupOpID)
		return err
	}())

	res, err = db.Exec(`insert into repository_creates
		(registry_id, name, mode, size_bytes, duration_days, redundancy, stage, created_at, updated_at)
		values (?, 'guarded-repo', 'dedicated', 1024, 30, 'none', 'reserved', ?, ?)`, regID, now, now)
	if err != nil {
		t.Fatalf("insert dedicated reservation: %v", err)
	}
	repoID, _ := res.LastInsertId()
	mustFail("repository approve without bound quote", func() error {
		_, err := db.Exec(`update repository_creates set stage='approve_reserved' where id=?`, repoID)
		return err
	}())
	mustPass("bind repository quote", func() error {
		_, err := db.Exec(`update repository_creates
			set batch_nonce=randomblob(32), depth=20, initial_balance_per_chunk='1', total_bzz='2',
				native_gas_cost='0', approve_gas=21000, create_gas=50000, gas_fee_cap='1',
				gas_tip_cap='1', quote_expires_at=?
			where id=?`, now, repoID)
		return err
	}())
	mustFail("cross-registry repository chain binding", func() error {
		_, err := db.Exec(`insert into chain_operations
			(registry_id, kind, step, status, attempts, retryable, intent_kind, intent_id, created_at, updated_at)
			values (?, 'buy', 'approve', 'reserved', 0, 0, 'repository', ?, ?, ?)`,
			otherRegID, repoID, now, now)
		return err
	}())
	res, err = db.Exec(`insert into chain_operations
		(registry_id, kind, step, status, attempts, retryable, intent_kind, intent_id, created_at, updated_at)
		values (?, 'buy', 'approve', 'reserved', 0, 0, 'repository', ?, ?, ?)`, regID, repoID, now, now)
	if err != nil {
		t.Fatalf("insert repository approve: %v", err)
	}
	repoApproveID, _ := res.LastInsertId()
	mustPass("repository approve binding", func() error {
		_, err := db.Exec(`update repository_creates set stage='approve_reserved', approve_operation_id=? where id=?`, repoApproveID, repoID)
		return err
	}())
	mustFail("repository approved before receipt", func() error {
		_, err := db.Exec(`update repository_creates set stage='approved' where id=?`, repoID)
		return err
	}())
	confirmChain(repoApproveID, 3)
	mustPass("repository approved stage", func() error {
		_, err := db.Exec(`update repository_creates set stage='approved' where id=?`, repoID)
		return err
	}())
	res, err = db.Exec(`insert into chain_operations
		(registry_id, kind, step, status, attempts, retryable, intent_kind, intent_id, created_at, updated_at)
		values (?, 'buy', 'create', 'reserved', 0, 0, 'repository', ?, ?, ?)`, regID, repoID, now, now)
	if err != nil {
		t.Fatalf("insert repository create: %v", err)
	}
	repoCreateID, _ := res.LastInsertId()
	mustPass("repository create reservation", func() error {
		_, err := db.Exec(`update repository_creates set stage='create_reserved', create_operation_id=? where id=?`, repoCreateID, repoID)
		return err
	}())
	mustFail("batch persisted before create receipt", func() error {
		_, err := db.Exec(`update repository_creates set stage='batch_persisted', batch_id=randomblob(32) where id=?`, repoID)
		return err
	}())
	confirmChain(repoCreateID, 4)
	mustPass("repository batch persisted stage", func() error {
		_, err := db.Exec(`update repository_creates set stage='batch_persisted', batch_id=randomblob(32) where id=?`, repoID)
		return err
	}())
	mustFail("pending index without batch", func() error {
		_, err := db.Exec(`update repository_creates set stage='pending_index', batch_id=null where id=?`, repoID)
		return err
	}())
}

// TestMigration22StorageSchemaIdentity freezes the exact table/index/trigger
// SQL added by migration 22 and proves a fresh database and a genuine
// v21->v22 upgrade produce byte-identical schema objects.
func TestMigration22StorageSchemaIdentity(t *testing.T) {
	expected := map[string]string{}
	canonical := func(stmt string) string {
		for _, prefix := range []string{"create unique index ", "create table ", "create index ", "create trigger "} {
			if strings.HasPrefix(stmt, prefix) {
				return strings.ToUpper(prefix[:len(prefix)-1]) + " " + stmt[len(prefix):]
			}
		}
		return stmt
	}
	add := func(typ, name, sql string) { expected[typ+"|"+name] = canonical(sql) }
	add("table", "chain_operations", chainOperationsTableSQL)
	add("table", "storage_topups", storageTopUpsTableSQL)
	add("table", "repository_creates", repositoryCreatesTableSQL)
	add("index", "idx_chain_operations_active", chainOperationsIndexSQLs[0])
	add("index", "idx_chain_operations_transaction_hash", chainOperationsIndexSQLs[1])
	for _, stmt := range storageTopUpIndexSQLs {
		add("index", "idx_storage_topups_active", stmt)
	}
	for _, stmt := range repositoryCreatesIndexSQLs {
		add("index", "idx_repository_creates_active", stmt)
	}
	triggerNames := []string{
		"chain_operations_intent_insert_guard",
		"chain_operations_intent_update_guard",
		"storage_topups_operation_insert_guard",
		"storage_topups_operation_update_guard",
		"repository_creates_operation_insert_guard",
		"repository_creates_operation_update_guard",
		"storage_topups_stage_transition_guard",
		"repository_creates_stage_transition_guard",
	}
	for i, stmt := range durableStorageGuardTriggerSQLs {
		add("trigger", triggerNames[i], stmt)
	}
	read := func(db *sql.DB) map[string]string {
		t.Helper()
		rows, err := db.Query(`select type, name, sql from sqlite_master
			where sql is not null and (
				name in ('chain_operations','storage_topups','repository_creates')
				or name like 'idx_chain_operations_%'
				or name like 'idx_storage_topups_%'
				or name like 'idx_repository_creates_%'
				or name like 'chain_operations_intent_%'
				or name like 'storage_topups_%guard'
				or name like 'repository_creates_%guard')
			order by type, name`)
		if err != nil {
			t.Fatalf("read schema objects: %v", err)
		}
		defer rows.Close()
		out := map[string]string{}
		for rows.Next() {
			var typ, name, stmt string
			if err := rows.Scan(&typ, &name, &stmt); err != nil {
				t.Fatal(err)
			}
			out[typ+"|"+name] = stmt
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	assertExact := func(label string, got map[string]string) {
		t.Helper()
		if len(got) != len(expected) {
			t.Fatalf("%s schema objects = %d, want %d: %+v", label, len(got), len(expected), got)
		}
		for name, want := range expected {
			if got[name] != want {
				t.Fatalf("%s object %s SQL mismatch:\ngot  %q\nwant %q", label, name, got[name], want)
			}
		}
	}

	freshDB := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, freshDB); err != nil {
		t.Fatalf("fresh migrations: %v", err)
	}
	fresh := read(freshDB)
	assertExact("fresh", fresh)

	upgradedDB := openRawTestDB(t)
	if err := applyMigrationsThrough(ctx, upgradedDB, 21); err != nil {
		t.Fatalf("v21 fixture: %v", err)
	}
	if err := ApplyMigrations(ctx, upgradedDB); err != nil {
		t.Fatalf("v21 upgrade: %v", err)
	}
	upgraded := read(upgradedDB)
	assertExact("v21 upgrade", upgraded)
	for name, freshSQL := range fresh {
		if upgraded[name] != freshSQL {
			t.Fatalf("fresh/upgrade object %s differs:\nfresh %q\nupgraded %q", name, freshSQL, upgraded[name])
		}
	}
}
