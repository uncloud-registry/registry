package controlplane

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"
)

const (
	fix1AuthPayload  = `{"version":1,"defaultAccess":"deny","defaultRepo":{"pull":[],"push":[]},"repos":{}}`
	fix1StampPayload = `{"version":1,"defaultPolicy":{"batchID":"batch-1","allowPushFor":[]},"repos":{}}`
	fix1RepoPayload  = `{"version":1,"registry":"repo-index-schema.example.test","repos":{}}`
)

func TestMigration22Fix1AcceptsCanonicalRepoIndexJob(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	userID := seedV22User(t, db, "repo-index-schema@example.test")
	regID := seedV21Registry(t, db, "repo-index-schema", "ready", userID)
	now := time.Now().UTC().UnixNano()
	if _, err := db.Exec(`insert into registry_publication_jobs
		(registry_id, kind, state, payload_json, attempts, next_attempt_at, created_at)
		values (?, 'repo-index', 'pending', ?, 0, ?, ?)`,
		regID, fix1RepoPayload, now, now); err != nil {
		t.Fatalf("canonical repo-index job was rejected by the v22 schema: %v", err)
	}
	var kind string
	if err := db.QueryRow(`select kind from registry_publication_jobs where registry_id = ?`, regID).Scan(&kind); err != nil {
		t.Fatalf("read repo-index job: %v", err)
	}
	if kind != "repo-index" {
		t.Fatalf("kind = %q, want repo-index", kind)
	}
	if _, err := db.Exec(`insert into registry_publication_jobs
		(registry_id, kind, state, payload_json, attempts, next_attempt_at, created_at)
		values (?, 'bogus', 'pending', ?, 0, ?, ?)`,
		regID, fix1RepoPayload, now, now); err == nil {
		t.Fatal("v22 schema accepted a non-canonical job kind")
	}
}

func TestMigration22Fix1RejectsMalformedV21JobsLookalike(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 21); err != nil {
		t.Fatalf("apply through 21: %v", err)
	}
	rewriteSchemaSQLForTest(t, db, "table", "registry_publication_jobs",
		`kind in ('auth','stamp')`, `kind in ('auth','stamp','repo-index')`)
	if err := ApplyMigrations(ctx, db); err == nil {
		t.Fatal("migration 22 accepted a v21 registry_publication_jobs lookalike")
	}
	got, err := CurrentSchemaVersion(ctx, db)
	if err != nil || got != 21 {
		t.Fatalf("version after rejected jobs lookalike = %d (err %v), want 21", got, err)
	}
}

func snapshotJobRows(t *testing.T, db *sql.DB) string {
	t.Helper()
	rows, err := db.Query(`select id, registry_id, kind, state, payload_json, object_ref, feed_ref,
		attempts, next_attempt_at, claimed_until, claimed_by, last_error, created_at, completed_at
		from registry_publication_jobs order by id`)
	if err != nil {
		t.Fatalf("snapshot jobs: %v", err)
	}
	defer rows.Close()
	var b strings.Builder
	for rows.Next() {
		var id, registryID, attempts any
		var kind, state, payload, objectRef, feedRef, claimedBy, lastError any
		var nextAttempt, claimedUntil, createdAt, completedAt any
		if err := rows.Scan(&id, &registryID, &kind, &state, &payload, &objectRef, &feedRef,
			&attempts, &nextAttempt, &claimedUntil, &claimedBy, &lastError, &createdAt, &completedAt); err != nil {
			t.Fatalf("scan snapshot row: %v", err)
		}
		fmt.Fprintf(&b, "%v|%v|%v|%v|%v|%v|%v|%v|%v|%v|%v|%v|%v|%v\n",
			id, registryID, kind, state, payload, objectRef, feedRef, attempts,
			nextAttempt, claimedUntil, claimedBy, lastError, createdAt, completedAt)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate snapshot rows: %v", err)
	}
	return b.String()
}

func TestMigration22Fix1PreservesEveryValidV21JobRow(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := applyMigrationsThrough(ctx, db, 21); err != nil {
		t.Fatalf("apply through 21: %v", err)
	}
	userID := seedV22User(t, db, "jobs-preserve@example.test")
	failedReg := seedV21Registry(t, db, "jobs-failed", "provisioning", userID)
	succeededReg := seedV21Registry(t, db, "jobs-succeeded", "provisioning", userID)
	claimedReg := seedV21Registry(t, db, "jobs-claimed", "provisioning", userID)
	now := time.Now().UTC().UnixNano()
	if _, err := db.Exec(`insert into registry_publication_jobs
		(id, registry_id, kind, state, payload_json, object_ref, feed_ref, attempts,
		 next_attempt_at, claimed_until, claimed_by, last_error, created_at, completed_at)
		values (41, ?, 'auth', 'failed', ?, 'object-a', 'feed-a', 7, ?, null, '', 'terminal', ?, null)`,
		failedReg, fix1AuthPayload, now, now); err != nil {
		t.Fatalf("seed failed v21 job: %v", err)
	}
	if _, err := db.Exec(`insert into registry_publication_jobs
		(id, registry_id, kind, state, payload_json, object_ref, feed_ref, attempts,
		 next_attempt_at, claimed_until, claimed_by, last_error, created_at, completed_at)
		values (42, ?, 'stamp', 'succeeded', ?, 'object-s', 'feed-s', 2, ?, null, '', '', ?, ?)`,
		succeededReg, fix1StampPayload, now, now, now+int64(time.Minute)); err != nil {
		t.Fatalf("seed succeeded v21 job: %v", err)
	}
	if _, err := db.Exec(`insert into registry_publication_jobs
		(id, registry_id, kind, state, payload_json, object_ref, feed_ref, attempts,
		 next_attempt_at, claimed_until, claimed_by, last_error, created_at, completed_at)
		values (43, ?, 'auth', 'claimed', ?, 'object-c', 'feed-c', 4, ?, ?, 'worker', '', ?, null)`,
		claimedReg, fix1AuthPayload, now, now+int64(2*time.Minute), now); err != nil {
		t.Fatalf("seed claimed v21 job: %v", err)
	}
	before := snapshotJobRows(t, db)
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("upgrade to v22: %v", err)
	}
	after := snapshotJobRows(t, db)
	if before != after {
		t.Fatalf("v21 job rows changed byte-semantically:\nbefore:\n%s\nafter:\n%s", before, after)
	}
}
