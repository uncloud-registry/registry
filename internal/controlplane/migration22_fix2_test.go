package controlplane

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestMigration22Fix2RejectsInvalidRepoIndexPayloads proves the database itself
// refuses a repo-index outbox row unless its payload is exactly the supported
// empty index for the referenced registry. The v22 body CHECK only knows shape;
// these cases require cross-table and exact-key validation.
func TestMigration22Fix2RejectsInvalidRepoIndexPayloads(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	userID := seedV22User(t, db, "repo-index-strict@example.test")
	regID := seedV21Registry(t, db, "repo-index-strict", "publishing", userID)
	host := "repo-index-strict.example.test"
	now := time.Now().UTC().UnixNano()

	canonical := fmt.Sprintf(`{"version":1,"registry":%q,"repos":{}}`, host)
	if _, err := db.Exec(`insert into registry_publication_jobs
		(registry_id, kind, state, payload_json, attempts, next_attempt_at, created_at)
		values (?, 'repo-index', 'pending', ?, 0, ?, ?)`, regID, canonical, now, now); err != nil {
		t.Fatalf("canonical repo-index job was rejected: %v", err)
	}
	if _, err := db.Exec(`delete from registry_publication_jobs where registry_id = ? and kind = 'repo-index'`, regID); err != nil {
		t.Fatalf("delete canonical job: %v", err)
	}

	cases := []struct {
		name    string
		payload string
	}{
		{"wrong registry host", `{"version":1,"registry":"other.example.test","repos":{}}`},
		{"nonempty repos", `{"version":1,"registry":"` + host + `","repos":{"repo":{"stateFeed":"feed://owner/repo","createdAt":"2026-01-01T00:00:00Z","stamp":"management"}}}`},
		{"malformed repo entry", `{"version":1,"registry":"` + host + `","repos":{"repo":{}}}`},
		{"extra top-level field", `{"version":1,"registry":"` + host + `","repos":{},"extra":true}`},
		{"repos is not an object", `{"version":1,"registry":"` + host + `","repos":[]}`},
		{"missing repos", `{"version":1,"registry":"` + host + `"}`},
		{"wrong version", `{"version":2,"registry":"` + host + `","repos":{}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := db.Exec(`insert into registry_publication_jobs
				(registry_id, kind, state, payload_json, attempts, next_attempt_at, created_at)
				values (?, 'repo-index', 'pending', ?, 0, ?, ?)`, regID, tc.payload, now, now)
			if err == nil {
				_, _ = db.Exec(`delete from registry_publication_jobs where registry_id = ? and kind = 'repo-index'`, regID)
				t.Fatalf("v22 accepted invalid repo-index payload %s", tc.payload)
			}
		})
	}

	if _, err := db.Exec(`insert into registry_publication_jobs
		(registry_id, kind, state, payload_json, attempts, next_attempt_at, created_at)
		values (?, 'repo-index', 'pending', ?, 0, ?, ?)`, regID, canonical, now, now); err != nil {
		t.Fatalf("canonical repo-index job was rejected after negative cases: %v", err)
	}
	if _, err := db.Exec(`update registry_publication_jobs set payload_json = ?
		where registry_id = ? and kind = 'repo-index'`, `{"version":1,"registry":"other.example.test","repos":{}}`, regID); err == nil {
		t.Fatal("v22 accepted an UPDATE to a repo-index payload for the wrong registry")
	}
	var got string
	if err := db.QueryRow(`select payload_json from registry_publication_jobs where registry_id = ? and kind = 'repo-index'`, regID).Scan(&got); err != nil {
		t.Fatalf("read payload after rejected update: %v", err)
	}
	if got != canonical {
		t.Fatalf("rejected update changed payload to %s", got)
	}
}
