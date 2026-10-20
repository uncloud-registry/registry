package controlplane

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestMigration22Fix3RegistryHostUpdateRejectsRepoIndexMismatch(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	userID := seedV22User(t, db, "repo-index-host-guard@example.test")
	regID := seedV21Registry(t, db, "repo-index-host-guard", "publishing", userID)
	host := "repo-index-host-guard.example.test"
	otherHost := "moved-repo-index-host-guard.example.test"
	canonical := fmt.Sprintf(`{"version":1,"registry":%q,"repos":{}}`, host)
	now := time.Now().UTC().UnixNano()
	if _, err := db.Exec(`insert into registry_publication_jobs
		(registry_id, kind, state, payload_json, attempts, next_attempt_at, created_at)
		values (?, 'repo-index', 'pending', ?, 0, ?, ?)`, regID, canonical, now, now); err != nil {
		t.Fatalf("insert canonical repo-index job: %v", err)
	}

	if _, err := db.Exec(`update registries set host = ? where id = ?`, otherHost, regID); err == nil {
		t.Fatal("v22 accepted a registry host update that disagrees with the existing repo-index payload")
	}

	var gotHost, gotPayload string
	if err := db.QueryRow(`select host from registries where id = ?`, regID).Scan(&gotHost); err != nil {
		t.Fatalf("read registry host: %v", err)
	}
	if gotHost != host {
		t.Fatalf("rejected host update changed registry host to %q", gotHost)
	}
	if err := db.QueryRow(`select payload_json from registry_publication_jobs
		where registry_id = ? and kind = 'repo-index'`, regID).Scan(&gotPayload); err != nil {
		t.Fatalf("read repo-index payload: %v", err)
	}
	if gotPayload != canonical {
		t.Fatalf("rejected host update changed repo-index payload to %s", gotPayload)
	}

	if _, err := db.Exec(`update registries set host = ? where id = ?`, host, regID); err != nil {
		t.Fatalf("same-value host update was rejected: %v", err)
	}
}

func TestMigration22Fix3RegistryHostUpdateBeforeRepoIndexJobAllowed(t *testing.T) {
	db := openRawTestDB(t)
	ctx := context.Background()
	if err := ApplyMigrations(ctx, db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	userID := seedV22User(t, db, "repo-index-host-free@example.test")
	regID := seedV21Registry(t, db, "repo-index-host-free", "ready", userID)
	newHost := "moved-before-repo-index.example.test"
	if _, err := db.Exec(`update registries set host = ? where id = ?`, newHost, regID); err != nil {
		t.Fatalf("host update before any repo-index job was rejected: %v", err)
	}
	var got string
	if err := db.QueryRow(`select host from registries where id = ?`, regID).Scan(&got); err != nil {
		t.Fatalf("read registry host: %v", err)
	}
	if got != newHost {
		t.Fatalf("host before repo-index job = %q, want %q", got, newHost)
	}
}
