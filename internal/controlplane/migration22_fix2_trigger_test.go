package controlplane

import (
	"context"
	"testing"
)

// TestMigration22Fix2FreezesRepoIndexJobTriggerIdentity pins the exact trigger
// names and stored SQL installed by migration 22. The triggers are the
// cross-table/key-set half of the repo-index payload invariant that a table
// CHECK cannot express.
func TestMigration22Fix2FreezesRepoIndexJobTriggerIdentity(t *testing.T) {
	db := openRawTestDB(t)
	if err := ApplyMigrations(context.Background(), db); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"registry_publication_jobs_repo_index_insert", v22RepoIndexJobInsertTriggerSQL},
		{"registry_publication_jobs_repo_index_update", v22RepoIndexJobUpdateTriggerSQL},
		{"registries_repo_index_host_update", v22RegistriesRepoIndexHostUpdateTriggerSQL},
	} {
		var got string
		if err := db.QueryRow(`select sql from sqlite_master where type = 'trigger' and name = ?`, tc.name).Scan(&got); err != nil {
			t.Fatalf("trigger %s is missing: %v", tc.name, err)
		}
		if got != tc.sql {
			t.Fatalf("trigger %s stored SQL changed:\n--- got ---\n%s\n--- want ---\n%s", tc.name, got, tc.sql)
		}
	}
}
