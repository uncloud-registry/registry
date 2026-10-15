package controlplane

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

// TestWithForeignKeysForcesWAL proves the DSN normalizer always yields an
// effective journal_mode(WAL), drops any conflicting caller journal_mode
// regardless of order or value, and preserves unrelated params.
func TestWithForeignKeysForcesWAL(t *testing.T) {
	cases := []struct {
		name         string
		in           string
		wantContains []string
		wantOmit     []string
	}{
		{
			name:         "plain path",
			in:           "controlplane.db",
			wantContains: []string{"_pragma=journal_mode(WAL)", "_pragma=foreign_keys(1)"},
		},
		{
			name:         "file uri",
			in:           "file:/abs/path/controlplane.db",
			wantContains: []string{"_pragma=journal_mode(WAL)"},
		},
		{
			name:         "caller wal replaced by effective",
			in:           "file:x.db?_pragma=journal_mode(WAL)",
			wantContains: []string{"_pragma=journal_mode(WAL)"},
		},
		{
			name:         "conflicting delete replaced",
			in:           "file:x.db?_pragma=journal_mode(DELETE)",
			wantContains: []string{"_pragma=journal_mode(WAL)"},
			wantOmit:     []string{"journal_mode(DELETE)"},
		},
		{
			name:         "conflicting memory replaced",
			in:           "file:x.db?_pragma=journal_mode(memory)",
			wantContains: []string{"_pragma=journal_mode(WAL)"},
			wantOmit:     []string{"journal_mode(memory)"},
		},
		{
			name:         "unrelated params preserved",
			in:           "file:x.db?mode=memory&cache=shared&_pragma=busy_timeout(7000)",
			wantContains: []string{"mode=memory", "cache=shared", "busy_timeout(7000)", "_pragma=journal_mode(WAL)"},
		},
		{
			name:         "journal mode bare name dropped",
			in:           "file:x.db?_pragma=journal_mode",
			wantContains: []string{"_pragma=journal_mode(WAL)"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := withForeignKeys(tc.in)
			for _, want := range tc.wantContains {
				if !strings.Contains(got, want) {
					t.Fatalf("withForeignKeys(%q) = %q; want it to contain %q", tc.in, got, want)
				}
			}
			for _, omit := range tc.wantOmit {
				if strings.Contains(got, omit) {
					t.Fatalf("withForeignKeys(%q) = %q; expected to not contain %q", tc.in, got, omit)
				}
			}
			if strings.Count(got, "journal_mode") != 1 {
				t.Fatalf("withForeignKeys(%q) = %q; want exactly one journal_mode pragma", tc.in, got)
			}
		})
	}
}

// TestWithForeignKeysRecognizesEncodedPragmas proves the normalizer decodes the
// DSN the way the modernc driver does, so a URL-encoded busy_timeout (encoded
// parentheses or encoded equals) is recognized and preserved, an encoded
// conflicting foreign_keys/journal_mode is normalized away, and unrelated
// parameters keep their spelling.
func TestWithForeignKeysRecognizesEncodedPragmas(t *testing.T) {
	cases := []struct {
		name         string
		in           string
		wantContains []string
		wantOmit     []string
	}{
		{
			name:         "encoded parentheses busy_timeout preserved",
			in:           "file:x.db?_pragma=busy_timeout%287000%29",
			wantContains: []string{"busy_timeout%287000%29", "_pragma=foreign_keys(1)", "_pragma=journal_mode(WAL)"},
			wantOmit:     []string{"busy_timeout(5000)"},
		},
		{
			name:         "encoded equals busy_timeout preserved",
			in:           "file:x.db?_pragma=busy_timeout%3D7000",
			wantContains: []string{"busy_timeout%3D7000"},
			wantOmit:     []string{"busy_timeout(5000)"},
		},
		{
			name:         "encoded conflicting pragmas normalized away",
			in:           "file:x.db?_pragma=foreign_keys%280%29&_pragma=journal_mode%28DELETE%29",
			wantContains: []string{"_pragma=foreign_keys(1)", "_pragma=journal_mode(WAL)"},
			wantOmit:     []string{"foreign_keys%280%29", "journal_mode%28DELETE%29"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := withForeignKeys(tc.in)
			for _, want := range tc.wantContains {
				if !strings.Contains(got, want) {
					t.Fatalf("withForeignKeys(%q) = %q; want it to contain %q", tc.in, got, want)
				}
			}
			for _, omit := range tc.wantOmit {
				if strings.Contains(got, omit) {
					t.Fatalf("withForeignKeys(%q) = %q; expected to not contain %q", tc.in, got, omit)
				}
			}
			if n := strings.Count(got, "journal_mode"); n != 1 {
				t.Fatalf("withForeignKeys(%q) = %q; want exactly one journal_mode pragma, got %d", tc.in, got, n)
			}
			if n := strings.Count(got, "foreign_keys"); n != 1 {
				t.Fatalf("withForeignKeys(%q) = %q; want exactly one foreign_keys pragma, got %d", tc.in, got, n)
			}
		})
	}
}

// TestFileBackedDBEncodedBusyTimeout proves modernc decodes the encoded pragma
// forms the normalizer now recognizes: an encoded busy_timeout survives and the
// connection reports it, while WAL and foreign keys are still enforced.
func TestFileBackedDBEncodedBusyTimeout(t *testing.T) {
	for _, tc := range []struct {
		name  string
		param string
	}{
		{"encoded parentheses", "busy_timeout%287000%29"},
		{"encoded equals", "busy_timeout%3D7000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "wal_encoded.db")
			param := tc.param
			dsn := withForeignKeys("file:" + path + "?_pragma=" + param)
			db, err := sql.Open("sqlite", dsn)
			if err != nil {
				t.Fatalf("open sqlite: %v", err)
			}
			t.Cleanup(func() { _ = db.Close() })

			ctx := context.Background()
			var busy int
			if err := db.QueryRowContext(ctx, `pragma busy_timeout`).Scan(&busy); err != nil {
				t.Fatalf("busy_timeout: %v", err)
			}
			if busy != 7000 {
				t.Fatalf("busy_timeout = %d, want 7000 (encoded form must be preserved, not replaced with 5000)", busy)
			}
			var mode string
			if err := db.QueryRowContext(ctx, `pragma journal_mode`).Scan(&mode); err != nil {
				t.Fatalf("journal_mode: %v", err)
			}
			if mode != "wal" {
				t.Fatalf("journal_mode = %q, want wal", mode)
			}
			var fk int
			if err := db.QueryRowContext(ctx, `pragma foreign_keys`).Scan(&fk); err != nil {
				t.Fatalf("foreign_keys: %v", err)
			}
			if fk != 1 {
				t.Fatalf("foreign_keys = %d, want 1", fk)
			}
		})
	}
}

// TestFileBackedDBIsWALOnIndependentPooledConnections holds several pooled
// connections at once on a FILE-backed database opened through withForeignKeys
// and proves every one reports WAL, foreign keys are on, and a caller-supplied
// busy_timeout survived.
func TestFileBackedDBIsWALOnIndependentPooledConnections(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal_pool.db")
	dsn := withForeignKeys("file:" + path + "?_pragma=busy_timeout(7000)")
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	const poolSize = 4
	db.SetMaxOpenConns(poolSize)
	db.SetMaxIdleConns(poolSize)

	ctx := context.Background()
	conns := make([]*sql.Conn, 0, poolSize)
	t.Cleanup(func() {
		for _, c := range conns {
			_ = c.Close()
		}
	})
	for i := 0; i < poolSize; i++ {
		c, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("conn %d: %v", i, err)
		}
		conns = append(conns, c)
	}

	for i, c := range conns {
		var mode string
		if err := c.QueryRowContext(ctx, `pragma journal_mode`).Scan(&mode); err != nil {
			t.Fatalf("conn %d journal_mode: %v", i, err)
		}
		if mode != "wal" {
			t.Fatalf("conn %d journal_mode = %q, want wal", i, mode)
		}
		var fk int
		if err := c.QueryRowContext(ctx, `pragma foreign_keys`).Scan(&fk); err != nil {
			t.Fatalf("conn %d foreign_keys: %v", i, err)
		}
		if fk != 1 {
			t.Fatalf("conn %d foreign_keys = %d, want 1", i, fk)
		}
		var busy int
		if err := c.QueryRowContext(ctx, `pragma busy_timeout`).Scan(&busy); err != nil {
			t.Fatalf("conn %d busy_timeout: %v", i, err)
		}
		if busy != 7000 {
			t.Fatalf("conn %d busy_timeout = %d, want 7000", i, busy)
		}
	}
}

// TestMemoryDBJournalModeIsMemory proves an in-memory database accepts the
// forced WAL pragma, reports the engine's "memory" result (WAL is not
// applicable), and still gets foreign-key enforcement.
func TestMemoryDBJournalModeIsMemory(t *testing.T) {
	dsn := withForeignKeys("file:wal_mem_test?mode=memory&cache=shared")
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx := context.Background()
	var mode string
	if err := db.QueryRowContext(ctx, `pragma journal_mode`).Scan(&mode); err != nil {
		t.Fatalf("journal_mode: %v", err)
	}
	if mode != "memory" {
		t.Fatalf("journal_mode = %q, want memory (engine result for an in-memory DB)", mode)
	}
	var fk int
	if err := db.QueryRowContext(ctx, `pragma foreign_keys`).Scan(&fk); err != nil {
		t.Fatalf("foreign_keys: %v", err)
	}
	if fk != 1 {
		t.Fatalf("foreign_keys = %d, want 1", fk)
	}
}
