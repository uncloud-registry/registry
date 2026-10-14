package spec

import (
	"bytes"
	"strings"
	"testing"
)

func sampleRepoIndex() RepoIndexDocument {
	return RepoIndexDocument{
		Version:  1,
		Registry: "team.example.com",
		Repos: map[string]RepoIndexEntry{
			"backend/api": {
				StateFeed: RepoStateFeedRef("0xabc", "backend/api"),
				CreatedAt: "2026-10-14T12:00:00Z",
				Stamp:     RepoIndexStampManagement,
			},
			"frontend/web": {
				StateFeed: RepoStateFeedRef("0xabc", "frontend/web"),
				CreatedAt: "2026-10-14T12:01:00Z",
				Stamp:     strings.Repeat("ab", 32),
			},
		},
	}
}

func TestRepoIndexRoundTrip(t *testing.T) {
	t.Parallel()

	doc := sampleRepoIndex()
	data, err := doc.Encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := DecodeRepoIndexDocument(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Version != doc.Version || got.Registry != doc.Registry {
		t.Fatalf("scalar mismatch: %+v", got)
	}
	if len(got.Repos) != len(doc.Repos) {
		t.Fatalf("repo count = %d want %d", len(got.Repos), len(doc.Repos))
	}
	for name, want := range doc.Repos {
		if got.Repos[name] != want {
			t.Fatalf("repo %q = %+v want %+v", name, got.Repos[name], want)
		}
	}
}

func TestRepoIndexEncodeIsByteStable(t *testing.T) {
	t.Parallel()

	// Insert in the opposite order; encoding/json sorts map keys, so the
	// canonical bytes must be identical.
	a := RepoIndexDocument{
		Version:  1,
		Registry: "team.example.com",
		Repos: map[string]RepoIndexEntry{
			"backend/api":  {StateFeed: RepoStateFeedRef("0xabc", "backend/api"), CreatedAt: "2026-10-14T12:00:00Z", Stamp: RepoIndexStampManagement},
			"frontend/web": {StateFeed: RepoStateFeedRef("0xabc", "frontend/web"), CreatedAt: "2026-10-14T12:00:00Z", Stamp: RepoIndexStampManagement},
		},
	}
	b := RepoIndexDocument{
		Version:  1,
		Registry: "team.example.com",
		Repos: map[string]RepoIndexEntry{
			"frontend/web": {StateFeed: RepoStateFeedRef("0xabc", "frontend/web"), CreatedAt: "2026-10-14T12:00:00Z", Stamp: RepoIndexStampManagement},
			"backend/api":  {StateFeed: RepoStateFeedRef("0xabc", "backend/api"), CreatedAt: "2026-10-14T12:00:00Z", Stamp: RepoIndexStampManagement},
		},
	}
	da, err := a.Encode()
	if err != nil {
		t.Fatalf("encode a: %v", err)
	}
	db, err := b.Encode()
	if err != nil {
		t.Fatalf("encode b: %v", err)
	}
	if !bytes.Equal(da, db) {
		t.Fatalf("encode is not byte-stable:\n%s\n%s", da, db)
	}
	// Re-encoding the same value must also be identical.
	da2, err := a.Encode()
	if err != nil {
		t.Fatalf("re-encode a: %v", err)
	}
	if !bytes.Equal(da, da2) {
		t.Fatalf("re-encode differs:\n%s\n%s", da, da2)
	}
}

func TestRepoIndexDecodeRejectsUnknownField(t *testing.T) {
	t.Parallel()

	_, err := DecodeRepoIndexDocument([]byte(`{"version":1,"registry":"r","repos":{},"extra":true}`))
	if err == nil {
		t.Fatal("expected unknown-field rejection")
	}
}

func TestRepoIndexDecodeRejectsTrailingData(t *testing.T) {
	t.Parallel()

	base := `{"version":1,"registry":"r","repos":{}}`
	for _, trailing := range []string{`{}`, `1`, `"x"`, `[]`} {
		_, err := DecodeRepoIndexDocument([]byte(base + trailing))
		if err == nil {
			t.Fatalf("expected trailing-data rejection for %q", trailing)
		}
	}
}

func TestRepoIndexDecodeRejectsOversize(t *testing.T) {
	t.Parallel()

	big := make([]byte, RepoIndexDocumentMaxBytes+1)
	for i := range big {
		big[i] = ' '
	}
	if _, err := DecodeRepoIndexDocument(big); err == nil {
		t.Fatal("expected oversize rejection")
	}
}

func TestRepoIndexDecodeRejectsBadDocuments(t *testing.T) {
	t.Parallel()

	valid := sampleRepoIndex()
	good, err := valid.Encode()
	if err != nil {
		t.Fatalf("encode valid: %v", err)
	}

	cases := map[string]string{
		"bad version":      `{"version":2,"registry":"r","repos":{}}`,
		"missing registry": `{"version":1,"repos":{}}`,
		"missing repos":    `{"version":1,"registry":"r"}`,
		"bad repo name":    `{"version":1,"registry":"r","repos":{"../etc":{"stateFeed":"feed://x/y","createdAt":"2026-10-14T12:00:00Z","stamp":"management"}}}`,
		"uppercase name":   `{"version":1,"registry":"r","repos":{"Backend/API":{"stateFeed":"feed://x/y","createdAt":"2026-10-14T12:00:00Z","stamp":"management"}}}`,
		"empty stateFeed":  `{"version":1,"registry":"r","repos":{"backend/api":{"stateFeed":"","createdAt":"2026-10-14T12:00:00Z","stamp":"management"}}}`,
		"bad stateFeed":    `{"version":1,"registry":"r","repos":{"backend/api":{"stateFeed":"http://x","createdAt":"2026-10-14T12:00:00Z","stamp":"management"}}}`,
		"bad time":         `{"version":1,"registry":"r","repos":{"backend/api":{"stateFeed":"feed://x/y","createdAt":"not-a-time","stamp":"management"}}}`,
		"non-utc time":     `{"version":1,"registry":"r","repos":{"backend/api":{"stateFeed":"feed://x/y","createdAt":"2026-10-14T12:00:00+02:00","stamp":"management"}}}`,
		"bad stamp":        `{"version":1,"registry":"r","repos":{"backend/api":{"stateFeed":"feed://x/y","createdAt":"2026-10-14T12:00:00Z","stamp":"nope"}}}`,
		"short stamp":      `{"version":1,"registry":"r","repos":{"backend/api":{"stateFeed":"feed://x/y","createdAt":"2026-10-14T12:00:00Z","stamp":"abcd"}}}`,
	}
	for name, body := range cases {
		body := body
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := DecodeRepoIndexDocument([]byte(body)); err == nil {
				t.Fatalf("expected rejection for %s", name)
			}
		})
	}

	// The valid document must still decode.
	if _, err := DecodeRepoIndexDocument(good); err != nil {
		t.Fatalf("valid document rejected: %v", err)
	}
}

func TestRepoIndexFeedRef(t *testing.T) {
	t.Parallel()

	owner := "0xAbCd"
	got := RepoIndexFeedRef(owner)
	want := TopicFeedRef(owner, "v1:repos")
	if got != want {
		t.Fatalf("RepoIndexFeedRef = %q want %q", got, want)
	}
	if !strings.HasPrefix(got, "feed://") {
		t.Fatalf("not a feed ref: %q", got)
	}
	if RepoIndexFeedRef(owner) != RepoIndexFeedRef(owner) {
		t.Fatal("feed ref is not deterministic")
	}
}
