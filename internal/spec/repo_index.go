package spec

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// RepoIndexDocumentMaxBytes bounds the encoded size of a repo index document.
// The read path decodes with this cap so an oversized (or hostile) document is
// rejected, never read into memory unbounded.
const RepoIndexDocumentMaxBytes = 1 << 20 // 1 MiB

// RepoIndexStampManagement is the sentinel stamp value for a repo added while
// the registry is still on the management stamp. Any other valid stamp is a
// 64-hex batch id.
const RepoIndexStampManagement = "management"

// RepoIndexDocument is the catalog source (the v1:repos feed value). It
// supersedes RootRegistryDocument.Repos. Repos maps a canonical repository name
// to its entry.
type RepoIndexDocument struct {
	Version  int                       `json:"version"`
	Registry string                    `json:"registry"`
	Repos    map[string]RepoIndexEntry `json:"repos"`
}

// RepoIndexEntry describes one repository's state feed, when it was added, and
// the stamp its first state write used.
type RepoIndexEntry struct {
	StateFeed string `json:"stateFeed"`
	CreatedAt string `json:"createdAt"`
	Stamp     string `json:"stamp"`
}

// DecodeRepoIndexDocument strictly decodes and validates a repo index
// document: unknown fields are rejected, exactly one JSON value must be present,
// the input is bounded, and the version must be 1. A malformed document is an
// error, never a partially-populated value.
func DecodeRepoIndexDocument(data []byte) (RepoIndexDocument, error) {
	if len(data) > RepoIndexDocumentMaxBytes {
		return RepoIndexDocument{}, fmt.Errorf("repo index document exceeds the %d byte cap", RepoIndexDocumentMaxBytes)
	}
	var doc RepoIndexDocument
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return RepoIndexDocument{}, fmt.Errorf("decode repo index document: %w", err)
	}
	// Reject any trailing content after the single value. A second decode that
	// does not hit a clean EOF means more data followed.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return RepoIndexDocument{}, errors.New("decode repo index document: trailing data")
	}
	return doc, doc.Validate()
}

// Encode returns the canonical JSON form. encoding/json sorts map keys, so the
// output is deterministic for a given document.
func (d RepoIndexDocument) Encode() ([]byte, error) {
	data, err := json.Marshal(d)
	if err != nil {
		return nil, fmt.Errorf("encode repo index document: %w", err)
	}
	return data, nil
}

// Validate checks the document's invariants. The repo name rule is the
// canonical repository-name grammar the registry enforces at its boundary; the
// state feed is only checked to be a non-empty feed:// form because the exact
// expected value depends on the feed owner, which the document does not carry.
func (d RepoIndexDocument) Validate() error {
	switch {
	case d.Version != 1:
		return fmt.Errorf("unsupported repo index document version: %d", d.Version)
	case d.Registry == "":
		return errors.New("repo index document missing registry")
	case d.Repos == nil:
		return errors.New("repo index document missing repos")
	}

	for repo, entry := range d.Repos {
		if !IsValidRepoName(repo) {
			return fmt.Errorf("repo index document has an invalid repo name %q", repo)
		}
		if len(entry.StateFeed) <= len("feed://") || !strings.HasPrefix(entry.StateFeed, "feed://") {
			return fmt.Errorf("repo index document repo %q has an invalid stateFeed", repo)
		}
		if _, err := parseRepoIndexTime(entry.CreatedAt); err != nil {
			return fmt.Errorf("repo index document repo %q has an invalid createdAt", repo)
		}
		if !IsValidRepoIndexStamp(entry.Stamp) {
			return fmt.Errorf("repo index document repo %q has an invalid stamp", repo)
		}
	}

	return nil
}

// parseRepoIndexTime parses a canonical UTC RFC3339 instant. An offset form
// (even +00:00) is rejected: only the trailing-Z UTC form parses to time.UTC.
func parseRepoIndexTime(s string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, err
	}
	if t.Location() != time.UTC {
		return time.Time{}, errors.New("timestamp is not canonical UTC")
	}
	return t, nil
}

// IsValidRepoName reports whether repo satisfies the canonical repository-name
// grammar the registry enforces for repository names: lowercase ASCII
// alphanumerics, dots, underscores and hyphens separated by single slashes, no
// empty or dot-only segments and no consecutive dots, no leading/trailing
// slash, at most 200 bytes. It mirrors staging's unexported validateRepo; the
// rule is duplicated here because spec cannot import staging (import cycle).
func IsValidRepoName(repo string) bool {
	if len(repo) == 0 || len(repo) > 200 {
		return false
	}
	segStart := true
	for i := 0; i < len(repo); i++ {
		c := repo[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
			segStart = false
		case c == '.':
			if segStart || (i > 0 && repo[i-1] == '.') {
				return false
			}
		case c == '_' || c == '-':
			if segStart {
				return false
			}
		case c == '/':
			if segStart {
				return false
			}
			segStart = true
		default:
			return false
		}
	}
	return !segStart
}

// IsValidRepoIndexStamp reports whether stamp is the management sentinel or a
// 64-hex batch id (either case).
func IsValidRepoIndexStamp(stamp string) bool {
	if stamp == RepoIndexStampManagement {
		return true
	}
	if len(stamp) != 64 {
		return false
	}
	for i := 0; i < len(stamp); i++ {
		c := stamp[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}
