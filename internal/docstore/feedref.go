package docstore

import (
	"errors"
	"strings"
)

// Canonical full-feed wire form, reimplemented locally so that docstore does
// not import internal/publish (keeps the dependency direction one-way):
//
//	feed://<40 lowercase hex owner>/<64 lowercase hex topic>
//
// with exactly the literal prefix "feed://", a 40-character lowercase-hex
// owner, one "/", a 64-character lowercase-hex topic, and nothing else. Any
// other form (uppercase, wrong lengths, extra path, missing scheme,
// whitespace, empty) is rejected.
const (
	feedOwnerHexLen     = 40
	feedTopicHexLen     = 64
	canonicalFeedPrefix = "feed://"
	canonicalFeedLen    = len(canonicalFeedPrefix) + feedOwnerHexLen + 1 + feedTopicHexLen
)

// ErrNotCanonicalFeed is returned by parseCanonicalFeed for any input that is
// not exactly the canonical full-feed wire form. It is data-free.
var ErrNotCanonicalFeed = errors.New("topic is not a canonical full feed reference")

// parseCanonicalFeed validates that s is exactly the canonical full-feed wire
// form and returns its owner (40 lowercase hex) and topic (64 lowercase hex)
// segments. Any deviation is errors.Is(ErrNotCanonicalFeed).
func parseCanonicalFeed(s string) (owner, topic string, err error) {
	if len(s) != canonicalFeedLen {
		return "", "", ErrNotCanonicalFeed
	}
	if !strings.HasPrefix(s, canonicalFeedPrefix) {
		return "", "", ErrNotCanonicalFeed
	}
	rest := s[len(canonicalFeedPrefix):]
	if rest[feedOwnerHexLen] != '/' {
		return "", "", ErrNotCanonicalFeed
	}
	owner = rest[:feedOwnerHexLen]
	topic = rest[feedOwnerHexLen+1:]
	if !isLowerHex(owner, feedOwnerHexLen) {
		return "", "", ErrNotCanonicalFeed
	}
	if !isLowerHex(topic, feedTopicHexLen) {
		return "", "", ErrNotCanonicalFeed
	}
	return owner, topic, nil
}

func isLowerHex(b string, n int) bool {
	if len(b) != n {
		return false
	}
	for i := 0; i < n; i++ {
		c := b[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}
