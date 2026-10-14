package registry

import (
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strconv"
)

const (
	// defaultPageSize is the catalog/tags page size when `n` is absent.
	defaultPageSize = 100
	// maxPageSize caps a positive requested page size so one client cannot
	// force the registry to build an arbitrarily large page.
	maxPageSize = 1000
)

// paginate returns a lexically sorted page of entries strictly after `last`,
// and a relative RFC5988 Link value when further entries follow. `nRaw` is the
// raw `n` query value and `nPresent` reports whether the query actually carried
// `n` at all: an ABSENT n defaults to defaultPageSize, while a PRESENT empty
// value (`?n=`) is malformed and rejected — the two must never be conflated. A
// present zero yields an empty page (and no Link), malformed or negative values
// are rejected, and a positive value above maxPageSize is capped. `path` is the
// request path the Link points back at. The caller's slice is never mutated.
//
// The explicit presence flag is the contract 3.8b passes from the HTTP layer
// (via url.Values lookups); keeping it in the helper means an empty value can
// never silently become a default page.
func paginate(entries []string, nRaw string, nPresent bool, last, path string) (page []string, link string, err error) {
	n, err := parsePageSize(nRaw, nPresent)
	if err != nil {
		return nil, "", err
	}

	sorted := append([]string(nil), entries...)
	sort.Strings(sorted)

	// First index whose value is strictly greater than last; last=="" selects
	// the whole set because every entry sorts after the empty string.
	start := sort.Search(len(sorted), func(i int) bool { return sorted[i] > last })
	if n == 0 {
		return []string{}, "", nil
	}

	end := start + n
	if end > len(sorted) {
		end = len(sorted)
	}
	page = append([]string(nil), sorted[start:end]...)
	if end >= len(sorted) {
		return page, "", nil
	}
	return page, nextLink(path, n, sorted[end-1]), nil
}

// parsePageSize interprets a raw `n` query value against the pagination bounds.
// `present` distinguishes an ABSENT n (default) from a PRESENT empty value,
// which is malformed.
func parsePageSize(raw string, present bool) (int, error) {
	if !present {
		return defaultPageSize, nil
	}
	if raw == "" {
		return 0, fmt.Errorf("invalid page size %q", raw)
	}

	digits := raw
	negative := false
	switch raw[0] {
	case '+':
		digits = raw[1:]
	case '-':
		negative = true
		digits = raw[1:]
	}
	if digits == "" {
		return 0, fmt.Errorf("invalid page size %q", raw)
	}

	// Parse only up to maxPageSize while still validating every remaining
	// digit. This caps arbitrarily large positive integers without overflowing
	// native int, but never lets a malformed suffix hide behind the cap.
	n := 0
	capped := false
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, fmt.Errorf("invalid page size %q", raw)
		}
		if capped {
			continue
		}
		digit := int(digits[i] - '0')
		if n > (maxPageSize-digit)/10 {
			n = maxPageSize
			capped = true
			continue
		}
		n = n*10 + digit
	}
	if negative && n != 0 {
		return 0, errors.New("page size must not be negative")
	}
	return n, nil
}

// nextLink builds the relative RFC5988 Link value for the next page, URL-encoding
// the continuation value (and page size) in the query string.
func nextLink(path string, n int, last string) string {
	q := url.Values{}
	q.Set("last", last)
	q.Set("n", strconv.Itoa(n))
	return fmt.Sprintf("<%s?%s>; rel=\"next\"", path, q.Encode())
}
