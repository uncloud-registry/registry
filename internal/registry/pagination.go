package registry

import (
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
// raw `n` query value: absent defaults to defaultPageSize, zero yields an empty
// page (and no Link), malformed or negative values are rejected, and a positive
// value above maxPageSize is capped. `path` is the request path the Link points
// back at. The caller's slice is never mutated.
func paginate(entries []string, nRaw, last, path string) (page []string, link string, err error) {
	n, err := parsePageSize(nRaw)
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
func parsePageSize(raw string) (int, error) {
	if raw == "" {
		return defaultPageSize, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid page size %q", raw)
	}
	if n < 0 {
		return 0, fmt.Errorf("page size must not be negative: %d", n)
	}
	if n > maxPageSize {
		n = maxPageSize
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
