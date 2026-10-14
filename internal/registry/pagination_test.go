package registry

import (
	"strings"
	"testing"
)

// TestPaginateSortsCopyWithoutMutation pins that pagination sorts a copy and
// never mutates the caller's slice.
func TestPaginateSortsCopyWithoutMutation(t *testing.T) {
	t.Parallel()
	entries := []string{"c", "a", "b"}
	page, link, err := paginate(entries, "", false, "", "/v2/_catalog")
	if err != nil {
		t.Fatalf("paginate: %v", err)
	}
	if got, want := strings.Join(page, ","), "a,b,c"; got != want {
		t.Fatalf("page = %q, want %q", got, want)
	}
	if link != "" {
		t.Fatalf("unexpected link %q", link)
	}
	if got, want := strings.Join(entries, ","), "c,a,b"; got != want {
		t.Fatalf("input mutated: got %q want %q", got, want)
	}
}

// TestPaginatePageSize covers the n query edge cases: absent defaults to 100,
// zero is an empty page with no link, malformed/negative are errors, and an
// oversized positive value is capped at 1000.
func TestPaginatePageSize(t *testing.T) {
	t.Parallel()

	t.Run("absent defaults to 100", func(t *testing.T) {
		t.Parallel()
		entries := make([]string, 250)
		for i := range entries {
			entries[i] = pad(i)
		}
		page, link, err := paginate(entries, "", false, "", "/v2/_catalog")
		if err != nil {
			t.Fatalf("paginate: %v", err)
		}
		if len(page) != defaultPageSize {
			t.Fatalf("len(page) = %d, want %d", len(page), defaultPageSize)
		}
		if link == "" {
			t.Fatal("expected a next link when more entries exist")
		}
	})

	t.Run("zero is an empty page with no link", func(t *testing.T) {
		t.Parallel()
		page, link, err := paginate([]string{"a", "b"}, "0", true, "", "/v2/_catalog")
		if err != nil {
			t.Fatalf("paginate: %v", err)
		}
		if len(page) != 0 {
			t.Fatalf("len(page) = %d, want 0", len(page))
		}
		if link != "" {
			t.Fatalf("unexpected link %q", link)
		}
	})

	t.Run("present empty is malformed and never defaulted", func(t *testing.T) {
		t.Parallel()
		// `?n=` is PRESENT with an empty value: it is malformed, not an
		// absent n that defaults to 100.
		if _, _, err := paginate([]string{"a"}, "", true, "", "/v2/_catalog"); err == nil {
			t.Fatal("a present empty ?n= must be rejected, not defaulted")
		}
	})

	t.Run("malformed is rejected", func(t *testing.T) {
		t.Parallel()
		for _, raw := range []string{"abc", "1.5", " 2", "- 1"} {
			if _, _, err := paginate([]string{"a"}, raw, true, "", "/v2/_catalog"); err == nil {
				t.Errorf("n=%q: expected error", raw)
			}
		}
	})

	t.Run("negative is rejected", func(t *testing.T) {
		t.Parallel()
		if _, _, err := paginate([]string{"a"}, "-1", true, "", "/v2/_catalog"); err == nil {
			t.Fatal("expected negative n to be rejected")
		}
	})

	t.Run("oversized positive is capped at 1000", func(t *testing.T) {
		t.Parallel()
		entries := make([]string, 1500)
		for i := range entries {
			entries[i] = pad(i)
		}
		for _, raw := range []string{"100000", "9223372036854775808", strings.Repeat("9", 1000)} {
			page, link, err := paginate(entries, raw, true, "", "/v2/_catalog")
			if err != nil {
				t.Errorf("n=%q: paginate: %v", raw, err)
				continue
			}
			if len(page) != maxPageSize {
				t.Errorf("n=%q: len(page) = %d, want %d", raw, len(page), maxPageSize)
			}
			if link == "" {
				t.Errorf("n=%q: expected a next link after a capped page", raw)
			}
		}
	})
}

// TestPaginateLast covers strictly-after filtering for an exact entry, an entry
// between two entries, and a value past the end.
func TestPaginateLast(t *testing.T) {
	t.Parallel()
	entries := []string{"a", "b", "c", "d"}

	t.Run("exact excludes the last item", func(t *testing.T) {
		t.Parallel()
		page, _, err := paginate(entries, "", false, "b", "/v2/_catalog")
		if err != nil {
			t.Fatalf("paginate: %v", err)
		}
		if got, want := strings.Join(page, ","), "c,d"; got != want {
			t.Fatalf("page = %q, want %q", got, want)
		}
	})

	t.Run("between selects later entries", func(t *testing.T) {
		t.Parallel()
		page, _, err := paginate(entries, "", false, "bb", "/v2/_catalog")
		if err != nil {
			t.Fatalf("paginate: %v", err)
		}
		if got, want := strings.Join(page, ","), "c,d"; got != want {
			t.Fatalf("page = %q, want %q", got, want)
		}
	})

	t.Run("past the end is empty", func(t *testing.T) {
		t.Parallel()
		page, link, err := paginate(entries, "", false, "z", "/v2/_catalog")
		if err != nil {
			t.Fatalf("paginate: %v", err)
		}
		if len(page) != 0 {
			t.Fatalf("len(page) = %d, want 0", len(page))
		}
		if link != "" {
			t.Fatalf("unexpected link %q", link)
		}
	})
}

// TestPaginateLink covers the RFC5988 relative Link: it is present only when
// more entries follow, points at the entry after the last returned item, and
// URL-encodes the last value.
func TestPaginateLink(t *testing.T) {
	t.Parallel()

	t.Run("present only when more entries follow", func(t *testing.T) {
		t.Parallel()
		_, link, err := paginate([]string{"a", "b"}, "1", true, "", "/v2/_catalog")
		if err != nil {
			t.Fatalf("paginate: %v", err)
		}
		if want := `</v2/_catalog?last=a&n=1>; rel="next"`; link != want {
			t.Fatalf("link = %q, want %q", link, want)
		}

		_, link, err = paginate([]string{"a", "b"}, "2", true, "", "/v2/_catalog")
		if err != nil {
			t.Fatalf("paginate: %v", err)
		}
		if link != "" {
			t.Fatalf("final page must not carry a link, got %q", link)
		}
	})

	t.Run("URL-encodes the last value", func(t *testing.T) {
		t.Parallel()
		entries := []string{"ns/repo", "z"}
		_, link, err := paginate(entries, "1", true, "", "/v2/_catalog")
		if err != nil {
			t.Fatalf("paginate: %v", err)
		}
		if want := `</v2/_catalog?last=ns%2Frepo&n=1>; rel="next"`; link != want {
			t.Fatalf("link = %q, want %q", link, want)
		}
	})
}

// pad returns a fixed-width zero-padded decimal so lexical and numeric order
// agree for generated fixtures.
func pad(i int) string {
	const width = 4
	s := []byte("0000")
	for j := width - 1; j >= 0 && i > 0; j-- {
		s[j] = byte('0' + i%10)
		i /= 10
	}
	return string(s)
}
