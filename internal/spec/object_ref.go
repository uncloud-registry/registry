package spec

import "strings"

// CanonicalObjectRef returns a canonical form for byte-exact
// feed-vs-object reference comparison: a genuine 64-hex object reference is
// lowercased (so uppercase and lowercase resolve equal), while any other value
// (an in-memory symbolic test ref) is returned trimmed but otherwise unchanged
// so symbolic refs still compare exactly. Callers apply the SAME
// canonicalization to both sides of a comparison, so case differences on
// genuine hex refs never cause a false feed-resolution mismatch.
func CanonicalObjectRef(s string) string {
	s = strings.TrimSpace(s)
	if isHexReference(s) {
		return strings.ToLower(s)
	}
	return s
}

// isHexReference reports whether s is exactly 64 hex characters (a 32-byte
// content address), either letter case.
func isHexReference(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}
